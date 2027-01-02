//! A manifest's settings: read from its program as the unit starts, and
//! checked on what the file writes out before it runs. Both against the table
//! of its driver ([`vejas_connector::settings`]).

use std::collections::BTreeSet;

use serde_json::{Map, Value};
use vejas_connector::settings::{self, Setting};

use super::{answer, body, driver_for, drivers, schedule, Config};
use crate::vjs::{self, is_upper_name, Engine, Program};

/// What a driver refuses from its settings alone, whatever the systems that it
/// calls say: the start asks it of the values, and the check of what the file
/// writes out.
pub(crate) struct Rule {
    /// The settings that `of` reads: it is given no other one.
    pub reads: &'static [&'static str],
    pub of: fn(&Config) -> Result<(), String>,
}

impl Rule {
    fn of_the_start(&self, config: &Config) -> Result<(), String> {
        let read = config.0.iter().filter(|(name, _)| self.reads.contains(&name.as_str()));
        (self.of)(&Config(read.map(|(name, value)| (name.clone(), value.clone())).collect()))
    }

    /// Asked when each setting that it reads is written out or not written, and
    /// then stands at its default: a computed one, or a secret, is left to the
    /// start. What is absent and needed, or of another kind than the table says,
    /// is said elsewhere.
    fn of_the_file<'a>(
        &self,
        driver: &str,
        table: &[Setting],
        literal: impl Fn(&str) -> Option<&'a Value>,
        is_set: impl Fn(&str) -> bool,
    ) -> Result<(), String> {
        let mut given = Map::new();
        for &name in self.reads {
            match literal(name) {
                Some(value) => drop(given.insert(name.into(), value.clone())),
                None if is_set(name) => return Ok(()),
                None => {}
            }
        }
        let read: Vec<Setting> = table.iter().filter(|s| self.reads.contains(&s.name)).copied().collect();
        if read.iter().any(|s| s.needed && given.get(s.name).is_none_or(Value::is_null)) {
            return Ok(());
        }
        match settings::read(driver, &read, given, &BTreeSet::new()) {
            Ok(config) => (self.of)(&config),
            Err(_) => Ok(()),
        }
    }
}

/// Run the manifest with `engine` and read what it sets. The outer error is
/// the run's (a secret that is not there), the inner one the table's.
pub(crate) fn read(
    prog: &Program,
    driver: &str,
    table: &[Setting],
    engine: &mut Engine,
) -> Result<Result<Config, String>, String> {
    let ran = vjs::run(prog, &Value::Object(Map::new()), engine)?;
    let own = own_names(prog, driver, |name| ran.vars.get(name));
    let small = in_small_letters(prog, driver, table, &own, |name| ran.vars.contains_key(name));
    Ok(small.and_then(|()| of_run(prog, driver, table, ran.vars)))
}

/// [`read`], of a manifest that has run: what a declared service does on the
/// meter of its caller.
pub(crate) fn of_run(prog: &Program, driver: &str, table: &[Setting], vars: Map<String, Value>) -> Result<Config, String> {
    let given: Map<String, Value> = vars.into_iter().filter(|(name, _)| is_upper_name(name)).collect();
    let own = own_names(prog, driver, |name| given.get(name));
    let config = settings::read(driver, table, given, &own)?;
    // what stands against the settings of a calendar is refused at the load too
    if table.iter().any(|setting| setting.name == schedule::CRON.name) {
        let set = config.0.keys().cloned().collect();
        schedule::written(&set, |name| config.0.get(name), None)?;
    }
    if of_a_request(table) {
        body::says_its_type(&config)?;
    }
    for rule in drivers::rules_of(driver).iter().copied().flatten() {
        rule.of_the_start(&config)?;
    }
    Ok(config)
}

/// The names that the file reads itself, or names in a URL which is filled.
fn own_names<'a>(prog: &Program, driver: &str, value: impl Fn(&str) -> Option<&'a Value>) -> BTreeSet<String> {
    let mut own = prog.names_read();
    own.extend(named_by_urls(driver, value));
    own
}

/// Refuse a setting that the file writes in small letters, and that nothing
/// reads: its unit would run on the default, and nothing would say so.
fn in_small_letters(
    prog: &Program,
    driver: &str,
    table: &[Setting],
    own: &BTreeSet<String>,
    is_set: impl Fn(&str) -> bool,
) -> Result<(), String> {
    for name in prog.names_set().iter().filter(|name| !own.contains(*name)) {
        let meant = table.iter().find(|s| s.name != name && s.name.eq_ignore_ascii_case(name));
        if let Some(meant) = meant.filter(|s| !is_set(s.name)) {
            return Err(format!("{name} is no setting of {driver}; did you mean {}?", meant.name));
        }
    }
    Ok(())
}

/// The settings that a URL which is filled names, `{name}` by `{name}`.
fn named_by_urls<'a>(driver: &str, value: impl Fn(&str) -> Option<&'a Value>) -> Vec<String> {
    // the URL of sql-rpc is not filled
    let service = (driver == "http-rpc").then_some("URL");
    let urls = service.into_iter().chain(["HEALTH_URL"]);
    urls.filter_map(|key| value(key)?.as_str()).flat_map(answer::names).collect()
}

/// What `src` writes out, checked against the table of the driver it declares:
/// each name, each literal value, what is needed. A file that declares none
/// passes.
pub(crate) fn check(prog: &Program) -> Result<(), String> {
    check_of(prog, None)
}

/// [`check`], of the names of the file or of `only` one.
fn check_of(prog: &Program, only: Option<&str>) -> Result<(), String> {
    let Some(driver) = prog.driver.as_deref() else { return Ok(()) };
    let own_table = driver_for(driver).map(|d| d.settings());
    let Some(table) = own_table.or_else(|| answer::settings_of(driver)) else { return Ok(()) };
    // a name the file sets twice has no one literal
    let literals: Vec<(&str, &Value)> = prog
        .surface
        .iter()
        .filter(|e| prog.sets(&e.name) <= 1)
        .map(|e| (e.name.as_str(), &e.value))
        .collect();
    let own = own_names(prog, driver, |name| literals.iter().find(|(n, _)| *n == name).map(|(_, v)| *v));
    if only.is_none() {
        in_small_letters(prog, driver, table, &own, |name| prog.sets(name) > 0)?;
    }
    let set: BTreeSet<String> = match only {
        None => prog.names_set().into_iter().filter(|name| is_upper_name(name)).collect(),
        // what is needed and absent is said of the file, not of the one name
        Some(one) => table.iter().filter(|s| s.needed).map(|s| s.name).chain([one]).map(String::from).collect(),
    };
    // a BODY that the file writes goes with what its HEADERS say
    let way = literals.iter().find(|(name, _)| *name == "BODY").and_then(|(_, value)| value.as_str());
    let way = way.filter(|_| only.is_none_or(|one| one == "BODY") && of_a_request(table));
    let all = literals;
    let literals: Vec<(&str, &Value)> =
        all.iter().copied().filter(|(name, _)| only.is_none_or(|one| one == *name)).collect();
    for (name, value) in &literals {
        answer::written(driver, name, value)?;
    }
    settings::check_written(driver, table, &set, literals.iter().copied(), &own)?;
    if table.iter().any(|setting| setting.name == schedule::CRON.name) {
        let literal = |name: &str| literals.iter().find(|(n, _)| *n == name).map(|(_, v)| *v);
        schedule::written(&set, literal, only)?;
    }
    if let Some((way, headers)) = way.zip(prog.fields_of("HEADERS")) {
        body::refused(&way.to_ascii_lowercase(), &headers)?;
    }
    for rule in drivers::rules_of(driver).iter().copied().flatten() {
        if only.is_none_or(|one| rule.reads.contains(&one)) {
            let literal = |name: &str| all.iter().find(|(n, _)| *n == name).map(|(_, v)| *v);
            rule.of_the_file(driver, table, literal, |name| prog.sets(name) > 0)?;
        }
    }
    Ok(())
}

/// Whether the `BODY` of this table is a request's, whose `HEADERS` say its
/// type: that of a file has none.
fn of_a_request(table: &[Setting]) -> bool {
    ["BODY", "HEADERS"].iter().all(|name| table.iter().any(|setting| setting.name == *name))
}

/// [`check`], of `after`, which an edit of the literal `name` made of `before`.
/// What else was wrong in the file already does not refuse the edit: two wrong
/// values are put right one after the other.
pub(crate) fn check_edit(before: &str, after: &str, name: &str) -> Result<(), String> {
    let after = vjs::parse(after)?;
    check(&after).or_else(|why| match check_source(before) {
        Ok(()) => Err(why),
        Err(_) => check_of(&after, Some(name)),
    })
}

/// [`check`], of a source not yet parsed.
pub(crate) fn check_source(src: &str) -> Result<(), String> {
    check(&vjs::parse(src)?)
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use vejas_connector::settings::Kind;

    use super::*;

    const DRIVERS: [&str; 20] = [
        "http-in", "timer", "http-poll", "oauth-poll", "slack-out", "http-out", "exec-source", "exec-sink",
        "exec-stream-source", "exec-rpc", "mqtt-in", "mqtt-out", "kafka-in", "kafka-out", "http-rpc",
        "sql-rpc", "sql-out", "sql-poll", "file-poll", "file-out",
    ];

    fn table(driver: &str) -> &'static [Setting] {
        answer::settings_of(driver).unwrap_or_else(|| driver_for(driver).unwrap().settings())
    }

    #[test]
    fn the_catalog_lists_every_driver() {
        let listed: std::collections::BTreeSet<&str> = crate::connectors::catalog().iter().map(|(name, ..)| *name).collect();
        assert_eq!(listed, DRIVERS.into_iter().collect());
    }

    /// What a driver asks its `Config` for is in its table, and of the kind
    /// that the getter reads.
    #[test]
    fn a_driver_reads_the_names_of_its_table() {
        let sources: &[(&str, &[&str])] = &[
            (include_str!("drivers/exec.rs"), &["exec-source", "exec-sink", "exec-stream-source"]),
            (include_str!("drivers/exec_rpc.rs"), &["exec-rpc"]),
            (include_str!("drivers/http_in.rs"), &["http-in"]),
            (include_str!("../signature.rs"), &["http-in"]),
            (include_str!("drivers/http_out.rs"), &["http-out"]),
            (include_str!("http_client.rs"), &["http-out", "slack-out"]),
            (include_str!("drivers/http_poll.rs"), &["http-poll"]),
            (include_str!("drivers/timer.rs"), &["timer"]),
            (include_str!("drivers/oauth_poll.rs"), &["oauth-poll"]),
            (include_str!("drivers/slack_out.rs"), &["slack-out"]),
            (include_str!("drivers/mqtt.rs"), &["mqtt-in", "mqtt-out"]),
            (include_str!("drivers/kafka/mod.rs"), &["kafka-in", "kafka-out"]),
            (include_str!("drivers/kafka/out.rs"), &["kafka-out"]),
            (include_str!("drivers/kafka/connection.rs"), &["kafka-in", "kafka-out"]),
            (include_str!("answer.rs"), &["http-rpc"]),
            (include_str!("drivers/sql/rpc.rs"), &["sql-rpc"]),
            (include_str!("drivers/sql/out.rs"), &["sql-out"]),
            (include_str!("drivers/sql/poll.rs"), &["sql-poll"]),
            (include_str!("drivers/sql/transaction.rs"), &["sql-rpc", "sql-out", "sql-poll"]),
            (include_str!("drivers/file_poll.rs"), &["file-poll"]),
            (include_str!("drivers/file_out.rs"), &["file-out"]),
            (include_str!("folder.rs"), &["file-poll", "file-out"]),
            (include_str!("drivers/file_poll/parts.rs"), &["file-poll"]),
        ];
        let getters = ["need", "str", "whole", "switch", "flag", "texts", "fields", "value", "lists"];
        for (source, drivers) in sources {
            let code = source.split("mod tests {").next().unwrap();
            for getter in getters {
                for asked in code.split(&format!("config.{getter}(\"")).skip(1) {
                    let name = asked.split('"').next().unwrap();
                    let found = drivers.iter().flat_map(|d| table(d)).find(|s| s.name == name);
                    let kind = found.unwrap_or_else(|| panic!("{drivers:?} ask for {name}, which no table of theirs has")).kind;
                    let fits = match getter {
                        "whole" => matches!(kind, Kind::Whole { .. }),
                        "switch" => matches!(kind, Kind::Switch { .. }),
                        "flag" => matches!(kind, Kind::Flag),
                        "texts" => matches!(kind, Kind::Texts),
                        "fields" => matches!(kind, Kind::Fields),
                        "lists" => matches!(kind, Kind::Statuses),
                        "need" | "str" => matches!(kind, Kind::Text { .. } | Kind::OneOf { .. }),
                        _ => true,
                    };
                    assert!(fits, "{drivers:?}: {getter}({name:?}) of a setting that is {}", found.unwrap().takes());
                }
            }
        }
    }

    /// An edit is refused for what it writes, not for what the file held.
    #[test]
    fn two_wrong_values_are_put_right_one_after_the_other() {
        let file = |every: &str, headers: &str| {
            format!("driver \"http-poll\"\nURL = \"http://a\"\nSUBJECT = \"vx.a\"\nINTERVAL_SECS = {every}\nHEADERS = {headers}\n")
        };
        let [both, one, none] = [file("0", "\"x\""), file("5", "\"x\""), file("5", "{\"X\": 1}")];
        assert!(check_source(&one).unwrap_err().starts_with("HEADERS is a map of texts"));
        assert_eq!(check_edit(&both, &one, "INTERVAL_SECS"), Ok(()));
        assert_eq!(check_edit(&one, &none, "HEADERS"), Ok(()));
        // what it writes is refused, whatever the file held
        let wrong = "INTERVAL_SECS is a whole number, 1 to 31536000, not -1".to_string();
        assert_eq!(check_edit(&both, &file("-1", "\"x\""), "INTERVAL_SECS"), Err(wrong.clone()));
        assert_eq!(check_edit(&none, &file("-1", "{\"X\": 1}"), "INTERVAL_SECS"), Err(wrong));
        // a name that nothing reads: the edit would change nothing
        let mistyped = |every: &str| file("5", "{}") + &format!("INTERVAL_SEC = {every}\n");
        let why = check_edit(&mistyped("7"), &mistyped("8"), "INTERVAL_SEC").unwrap_err();
        assert_eq!(why, "INTERVAL_SEC is no setting of http-poll; did you mean INTERVAL_SECS?");
    }

    /// What a request needs beside its `BODY` is not asked of a file's.
    #[test]
    fn the_body_of_a_file_goes_with_no_headers() {
        for (driver, more) in [("file-poll", "AFTER = \"done\"\n"), ("file-out", "")] {
            for way in ["text", "json", "base64"] {
                let src = format!("driver \"{driver}\"\nURL = \"file:///in\"\nSUBJECT = \"vx.a\"\nBODY = \"{way}\"\n{more}");
                assert_eq!(check_source(&src), Ok(()), "{src}");
                let edited = src.replace(way, "base64");
                assert_eq!(check_edit(&src, &edited, "BODY"), Ok(()), "{src}");
                let prog = vjs::parse(&src).unwrap();
                let mut engine = Engine::shadow(repository(), String::new());
                assert_eq!(read(&prog, driver, table(driver), &mut engine).unwrap().map(drop), Ok(()), "{src}");
            }
        }
        let request = "driver \"http-out\"\nURL = \"http://a\"\nSUBJECT = \"vx.a\"\nBODY = \"text\"\n";
        assert!(check_source(request).unwrap_err().contains("say its Content-Type"));
    }

    #[test]
    fn a_needed_setting_that_is_null_is_absent() {
        let file = |subject: &str| format!("driver \"timer\"\nSUBJECT = {subject}\nINTERVAL_SECS = 5\n");
        let needed = |why: Result<(), String>| assert!(why.unwrap_err().starts_with("SUBJECT is needed: "));
        needed(check_source(&file("null")));
        needed(check_edit(&file("\"vx.a\""), &file("null"), "SUBJECT"));
        assert_eq!(check_edit(&file("null"), &file("\"vx.a\""), "SUBJECT"), Ok(()));
    }

    #[test]
    fn a_setting_in_small_letters_is_named_unless_the_file_reads_it() {
        let file = |more: &str| format!("driver \"http-poll\"\nURL = \"http://a\"\nSUBJECT = \"vx.a\"\n{more}\n");
        let started = |src: &str| {
            let prog = vjs::parse(src).unwrap();
            let mut engine = Engine::shadow(repository(), String::new());
            read(&prog, "http-poll", table("http-poll"), &mut engine).unwrap().map(drop)
        };
        for name in ["interval_secs", "Interval_Secs"] {
            let why = Err(format!("{name} is no setting of http-poll; did you mean INTERVAL_SECS?"));
            let src = file(&format!("{name} = 5"));
            assert_eq!(check_source(&src), why);
            assert_eq!(started(&src), why);
        }
        for fine in ["interval_secs = 5\nINTERVAL_SECS = interval_secs", "INTERVAL_SECS = 5\ninterval_secs = 6", "every = 5"] {
            assert_eq!(check_source(&file(fine)), Ok(()), "{fine}");
            assert_eq!(started(&file(fine)), Ok(()), "{fine}");
        }
    }

    #[test]
    fn a_calendar_is_looked_at_when_the_file_is_written() {
        let file = |driver: &str, more: &str| format!("driver \"{driver}\"\nURL = \"http://a\"\nSUBJECT = \"vx.a\"\n{more}\n");
        let timer = |more: &str| check_source(&format!("driver \"timer\"\nSUBJECT = \"vx.a\"\n{more}\n"));
        assert_eq!(timer("CRON = \"0 6 * * MON-FRI\"\nTIMEZONE = \"Europe/Paris\"\nMISSED = \"all\""), Ok(()));
        assert!(timer("CRON = \"0 6 * * *\"").unwrap_err().starts_with("CRON is written without TIMEZONE"));
        assert!(timer("CRON = \"0 6 * *\"\nTIMEZONE = \"UTC\"").unwrap_err().starts_with("CRON \"0 6 * *\": 4 fields"));
        // what is computed is looked at when the unit starts
        assert_eq!(timer("CRON = secret(\"WHEN\")\nTIMEZONE = \"UTC\""), Ok(()));
        // each driver that takes turns, and no other, has the settings
        let turns: Vec<&str> = DRIVERS.into_iter().filter(|d| table(d).iter().any(|s| s.name == "INTERVAL_SECS")).collect();
        for driver in DRIVERS {
            let has = |name: &str| table(driver).iter().any(|s| s.name == name);
            assert_eq!((has("CRON"), has("TIMEZONE")), (turns.contains(&driver), turns.contains(&driver)), "{driver}");
            assert_eq!(has("MISSED"), driver == "timer", "{driver}");
        }
        assert_eq!(turns.len(), 6);
        assert_eq!(
            check_source(&file("http-poll", "CRON = \"0 6 * * *\"\nTIMEZONE = \"UTC\"\nINTERVAL_SECS = 5")),
            Err("CRON and INTERVAL_SECS are both written: write one of the two".into())
        );
        // one value that is edited, in a file that stands and in one that does not
        let cron = |value: &str| format!("driver \"timer\"\nSUBJECT = \"vx.a\"\nCRON = \"{value}\"\nTIMEZONE = \"UTC\"\n");
        assert!(check_edit(&cron("0 6 * * *"), &cron("0 25 * * *"), "CRON").unwrap_err().contains("25 is no hour"));
        assert_eq!(check_edit(&cron("0 25 * * *"), &cron("0 7 * * *"), "CRON"), Ok(()));
    }

    #[test]
    fn a_check_says_the_next_five_turns_of_a_calendar() {
        let mut answer = serde_json::json!({"ok": true});
        let src = "driver \"timer\"\nSUBJECT = \"vx.a\"\nCRON = \"0 6 * * *\"\nTIMEZONE = \"UTC\"\n";
        crate::connectors::say_turns(&mut answer, src);
        let turns = answer["next_turns"].as_array().unwrap();
        assert!(turns.len() == 5 && turns.iter().all(|t| t.as_str().unwrap().ends_with(" 06:00 +00:00")), "{answer}");
        let mut answer = serde_json::json!({"ok": true});
        crate::connectors::say_turns(&mut answer, "driver \"timer\"\nSUBJECT = \"vx.a\"\n");
        assert!(answer.get("next_turns").is_none());
    }

    /// A manifest that each driver takes, less what it is tried with.
    fn sound(driver: &str) -> Vec<(&'static str, &'static str)> {
        let subject = ("SUBJECT", "\"vx.a\"");
        let body = ("BODY", "\"text\"");
        let folder = ("URL", "\"file:///data/in\"");
        let database = [("URL", "\"postgres://localhost/db\""), ("SQL", "\"select 1 as n\""), ("USERNAME", "\"u\""), ("PASSWORD", "\"p\"")];
        match driver {
            "file-poll" => vec![folder, subject, body, ("AFTER", "\"done\"")],
            "file-out" => vec![folder, subject, body],
            "http-in" => vec![],
            "http-poll" | "http-out" => vec![("URL", "\"http://a\""), subject],
            "oauth-poll" => vec![
                ("TOKEN_URL", "\"http://a/token\""),
                ("BASE_URL", "\"http://a\""),
                ("CLIENT_ID", "\"id\""),
                ("CLIENT_SECRET", "\"s\""),
                ("ENDPOINTS", "[\"/x\"]"),
                subject,
            ],
            "exec-sink" => vec![("CMD", "\"cat\""), subject],
            "mqtt-in" | "mqtt-out" => vec![("BROKER", "\"localhost:1883\""), ("TOPIC", "\"a\""), subject],
            "kafka-in" | "kafka-out" => vec![("BROKERS", "\"localhost:9092\""), ("TOPIC", "\"a\""), subject],
            "http-rpc" => vec![("URL", "\"http://a\"")],
            "sql-rpc" => database.to_vec(),
            "sql-out" | "sql-poll" => [&database[..], &[subject]].concat(),
            other => panic!("no manifest for {other}"),
        }
    }

    type Lines = &'static [(&'static str, &'static str)];

    /// For each rule of each driver: what is written, the name whose value is
    /// computed in the second manifest, and the start of the refusal.
    fn refused() -> Vec<(&'static [&'static str], Lines, &'static str, &'static str)> {
        const BOTH: &[&str] = &["file-poll", "file-out"];
        const POLL: &[&str] = &["file-poll"];
        const OUT: &[&str] = &["file-out"];
        const HTTP: &[&str] = &["http-poll", "http-out"];
        const OAUTH: &[&str] = &["oauth-poll"];
        const MQTT: &[&str] = &["mqtt-in", "mqtt-out"];
        const KAFKA: &[&str] = &["kafka-in", "kafka-out"];
        const IN: &[&str] = &["kafka-in"];
        const SINK: &[&str] = &["kafka-out"];
        const SQL: &[&str] = &["sql-rpc", "sql-out", "sql-poll"];
        const EXEC: &[&str] = &["exec-sink"];
        const ASKED: &[&str] = &["http-rpc", "sql-rpc"];
        const SERVER: (&str, &str) = ("URL", "\"sftp://files.example.com/in\"");
        const USER: (&str, &str) = ("USERNAME", "\"u\"");
        const PASSWORD: (&str, &str) = ("PASSWORD", "\"p\"");
        const HOST_KEY: (&str, &str) = ("HOST_KEY", "\"ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAABAgMEBQYHCAkKCwwNDg8QERITFBUWFxgZGhscHR4f\"");
        const CA: (&str, &str) = ("CA", "\"ca.pem\"");
        const NO_TLS: (&str, &str) = ("TLS", "false");
        const PLAIN: (&str, &str) = ("SECURITY", "\"PLAINTEXT\"");
        vec![
            (BOTH, &[("URL", "\"ftp://a/in\"")], "URL", "URL is a folder of this machine"),
            (BOTH, &[("URL", "\"file:///in?x\"")], "URL", "URL takes no query"),
            (BOTH, &[("URL", "\"sftp://\"")], "URL", "URL names no server"),
            (BOTH, &[("USERNAME", "\"u\"")], "USERNAME", "USERNAME goes with sftp://"),
            (BOTH, &[SERVER, PASSWORD, HOST_KEY], "URL", "USERNAME is needed"),
            (BOTH, &[SERVER, USER, HOST_KEY], "URL", "PASSWORD or KEY is needed"),
            (BOTH, &[SERVER, USER, PASSWORD, ("HOST_KEY", "\"SHA256:abc\"")], "HOST_KEY", "HOST_KEY is the server's public key"),
            (POLL, &[("AFTER", "\"keep\"")], "AFTER", "AFTER moves a published file"),
            (POLL, &[("READY", "\"{name}.ok\""), ("SETTLE_SECS", "3")], "SETTLE_SECS", "READY says when a file is whole"),
            (POLL, &[("READY", "\"ok\"")], "READY", "READY is a file name"),
            (POLL, &[("PATTERN", "\"a/b\"")], "PATTERN", "PATTERN is what the names"),
            (POLL, &[("BODY", "\"text\""), ("CHARSET", "\"none-such\"")], "CHARSET", "CHARSET \"none-such\" is no encoding"),
            (POLL, &[("BODY", "\"text\""), ("SPLIT", "10")], "SPLIT", "HEADER is needed with SPLIT"),
            (POLL, &[("HEADER", "true")], "HEADER", "HEADER says how SPLIT cuts"),
            (OUT, &[("BODY", "\"json\""), ("CHARSET", "\"utf-8\"")], "BODY", "CHARSET goes with BODY = \"text\""),
            (&["http-in"], &[("SIGNATURE", "\"github\"")], "SIGNATURE", "SIGNATURE \"github\" needs SIGNING_SECRET"),
            (HTTP, &[CA], "URL", "CA goes with https://"),
            (OAUTH, &[CA], "BASE_URL", "CA goes with https://"),
            (OAUTH, &[("ENDPOINTS", "[]")], "ENDPOINTS", "ENDPOINTS or EXPAND required"),
            (OAUTH, &[("EXPAND", "[{name: \"a\"}]")], "EXPAND", "every EXPAND entry needs"),
            (EXEC, &[("ENV", "{VEJAS_KEY: \"k\"}")], "ENV", "ENV sets VEJAS_KEY"),
            (EXEC, &[("CMD", "\"cat\\u0000\"")], "CMD", "CMD holds a NUL byte"),
            (MQTT, &[NO_TLS, CA], "TLS", "CA goes with TLS = true"),
            (SQL, &[NO_TLS, CA], "TLS", "CA goes with TLS: with TLS = false"),
            (ASKED, &[("CACHE_SECS", "60")], "CACHE_SECS", "CACHE_SECS needs READS = true"),
            (ASKED, &[("CACHE_SECS", "\"60\""), ("READS", "false")], "READS", "CACHE_SECS needs READS = true"),
            (KAFKA, &[("BROKERS", "\"b1\"")], "BROKERS", "BROKERS: \"b1\" is no host:port"),
            (KAFKA, &[PLAIN, CA], "SECURITY", "CA goes with SECURITY = SSL"),
            (KAFKA, &[PLAIN, ("USERNAME", "\"u\"")], "SECURITY", "USERNAME goes with SECURITY = SASL_PLAINTEXT"),
            (KAFKA, &[("TOPIC", "\"a b\"")], "TOPIC", "TOPIC \"a b\" is no Kafka topic name"),
            (IN, &[("SUBJECT", "\"vx.*\"")], "SUBJECT", "SUBJECT \"vx.*\" is no subject to publish to"),
            (IN, &[("TIME_FIELD", "\"\"")], "TIME_FIELD", "TIME_FIELD names"),
            (SINK, &[("SUBJECT", "\"a..b\"")], "SUBJECT", "SUBJECT \"a..b\" is no subject to consume"),
            (SINK, &[("WHEN_DOWN", "\"dead-letter\"")], "WHEN_DOWN", "kafka-out holds its batch"),
        ]
    }

    fn manifest(driver: &str, written: Lines, computed: Option<&str>) -> String {
        let mut lines = sound(driver);
        lines.retain(|(name, _)| written.iter().all(|(other, _)| other != name));
        lines.extend(written);
        let line = |(name, value): &(&str, &str)| match computed == Some(*name) {
            true => format!("if 1 == 1:\n  {name} = {value}\nend\n"),
            false => format!("{name} = {value}\n"),
        };
        format!("driver \"{driver}\"\n{}", lines.iter().map(line).collect::<String>())
    }

    fn at_start(driver: &str, src: &str) -> Result<Config, String> {
        let prog = vjs::parse(src).unwrap_or_else(|why| panic!("{src}: {why}"));
        let mut engine = Engine::live(repository(), "default".into());
        read(&prog, driver, table(driver), &mut engine).unwrap()
    }

    /// What the start refuses from a driver's settings, the check refuses in
    /// the same words, where the file writes them out.
    #[test]
    fn the_check_refuses_what_the_start_refuses() {
        let mut reached = BTreeSet::new();
        for (drivers, written, computed, refusal) in refused() {
            for driver in drivers {
                let (file, left) = (manifest(driver, written, None), manifest(driver, written, Some(computed)));
                let start = at_start(driver, &file).err().unwrap_or_else(|| panic!("the start takes {file}"));
                assert!(start.starts_with(refusal), "{file}: {start}");
                assert_eq!(check_source(&file), Err(start.clone()), "{file}");
                assert_eq!(check_source(&left), Ok(()), "{left}");
                assert_eq!(at_start(driver, &left).err(), Some(start), "{left}");
                reached.insert((*driver, refusal));
            }
        }
        // each rule of each driver is one of the rows
        for driver in DRIVERS.into_iter().chain(["sql-rpc"]) {
            for (nth, rule) in drivers::rules_of(driver).iter().copied().flatten().enumerate() {
                let refuses = refused().iter().any(|(drivers, written, _, refusal)| {
                    let prog = vjs::parse(&manifest(driver, written, None));
                    drivers.contains(&driver)
                        && prog.is_ok_and(|prog| {
                            let mut engine = Engine::live(repository(), "default".into());
                            let vars = vjs::run(&prog, &Value::Object(Map::new()), &mut engine).unwrap().vars;
                            let given = vars.into_iter().filter(|(name, _)| is_upper_name(name)).collect();
                            let own = BTreeSet::new();
                            let config = settings::read(driver, table(driver), given, &own).unwrap();
                            rule.of_the_start(&config).is_err_and(|why| why.starts_with(refusal))
                        })
                });
                assert!(refuses, "no row for the rule {nth} of {driver}, which reads {:?}", rule.reads);
            }
        }
        assert!(reached.len() >= 40, "{reached:?}");
    }

    /// The file of a server whose key nobody knows yet is written, and read for
    /// the connector test, which shows the server's keys.
    #[test]
    fn a_file_without_the_key_of_its_server_is_read() {
        for driver in ["file-poll", "file-out"] {
            let written: Lines = &[("URL", "\"sftp://files.example.com/in\""), ("USERNAME", "\"u\""), ("PASSWORD", "\"p\"")];
            let file = manifest(driver, written, None);
            assert_eq!(check_source(&file), Ok(()), "{file}");
            assert_eq!(at_start(driver, &file).err(), None, "{file}");
        }
    }

    fn repository() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("..")
    }

    /// The page of the drivers is a copy of the tables.
    #[test]
    fn the_page_of_the_connectors_has_the_table_of_each_driver() {
        let wanted: String = DRIVERS
            .iter()
            .map(|driver| {
                let rows: Vec<String> = table(driver).iter().map(Setting::row).collect();
                format!("\n### `{driver}`\n\n| Setting | Value | Unless set | What it does |\n|---|---|---|---|\n{}\n", rows.join("\n"))
            })
            .collect();
        let page = std::fs::read_to_string(repository().join("docs/book/src/concepts/connectors.md")).unwrap();
        let tables = page.find("\n### `").map(|at| page[at..].split("\n## ").next().unwrap());
        assert!(tables.is_some_and(|t| t.trim_end() == wanted.trim_end()), "the page's tables are to be:\n{wanted}");
    }

    fn files(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                files(&path, out);
            } else {
                out.push(path);
            }
        }
    }

    /// Every manifest of the repository, a file's or a page's, passes.
    #[test]
    fn the_manifests_of_the_repository_pass() {
        let mut paths = Vec::new();
        for dir in ["connectors", "docs", "bench", "packages", "templates", "e2e"] {
            files(&repository().join(dir), &mut paths);
        }
        let mut checked = 0;
        for path in paths {
            let name = path.to_string_lossy();
            let Ok(text) = std::fs::read_to_string(&path) else { continue };
            let manifests: Vec<&str> = if name.ends_with(".vjs") || name.ends_with(".vjs.example") {
                vec![&text]
            } else if name.ends_with(".md") {
                // the fenced blocks that declare a driver
                text.split("\n```").skip(1).step_by(2).filter_map(|block| block.split_once('\n').map(|b| b.1)).collect()
            } else {
                continue;
            };
            for manifest in manifests {
                if !manifest.lines().any(|line| line.starts_with("driver \"")) {
                    continue;
                }
                // the place of a page where the reader writes the server's key
                let manifest = &manifest.replace("ssh-ed25519 AAAA\u{2026}", "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAABAgMEBQYHCAkKCwwNDg8QERITFBUWFxgZGhscHR4f");
                match vjs::parse(manifest) {
                    Ok(prog) => check(&prog).unwrap_or_else(|why| panic!("{name}: {why}")),
                    // a page's sketch, or a template before it is rendered
                    Err(why) => assert!(name.ends_with(".md") || manifest.contains("${"), "{name}: {why}"),
                }
                checked += 1;
            }
        }
        assert!(checked >= 40, "{checked} manifests found");
    }
}
