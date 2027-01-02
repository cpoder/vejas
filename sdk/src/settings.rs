//! The settings a driver reads: one table a driver, and the one place that
//! checks a manifest against it. A name the table lacks, unless the manifest
//! reads it itself, and a value that is not of the setting's kind or out of its
//! bounds are errors.

use std::collections::BTreeSet;

use serde_json::{Map, Value};

use crate::Config;

/// One setting of a driver.
#[derive(Clone, Copy)]
pub struct Setting {
    pub name: &'static str,
    pub kind: Kind,
    /// The unit does not start without it.
    pub needed: bool,
    /// What it does, in a few words.
    pub about: &'static str,
}

/// What a setting's value may be.
#[derive(Clone, Copy)]
pub enum Kind {
    Text { default: Option<&'static str> },
    /// One of these texts, read whatever the case.
    OneOf { among: &'static [&'static str], default: Option<&'static str> },
    /// A number, or the text of one.
    Whole { least: u64, most: u64, default: Option<u64> },
    /// true or false, or the text of one.
    Switch { default: bool },
    /// The same with no default: a driver can tell whether it was written.
    Flag,
    /// A list of texts.
    Texts,
    /// A list of HTTP statuses, or one alone.
    Statuses,
    /// A map; each value a text, a number or a boolean, which is its text.
    Fields,
    Any,
}

pub const fn setting(name: &'static str, kind: Kind, about: &'static str) -> Setting {
    Setting { name, kind, needed: false, about }
}

pub const fn text(name: &'static str, about: &'static str) -> Setting {
    setting(name, Kind::Text { default: None }, about)
}

/// A text the unit does not start without.
pub const fn needed(name: &'static str, about: &'static str) -> Setting {
    Setting { name, kind: Kind::Text { default: None }, needed: true, about }
}

pub const fn whole(name: &'static str, least: u64, most: u64, default: u64, about: &'static str) -> Setting {
    setting(name, Kind::Whole { least, most, default: Some(default) }, about)
}

/// The most seconds a schedule or a wait is given: a year.
pub const YEAR_SECS: u64 = 31_536_000;
/// The most milliseconds of a wait: a day.
pub const DAY_MS: u64 = 86_400_000;

/// Several lists of settings as one table.
pub fn joined(lists: &[&[Setting]]) -> Vec<Setting> {
    lists.concat()
}

/// A manifest's settings, checked against its driver's table, each written one
/// way and each default put in. `read` names what the manifest itself reads:
/// those of its names that the table lacks are its own, and are kept.
pub fn read(driver: &str, table: &[Setting], given: Map<String, Value>, read: &BTreeSet<String>) -> Result<Config, String> {
    let mut kept = Map::new();
    for (name, value) in given {
        // null is absent
        if value.is_null() {
            continue;
        }
        match table.iter().find(|s| s.name == name) {
            Some(setting) => kept.insert(name, setting.value(value)?),
            None if read.contains(&name) => kept.insert(name, value),
            None => return Err(unknown(driver, table, &name)),
        };
    }
    for setting in table {
        if kept.contains_key(setting.name) {
            continue;
        }
        if setting.needed {
            return Err(setting.missing());
        }
        if let Some(default) = setting.default() {
            kept.insert(setting.name.into(), default);
        }
    }
    Ok(Config(kept))
}

/// What a manifest writes out, checked before it runs: each name it sets, and
/// each value it writes as a literal.
pub fn check_written<'a>(
    driver: &str,
    table: &[Setting],
    set: &BTreeSet<String>,
    literals: impl IntoIterator<Item = (&'a str, &'a Value)>,
    read: &BTreeSet<String>,
) -> Result<(), String> {
    if let Some(name) = set.iter().find(|name| !read.contains(*name) && !table.iter().any(|s| s.name == **name)) {
        return Err(unknown(driver, table, name));
    }
    let mut nulls = BTreeSet::new();
    for (name, value) in literals {
        if value.is_null() {
            // read as no value
            nulls.insert(name);
        } else if let Some(setting) = table.iter().find(|s| s.name == name) {
            setting.value(value.clone())?;
        }
    }
    match table.iter().find(|s| s.needed && (!set.contains(s.name) || nulls.contains(s.name))) {
        Some(setting) => Err(setting.missing()),
        None => Ok(()),
    }
}

fn unknown(driver: &str, table: &[Setting], name: &str) -> String {
    let closest = table
        .iter()
        .map(|s| (letters_apart(name, s.name), s.name))
        .filter(|(apart, _)| *apart <= 3 && *apart < name.len())
        .min_by_key(|(apart, _)| *apart);
    match closest {
        Some((_, meant)) => format!("{name} is no setting of {driver}; did you mean {meant}?"),
        None => {
            let names: Vec<&str> = table.iter().map(|s| s.name).collect();
            format!("{name} is no setting of {driver}; its settings are {}", names.join(", "))
        }
    }
}

/// How many letters to add, take out, change, or swap with the next one, to go
/// from one word to the other.
pub fn letters_apart(from: &str, to: &str) -> usize {
    let (from, to): (Vec<char>, Vec<char>) = (from.chars().collect(), to.chars().collect());
    // the distances from what was read of `from` to each beginning of `to`,
    // and those from what was read one letter before
    let mut row: Vec<usize> = (0..=to.len()).collect();
    let mut before = row.clone();
    for i in 0..from.len() {
        let mut next = vec![i + 1];
        for j in 0..to.len() {
            let mut apart = (row[j] + usize::from(from[i] != to[j])).min(row[j + 1] + 1).min(next[j] + 1);
            if i > 0 && j > 0 && from[i] == to[j - 1] && from[i - 1] == to[j] {
                apart = apart.min(before[j - 1] + 1);
            }
            next.push(apart);
        }
        before = std::mem::replace(&mut row, next);
    }
    row[to.len()]
}

const STATUSES: std::ops::RangeInclusive<u64> = 100..=599;

impl Setting {
    fn missing(&self) -> String {
        format!("{} is needed: {}", self.name, self.about)
    }

    fn default(&self) -> Option<Value> {
        match self.kind {
            Kind::Text { default } | Kind::OneOf { default, .. } => default.map(Value::from),
            Kind::Whole { default, .. } => default.map(Value::from),
            Kind::Switch { default } => Some(default.into()),
            _ => None,
        }
    }

    /// `value` as a getter reads it, or why it is none of this setting's.
    fn value(&self, value: Value) -> Result<Value, String> {
        let read = match (self.kind, &value) {
            (Kind::Text { .. }, Value::String(_)) | (Kind::Any, _) => return Ok(value),
            (Kind::OneOf { among, .. }, Value::String(text)) => {
                among.iter().find(|one| one.eq_ignore_ascii_case(text)).map(|one| Value::from(*one))
            }
            (Kind::Whole { least, most, .. }, _) => {
                crate::number(&value).filter(|n| (least..=most).contains(n)).map(Value::from)
            }
            (Kind::Switch { .. } | Kind::Flag, Value::Bool(_)) => return Ok(value),
            (Kind::Switch { .. } | Kind::Flag, Value::String(text)) => text.trim().to_ascii_lowercase().parse::<bool>().ok().map(Value::from),
            (Kind::Texts, Value::Array(list)) => match list.iter().find(|one| !one.is_string()) {
                Some(other) => return Err(self.refused(&format!("a list that holds {}", self.named(other)))),
                None => return Ok(value),
            },
            (Kind::Statuses, _) => {
                let list = match &value {
                    Value::Array(list) => list.as_slice(),
                    one => std::slice::from_ref(one),
                };
                let status = |one: &Value| {
                    let status = crate::number(one).filter(|n| STATUSES.contains(n));
                    status.map(Value::from).ok_or_else(|| self.refused(&shown(one)))
                };
                return list.iter().map(status).collect::<Result<Vec<_>, _>>().map(Value::from);
            }
            (Kind::Fields, Value::Object(fields)) => {
                let mut texts = Map::new();
                for (key, one) in fields {
                    let one = match one {
                        Value::Null => continue,
                        Value::String(text) => text.clone(),
                        Value::Number(_) | Value::Bool(_) => one.to_string(),
                        other => return Err(self.refused(&format!("a map whose {key:?} is {}", shown(other)))),
                    };
                    texts.insert(key.clone(), one.into());
                }
                return Ok(texts.into());
            }
            _ => None,
        };
        read.ok_or_else(|| self.refused(&self.named(&value)))
    }

    /// `value` as an error of this setting names it (`shown`). A number where
    /// a text is wanted is not quoted: it may be a password that looks like one.
    fn named(&self, value: &Value) -> String {
        match (self.kind, value) {
            (Kind::Text { .. } | Kind::OneOf { .. } | Kind::Texts, Value::Number(_)) => "a number".into(),
            _ => shown(value),
        }
    }

    fn refused(&self, given: &str) -> String {
        format!("{} is {}, not {given}", self.name, self.takes())
    }

    /// What its value is, in words.
    pub fn takes(&self) -> String {
        match self.kind {
            Kind::Text { .. } => "a text".into(),
            Kind::OneOf { among, .. } => match among.split_last() {
                Some((last, rest)) if !rest.is_empty() => format!("{} or {last}", rest.join(", ")),
                _ => among.concat(),
            },
            Kind::Whole { least, most, .. } => format!("a whole number, {least} to {most}"),
            Kind::Switch { .. } | Kind::Flag => "true or false".into(),
            Kind::Texts => "a list of texts".into(),
            Kind::Statuses => format!("a list of statuses, {} to {}", STATUSES.start(), STATUSES.end()),
            Kind::Fields => "a map of texts, numbers and booleans".into(),
            Kind::Any => "any value".into(),
        }
    }

    /// Its default, or that it is needed, as a page writes it.
    fn unless_set(&self) -> Option<String> {
        if self.needed {
            return Some("needed".into());
        }
        self.default().map(|value| match value {
            Value::String(text) => text,
            other => other.to_string(),
        })
    }

    /// `NAME (default, bounds): what it does`, for the catalog.
    pub fn line(&self) -> String {
        let bounds = match self.kind {
            Kind::Whole { least, most, .. } => Some(format!("{least} to {most}")),
            Kind::OneOf { .. } => Some(self.takes()),
            _ => None,
        };
        let inside: Vec<String> = self.unless_set().into_iter().chain(bounds).collect();
        let inside = if inside.is_empty() { String::new() } else { format!(" ({})", inside.join(", ")) };
        format!("{}{inside}: {}", self.name, self.about)
    }

    /// Its row in the table of a page: name, value, default, what it does.
    pub fn row(&self) -> String {
        let unless = self.unless_set().map(|v| if self.needed { v } else { format!("`{v}`") }).unwrap_or_default();
        format!("| `{}` | {} | {unless} | {} |", self.name, self.takes(), self.about.replace('|', "\\|"))
    }
}

/// A value as an error names it. A text is never quoted: it may come from
/// `secret()`.
fn shown(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::Bool(_) | Value::Number(_) => value.to_string(),
        Value::String(_) => "a text".into(),
        Value::Array(_) => "a list".into(),
        Value::Object(_) => "a map".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const TABLE: &[Setting] = &[
        needed("SUBJECT", "where it publishes"),
        whole("INTERVAL_SECS", 1, YEAR_SECS, 60, "the seconds between two turns"),
        setting("TLS", Kind::Switch { default: false }, "speak TLS"),
        setting("COMPRESSION", Kind::OneOf { among: &["none", "gzip", "lz4"], default: Some("lz4") }, "c"),
        setting("RETRY_ON", Kind::Statuses, "r"),
        setting("HEADERS", Kind::Fields, "h"),
        setting("ALLOW", Kind::Texts, "a"),
        text("USERNAME", "u"),
    ];

    fn given(value: Value) -> Map<String, Value> {
        value.as_object().cloned().unwrap()
    }

    fn of(value: Value) -> Result<Value, String> {
        read("http-poll", TABLE, given(value), &BTreeSet::new()).map(|config| config.0.into())
    }

    fn refused(mut value: Value) -> String {
        value.as_object_mut().unwrap().entry("SUBJECT").or_insert("a".into());
        of(value).err().unwrap()
    }

    #[test]
    fn a_setting_is_read_one_way_and_a_default_is_put_in() {
        assert_eq!(
            of(json!({"SUBJECT": "a", "USERNAME": null})),
            Ok(json!({"SUBJECT": "a", "INTERVAL_SECS": 60, "TLS": false, "COMPRESSION": "lz4"}))
        );
        let written = json!({"SUBJECT": "a", "INTERVAL_SECS": " 5 ", "TLS": "True", "COMPRESSION": "GZIP",
            "RETRY_ON": "409", "HEADERS": {"X-N": 4, "X-B": true, "X-Z": null}, "ALLOW": []});
        assert_eq!(
            of(written),
            Ok(json!({"SUBJECT": "a", "INTERVAL_SECS": 5, "TLS": true, "COMPRESSION": "gzip",
                "RETRY_ON": [409], "HEADERS": {"X-N": "4", "X-B": "true"}, "ALLOW": []}))
        );
    }

    #[test]
    fn a_name_the_table_lacks_is_refused_unless_the_manifest_reads_it() {
        assert_eq!(refused(json!({"INTERVAL_SEC": 5})), "INTERVAL_SEC is no setting of http-poll; did you mean INTERVAL_SECS?");
        assert!(refused(json!({"ZZZZZZZZ": 5})).starts_with("ZZZZZZZZ is no setting of http-poll; its settings are SUBJECT, "));
        let own = BTreeSet::from(["TENANT".to_string()]);
        let config = read("http-poll", TABLE, given(json!({"SUBJECT": "a", "TENANT": "acme"})), &own).ok().unwrap();
        assert_eq!(config.str("TENANT").as_deref(), Some("acme"));
    }

    #[test]
    fn a_value_of_another_kind_or_out_of_bounds_is_refused_and_no_text_nor_its_number_is_quoted() {
        for (value, why) in [
            (json!({"INTERVAL_SECS": -1}), "INTERVAL_SECS is a whole number, 1 to 31536000, not -1"),
            (json!({"INTERVAL_SECS": 0}), "INTERVAL_SECS is a whole number, 1 to 31536000, not 0"),
            (json!({"INTERVAL_SECS": "soon"}), "INTERVAL_SECS is a whole number, 1 to 31536000, not a text"),
            (json!({"TLS": "yes"}), "TLS is true or false, not a text"),
            (json!({"TLS": 1}), "TLS is true or false, not 1"),
            (json!({"COMPRESSION": "brotli"}), "COMPRESSION is none, gzip or lz4, not a text"),
            (json!({"RETRY_ON": [409, 700]}), "RETRY_ON is a list of statuses, 100 to 599, not 700"),
            (json!({"HEADERS": {"X": ["a"]}}), "HEADERS is a map of texts, numbers and booleans, not a map whose \"X\" is a list"),
            (json!({"ALLOW": "shop"}), "ALLOW is a list of texts, not a text"),
            (json!({"ALLOW": ["a", 2]}), "ALLOW is a list of texts, not a list that holds a number"),
            (json!({"USERNAME": 12}), "USERNAME is a text, not a number"),
            (json!({"USERNAME": true}), "USERNAME is a text, not true"),
        ] {
            assert_eq!(refused(value), why);
        }
        assert_eq!(of(json!({})), Err("SUBJECT is needed: where it publishes".into()));
    }

    #[test]
    fn what_a_file_writes_out_is_checked_before_it_runs() {
        let set = BTreeSet::from(["SUBJECT".to_string(), "TLS".to_string()]);
        let none = BTreeSet::new();
        let check = |set: &BTreeSet<String>, tls: Value| check_written("http-poll", TABLE, set, [("TLS", &tls)], &none);
        assert_eq!(check(&set, json!(true)), Ok(()));
        assert_eq!(check(&set, json!(2)), Err("TLS is true or false, not 2".into()));
        let mistyped = BTreeSet::from(["SUBJET".to_string()]);
        assert_eq!(check(&mistyped, json!(true)), Err("SUBJET is no setting of http-poll; did you mean SUBJECT?".into()));
        let needed = Err("SUBJECT is needed: where it publishes".into());
        assert_eq!(check(&none, json!(true)), needed);
        // a null is read as no value
        let null = check_written("http-poll", TABLE, &set, [("SUBJECT", &Value::Null), ("TLS", &Value::Null)], &none);
        assert_eq!(null, needed);
    }

    #[test]
    fn two_letters_swapped_are_one_letter_apart() {
        for (from, apart) in [("EXPORTS", 0), ("EXPROTS", 1), ("EXPORT", 1), ("XEPROTS", 2), ("EXTORPS", 2), ("", 7)] {
            assert_eq!(letters_apart(from, "EXPORTS"), apart, "{from}");
            assert_eq!(letters_apart("EXPORTS", from), apart, "{from}");
        }
    }

    #[test]
    fn a_setting_writes_its_line_and_its_row() {
        assert_eq!(TABLE[1].line(), "INTERVAL_SECS (60, 1 to 31536000): the seconds between two turns");
        assert_eq!(TABLE[0].line(), "SUBJECT (needed): where it publishes");
        assert_eq!(TABLE[1].row(), "| `INTERVAL_SECS` | a whole number, 1 to 31536000 | `60` | the seconds between two turns |");
    }
}
