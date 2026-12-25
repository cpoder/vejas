//! A manifest's settings: read from its program as the unit starts, and
//! checked on what the file writes out before it runs. Both against the table
//! of its driver ([`vejas_connector::settings`]).

use std::collections::BTreeSet;

use serde_json::{Map, Value};
use vejas_connector::settings::{self, Setting};

use super::{answer, driver_for, Config};
use crate::vjs::{self, is_upper_name, Engine, Program};

/// Run the manifest with `engine` and read what it sets. The outer error is
/// the run's (a secret that is not there), the inner one the table's.
pub(crate) fn read(
    prog: &Program,
    driver: &str,
    table: &[Setting],
    engine: &mut Engine,
) -> Result<Result<Config, String>, String> {
    let ran = vjs::run(prog, &Value::Object(Map::new()), engine)?;
    let given: Map<String, Value> = ran.vars.into_iter().filter(|(name, _)| is_upper_name(name)).collect();
    let mut own = prog.names_read();
    own.extend(named_by_urls(driver, |name| given.get(name)));
    Ok(settings::read(driver, table, given, &own))
}

/// The settings that a URL which is filled names, `{name}` by `{name}`.
fn named_by_urls<'a>(driver: &str, value: impl Fn(&str) -> Option<&'a Value>) -> Vec<String> {
    let service = answer::settings_of(driver).map(|_| "URL");
    let urls = service.into_iter().chain(["HEALTH_URL"]);
    urls.filter_map(|key| value(key)?.as_str()).flat_map(answer::names).collect()
}

/// What `src` writes out, checked against the table of the driver it declares:
/// each name, each literal value, what is needed. A file that declares none
/// passes.
pub(crate) fn check(prog: &Program) -> Result<(), String> {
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
    let mut own = prog.names_read();
    own.extend(named_by_urls(driver, |name| literals.iter().find(|(n, _)| *n == name).map(|(_, v)| *v)));
    let set: BTreeSet<String> = prog.names_set().into_iter().filter(|name| is_upper_name(name)).collect();
    settings::check_written(driver, table, &set, literals, &own)
}

/// [`check`], of a source not yet parsed.
pub(crate) fn check_source(src: &str) -> Result<(), String> {
    check(&vjs::parse(src)?)
}
