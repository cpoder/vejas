//! The types of a database that `values.rs` does not know by their number:
//! domains, enums, and arrays of either. The server says what is under each.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use super::client::{Column, Connection, Described, Error, Kind, Work};
use super::values;

/// A type, as a value of it is read and written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Type {
    /// For a domain, the type that it is over. For an array, the array of what
    /// its elements are, or of texts. Else the type itself.
    pub(super) base: u32,
    /// As a statement writes it.
    pub(super) name: String,
}

/// For each type of `$1`: whether it is an array, or a domain over one; what
/// it is, or what its elements are, once no domain is left; whether a comma
/// stands between its elements; its name.
const UNDER: &str = "\
with recursive under(asked, listed, oid) as (
  select oid, false, oid from pg_catalog.pg_type where oid = any($1)
  union all
  select u.asked, u.listed or t.typtype <> 'd', case t.typtype when 'd' then t.typbasetype else t.typelem end
  from under u join pg_catalog.pg_type t on t.oid = u.oid
  where t.typtype = 'd' or (not u.listed and t.typinput = 'pg_catalog.array_in'::pg_catalog.regproc)
)
select u.asked, u.listed, t.oid, t.typdelim = ',' as comma, pg_catalog.format_type(u.asked, null) as name
from under u join pg_catalog.pg_type t on t.oid = u.oid
where t.typtype <> 'd' and (u.listed or t.typinput <> 'pg_catalog.array_in'::pg_catalog.regproc)";

/// What [`UNDER`] takes and gives: an array of oids; oid, bool, text.
fn under() -> Described {
    let column = |(name, oid): (&str, u32)| Column { name: name.into(), oid, of: (0, 0) };
    let columns = [("asked", 26), ("listed", 16), ("oid", 26), ("comma", 16), ("name", 25)];
    Described { parameters: vec![1028], columns: columns.map(column).to_vec() }
}

/// Asks the server about those of `oids` that nothing says yet.
pub(super) fn learn(
    connection: &mut Connection,
    types: &mut HashMap<u32, Type>,
    oids: impl Iterator<Item = u32>,
    until: Instant,
) -> Result<(), Error> {
    let unknown: HashSet<u32> = oids.filter(|oid| !values::knows(*oid) && !types.contains_key(oid)).collect();
    if unknown.is_empty() {
        return Ok(());
    }
    let asked: Vec<String> = unknown.iter().map(u32::to_string).collect();
    let work = Work {
        text: UNDER.into(),
        isolates: false,
        described: under(),
        values: vec![Some(format!("{{{}}}", asked.join(",")))],
        rows_max: Some(unknown.len() as u32),
        least: 0,
    };
    let left = until.saturating_duration_since(Instant::now()).max(Duration::from_millis(1));
    // nothing of what a caller asks has left: it is not what fails
    let ours = |error: Error| Error { kind: Kind::Down, unclear: false, at: None, ..error };
    let done = connection.transaction(true, left.as_millis() as u64, &[work], until).map_err(ours)?;
    for row in done.into_iter().flatten().flat_map(|done| done.rows) {
        let [Some(asked), Some(listed), Some(oid), Some(comma), Some(name)] = &row[..] else { continue };
        let (Ok(asked), Ok(oid)) = (asked.parse(), oid.parse()) else { continue };
        let base = match (listed == "t", comma == "t") {
            (false, _) => oid,
            (true, true) => values::array_of(oid),
            // an array of boxes, whose text has a `;` between its elements
            (true, false) => asked,
        };
        types.insert(asked, Type { base, name: name.clone() });
    }
    // one that was dropped meanwhile
    for oid in unknown {
        types.entry(oid).or_insert_with(|| Type { base: oid, name: format!("type {oid}") });
    }
    Ok(())
}

/// What a value of type `oid` is read and written as.
pub(super) fn base(types: &HashMap<u32, Type>, oid: u32) -> u32 {
    types.get(&oid).map_or(oid, |one| one.base)
}

/// A type as the test of a declaration says it: `numeric`, `status`,
/// `amount, read as numeric`.
pub(super) fn said(types: &HashMap<u32, Type>, oid: u32) -> String {
    match types.get(&oid) {
        Some(one) if values::knows(one.base) => format!("{}, read as {}", one.name, values::type_name(one.base)),
        Some(one) => one.name.clone(),
        None => values::type_name(oid),
    }
}
