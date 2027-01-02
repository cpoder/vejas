//! `sort`: the items of a list in order, by themselves or by what they hold
//! at a path. Two numbers or two texts compare, as `<` compares them, and
//! items that are equal keep their order, both ways.

use std::cmp::Ordering;

use serde_json::Value;

use super::texts::quoted;
use super::{numbers, unfit, At, Expr, SLOT};
use crate::budget::Meter;

/// A call of `sort` on its values.
pub(super) fn call(args: &[Expr], values: &[&Value], at: &At, meter: &mut Meter) -> Result<Value, String> {
    if let Some(why) = unfit("sort", args, values) {
        return Err(at.say(why));
    }
    let Some(Value::Array(items)) = values.first() else { return Ok(Value::Null) };
    // the call as its errors quote it
    let say = |why: String| at.say(format!("{}: {why}", at.code()));
    let text = |i: usize, what: &str| match values.get(i) {
        Some(Value::String(text)) => Ok(Some(text.as_str())),
        Some(_) => Err(at.say(format!("sort: the {what} is a text, and this one is null"))),
        None => Ok(None),
    };
    let path = text(1, "path")?.unwrap_or("");
    let down = match text(2, "direction")? {
        None | Some("up") => false,
        Some("down") => true,
        Some(other) => return Err(at.say(format!("sort: the direction is \"up\" or \"down\", not {}", quoted(other)))),
    };
    let fields: Vec<&str> = if path.is_empty() { Vec::new() } else { path.split('.').collect() };
    if fields.contains(&"") {
        return Err(at.say(format!("sort: {} is no path: names with a dot between them, as \"customer.name\"", quoted(path))));
    }
    // reading each item at the path
    meter.walk(items.len().saturating_mul(SLOT.saturating_add(path.len())))?;
    let mut keys: Vec<(&Value, usize)> = Vec::with_capacity(items.len());
    let mut texts = 0usize;
    for (place, item) in items.iter().enumerate() {
        let mut key = item;
        for field in &fields {
            key = match key {
                Value::Object(doc) => doc.get(*field).unwrap_or(&Value::Null),
                Value::Null => &Value::Null,
                _ => return Err(say(format!("item {} is no document, and has no {path}", place + 1))),
            };
        }
        // an item is named by its place, from 1, as a row is
        let named = || match path {
            "" => format!("item {}", place + 1),
            _ => format!("the {path} of item {}", place + 1),
        };
        match key {
            Value::Number(_) => {}
            Value::String(text) => texts = texts.saturating_add(text.len()),
            Value::Null => {
                return Err(say(match path {
                    "" => format!("item {} is null", place + 1),
                    _ => format!("item {} has no {path}", place + 1),
                }))
            }
            _ => return Err(say(format!("{} is no number and no text", named()))),
        }
        if let Some(&(first, _)) = keys.first() {
            if first.is_number() != key.is_number() {
                let kind = |v: &Value| if v.is_number() { "a number" } else { "a text" };
                let of_first = match path {
                    "" => "item 1".to_string(),
                    _ => "that of item 1".to_string(),
                };
                return Err(say(format!("{} is {}, and {of_first} is {}", named(), kind(key), kind(first))));
            }
        }
        keys.push((key, place));
    }
    // what the comparisons walk, before they are made: each item is compared
    // about once for each time the list halves
    let halvings = (items.len().max(1).ilog2() + 1) as usize;
    meter.walk(items.len().saturating_mul(SLOT).saturating_add(texts).saturating_mul(halvings))?;
    keys.sort_by(|(a, _), (b, _)| {
        let order = match (a, b) {
            (Value::Number(a), Value::Number(b)) => numbers::order(a, b).unwrap_or(Ordering::Equal),
            (Value::String(a), Value::String(b)) => a.cmp(b),
            _ => Ordering::Equal,
        };
        // turned here and not after: equal items keep their order
        if down {
            order.reverse()
        } else {
            order
        }
    });
    let sorted = Value::Array(keys.into_iter().map(|(_, place)| items[place].clone()).collect());
    meter.built(&sorted)?;
    Ok(sorted)
}
