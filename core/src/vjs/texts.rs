//! What `read_csv` and `write_csv`, and `read_xml` and `write_xml`, share
//! (ADR-0054): the model is read from the flow's text as it loads, and the
//! kinds are read and written one way.

use std::borrow::Cow;
use std::sync::{Arc, OnceLock};

use serde_json::Value;

use super::model::Kind;
use super::{csv, model, patterns, walk, xml, Expr, Node, Stmt};
use crate::budget::Meter;

/// What a call's model or pattern says, read once as the flow loads. The
/// parser makes the place, `check` here or `patterns::check` fills it.
pub(crate) type Shape = Arc<OnceLock<Shaped>>;

#[derive(Debug)]
pub enum Shaped {
    Csv(csv::Csv),
    Xml(xml::Xml),
    /// The model of a `check`.
    Check(model::Model),
    /// The pattern of `matches`, `capture` and `rewrite`.
    Pattern(patterns::Pattern),
}

/// The characters of a name that an error quotes, and the names it lists.
const NAME_QUOTED: usize = 60;
pub(super) const NAMES_LISTED: usize = 20;

pub(super) const WRITTEN: &str =
    "a model is written in the flow: a document in the call, or an UPPERCASE constant that is one, set once";

/// What the flow's text says an argument is, else why not, with `what` the
/// sentence of the refusal.
pub(super) type Literal<'a> = dyn FnMut(&Expr, &str) -> Result<Expr, String> + 'a;

/// What a constant set once was written with.
pub(super) struct Constant {
    pub expr: Expr,
    /// It writes a `name?:`.
    pub optional: bool,
    /// `config` gives it a document of several names, which have no order.
    pub unordered: bool,
}

/// Whether a call of `name` takes a model, as its second argument.
pub(super) fn shaped(name: &str) -> bool {
    name == "check" || csv::NAMES.contains(&name) || xml::NAMES.contains(&name)
}

/// Reads the model and the options of each call, from the literal in the call
/// or from the one its constant was written with (`written`, None for a name
/// that is no constant set once), and refuses what is wrong in them.
pub(super) fn check(stmts: &[Stmt], written: &mut dyn FnMut(&str) -> Option<Constant>) -> Result<(), String> {
    let mut refused = None;
    walk(stmts, &mut |node| {
        let Node::Expr(Expr::Call(name, args, at)) = node else { return };
        if refused.is_some() || !shaped(name) {
            return;
        }
        let Some(Expr::Shaped(shape, model)) = args.get(1) else { return };
        let checks = name == "check";
        // in a model of a text, a name has no "may be missing": `name?:` is
        // refused there, and `"name?":` is a name, as it was
        let mut optional = !checks && at.writes_optional();
        // the columns of a text come in the order of the model's names
        let unordered =
            !checks && matches!(&**model, Expr::Var(constant) if written(constant).is_some_and(|it| it.unordered));
        let mut literal = |expr: &Expr, what: &str| match expr {
            Expr::Doc(_) => Ok(expr.clone()),
            Expr::Array(_) if checks => Ok(expr.clone()),
            Expr::Var(constant) => {
                let constant = written(constant).ok_or_else(|| what.to_string())?;
                optional |= !checks && constant.optional;
                match constant.expr {
                    // a list is a model of `check` alone
                    Expr::Array(_) if !checks => Err(what.to_string()),
                    expr => Ok(expr),
                }
            }
            _ => Err(what.to_string()),
        };
        let read = if checks {
            literal(model, WRITTEN)
                .and_then(|written| model::read(&written, model::Of::Shape).map_err(|why| format!("the model: {why}")))
                .map(Shaped::Check)
        } else if xml::NAMES.contains(&name.as_str()) {
            xml::look(model, &mut literal).map(Shaped::Xml)
        } else {
            csv::look(model, args.get(2), &mut literal).map(Shaped::Csv)
        };
        let read = match read {
            _ if optional => Err("`name?:` says that a name may be missing, which only EVENT and check() read".into()),
            _ if unordered => Err("config() gives the names of the model in no order: write them in the flow".into()),
            read => read,
        };
        match read {
            Ok(read) => {
                let _ = shape.set(read);
            }
            Err(why) => refused = Some(at.say(format!("{name}: {why}"))),
        }
    });
    refused.map_or(Ok(()), Err)
}

/// A name as an error quotes it: its first characters, as they are, but what a
/// reader could not see, control characters and a BOM among it, escaped.
pub(super) fn quoted(name: &str) -> String {
    let mut head: String = name.chars().take(NAME_QUOTED).collect();
    if head.len() < name.len() {
        head.push('…');
    }
    // `escape_debug` also escapes the quotes and the backslash, which are
    // seen: each is taken out of its escape, so that the name can be copied
    let mut seen = String::new();
    let mut escaped = head.escape_debug().peekable();
    while let Some(c) = escaped.next() {
        match (c, escaped.peek()) {
            ('\\', Some(next @ ('\'' | '"' | '\\'))) => {
                seen.push(*next);
                escaped.next();
            }
            _ => seen.push(c),
        }
    }
    format!("`{seen}`")
}

/// What a text that is not empty is as a number, a whole one or a boolean.
pub(super) fn of_kind(text: &str, kind: Kind) -> Option<Value> {
    match kind {
        // no model of a text holds the kinds of a shape alone
        Kind::Text | Kind::Instant | Kind::Day | Kind::Any => Some(Value::String(text.to_string())),
        Kind::Boolean => {
            let is = |word: &str| text.eq_ignore_ascii_case(word);
            (is("true") || is("false")).then(|| Value::Bool(is("true")))
        }
        Kind::Number | Kind::Integer => {
            // what `num()` reads of a text
            let number = super::numbers::of_text(text.trim());
            let fits = match kind {
                Kind::Integer => number.is_i64() || number.is_u64(),
                _ => number.is_number(),
            };
            fits.then_some(number)
        }
    }
}

pub(super) fn kind_named(kind: Kind) -> &'static str {
    match kind {
        Kind::Text | Kind::Instant | Kind::Day | Kind::Any => "a text",
        Kind::Number => "a number",
        Kind::Integer => "a whole number",
        Kind::Boolean => "true or false",
    }
}

/// The text of a value of that kind: what `str()` writes of it, when the model
/// would read it back. None for a value that is not of it.
pub(super) fn field_of<'v>(value: &'v Value, kind: Kind, meter: &mut Meter) -> Result<Option<Cow<'v, str>>, String> {
    Ok(match value {
        Value::Null => Some(Cow::Borrowed("")),
        // a text that reads as the kind is written as it is
        Value::String(text) => {
            meter.walk(text.len())?;
            (kind == Kind::Text || text.is_empty() || of_kind(text, kind).is_some()).then_some(Cow::Borrowed(text.as_str()))
        }
        Value::Bool(_) if matches!(kind, Kind::Text | Kind::Boolean) => Some(Cow::Owned(meter.json_text(value)?)),
        // a float without decimals is the whole number that it is, `12.0` being
        // `12`, while it is exact: the kind reads no exponent
        Value::Number(number) if kind == Kind::Integer && number.is_f64() => {
            let whole = super::numbers::num(number.as_f64().unwrap_or(f64::NAN));
            match whole.is_i64() {
                true => Some(Cow::Owned(meter.json_text(&whole)?)),
                false => None,
            }
        }
        Value::Number(number) if kind == Kind::Number && number.is_f64() => {
            let text = meter.json_text(value)?;
            // every digit, where JSON writes an exponent
            Some(Cow::Owned(if text.contains('e') { super::written::every_digit(number) } else { text }))
        }
        Value::Number(_) if kind != Kind::Boolean => Some(Cow::Owned(meter.json_text(value)?)),
        _ => None,
    })
}
