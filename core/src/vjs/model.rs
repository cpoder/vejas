//! A model says what a text holds: the names, their order, what is a list and
//! what is a number (ADR-0054). It is a document that the flow writes, and it
//! is read at load from the flow's text, which is where the order of its keys
//! is: a document that is a value keeps none.
//!
//! The shape of what a flow takes (`EVENT`, `check`, ADR-0061) is the same
//! literal with three things more: a name that may be missing, and the kinds
//! `instant`, `day` and `any`.

use std::collections::HashSet;

use serde_json::Value;

use super::Expr;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Text,
    Number,
    /// A number with no decimal part.
    Integer,
    Boolean,
    /// A text that the language reads as an instant, or as a day.
    Instant,
    Day,
    /// Whatever is there, null excepted.
    Any,
}

#[derive(Clone, PartialEq, Debug)]
pub enum Model {
    Kind(Kind),
    /// The parts, in the order the flow writes them.
    Doc(Vec<(String, Model)>),
    /// A list, and the model of each of its items.
    List(Box<Model>),
    /// A key that holds its value, as `@xmlns` does: the text written there,
    /// None for what is no text.
    Held(Option<String>),
    /// A part that may be missing or null: `name?:`, in a shape alone.
    Optional(Box<Model>),
}

/// What a literal is read as the model of.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Of {
    Csv,
    /// A key `@xmlns` or `@xmlns:…` holds its value instead of a kind.
    Xml,
    /// What a flow takes, or `check` asks for (ADR-0061).
    Shape,
}

const KINDS: &str = "write the kind, `string`, `number`, `integer` or `boolean`";
const SHAPE_KINDS: &str = "write the kind, `string`, `number`, `integer`, `boolean`, `instant`, `day` or `any`";

/// The model that `written` is, or why it is none, with the place of the
/// part that is wrong.
pub(super) fn read(written: &Expr, of: Of) -> Result<Model, String> {
    read_at(written, of, &mut Vec::new())
}

fn read_at<'a>(written: &'a Expr, of: Of, path: &mut Vec<&'a str>) -> Result<Model, String> {
    let says = |path: &[&str], why: String| match path.is_empty() {
        true => why,
        false => format!("{}: {why}", path.join(".")),
    };
    let kinds = if of == Of::Shape { SHAPE_KINDS } else { KINDS };
    match written {
        Expr::Lit(Value::String(kind)) => match kind.as_str() {
            "string" => Ok(Model::Kind(Kind::Text)),
            "number" => Ok(Model::Kind(Kind::Number)),
            "integer" => Ok(Model::Kind(Kind::Integer)),
            "boolean" => Ok(Model::Kind(Kind::Boolean)),
            "instant" if of == Of::Shape => Ok(Model::Kind(Kind::Instant)),
            "day" if of == Of::Shape => Ok(Model::Kind(Kind::Day)),
            "any" if of == Of::Shape => Ok(Model::Kind(Kind::Any)),
            kind @ ("instant" | "day" | "any") => Err(says(
                path,
                format!("`{kind}` is a kind of the shape that a flow takes, and a model of a text has none: write `string`"),
            )),
            "int" => Err(says(path, "`int` is no kind: write `integer`".into())),
            "text" => Err(says(path, "`text` is no kind: write `string`".into())),
            _ => Err(says(path, kinds.into())),
        },
        Expr::Doc(fields) if fields.is_empty() => Err(says(path, "an empty document names nothing: name a part".into())),
        Expr::Doc(fields) => {
            let mut parts: Vec<(String, Model)> = Vec::with_capacity(fields.len());
            let mut named = HashSet::new();
            for (written_name, part) in fields {
                // in a model of a text, a `?` is a character of the name
                let (name, optional) = match written_name.strip_suffix('?') {
                    Some(name) if of == Of::Shape => (name, true),
                    _ => (written_name.as_str(), false),
                };
                if of == Of::Shape && name.is_empty() {
                    return Err(says(path, "a `?` follows a name".into()));
                }
                path.push(name);
                if !named.insert(name) {
                    return Err(says(path, "this name is written twice".into()));
                }
                let value = of == Of::Xml && (name == "@xmlns" || name.starts_with("@xmlns:"));
                let part = match (value, part) {
                    (true, Expr::Lit(Value::String(text))) => Model::Held(Some(text.clone())),
                    (true, _) => Model::Held(None),
                    (false, _) => read_at(part, of, path)?,
                };
                let part = if optional { Model::Optional(Box::new(part)) } else { part };
                parts.push((name.to_string(), part));
                path.pop();
            }
            Ok(Model::Doc(parts))
        }
        Expr::Array(items) => match items.as_slice() {
            [item] => Ok(Model::List(Box::new(read_at(item, of, path)?))),
            _ => Err(says(path, format!("a list holds one item, the model of each of its items, and this one holds {}", items.len()))),
        },
        _ => Err(says(path, kinds.into())),
    }
}
