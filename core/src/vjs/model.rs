//! A model says what a text holds: the names, their order, what is a list and
//! what is a number (ADR-0054). It is a document that the flow writes, and it
//! is read at load from the flow's text, which is where the order of its keys
//! is: a document that is a value keeps none.

use serde_json::Value;

use super::Expr;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Kind {
    Text,
    Number,
    /// A number with no decimal part.
    Integer,
    Boolean,
}

#[derive(Clone, PartialEq, Debug)]
pub(crate) enum Model {
    Kind(Kind),
    /// The parts, in the order the flow writes them.
    Doc(Vec<(String, Model)>),
    /// A list, and the model of each of its items.
    List(Box<Model>),
    /// A key that holds its value, as `@xmlns` does: the text written there,
    /// None for what is no text.
    Held(Option<String>),
}

const KINDS: &str = "write the kind, `string`, `number` or `boolean`";

/// The model that `written` is, or why it is none, with the place of the
/// part that is wrong. With `held`, a key `@xmlns` or `@xmlns:…` holds its
/// value instead of a kind.
pub(super) fn read(written: &Expr, held: bool) -> Result<Model, String> {
    read_at(written, held, &mut Vec::new())
}

fn read_at<'a>(written: &'a Expr, held: bool, path: &mut Vec<&'a str>) -> Result<Model, String> {
    let says = |path: &[&str], why: String| match path.is_empty() {
        true => why,
        false => format!("{}: {why}", path.join(".")),
    };
    match written {
        Expr::Lit(Value::String(kind)) => match kind.as_str() {
            "string" => Ok(Model::Kind(Kind::Text)),
            "number" => Ok(Model::Kind(Kind::Number)),
            "integer" => Ok(Model::Kind(Kind::Integer)),
            "boolean" => Ok(Model::Kind(Kind::Boolean)),
            "int" => Err(says(path, "`int` is no kind: write `integer`".into())),
            "text" => Err(says(path, "`text` is no kind: write `string`".into())),
            _ => Err(says(path, KINDS.into())),
        },
        Expr::Doc(fields) if fields.is_empty() => Err(says(path, "an empty document names nothing: name a part".into())),
        Expr::Doc(fields) => {
            let mut parts = Vec::with_capacity(fields.len());
            for (name, part) in fields {
                path.push(name);
                let value = held && (name == "@xmlns" || name.starts_with("@xmlns:"));
                let part = match (value, part) {
                    (true, Expr::Lit(Value::String(text))) => Model::Held(Some(text.clone())),
                    (true, _) => Model::Held(None),
                    (false, _) => read_at(part, held, path)?,
                };
                parts.push((name.clone(), part));
                path.pop();
            }
            Ok(Model::Doc(parts))
        }
        Expr::Array(items) => match items.as_slice() {
            [item] => Ok(Model::List(Box::new(read_at(item, held, path)?))),
            _ => Err(says(path, format!("a list holds one item, the model of each of its items, and this one holds {}", items.len()))),
        },
        _ => Err(says(path, KINDS.into())),
    }
}
