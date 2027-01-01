//! The functions on dates, amounts and pieces of text as a flow calls them
//! (ADR-0053): what each takes of the language's values, and what it says when
//! it cannot. The computing is `times` and `written`.
//!
//! Nothing is guessed. A pattern, a zone, a duration or a unit that the source
//! writes is looked at when the file loads; one that a run computes is looked
//! at by the same functions then.

use std::collections::HashMap;

use serde_json::Value;

use super::times::{self, Pattern};
use super::written::Digits;
use super::{hides, is_upper_name, num, numbers, told, walk, At, Expr, Node, Stmt};

/// Their names. `ARITY` says what each takes.
pub(super) const NAMES: [&str; 7] = ["time", "day", "format", "later", "earlier", "between", "slice"];

/// What a function that is not in the language would be here.
pub(super) fn instead_of(name: &str) -> Option<&'static str> {
    Some(match name {
        "now" | "today" => "a flow has no clock: the time of its message is `envelope.time`, when it has one",
        "date" | "strptime" | "parse_date" | "to_date" => {
            "`time(text, pattern, zone)` reads an instant, `day(text, pattern)` a day"
        }
        "strftime" | "date_format" | "format_date" => {
            "`format(t, pattern, zone)` writes an instant, `format(d, pattern)` a day"
        }
        "date_add" | "add_days" | "dateadd" => "`later(t, \"3 days\")` and `earlier(t, \"12h\")` move a time",
        "date_diff" | "datediff" => "`between(a, b, \"days\")` counts from one time to another",
        "substring" | "substr" | "mid" | "left" | "right" => {
            "`slice(text, from, to)` takes the characters from `from` up to `to`, the first being 0"
        }
        _ => return None,
    })
}

/// Whether `pattern` is meant for a number, where the value may be a number or
/// a day: it has digits of a number and none of the parts of a date.
fn for_a_number(pattern: &str) -> bool {
    pattern.contains(['#', '0']) && !["yy", "MM", "dd"].iter().any(|part| pattern.contains(part))
}

/// A pattern that writes a time: one of its parts at least, or it would write
/// the same whatever the time is.
fn writing(text: &str) -> Result<Pattern, String> {
    let pattern = Pattern::new(text)?;
    if !pattern.has_a_part() {
        return Err("it writes nothing of the time".into());
    }
    Ok(pattern)
}

/// A pattern that writes a day, which is what two arguments of `format` ask of
/// a text.
fn writing_day(text: &str) -> Result<Pattern, String> {
    let pattern = writing(text)?;
    pattern
        .writes_day()
        .map_err(|why| format!("{why} (an instant is written in a zone: `format(t, pattern, zone)`)"))?;
    Ok(pattern)
}

// ──────────────────────────────── at load ────────────────────────────────

/// Refuses the calls whose pattern, zone, duration or unit is wrong as the
/// source writes it: a literal, or a constant that the flow sets once.
pub(super) fn check(stmts: &[Stmt], constants: &HashMap<&str, &Value>) -> Result<(), String> {
    let mut refused = None;
    walk(stmts, &mut |node| {
        let Node::Expr(Expr::Call(name, args, at)) = node else { return };
        if refused.is_none() && NAMES.contains(&name.as_str()) {
            refused = look(name, args, constants, at).err();
        }
    });
    refused.map_or(Ok(()), Err)
}

fn look(name: &str, args: &[Expr], constants: &HashMap<&str, &Value>, at: &At) -> Result<(), String> {
    // what the source says the argument `i` is, when it says it
    let written = |i: usize| match args.get(i)? {
        Expr::Lit(value) => Some(value),
        Expr::Var(constant) => constants.get(constant.as_str()).copied(),
        _ => None,
    };
    let look_at = |i: usize, what: &str, read: &dyn Fn(&str) -> Result<(), String>| {
        let Some(value) = written(i) else { return Ok(()) };
        let constant = match &args[i] {
            Expr::Var(constant) => format!("{constant}, "),
            _ => String::new(),
        };
        let told = match value {
            Value::String(text) if !hides(&args[i]) && text.len() <= times::PATTERN_MAX => value.to_string(),
            _ => told(Some(&args[i]), value),
        };
        let refusal = match value {
            Value::String(text) => match read(text) {
                Ok(()) => return Ok(()),
                Err(why) => format!("{name}: {constant}the {what} {told}: {why}"),
            },
            _ => format!("{name}: {constant}the {what} is {told}, not a text"),
        };
        Err(at.say(refusal))
    };
    let zone = |text: &str| times::zone(text).map(drop);
    match (name, args.len()) {
        // a number with its unit, or a text with a pattern that says its offset
        ("time", 2) => {
            let number = matches!(written(0), Some(Value::Number(_)));
            let word = matches!(written(1), Some(Value::String(text)) if times::meant_as_unit(text));
            look_at(1, if number || word { "unit" } else { "pattern" }, &|text| match times::since(text) {
                Ok(_) => Ok(()),
                Err(why) if number || times::meant_as_unit(text) => Err(why),
                Err(_) => Pattern::new(text)?.reads_instant(false),
            })
        }
        ("time", 3) => {
            look_at(1, "pattern", &|text| Pattern::new(text)?.reads_instant(true))?;
            look_at(2, "zone", &zone)
        }
        ("day", 2) => look_at(1, "pattern", &|text| Pattern::new(text)?.reads_day()),
        ("format", 2) => look_at(1, "pattern", &|text| {
            if for_a_number(text) {
                Digits::new(text).map(drop)
            } else {
                writing_day(text).map(drop)
            }
        }),
        ("format", _) => {
            look_at(1, "pattern", &|text| {
                writing(text).map(drop).map_err(|why| match for_a_number(text) {
                    true => "it is a pattern of a number, and a number is in no zone: leave the zone out".into(),
                    false => why,
                })
            })?;
            look_at(2, "zone", &zone)
        }
        ("later" | "earlier", _) => look_at(1, "duration", &|text| times::duration(text).map(drop)),
        ("between", _) => look_at(2, "unit", &|text| times::counted_in(text).map(drop)),
        _ => Ok(()),
    }
}

// ──────────────────────────────── in a run ───────────────────────────────

/// What a call reads and may build, counted before it does either.
pub(super) fn charge(name: &str, values: &[&Value], meter: &mut crate::budget::Meter) -> Result<(), String> {
    for value in values {
        if let Value::String(text) = value {
            meter.walk(text.len())?;
        }
    }
    match values.first() {
        Some(Value::String(text)) if name == "slice" => meter.room(text.len()),
        _ => Ok(()),
    }
}

/// A call and its arguments, to say why it fails.
struct Call<'a> {
    name: &'a str,
    args: &'a [Expr],
    values: &'a [&'a Value],
}

impl Call<'_> {
    fn value(&self, i: usize) -> &Value {
        self.values.get(i).copied().unwrap_or(&super::NULL)
    }

    /// The argument `i` as an error tells a value.
    fn told(&self, i: usize) -> String {
        told(self.args.get(i), self.value(i))
    }

    fn says(&self, why: impl std::fmt::Display) -> String {
        format!("{}: {why}", self.name)
    }

    /// `why` of the first value.
    fn of_value(&self, why: String) -> String {
        self.says(format_args!("{}: {why}", self.told(0)))
    }

    /// The argument `i`, a `what`, by its text when the source writes it.
    fn named(&self, i: usize, what: &str) -> String {
        match (self.args.get(i), self.value(i)) {
            (Some(arg @ (Expr::Lit(_) | Expr::Var(_))), value @ Value::String(text))
                if !hides(arg)
                    && text.len() <= times::PATTERN_MAX
                    && !matches!(arg, Expr::Var(name) if !is_upper_name(name)) =>
            {
                format!("the {what} {value}")
            }
            _ => format!("the {what}, {},", self.told(i)),
        }
    }

    /// `why` of the argument `i`.
    fn of(&self, i: usize, what: &str, why: String) -> String {
        self.says(format_args!("{}: {why}", self.named(i, what)))
    }

    /// The argument `i`, which is a text.
    fn text(&self, i: usize, what: &str) -> Result<&str, String> {
        match self.value(i) {
            Value::String(text) => Ok(text),
            Value::Null => Err(self.says(format_args!("the {what} is null"))),
            _ => Err(self.says(format_args!("the {what} is {}, not a text", self.told(i)))),
        }
    }

    /// Why the argument `i` is not of a kind the function takes.
    fn not(&self, i: usize, wanted: &str) -> String {
        let told = self.told(i);
        match self.value(i) {
            Value::Null => self.says(format_args!("null is not {wanted}")),
            Value::Bool(_) => self.says(format_args!("{told} is a boolean, not {wanted}")),
            Value::Number(_) => self.says(format_args!("{told} is a number, not {wanted}")),
            _ => self.says(format_args!("{told} is not {wanted}")),
        }
    }
}

/// What a call gives. Null as the first value gives null; null anywhere else
/// fails.
pub(super) fn call(name: &str, args: &[Expr], values: &[&Value]) -> Result<Value, String> {
    let call = Call { name, args, values };
    match name {
        "time" => time(&call),
        "day" => day(&call),
        "format" => format(&call),
        "later" | "earlier" => moved(&call),
        "between" => between(&call),
        _ => slice(&call),
    }
}

fn instant_text(millis: Result<i64, String>) -> Result<Value, String> {
    millis.and_then(times::write_instant).map(Value::String)
}

fn time(call: &Call) -> Result<Value, String> {
    let given = call.values.len();
    // the other arguments are looked at whatever the first one is
    for i in 1..given {
        call.text(i, if given == 2 { "pattern or unit" } else if i == 1 { "pattern" } else { "zone" })?;
    }
    match call.value(0) {
        Value::Null => Ok(Value::Null),
        Value::Number(n) => match given {
            1 => Err(call.says(format_args!(
                "{} is a number: say its unit, `time(x, \"seconds\")` or `time(x, \"milliseconds\")`",
                call.told(0)
            ))),
            2 => {
                let unit = times::since(call.text(1, "unit")?).map_err(|e| call.of(1, "unit", e))?;
                instant_text(times::since_1970(n, unit)).map_err(|e| call.of_value(e))
            }
            _ => Err(call.not(0, "a text")),
        },
        Value::String(text) => {
            if given == 1 {
                return instant_text(times::instant(text)).map_err(|e| call.of_value(e));
            }
            let pattern = call.text(1, "pattern")?;
            if given == 2 && times::meant_as_unit(pattern) {
                if let Err(why) = times::since(pattern) {
                    return Err(call.of(1, "unit", why));
                }
            }
            if given == 2 && times::since(pattern).is_ok() {
                return Err(call.says(format_args!(
                    "{} is a text, not a number of {pattern}: num(…) makes one",
                    call.told(0)
                )));
            }
            let pattern = Pattern::new(pattern)
                .and_then(|p| p.reads_instant(given == 3).map(|()| p))
                .map_err(|e| call.of(1, "pattern", e))?;
            let zone = match given {
                3 => Some(times::zone(call.text(2, "zone")?).map_err(|e| call.of(2, "zone", e))?),
                _ => None,
            };
            instant_text(times::read_instant(text, &pattern, zone.as_ref())).map_err(|e| {
                call.says(format_args!("{} does not read by {}: {e}", call.told(0), call.named(1, "pattern")))
            })
        }
        _ => Err(call.not(0, "a text or a number")),
    }
}

fn day(call: &Call) -> Result<Value, String> {
    let pattern = match call.values.len() {
        1 => None,
        _ => Some(
            Pattern::new(call.text(1, "pattern")?)
                .and_then(|p| p.reads_day().map(|()| p))
                .map_err(|e| call.of(1, "pattern", e))?,
        ),
    };
    let text = match call.value(0) {
        Value::Null => return Ok(Value::Null),
        Value::String(text) => text,
        _ => return Err(call.not(0, "a text")),
    };
    let found = match &pattern {
        None => times::day(text).map_err(|e| call.of_value(e)),
        Some(pattern) => times::read_day(text, pattern).map_err(|e| {
            call.says(format_args!("{} does not read by {}: {e}", call.told(0), call.named(1, "pattern")))
        }),
    };
    found.map(|d| Value::String(times::write_day(d)))
}

fn format(call: &Call) -> Result<Value, String> {
    let zoned = call.values.len() == 3;
    let pattern = call.text(1, "pattern")?;
    let zone = match zoned {
        true => Some(times::zone(call.text(2, "zone")?).map_err(|e| call.of(2, "zone", e))?),
        false => None,
    };
    let refused = |e: String| call.of(1, "pattern", e);
    let written = match call.value(0) {
        Value::Null => return Ok(Value::Null),
        Value::Number(_) if zoned => return Err(call.says("a number is in no zone: leave the zone out")),
        Value::Number(n) => Digits::new(pattern).map_err(refused)?.write(n),
        Value::String(text) if times::shaped_as_day(text) => {
            let day = times::day(text).map_err(|e| call.of_value(e))?;
            if zoned {
                return Err(call.says("a day is in no zone: leave the zone out"));
            }
            times::write_date(day, &writing_day(pattern).map_err(refused)?).map_err(refused)?
        }
        Value::String(text) => {
            if text.trim().parse::<f64>().is_ok() {
                return Err(call.says(format_args!("{} is a text, not a number: num(…) makes one", call.told(0))));
            }
            let at = times::instant(text).map_err(|e| call.of_value(e))?;
            let Some(zone) = zone else {
                return Err(call.says("an instant is written in a zone: `format(t, pattern, zone)`"));
            };
            times::write_at(at, &writing(pattern).map_err(refused)?, &zone).map_err(|e| call.of_value(e))?
        }
        _ => return Err(call.not(0, "a number, an instant or a day")),
    };
    Ok(Value::String(written))
}

fn moved(call: &Call) -> Result<Value, String> {
    let by = times::duration(call.text(1, "duration")?).map_err(|e| call.of(1, "duration", e))?;
    let back = call.name == "earlier";
    let text = match call.value(0) {
        Value::Null => return Ok(Value::Null),
        Value::String(text) => text,
        _ => return Err(call.not(0, "an instant or a day")),
    };
    let moved = if times::shaped_as_day(text) {
        times::day(text).and_then(|d| times::move_day(d, by, back)).map(times::write_day)
    } else {
        times::instant(text).and_then(|at| times::move_instant(at, by, back)).and_then(times::write_instant)
    };
    moved.map(Value::String).map_err(|e| call.of_value(e))
}

fn between(call: &Call) -> Result<Value, String> {
    let one = times::counted_in(call.text(2, "unit")?).map_err(|e| call.of(2, "unit", e))?;
    if call.value(0).is_null() {
        return Ok(Value::Null);
    }
    let text = |i: usize| match call.value(i) {
        Value::String(text) => Ok(text.as_str()),
        _ => Err(call.not(i, "an instant or a day")),
    };
    let (a, b) = (text(0)?, text(1)?);
    // which of the two an error is about
    let of = |i: usize| move |e: String| call.says(format_args!("{}: {e}", call.told(i)));
    let counted = match (times::shaped_as_day(a), times::shaped_as_day(b)) {
        (true, true) => {
            let (a, b) = (times::day(a).map_err(of(0))?, times::day(b).map_err(of(1))?);
            times::between_days(a, b, one).map_err(|e| call.of(2, "unit", e))?
        }
        (false, false) => {
            let (a, b) = (times::instant(a).map_err(of(0))?, times::instant(b).map_err(of(1))?);
            times::between_instants(a, b, one)
        }
        _ => {
            return Err(call.says(
                "one is a day and the other is not: take the day of the instant, `format(t, \"yyyy-MM-dd\", zone)`",
            ))
        }
    };
    Ok(num(counted))
}

/// The characters from `from`, the first being 0, up to but not with `to`.
/// Below 0 counts from the end; past an end is the end.
fn slice(call: &Call) -> Result<Value, String> {
    let bound = |i: usize, what: &str| match call.value(i) {
        Value::Number(n) => numbers::whole(n)
            .ok_or_else(|| call.says(format_args!("`{what}` is {}, not a whole number", call.told(i)))),
        Value::Null => Err(call.says(format_args!("`{what}` is null"))),
        _ => Err(call.says(format_args!("`{what}` is {}, not a whole number", call.told(i)))),
    };
    let from = bound(1, "from")?;
    let to = match call.values.len() {
        3 => Some(bound(2, "to")?),
        _ => None,
    };
    let text = match call.value(0) {
        Value::Null => return Ok(Value::Null),
        Value::String(text) => text,
        _ => return Err(call.not(0, "a text: str(…) makes one")),
    };
    let length = i64::try_from(text.chars().count()).unwrap_or(i64::MAX);
    // `length` is no less than 0, so that the sum of the two does not overflow
    let within = |i: i64| if i < 0 { (length + i).max(0) } else { i.min(length) };
    let (from, to) = (within(from), to.map_or(length, within));
    let taken = usize::try_from(to - from).unwrap_or(0);
    Ok(Value::String(text.chars().skip(from as usize).take(taken).collect()))
}
