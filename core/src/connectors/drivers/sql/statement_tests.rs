use serde_json::{json, Map, Value};
use vejas_connector::envelope::Envelope;

use super::statement::{Enveloped, Statement};

fn read(sql: &str) -> Statement {
    Statement::read(sql, false).unwrap_or_else(|why| panic!("{sql}: {why}"))
}

fn given(value: Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap()
}

#[test]
fn each_name_is_a_parameter_and_a_path_written_twice_is_one() {
    for (sql, text) in [
        ("select {a}, {b}, {a}", "select $1, $2, $1"),
        ("select {a?}, {a}", "select $1, $1"),
        ("select {order.id}, {order}, {lines[0].sku}, {lines[1].sku}", "select $1, $2, $3, $4"),
        ("select {lines[0]}, {lines[00]}", "select $1, $1"),
        ("select {a}::jsonb, -{a}, ({a}),{a}+1", "select $1::jsonb, -$1, ($1),$1+1"),
        ("select {_x1}.y", "select $1.y"),
        ("select 1;", "select 1;"),
        ("select 1; -- done\n /* ; /* ; */ */ ", "select 1; -- done\n /* ; /* ; */ */ "),
        // what is quoted or commented is only text
        ("select '{1}', '{}', '{a,b}', 'it''s {}'", ""),
        ("select \"{1}\" from \"x\"\"{}\"", ""),
        ("select $$ {a} '{a}' ; $1 $$, $f_1$ $$ {a} $f_1$", ""),
        ("select E'\\'{} ;', e'\\\\', E''", ""),
        // a text that goes on is read as its first part is
        ("select E'a' -- x\n  '\\'{}' , 1", ""),
        ("select 1 -- {a} ; '\n, 2 /* {a} /* ' */ ; */", ""),
        // a line ends at a carriage return too
        ("select 1 -- x\r, {a}", "select 1 -- x\r, $1"),
        // a `$` in an identifier opens nothing
        ("select a$$, é$$ from t -- $$", ""),
        ("select '\\', {a}", "select '\\', $1"),
        ("select 'x' '{} ', {a}", "select 'x' '{} ', $1"),
        ("select xe'\\', {a}", "select xe'\\', $1"),
        ("select U&'\\', {a}", "select U&'\\', $1"),
        ("select 1 - -2, 4 / *x, {a}", "select 1 - -2, 4 / *x, $1"),
        // not closed: the server says so
        ("select '{a}b", ""),
        ("select $$ {a}", ""),
        ("select /* {a}", ""),
        ("select \"{a}", ""),
        ("select $ }", ""),
    ] {
        let text = if text.is_empty() { sql } else { text };
        assert_eq!(read(sql).text, text, "{sql}");
    }
}

#[test]
fn what_is_refused_says_why() {
    let quoted = "between quotes this is a text, and not the value of name: write {name} without the quotes";
    let hand = "$1 is written by hand: write the value as {name}, and the parameters are numbered for you";
    let two = "these are two statements: give a list of statements, one in each";
    let empty = "the statement is empty";
    let none = |name: &str| {
        format!("{name} names no value: a name is letters, digits and `_`, then `.field` or `[0]` to go into a document")
    };
    let touches = |name: &str| format!("{name} touches what is written beside it: put a space there");
    for (sql, why) in [
        ("select '{name}'", quoted.to_string()),
        ("select E'{name}'", quoted.into()),
        ("select E'a'\n'{name}'", quoted.into()),
        (
            "select '{o.id?}'",
            "between quotes this is a text, and not the value of o.id: write {o.id?} without the quotes".into(),
        ),
        ("select $1", hand.into()),
        ("select {a}, $12", hand.replace("$1 ", "$12 ")),
        ("", empty.into()),
        ("  -- nothing\n /* at all */ ", empty.into()),
        (";", empty.into()),
        ("select 1; select 2", two.into()),
        ("select 1;;", two.into()),
        ("select 1; /* x */ 'y'", two.into()),
        ("; select 1", two.into()),
        ("select {a", "a { is not closed".into()),
        ("select {", "a { is not closed".into()),
        ("select {}", none("{}")),
        ("select {a b}", none("{a b}")),
        ("select { a}", none("{ a}")),
        ("select {1}", none("{1}")),
        ("select {a.}", none("{a.}")),
        ("select {a..b}", none("{a..b}")),
        ("select {a[]}", none("{a[]}")),
        ("select {a[+1]}", none("{a[+1]}")),
        ("select {a[x]}", none("{a[x]}")),
        ("select {a[0]x}", none("{a[0]x}")),
        ("select {a??}", none("{a??}")),
        ("select {é}", none("{é}")),
        ("select {{a}}", none("{{a}")),
        ("select {@id}", none("{@id}")),
        ("select total{n}", touches("{n}")),
        ("select {n}0", touches("{n}")),
        ("select {a}{b}", touches("{a}")),
        ("select ${a}", touches("{a}")),
        ("select {a}$", touches("{a}")),
        ("select é{a}", touches("{a}")),
        ("select 1{a}", touches("{a}")),
        ("select {a}_", touches("{a}")),
        ("select E{a}", touches("{a}")),
    ] {
        assert_eq!(Statement::read(sql, false).map(|s| s.text), Err(why), "{sql}");
    }
    for name in ["{@other}", "{@id.x}", "{@}"] {
        let why = format!("{name} names no value: beside its fields, a message has {{@body}}, {{@id}}, {{@key}}, {{@time}}, {{@subject}}");
        assert_eq!(Statement::read(&format!("select {name}"), true).map(|s| s.text), Err(why));
        assert_eq!(Statement::read(&format!("select {name}"), false).map(|s| s.text), Err(none(name)));
    }
    assert_eq!(Statement::read("select {a-b}", true).map(|s| s.text), Err(none("{a-b}")));
}

#[test]
fn a_command_that_a_call_cannot_hold_is_refused_by_its_first_word() {
    let refused = |sql: &str| Statement::read(sql, false).map(|s| s.text).unwrap_err();
    let one = "one call is one transaction, which the service opens and ends";
    for sql in [
        "begin", "start transaction", "COMMIT", "end", "rollback to a", "abort", "savepoint a", "release a",
        "prepare p as select 1", "prepare transaction 'a'", "execute p", "deallocate all", "declare c cursor for select 1",
        "fetch c", "move c", "close c", "-- a\n /* b /* c */ */ commit;",
    ] {
        let first = sql.rsplit('/').next().unwrap().split_whitespace().next().unwrap();
        let first = first.trim_end_matches(';').to_ascii_lowercase();
        assert_eq!(refused(sql), format!("{first}: {one}"), "{sql}");
    }
    assert_eq!(
        refused("copy t from stdin"),
        "copy is not carried: use insert … select from jsonb_to_recordset({lines}::jsonb)"
    );
    for sql in ["listen a", "unlisten *", "discard all", "reset all", "set search_path = a", "SET session x = 1", "set"] {
        let first = sql.split_whitespace().next().unwrap().to_ascii_lowercase();
        let why = "it would last for the calls that come after on the same connection: write set local";
        assert_eq!(refused(sql), format!("{first}: {why}"), "{sql}");
    }
    for sql in [
        "create temp table x (id int)", "CREATE TEMPORARY TABLE IF NOT EXISTS x AS select 1", "create local temp table x (id int)",
        "create temp view x as select 1", "create temp table x (id int) on commit delete rows",
    ] {
        let why = "it would last for the calls that come after on the same connection: end it with on commit drop";
        assert_eq!(refused(sql), format!("a temporary table: {why}"), "{sql}");
    }
    for sql in [
        "create temp table x (id int) on commit drop", "create temporary table x ON  COMMIT\n DROP as select 1", "create table x (id int)",
        "set local x = 1", "set /* a */ LOCAL x = 1", "set transaction isolation level serializable",
        "set constraints all deferred", "update t set a = 1", "(select 1)", "with a as (select 1) select * from a",
        "lock table t", "select 'commit'", "insert into copy values (1)",
    ] {
        assert_eq!(read(sql).text, sql);
    }
    // the words of a sink
    let refused = |sql: &str| Statement::read(sql, true).map(|s| s.text).unwrap_err();
    assert_eq!(refused("commit"), "commit: the sink opens the transaction of its messages, and ends it");
    assert_eq!(
        refused("set x = 1"),
        "set: it would last for the messages that come after on the same connection: write set local"
    );
}

#[test]
fn a_value_inside_quotes_is_refused_with_how_to_write_it() {
    let refused = |sql: &str| Statement::read(sql, false).map(|s| s.text).unwrap_err();
    for (sql, value, name, write) in [
        ("select * from t where a like '%{q}%'", "{q}", "q", "'%' || {q} || '%'"),
        ("select 'a ''b'' {o.id?}'", "{o.id?}", "o.id", "'a ''b'' ' || {o.id?}"),
        ("select '{a}{b}'", "{a}", "a", "{a} || {b}"),
        ("select E'x\\'{a}'", "{a}", "a", "E'x\\'' || {a}"),
        ("select 'x'\n '-{a}'", "{a}", "a", "'-' || {a}"),
    ] {
        let why = format!("between quotes {value} is a text, and not the value of {name}: write {write}");
        assert_eq!(refused(sql), why, "{sql}");
    }
    for sql in ["select * from \"{table}\"", "select \"a_{table}\" from t"] {
        assert_eq!(refused(sql), "{table} is a value, and no name of a table or a column", "{sql}");
    }
    for sql in [
        "select '{1,2}', '{\"a\": 1}', '{}', '\\d{3}', '{a b}', '{'",
        "select $$ '%{q}%' \"{t}\" $$",
        "select \"{1}\" from t",
    ] {
        assert_eq!(read(sql).text, sql);
    }
}

#[test]
fn the_arguments_are_the_first_names() {
    let s = read("select {o.id}, {o.note?}, {p?}, {p.q?}, {r?}, {r}, {s[0]?}");
    assert_eq!(s.arguments(), [("o", false), ("p", true), ("r", false), ("s", true)]);
}

#[test]
fn values_come_in_the_order_of_the_parameters() {
    let s = read("select {b}, {o.lines[1].sku}, {a}, {b}, {o.lines}");
    let lines = json!([{"sku": "x"}, {"sku": "y"}]);
    let all = given(json!({"a": null, "b": 2, "o": {"lines": lines}, "more": 1}));
    assert_eq!(s.values(&all, None), Ok(vec![json!(2), json!("y"), json!(null), lines]));
}

#[test]
fn what_is_not_there_is_refused_unless_it_says_so() {
    let absent = |name: &str| Err(format!("{{{name}}} is not there: give it, or write {{{name}?}} for NULL"));
    for (name, args) in [
        ("a", json!({})),
        ("a.b", json!({})),
        ("a.b", json!({"a": {}})),
        ("a.b", json!({"a": null})),
        ("a[1]", json!({"a": [1]})),
        ("a[0].b", json!({"a": []})),
    ] {
        let args = given(args);
        assert_eq!(read(&format!("select {{{name}}}")).values(&args, None), absent(name), "{name}");
        let optional = read(&format!("select {{{name}?}}"));
        assert_eq!(optional.values(&args, None), Ok(vec![Value::Null]), "{name}?");
        // one use that does not say `?` needs it
        let both = read(&format!("select {{{name}?}}, {{{name}}}"));
        assert_eq!(both.values(&args, None), absent(name), "{name}? and {name}");
    }
    // another shape is no absence
    for (name, args, why) in [
        ("a.b", json!({"a": "x"}), "{a.b}: a is not a document"),
        ("a.b", json!({"a": [1]}), "{a.b}: a is not a document"),
        ("a[0]", json!({"a": {"0": 1}}), "{a[0]}: a is not a list"),
        ("a.b[0].c", json!({"a": {"b": [5]}}), "{a.b[0].c}: a.b[0] is not a document"),
    ] {
        let optional = read(&format!("select {{{name}?}}"));
        assert_eq!(optional.values(&given(args), None), Err(why.into()), "{name}");
    }
}

#[test]
fn a_sink_has_the_names_of_the_envelope() {
    let s = Statement::read("select {@id}, {@key}, {@time}, {@subject}, {n}", true).unwrap();
    assert_eq!(s.arguments(), [("n", false)]);
    let mut envelope = Envelope::default();
    envelope.id = Some("e-1".into());
    envelope.key = Some("k".into());
    envelope.time = Some(1_800_000_000_123);
    let of = Enveloped { envelope: &envelope, subject: "shop.orders" };
    // the envelope's names are never read from the document
    let document = given(json!({"n": 1, "@id": "no"}));
    let expected = ["e-1", "k", "2027-01-15T08:00:00.123Z", "shop.orders"].map(|t| json!(t));
    assert_eq!(s.values(&document, Some(of)).map(|v| v[..4].to_vec()), Ok(expected.to_vec()));
    let bare = Envelope::default();
    let of = Enveloped { envelope: &bare, subject: "s" };
    let absent = "{@id} is not there: give it, or write {@id?} for NULL";
    assert_eq!(s.values(&document, Some(of)), Err(absent.into()));
    assert_eq!(s.values(&document, None), Err(absent.into()));
    let s = Statement::read("select {@key?}, {@time?}", true).unwrap();
    assert_eq!(s.values(&document, Some(of)), Ok(vec![Value::Null, Value::Null]));
}

#[test]
fn the_values_are_bound_to_the_types_and_a_refusal_names_the_path() {
    let s = read("select {o.n}, {o.lines}");
    let values = [json!(2.0), json!([{"a": 1}])];
    assert_eq!(s.bind(&[23, 3802], &values, b""), Ok(vec![Some("2".into()), Some("[{\"a\":1}]".into())]));
    assert_eq!(
        s.bind(&[23, 25], &values, b""),
        Err("{o.lines} is a list: the statement takes text there: write {o.lines}::jsonb".into())
    );
    let count = "the server reads 1 parameters in the statement, and 2 are written";
    assert_eq!(s.bind(&[23], &values, b""), Err(count.into()));
}

/// A number that a double would round, and a document that would be written
/// again, reach the server as the message has them.
#[test]
fn a_number_and_a_document_of_a_message_are_bound_as_it_writes_them() {
    let envelope = Envelope { key: Some("k".into()), ..Envelope::default() };
    let bound = |name: &str, oid: u32, body: &str| {
        let s = Statement::read(&format!("select {{{name}}}"), true).unwrap();
        let document: Map<String, Value> = serde_json::from_str(body).unwrap();
        let values = s.values(&document, Some(Enveloped { envelope: &envelope, subject: "s" })).unwrap();
        s.bind(&[oid], &values, body.as_bytes()).map(|mut bound| bound.remove(0))
    };
    let (numeric, float8, text, int4, int8, json, jsonb) = (1700, 701, 25, 23, 20, 114, 3802);
    for (oid, written, given) in [
        (numeric, "12345678901234567.89", "12345678901234567.89"),
        (numeric, "123456789012345678901234567890", "123456789012345678901234567890"),
        (numeric, "-1.50", "-1.50"),
        (numeric, "1E-2", "1E-2"),
        (numeric, "7", "7"),
        (float8, "0.10", "0.10"),
        (text, "1.50", "1.50"),
        (jsonb, r#"[ {"n" : 1.10,  "a": "b\/c"}, 12345678901234567890.5 ]"#, r#"[ {"n" : 1.10,  "a": "b\/c"}, 12345678901234567890.5 ]"#),
        (json, r#""b\/c""#, r#""b\/c""#),
        (json, " true ", "true"),
        // an integer type reads no fraction and no exponent
        (int4, "2.0", "2"),
        (int8, "-15e2", "-1500"),
        // a double would make another whole number of it
        (int8, "9007199254740993.0", "9007199254740993"),
        (int4, "-5.000000000000000000", "-5"),
        // the server refuses it, and nothing rounds it
        (int8, "9007199254740993.10", "9007199254740993.10"),
    ] {
        for (name, body) in [
            ("v", format!(r#"{{"v": {written}}}"#)),
            ("o.l[1].v", format!(r#"{{"o": {{"l": [0.5, {{"w": 0.5, "v": {written}}}, 0.5]}}, "v": 0.5}}"#)),
            // of two values of one name, the last one is the value
            ("v", format!(r#"{{"v": 0.5, "v": {written}}}"#)),
        ] {
            assert_eq!(bound(name, oid, &body), Ok(Some(given.into())), "{oid} {body}");
        }
    }
    assert_eq!(bound("v", jsonb, r#"{"v": null}"#), Ok(None), "no value, and not the null of a document");
    // what came beside the message is not read in it
    assert_eq!(bound("@key", jsonb, r#"{"@key": 0.5}"#), Ok(Some(r#""k""#.into())));
    let why = "{v} is a document: the statement takes numeric there";
    assert_eq!(bound("v", numeric, r#"{"v": {"n": 0.5}}"#), Err(why.into()));
}

/// A number of a list keeps its digits, as a number alone does: lists in
/// lists too, for each type of element.
#[test]
fn a_number_of_a_list_of_a_message_is_bound_as_it_writes_it() {
    let bound = |oid: u32, body: &str| {
        let s = Statement::read("select {o.l}", true).unwrap();
        let document: Map<String, Value> = serde_json::from_str(body).unwrap();
        let values = s.values(&document, None).unwrap();
        s.bind(&[oid], &values, body.as_bytes()).map(|mut bound| bound.remove(0))
    };
    let (numerics, texts, int8s, int4s, float8s, jsonbs) = (1231, 1009, 1016, 1007, 1022, 3807);
    let long = "12345678901234567.89";
    let wide = "1234567890123456789012";
    for (oid, written, given) in [
        (numerics, format!("[{long}, -1.50, 1E-2, 7, null]"), format!(r#"{{"{long}","-1.50","1E-2","7",NULL}}"#)),
        (numerics, format!("[[{long}], [0.10]]"), format!(r#"{{{{"{long}"}},{{"0.10"}}}}"#)),
        (texts, format!(r#"[1.50, "1.50", {wide}, true]"#), format!(r#"{{"1.50","1.50","{wide}","true"}}"#)),
        // 2^63-1 as it is, and a longer one whole: the server refuses it, and nothing rounds it
        (int8s, format!("[9223372036854775807, {wide}]"), format!(r#"{{"9223372036854775807","{wide}"}}"#)),
        (int8s, "[9007199254740993.0, -15e2]".into(), r#"{"9007199254740993","-1500"}"#.into()),
        (int4s, "[[2.0], [null]]".into(), r#"{{"2"},{NULL}}"#.into()),
        (float8s, "[0.10, 1e300]".into(), r#"{"0.10","1e300"}"#.into()),
        (jsonbs, format!(r#"[{long}, {{"n": {long}}}]"#), format!(r#"{{"{long}","{{\"n\": {long}}}"}}"#)),
    ] {
        let body = format!(r#"{{"o": {{"l": {written}}}}}"#);
        assert_eq!(bound(oid, &body), Ok(Some(given)), "{oid} {written}");
    }
}

/// A generator that gives the same draws at each run.
struct Draws(u64);

impl Draws {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }

    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len())]
    }

    fn pieces(&mut self, of: &[&str]) -> String {
        (0..self.below(7)).map(|_| self.pick(of)).collect()
    }
}

/// Between two words of a statement: a blank or a comment.
fn gap(draws: &mut Draws) -> String {
    let inside = ["{a}", "'", "\"", "$$", ";", " x ", "$1", "{", "}", "E'"];
    match draws.below(5) {
        0 => format!(" --{}\n", draws.pieces(&inside)),
        1 => format!(" /*{}*/ ", draws.pieces(&inside)),
        2 => format!("/*{}/*{}*/{}*/", draws.pieces(&inside), draws.pieces(&inside), draws.pieces(&inside)),
        3 => "\n\t".into(),
        _ => " ".into(),
    }
}

/// Statements built of parts whose reading is known: quoted texts, comments
/// and names mixed at random. The parts that are text come out as they are,
/// and each name as the number of its first writing.
#[test]
fn drawn_statements_are_read_as_they_were_built() {
    let names = ["a", "b.c", "d[0]", "e_1"];
    let mut draws = Draws(0x2545_f491_4f6c_dd1d);
    for _ in 0..4000 {
        let (mut sql, mut text) = (String::from("select"), String::from("select"));
        let mut seen: Vec<&str> = Vec::new();
        for column in 0..1 + draws.below(5) {
            let before = format!("{}{}", if column > 0 { "," } else { "" }, gap(&mut draws));
            sql.push_str(&before);
            text.push_str(&before);
            let quoted = ["{", "}", "{ a}", " ", "''", "\\", "--", "/*", "*/", "$$", "$1", ";", "\"", "x y", "é"];
            let part = match draws.below(6) {
                0 => {
                    let name = names[draws.below(names.len())];
                    let number = seen.iter().position(|n| *n == name).unwrap_or_else(|| {
                        seen.push(name);
                        seen.len() - 1
                    });
                    let mark = if draws.below(2) == 0 { "?" } else { "" };
                    sql.push_str(&format!("{{{name}{mark}}}::text"));
                    text.push_str(&format!("${}::text", number + 1));
                    continue;
                }
                // `.` before the end: never a name alone
                1 => format!("'{}.'", draws.pieces(&quoted)),
                2 => {
                    let escaped = ["{", "}", "{ a}", "''", "\\'", "\\\\", "--", "/*", "$$", ";", "\"", "x y"];
                    let mut part = format!("{}'{}.'", draws.pick(&["e", "E"]), draws.pieces(&escaped));
                    if draws.below(3) == 0 {
                        let next = draws.pick(&["\n", " --'\n ", "\r\n"]);
                        part = format!("{part}{next}'\\'{}.'", draws.pieces(&escaped));
                    }
                    part
                }
                3 => {
                    let tag = draws.pick(&["$$", "$x$", "$_1$", "$é$"]);
                    let inside = ["{", "}", "'{a}'", "'", "\\", "--", "/*", "$1", ";", "\"", "x", "$y$"];
                    let mut held = draws.pieces(&inside);
                    // the delimiter must first be found where it ends the text
                    while format!("{held}{tag}").find(tag) != Some(held.len()) {
                        held.pop();
                    }
                    format!("{tag}{held}{tag}")
                }
                4 => {
                    let inside = ["{ a}", "'", "\"\"", "\\", "--", "/*", "$$", ";", "x y"];
                    format!("1 as \"{}.\"", draws.pieces(&inside))
                }
                _ => format!("1 as {}", draws.pick(&["a$", "x$$", "é$$", "e$x$", "E1"])),
            };
            sql.push_str(&part);
            text.push_str(&part);
        }
        if draws.below(3) == 0 {
            let end = format!(";{}", gap(&mut draws));
            sql.push_str(&end);
            text.push_str(&end);
        }
        let read = read(&sql);
        assert_eq!(read.text, text, "{sql}");
        assert_eq!(read.bind(&vec![25; seen.len()], &vec![Value::Null; seen.len()], b"").map(|v| v.len()), Ok(seen.len()));
    }
}

/// Any mix of what the scanner looks at is read or refused, and nothing else
/// happens.
#[test]
fn no_text_stops_the_scanner() {
    let pieces = [
        "{", "}", "a", "e", "E", "'", "\"", "\\", "$", "1", "-", "/", "*", "\n", " ", ";", ".", "[", "]", "?", "@", "é",
    ];
    let mut draws = Draws(99);
    for _ in 0..40_000 {
        let sql: String = (0..draws.below(14)).map(|_| draws.pick(&pieces)).collect();
        let _ = Statement::read(&sql, true);
    }
}
