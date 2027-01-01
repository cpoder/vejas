use serde_json::{json, Value};

use super::values::{bound, columns, read, type_name};

fn text(oid: u32, value: Value) -> String {
    bound(oid, &value).unwrap_or_else(|why| panic!("{oid} {value}: {why}")).expect("a value")
}

#[test]
fn a_value_is_written_as_its_parameter_reads_it() {
    for (oid, value, written) in [
        (16, json!(true), "true"),
        (16, json!("yes"), "yes"),
        (20, json!(9007199254740993u64), "9007199254740993"),
        (20, json!(5.0), "5"),
        (21, json!(-0.0), "-0"),
        (23, json!(1e16), "10000000000000000"),
        (23, json!(1.5), "1.5"),
        (26, json!(7.0), "7"),
        (25, json!(5.0), "5.0"),
        (1700, json!(12.5), "12.5"),
        (701, json!(1e300), "1e+300"),
        (25, json!("a\"b\\c{}"), "a\"b\\c{}"),
        (114, json!("x"), "\"x\""),
        (3802, json!({"a": [1, null]}), "{\"a\":[1,null]}"),
        (3802, json!([1]), "[1]"),
        (3802, json!(false), "false"),
        (17, json!("AP8="), "\\x00ff"),
        (17, json!(""), "\\x"),
        (1114, json!("2027-01-01T10:00:00Z"), "2027-01-01T10:00:00Z"),
        (1114, json!("2027-01-01 10:00:00+00:00"), "2027-01-01 10:00:00+00:00"),
        (1114, json!("2027-01-01T10:00:00.5-00"), "2027-01-01T10:00:00.5 -00"),
        (1114, json!("2027-01-01t10:00 gmt"), "2027-01-01t10:00 gmt"),
        (1114, json!("2027-01-01"), "2027-01-01"),
        (1114, json!("0044-03-15 12:00:00 BC"), "0044-03-15 12:00:00 BC"),
        (1184, json!("2027-01-01T10:00:00+02:00"), "2027-01-01T10:00:00+02:00"),
        (1114, json!("20270101T100000Z"), "20270101T100000Z"),
        (1114, json!("2027-01-01T100000+0000"), "2027-01-01T100000+0000"),
        (1114, json!("infinity"), "infinity"),
        (1114, json!("294276-12-31 23:59:59.999999"), "294276-12-31 23:59:59.999999"),
        // the server takes a `-` after digits for one of a date
        (1184, json!("20270101T100000-0500"), "20270101T100000 -0500"),
        (1184, json!("2027-01-01T240000-05:00"), "2027-01-01T240000 -05:00"),
        (1184, json!(" 2027-01-01 10:00:00 +02 "), " 2027-01-01 10:00:00 +02 "),
        (1184, json!("2027-01-01 10:00Z"), "2027-01-01 10:00Z"),
        (1184, json!("1883-11-18 12:03:58-04:56:02"), "1883-11-18 12:03:58 -04:56:02"),
        (1184, json!("0044-03-15 12:00:00+00 BC"), "0044-03-15 12:00:00+00 BC"),
        (1184, json!("-infinity"), "-infinity"),
        (1185, json!(["2027-01-01T10:00:00Z", null]), r#"{"2027-01-01T10:00:00Z",NULL}"#),
        (1082, json!("2027-01-01"), "2027-01-01"),
        (1082, json!("20270101"), "20270101"),
        (1082, json!("2027-01-01T00:00:00.000Z"), "2027-01-01T00:00:00.000Z"),
        (1082, json!("2027-01-01T00:00:00+01:00"), "2027-01-01T00:00:00+01:00"),
        (1082, json!("2027-01-01+01:00"), "2027-01-01+01:00"),
        (1082, json!("2027-01-01-05:00"), "2027-01-01 -05:00"),
        (1082, json!("0044-03-15 -05:00 BC"), "0044-03-15 -05:00 BC"),
        (1182, json!(["2027-01-01-05:00", null]), r#"{"2027-01-01 -05:00",NULL}"#),
        (1082, json!("0044-03-15 BC"), "0044-03-15 BC"),
        (1082, json!("infinity"), "infinity"),
        (1083, json!("10:15:00.5"), "10:15:00.5"),
        (1083, json!("T101500Z"), "T101500Z"),
        (1083, json!("1015"), "1015"),
        // a type that holds them both, and one of no day
        (1266, json!("10:15:00+02"), "10:15:00+02"),
        (3912, json!("[01/02/2027,)"), "[01/02/2027,)"),
        (1186, json!(90), "90"),
        (1009, json!([]), "{}"),
        (1009, json!(["a,b", "c\"d", null, "NULL", "", "\\", "{}"]), r#"{"a,b","c\"d",NULL,"NULL","","\\","{}"}"#),
        (1007, json!([[1, 2.0], [null, 4]]), r#"{{"1","2"},{NULL,"4"}}"#),
        (1007, json!("{1,2}"), "{1,2}"),
        (1001, json!(["AA=="]), r#"{"\\x00"}"#),
        (199, json!([[1], "a", null]), r#"{"[1]","\"a\"",NULL}"#),
        (3807, json!([{"a": 1}]), r#"{"{\"a\":1}"}"#),
        (3807, json!("{{1,2},{3,4}}"), "{{1,2},{3,4}}"),
        (999_999, json!("v"), "v"),
        (999_999, json!(3), "3"),
    ] {
        assert_eq!(text(oid, value.clone()), written, "{oid} {value}");
    }
    for oid in [16, 25, 114, 3802, 1009, 17] {
        assert_eq!(bound(oid, &Value::Null), Ok(None), "{oid}");
    }
}

#[test]
fn what_cannot_be_written_is_refused_without_its_value() {
    let base64 = "{value} is no base64: a bytea takes the base64 of its bytes";
    let offset = "{value} has an offset, which a timestamp would drop: write {value}::timestamptz, or give the time \
                  without it";
    let time = "{value} has a time, which a date would drop: write ({value}::timestamptz at time zone 'UTC')::date, \
                with the zone whose day it is, or give the day alone";
    let date = "{value} has a date, which a time would drop: write {value}::timestamptz::time, or give the time alone";
    let zone = "{value} has an offset, which a time would drop: give the time without it";
    let none = "{value} has no offset, and a timestamptz is an instant: write {value}::timestamp at time zone 'UTC', \
                with the zone that it is in, or give it with its offset";
    let number = |of: &str| {
        format!("{{value}} is a number, and a {of} takes a text: write to_timestamp({{value}}) for seconds since 1970")
    };
    let empty = "{value} has an empty list in a list, which an array cannot keep";
    let text = |what: &str| format!("{{value}} is {what}: the statement takes text there: write {{value}}::jsonb");
    for (oid, value, why) in [
        (25, json!({"a": 1}), text("a document")),
        (1043, json!([1]), text("a list")),
        (1042, json!([1]), text("a list")),
        (23, json!({"a": 1}), "{value} is a document: the statement takes int4 there".into()),
        (999_999, json!([1]), "{value} is a list: the statement takes one value there, as its text".into()),
        (1009, json!({"a": 1}), "{value} is a document: the statement takes text[] there".into()),
        (1009, json!(["a", {"b": 1}]), text("a document")),
        (17, json!("no base64!"), base64.into()),
        (17, json!("AP8"), base64.into()),
        (17, json!(12), base64.into()),
        (1001, json!(["?"]), base64.into()),
        (1114, json!("2027-01-01T10:00:00+02:00"), offset.into()),
        (1114, json!("2027-01-01 10:00:00.25-05"), offset.into()),
        (1114, json!("2027-01-01 10:00:00+00:30"), offset.into()),
        (1115, json!(["2027-01-01T10:00:00+01:00"]), offset.into()),
        (1114, json!("20270101T100000+0200"), offset.into()),
        (1114, json!("2027-01-01T100000-05"), offset.into()),
        (1114, json!("2027-01-01+01:00"), offset.into()),
        (1114, json!("2027-01-01 10:00:00 -05:00 BC"), offset.into()),
        (1184, json!("2027-01-01T10:00:00"), none.into()),
        (1184, json!("2027-01-01 10:00"), none.into()),
        (1184, json!("2027-01-01"), none.into()),
        (1185, json!(["2027-01-01T10:00:00Z", "20270101T100000"]), none.into()),
        (1082, json!("2027-01-01T10:00:00.000Z"), time.into()),
        (1082, json!("2027-01-01T00:00:00.5"), time.into()),
        (1082, json!("20270101T235959"), time.into()),
        (1182, json!(["2027-01-01", "2027-01-01T23:00:00Z"]), time.into()),
        (1083, json!("2027-01-01T10:00:00Z"), date.into()),
        (1083, json!("20270101 100000"), date.into()),
        (1083, json!("2027-01-01"), date.into()),
        (1083, json!("10:15:00+02:00"), zone.into()),
        (1083, json!("T101500-0500"), zone.into()),
        (1082, json!(20270101), number("date")),
        (1083, json!(101500), number("time")),
        (1114, json!(1798366500.25), number("timestamp")),
        (1184, json!("1798366500"), number("timestamptz")),
        (1185, json!([1798366500123u64]), number("timestamptz")),
        (1007, json!([[]]), empty.into()),
        (1007, json!([[1], []]), empty.into()),
        (
            1007,
            json!([[[[[[[1]]]]]]]),
            "{value} has lists deeper than the 6 dimensions of an array".into(),
        ),
    ] {
        assert_eq!(bound(oid, &value), Err(why), "{oid} {value}");
    }
    assert!(bound(1007, &json!([[[[[[1]]]]]])).is_ok());
}

/// A form that says all that it holds to whoever reads it, or a cast of the
/// statement that leaves it to the server.
#[test]
fn a_day_or_a_time_in_another_form_is_refused() {
    let of = |oid: u32, text: &str| bound(oid, &json!(text)).err().unwrap_or_else(|| panic!("{oid} {text}"));
    for text in [
        "01/02/03",
        "01/02/2027 00:00",
        "28.12.2026",
        "28 Dec 2026",
        "Fri, 01 Jan 2027 10:00:00 GMT",
        "01-01-2027 10:00",
        "CET 2026-12-28 10:15:00",
        "2026-12-28 CET 10:15:00",
        "2026-12-28 10:15:00 CET",
        "2026-12-28 10:15:00 Europe/Paris",
        "2026-12-28 10:15:00 + 02:00",
        "2026-12-28 10:15:00 pm UTC",
        "2026-12-28 10:15:00,5",
        "2026-12-28 10:15:00.",
        "2026-12-28  10:15:00",
        "2026-12-28T10Z",
        "2026-12-28T250000Z",
        "2026-12-28T240001Z",
        "2026-12-28T106000Z",
        "20261228T101561Z",
        "2026-12-28 10:15:00+2",
        "2026-12-28 10:15:00+02:",
        "2026-1-2",
        "2026-362",
        "2026.362",
        "2026-W53-1",
        "J2461403",
        "now",
        "today",
        "tomorrow 10:15",
        "epoch",
        "2026-12-28 BC BC",
        "\u{662}\u{660}26-12-28",
        "é",
        "",
    ] {
        for (oid, name) in [(1082, "date"), (1083, "time"), (1114, "timestamp"), (1184, "timestamptz")] {
            let why = of(oid, text);
            assert!(why.starts_with(&format!("{{value}} is no {name} as ")), "{oid} {text}: {why}");
            assert!(why.contains(&format!("write {{value}}::text::{name} to have")), "{oid} {text}: {why}");
        }
    }
    assert!(of(1083, "infinity").starts_with("{value} is no time as 10:15:00 is one"));
    assert!(of(1083, "10:15 pm").starts_with("{value} is no time as 10:15:00 is one"));
    assert!(of(1114, "10:15:00").starts_with("{value} is no timestamp as 2026-12-28T10:15:00 is one"));
}

#[test]
fn a_number_is_a_number_when_written_back_it_is_the_same() {
    for (text, value) in [
        ("0", json!(0)),
        ("-12", json!(-12)),
        ("12.50", json!(12.5)),
        ("12.00", json!(12)),
        ("0.000", json!(0)),
        ("9007199254740993", json!(9007199254740993u64)),
        ("9007199254740993.00", json!(9007199254740993u64)),
        ("-9223372036854775808", json!(i64::MIN)),
        ("18446744073709551615", json!(u64::MAX)),
        ("100000000000000000000", json!(1e20)),
        ("1e+300", json!(1e300)),
        ("1.5e-300", json!(1.5e-300)),
        ("0.1", json!(0.1)),
        ("123456789.012345678", json!("123456789.012345678")),
        ("18446744073709551617", json!("18446744073709551617")),
        ("9007199254740993.5", json!("9007199254740993.5")),
        ("0.1000000000000000000001", json!("0.1000000000000000000001")),
        ("1e+400", json!("1e+400")),
        ("1e-400", json!("1e-400")),
        ("NaN", json!("NaN")),
        ("Infinity", json!("Infinity")),
        ("-Infinity", json!("-Infinity")),
    ] {
        for oid in [20, 1700] {
            assert_eq!(read(oid, Some(text)), value, "{oid} {text}");
        }
    }
}

#[test]
fn a_float_column_is_a_number_when_it_is_finite() {
    for (text, value) in [
        ("12.5", json!(12.5)),
        ("-0", json!(0)),
        ("100000", json!(100000)),
        ("1e+16", json!(1e16)),
        // Postgres's own writing of 1e23, the same float
        ("9.999999999999999e+22", json!(1e23)),
        ("5e-324", json!(5e-324)),
        ("NaN", json!("NaN")),
        ("Infinity", json!("Infinity")),
        ("-Infinity", json!("-Infinity")),
    ] {
        for oid in [700, 701] {
            assert_eq!(read(oid, Some(text)), value, "{oid} {text}");
        }
    }
}

#[test]
fn a_column_is_what_the_table_of_types_says() {
    for (oid, text, value) in [
        (16, "t", json!(true)),
        (16, "f", json!(false)),
        (25, "12", json!("12")),
        (26, "12", json!("12")),
        (1184, "2026-11-27 09:15:00.5+00", json!("2026-11-27T09:15:00.500Z")),
        (1184, "2026-11-27 09:15:00+00", json!("2026-11-27T09:15:00.000Z")),
        (1184, "2026-11-27 09:15:00.1234+00", json!("2026-11-27T09:15:00.123400Z")),
        (1184, "2026-11-27 09:15:00+05:30", json!("2026-11-27T09:15:00.000+05:30")),
        (1184, "2026-11-27 09:15:00-03", json!("2026-11-27T09:15:00.000-03:00")),
        (1184, "1879-12-31 09:15:00+00:09:21", json!("1879-12-31 09:15:00+00:09:21")),
        (1184, "infinity", json!("infinity")),
        (1184, "-infinity", json!("-infinity")),
        (1184, "0044-03-15 12:00:00+00 BC", json!("0044-03-15 12:00:00+00 BC")),
        (1184, "12027-01-01 00:00:00+00", json!("12027-01-01 00:00:00+00")),
        (1114, "2026-11-27 10:15:00.123456", json!("2026-11-27T10:15:00.123456")),
        (1114, "2026-11-27 10:15:00", json!("2026-11-27T10:15:00.000")),
        (1114, "infinity", json!("infinity")),
        (1082, "2026-11-27", json!("2026-11-27")),
        (17, "\\x00ff", json!("AP8=")),
        (17, "\\x", json!("")),
        // `bytea_output = escape`
        (17, "a\\000\\377\\\\", json!("YQD/XA==")),
        (17, "\\x0", json!("\\x0")),
        (114, "{\"a\": [1.50, \"2\", null, true]}", json!({"a": [1.5, "2", null, true]})),
        (3802, "123456789012345678901234567890", json!("123456789012345678901234567890")),
        (
            114,
            "{\"n\":[0.1234567890123456789,-1e400],\"é\":\"1e400 \\\" {\"}",
            json!({"n": ["0.1234567890123456789", "-1e400"], "é": "1e400 \" {"}),
        ),
        (114, "{\"a\":1,\"a\":2}", json!("{\"a\":1,\"a\":2}")),
        (114, "{\"a\":1,\"\\u0061\" : 2}", json!("{\"a\":1,\"\\u0061\" : 2}")),
        (114, "[{\"a\":{\"a\":1}},{\"a\":\"a\"}]", json!([{"a": {"a": 1}}, {"a": "a"}])),
        (114, "\"\\ud800\"", json!("\"\\ud800\"")),
        (1007, "{}", json!([])),
        (1007, "{1,2,NULL}", json!([1, 2, null])),
        (1009, r#"{"a,b","c\"d",NULL,"","NULL","\\",x}"#, json!(["a,b", "c\"d", null, "", "NULL", "\\", "x"])),
        (1007, "{{1,2},{3,4}}", json!([[1, 2], [3, 4]])),
        (1000, "{t,f}", json!([true, false])),
        (1231, "{1.5,NaN}", json!([1.5, "NaN"])),
        (1185, "{\"2026-11-27 09:15:00+00\"}", json!(["2026-11-27T09:15:00.000Z"])),
        (3807, r#"{"{\"a\": 1}"}"#, json!([{"a": 1}])),
        (1007, "[0:1]={1,2}", json!("[0:1]={1,2}")),
        // no array: kept as it is
        (1007, "{1,2", json!("{1,2")),
        (1007, "{1}x", json!("{1}x")),
        (1009, "{\"a}", json!("{\"a}")),
        (2950, "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", json!("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")),
        (999_999, "{1,2}", json!("{1,2}")),
    ] {
        assert_eq!(read(oid, Some(text)), value, "{oid} {text}");
    }
    assert_eq!(read(23, None), Value::Null);
    // no depth of braces ends the program
    let deep = "{".repeat(100_000);
    assert_eq!(read(1007, Some(&deep)), json!(deep));
}

#[test]
fn a_type_has_a_name_and_two_columns_have_two() {
    for (oid, name) in [(20, "int8"), (1700, "numeric"), (1009, "text[]"), (3807, "jsonb[]"), (12345, "type 12345")] {
        assert_eq!(type_name(oid), name);
    }
    assert_eq!(columns(&["a", "b", "A"]), Ok(()));
    assert_eq!(columns::<&str>(&[]), Ok(()));
    let two = "two columns are named \"id\": name one with `as`";
    assert_eq!(columns(&["id", "n", "id"]), Err(two.into()));
}

/// What Postgres 16 and 17 write for many values of each type, and what they
/// read back: `{oid, text, value}` is a column, `{oid, value, bound}` a
/// parameter. The values were compared with the server's own `to_json` and
/// `encode`, and each bound text sent back to it.
#[test]
fn the_cases_kept_from_a_server() {
    let mut count = 0;
    for line in include_str!("cases.jsonl").lines() {
        let case: Value = serde_json::from_str(line).unwrap();
        let oid = case["oid"].as_u64().unwrap() as u32;
        match case.get("text") {
            Some(text) => assert_eq!(read(oid, text.as_str()), case["value"], "{line}"),
            None => {
                let bound = bound(oid, &case["value"]);
                assert_eq!(bound, Ok(case["bound"].as_str().map(str::to_string)), "{line}");
            }
        }
        count += 1;
    }
    assert!(count > 300, "{count}");
}

/// Whatever a server sends for a value of a type, it is read.
#[test]
fn no_text_of_a_server_stops_the_reading() {
    let pieces = [
        "{", "}", "[", "]", "\"", "\\", ",", ":", ".", "-", "+", "=", " ", "0", "1", "9", "e", "x", "a", "é", "NULL",
        "2026-11-27", "10:15:00", " BC", "\\x",
    ];
    let types = [16, 17, 20, 114, 700, 1009, 1007, 1082, 1114, 1184, 1185, 1700, 3807];
    let mut state = 7u64;
    for _ in 0..4000 {
        let mut draw = |n: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % n as u64) as usize
        };
        let text: String = (0..draw(12)).map(|_| pieces[draw(pieces.len())]).collect();
        for oid in types {
            let value = read(oid, Some(&text));
            let _ = bound(oid, &value);
        }
    }
}

/// What a table gives back of a credential is masked in the base64 of a `bytea`
/// too.
#[test]
fn the_base64_of_bytes_hides_a_credential_as_its_text_does() {
    crate::secrets::hand_out("k8-kept-in-a-table-1");
    let hex: String = b"is k8-kept-in-a-table-1".iter().map(|byte| format!("{byte:02x}")).collect();
    let Value::String(base64) = read(17, Some(&format!("{}x{hex}", '\\'))) else { panic!("no text") };
    assert_eq!(base64, "aXMgazgta2VwdC1pbi1hLXRhYmxlLTE=");
    assert!(crate::secrets::handed_out().iter().any(|held| base64 == held.as_str()));
}
