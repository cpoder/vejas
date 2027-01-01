//! The functions on dates, amounts and pieces of text, as a flow calls them:
//! what each gives, and the whole sentence of each refusal.

use serde_json::{json, Value};

use super::{parse, run, Engine};

/// The event of most cases.
fn event() -> Value {
    json!({
        "at": "2026-11-27T11:15:00+01:00",
        "day": "2026-01-31",
        "local": "27/11/2026 11:15",
        "bare": "2026-11-27T11:15:00",
        "epoch": 1_795_774_500,
        "amount": 1234567.891,
        "text": "12.5",
        "word": "tomorrow",
        "line": "ORD-000042-é€x",
        "none": null,
        "yes": true,
        "list": [1],
        "pattern": "dd/MM/yyyy HH:mm",
        "bad": "dd/mm/yyyy",
        "zone": "Europe/Paris",
        "nowhere": "Mars/Olympus",
        "by": "3 days",
        "much": "a while",
        "unit": "hours",
        "odd": "fortnights",
        "password": 12,
    })
}

/// What `expr` gives of the event, after the lines `above`, or why the run or
/// the load fails.
fn of_after(above: &str, expr: &str) -> Result<Value, String> {
    let prog = parse(&format!("{above}x = {expr}\nemit \"vx.o\", {{x: x}}\n"))?;
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    run(&prog, &event(), &mut engine).map(|ctx| ctx.emits[0].1["x"].clone())
}

fn of(expr: &str) -> Result<Value, String> {
    of_after("", expr)
}

fn gives(cases: &[(&str, Value)]) {
    for (expr, want) in cases {
        assert_eq!(of(expr).as_ref(), Ok(want), "{expr}");
    }
}

/// Each refused in a run, with the whole of its sentence after the line.
fn fails(cases: &[(&str, &str)]) {
    for (expr, want) in cases {
        let got = of(expr).expect_err(expr);
        assert_eq!(got, format!("line 1: {want}"), "{expr}");
        // it is the run that fails, not the load
        assert!(parse(&format!("x = {expr}\n")).is_ok(), "{expr} does not load");
    }
}

/// Each refused when the file loads.
fn refused(cases: &[(&str, &str)]) {
    for (expr, want) in cases {
        let got = parse(&format!("x = {expr}\n")).err().unwrap_or_else(|| panic!("{expr} loads"));
        assert_eq!(got, format!("line 1: {want}"), "{expr}");
    }
}

#[test]
fn a_flow_reads_compares_moves_and_writes_a_date() {
    gives(&[
        ("time(at)", json!("2026-11-27T10:15:00.000Z")),
        ("time(local, \"dd/MM/yyyy HH:mm\", \"Europe/Paris\")", json!("2026-11-27T10:15:00.000Z")),
        ("time(local, pattern, zone)", json!("2026-11-27T10:15:00.000Z")),
        ("time(at, \"yyyy-MM-dd'T'HH:mm:ssXXX\")", json!("2026-11-27T10:15:00.000Z")),
        ("time(epoch, \"seconds\")", json!("2026-11-27T10:15:00.000Z")),
        ("time(epoch * 1000 + 7, \"milliseconds\")", json!("2026-11-27T10:15:00.007Z")),
        ("day(day)", json!("2026-01-31")),
        ("day(\"27.11.2026\", \"dd.MM.yyyy\")", json!("2026-11-27")),
        ("format(at, \"yyyyMMdd\", \"Europe/Paris\")", json!("20261127")),
        ("format(\"2026-11-27T23:30:00Z\", \"yyyy-MM-dd HH:mm\", \"Europe/Paris\")", json!("2026-11-28 00:30")),
        ("format(day, \"dd/MM/yyyy\")", json!("31/01/2026")),
        ("format(12.5, \"0.00\")", json!("12.50")),
        ("format(42, \"000000\")", json!("000042")),
        ("format(amount, \"#,##0.00\")", json!("1,234,567.89")),
        ("replace(format(num(text), \"0.00\"), \".\", \",\")", json!("12,50")),
        ("later(at, \"3 days\")", json!("2026-11-30T10:15:00.000Z")),
        ("earlier(at, \"12h\")", json!("2026-11-26T22:15:00.000Z")),
        ("later(day, \"1 month\")", json!("2026-02-28")),
        ("later(day, by)", json!("2026-02-03")),
        ("earlier(later(format(day, \"yyyy-MM-01\"), \"1 month\"), \"1 day\")", json!("2026-01-31")),
        ("between(at, \"2026-11-27T11:45:00Z\", \"hours\")", json!(1.5)),
        ("between(at, \"2026-11-27T11:45:00Z\", unit)", json!(1.5)),
        ("between(\"2026-02-28\", day, \"days\")", json!(-28)),
        ("between(\"1970-01-01T00:00:00Z\", at, \"seconds\")", json!(1_795_774_500)),
        ("slice(line, 0, 3)", json!("ORD")),
        ("slice(line, 4, 10)", json!("000042")),
        ("slice(line, 11)", json!("é€x")),
        ("slice(line, -3, -1)", json!("é€")),
        ("slice(line, -100, 2)", json!("OR")),
        ("slice(line, 12, 100)", json!("€x")),
        ("slice(line, 100)", json!("")),
        ("slice(line, 5, 2)", json!("")),
        ("slice(line, 0, -100)", json!("")),
        ("slice(line, 1.0, 2.0)", json!("R")),
        ("slice(line, -9000000000000000000 - 9000000000000000000, 9000000000000000000 * 10)", json!("ORD-000042-é€x")),
        // two instants compare as the moments do, once each is one of these
        ("time(at) < time(\"2026-11-27T10:15:00.001Z\")", json!(true)),
        ("time(at) == time(\"2026-11-27T05:15:00-05:00\")", json!(true)),
    ]);
}

#[test]
fn null_as_the_first_value_gives_null_and_elsewhere_fails() {
    gives(&[
        ("time(none)", Value::Null),
        ("time(missing, \"seconds\")", Value::Null),
        ("time(none, \"dd/MM/yyyy\", \"UTC\")", Value::Null),
        ("day(none)", Value::Null),
        ("day(none, \"dd/MM/yyyy\")", Value::Null),
        ("format(none, \"0.00\")", Value::Null),
        ("format(none, \"yyyy\", \"UTC\")", Value::Null),
        ("later(none, \"1d\")", Value::Null),
        ("earlier(none, by)", Value::Null),
        ("between(none, at, \"d\")", Value::Null),
        ("slice(none, 1)", Value::Null),
    ]);
    fails(&[
        ("time(local, none, \"UTC\")", "time: the pattern is null"),
        ("time(local, pattern, none)", "time: the zone is null"),
        ("time(none, none)", "time: the pattern or unit is null"),
        ("day(local, none)", "day: the pattern is null"),
        ("format(at, none, \"UTC\")", "format: the pattern is null"),
        ("format(at, \"yyyy\", none)", "format: the zone is null"),
        ("later(at, none)", "later: the duration is null"),
        ("earlier(none, none)", "earlier: the duration is null"),
        ("between(at, at, none)", "between: the unit is null"),
        ("between(at, none, \"d\")", "between: null is not an instant or a day"),
        ("slice(line, none)", "slice: `from` is null"),
        ("slice(line, 1, none)", "slice: `to` is null"),
    ]);
    // a literal null is refused where a pattern, a zone, a duration or a unit
    // stands
    refused(&[
        ("time(local, null, \"UTC\")", "time: the pattern is null, not a text"),
        ("day(local, null)", "day: the pattern is null, not a text"),
        ("format(at, \"yyyy\", null)", "format: the zone is null, not a text"),
        ("later(at, null)", "later: the duration is null, not a text"),
        ("between(at, at, null)", "between: the unit is null, not a text"),
    ]);
}

#[test]
fn a_value_of_the_wrong_kind_is_said() {
    fails(&[
        ("time(yes)", "time: true is a boolean, not a text or a number"),
        ("time(list)", "time: a list of 1 is not a text or a number"),
        ("time(epoch)", "time: 1795774500 is a number: say its unit, `time(x, \"seconds\")` or `time(x, \"milliseconds\")`"),
        ("time(epoch, \"dd/MM/yyyy\", \"UTC\")", "time: 1795774500 is a number, not a text"),
        ("time(text, \"seconds\")", "time: \"12.5\" is a text, not a number of seconds: num(…) makes one"),
        ("time(password)", "time: a number is a number: say its unit, `time(x, \"seconds\")` or `time(x, \"milliseconds\")`"),
        ("time(at, epoch)", "time: the pattern or unit is 1795774500, not a text"),
        ("day(epoch)", "day: 1795774500 is a number, not a text"),
        ("day(at, yes)", "day: the pattern is true, not a text"),
        ("format(yes, \"0\")", "format: true is a boolean, not a number, an instant or a day"),
        ("format(12, \"yyyy\", \"UTC\")", "format: a number is in no zone: leave the zone out"),
        ("format(day, \"yyyy\", \"UTC\")", "format: a day is in no zone: leave the zone out"),
        ("format(at, \"yyyy\")", "format: an instant is written in a zone: `format(t, pattern, zone)`"),
        ("format(text, \"0.00\")", "format: \"12.5\" is a text, not a number: num(…) makes one"),
        ("later(epoch, \"1d\")", "later: 1795774500 is a number, not an instant or a day"),
        ("between(at, epoch, \"d\")", "between: 1795774500 is a number, not an instant or a day"),
        (
            "between(at, day, \"d\")",
            "between: one is a day and the other is not: take the day of the instant, `format(t, \"yyyy-MM-dd\", zone)`",
        ),
        ("slice(epoch, 1)", "slice: 1795774500 is a number, not a text: str(…) makes one"),
        ("slice(line, \"1\")", "slice: `from` is a text of 1 character, not a whole number"),
        ("slice(line, 1, 2.5)", "slice: `to` is 2.5, not a whole number"),
    ]);
}

#[test]
fn a_value_that_says_no_time_fails_the_run_with_the_reason() {
    let no_offset = "it has no offset: read it in its zone, `time(x, \"yyyy-MM-dd'T'HH:mm:ss\", \"Europe/Paris\")`";
    let bare = format!("time: a text of 19 characters: {no_offset}");
    let bare_later = format!("later: a text of 19 characters: {no_offset}");
    let bare_between = format!("between: a text of 19 characters: {no_offset}");
    let bare_format = format!("format: a text of 19 characters: {no_offset}");
    fails(&[
        ("time(bare)", &bare),
        ("later(bare, \"1d\")", &bare_later),
        ("between(at, bare, \"d\")", &bare_between),
        ("format(bare, \"yyyy\", \"UTC\")", &bare_format),
        ("time(word)", "time: a text of 8 characters: it is no time as `2026-11-27T11:15:00+01:00` is one"),
        (
            "time(local, \"dd-MM-yyyy\", \"UTC\")",
            "time: a text of 16 characters does not read by the pattern \"dd-MM-yyyy\": its character 3 is not what \
             the pattern writes there",
        ),
        (
            "time(day, pattern, \"UTC\")",
            "time: \"2026-01-31\" does not read by the pattern, a text of 16 characters,: its character 3 is not what \
             the pattern writes there",
        ),
        (
            "day(text, \"dd/MM/yyyy\")",
            "day: \"12.5\" does not read by the pattern \"dd/MM/yyyy\": its character 3 is not what the pattern \
             writes there",
        ),
        ("day(at)", "day: a text of 25 characters: it is no day as `2026-11-27` is one"),
        ("day(\"2026-02-30\")", "day: a text of 10 characters: the calendar has no such day"),
        ("later(at, \"1 month\")", "later: a text of 25 characters: a month has no length in hours: take the day \
          first, `format(t, \"yyyy-MM-dd\", zone)`"),
        ("later(day, \"1h\")", "later: \"2026-01-31\": a day holds no hour: move it by days, weeks, months or years"),
        ("earlier(day, \"3000 years\")", "earlier: \"2026-01-31\": it is past the years 1 to 9999"),
        ("between(day, day, \"h\")", "between: the unit \"h\": two days are counted in days or weeks"),
        ("time(1e300, \"seconds\")", "time: 1e+300: it is past the years 1 to 9999"),
    ]);
}

#[test]
fn a_computed_pattern_zone_duration_or_unit_is_looked_at_in_the_run() {
    let no_zone = "no zone has that name: one of the IANA database (\"Europe/Paris\"), \"UTC\", or an offset \
                   (\"+01:00\")";
    let in_time = format!("time: the zone, a text of 12 characters,: {no_zone}");
    let in_format = format!("format: the zone, a text of 12 characters,: {no_zone}");
    let mm = "`mm` is the minutes: the month is `MM`";
    let bad_time = format!("time: the pattern, a text of 10 characters,: {mm}");
    let bad_day = format!("day: the pattern, a text of 10 characters,: {mm}");
    let bad_format = format!("format: the pattern, a text of 10 characters,: {mm}");
    fails(&[
        ("time(local, bad, \"UTC\")", &bad_time),
        ("day(local, bad)", &bad_day),
        ("format(at, bad, \"UTC\")", &bad_format),
        ("time(local, pattern, nowhere)", &in_time),
        ("format(at, \"yyyy\", nowhere)", &in_format),
        (
            "time(local, pattern)",
            "time: the pattern, a text of 16 characters,: the pattern holds no offset: say the zone",
        ),
        (
            "format(amount, word)",
            "format: the pattern, a text of 8 characters,: it is no pattern of a number: `#` then `0` for the \
             digits, `,` that groups them by three as in `#,##0`, `.` before the decimals, `0` then `#`, and \
             nothing else",
        ),
        (
            "later(at, much)",
            "later: the duration, a text of 7 characters,: it is no duration: a whole number and one unit, as \"3 \
             days\" or \"12h\" (s, m, h, d, w, or a word up to years)",
        ),
        (
            "between(at, at, odd)",
            "between: the unit, a text of 10 characters,: it is no unit: milliseconds, seconds, minutes, hours, days \
             or weeks (ms, s, m, h, d, w)",
        ),
        (
            "time(epoch, word)",
            "time: the unit, a text of 8 characters,: a number is counted in \"seconds\" or \"milliseconds\" since \
             1970-01-01 UTC",
        ),
        (
            "time(at, slice(\"microseconds\", 0))",
            "time: the unit, a text of 12 characters,: a number is counted in \"seconds\" or \"milliseconds\" since \
             1970-01-01 UTC",
        ),
        // the pattern writes nothing of the time, whatever the zone
        (
            "format(at, slice(\"0.00\", 0), \"UTC\")",
            "format: the pattern, a text of 4 characters,: it writes nothing of the time",
        ),
        (
            "format(day, slice(\"HH\", 0))",
            "format: the pattern, a text of 2 characters,: `HH` is of the clock, and a day holds no hour (an instant \
             is written in a zone: `format(t, pattern, zone)`)",
        ),
    ]);
}

#[test]
fn a_literal_that_is_wrong_does_not_load() {
    let no_zone = "no zone has that name: one of the IANA database (\"Europe/Paris\"), \"UTC\", or an offset \
                   (\"+01:00\")";
    let paris = format!("time: the zone \"Paris\": {no_zone}");
    let cet = format!("format: the zone \"CEST\": {no_zone}");
    refused(&[
        ("time(at, \"dd/mm/yyyy\", \"UTC\")", "time: the pattern \"dd/mm/yyyy\": `mm` is the minutes: the month is `MM`"),
        ("time(at, \"dd/MM/yyyy\")", "time: the pattern \"dd/MM/yyyy\": the pattern holds no offset: say the zone"),
        (
            "time(at, \"yyyy-MM-ddXXX\", \"UTC\")",
            "time: the pattern \"yyyy-MM-ddXXX\": the pattern holds the offset: leave the zone out",
        ),
        (
            "time(at, \"MM/dd\", zone)",
            "time: the pattern \"MM/dd\": a pattern to read needs a year, a month and a day (or `DDD`)",
        ),
        ("time(at, \"yyyyMMdd\", \"Paris\")", &paris),
        (
            "time(epoch, \"minutes\")",
            "time: the unit \"minutes\": a number is counted in \"seconds\" or \"milliseconds\" since 1970-01-01 UTC",
        ),
        (
            "time(at, \"ms\")",
            "time: the unit \"ms\": a number is counted in \"seconds\" or \"milliseconds\" since 1970-01-01 UTC",
        ),
        (
            "time(epoch, \"Epoch\")",
            "time: the unit \"Epoch\": a number is counted in \"seconds\" or \"milliseconds\" since 1970-01-01 UTC",
        ),
        (
            "format(at, \"HH:mm:SS\", \"UTC\")",
            "format: the pattern \"HH:mm:SS\": `SS` is a part of a second: the seconds are `ss`",
        ),
        (
            "time(at, \"fortnight\")",
            "time: the pattern \"fortnight\": `f` is no part of a pattern (a text that stands for itself goes between \
             quotes, as `'T'`)",
        ),
        (
            "time(5, \"ms\")",
            "time: the unit \"ms\": a number is counted in \"seconds\" or \"milliseconds\" since 1970-01-01 UTC",
        ),
        (
            "day(at, \"yyyy-MM-dd HH\")",
            "day: the pattern \"yyyy-MM-dd HH\": `HH` is of the clock, and a day holds no hour",
        ),
        (
            "format(at, \"hh:mm\", \"UTC\")",
            "format: the pattern \"hh:mm\": `hh` is a clock of 12 hours: write `HH`, or add `a`",
        ),
        (
            "format(day, \"YYYY\")",
            "format: the pattern \"YYYY\": `YYYY` is the year of a week, another one around the first of January: \
             write `yyyy`",
        ),
        (
            "format(at, \"HH:mm\")",
            "format: the pattern \"HH:mm\": `HH` is of the clock, and a day holds no hour (an instant is written in \
             a zone: `format(t, pattern, zone)`)",
        ),
        (
            "format(amount, \"0,00\")",
            "format: the pattern \"0,00\": it is no pattern of a number: `#` then `0` for the digits, `,` that groups \
             them by three as in `#,##0`, `.` before the decimals, `0` then `#`, and nothing else",
        ),
        ("format(at, \"'x'\", \"UTC\")", "format: the pattern \"'x'\": it writes nothing of the time"),
        ("format(at, \"yyyy\", \"CEST\")", &cet),
        (
            "format(amount, \"0.00\", \"UTC\")",
            "format: the pattern \"0.00\": it is a pattern of a number, and a number is in no zone: leave the zone out",
        ),
        (
            "later(at, \"1d 12h\")",
            "later: the duration \"1d 12h\": it is no duration: a whole number and one unit, as \"3 days\" or \"12h\" \
             (s, m, h, d, w, or a word up to years)",
        ),
        (
            "between(at, at, \"months\")",
            "between: the unit \"months\": it is no unit: milliseconds, seconds, minutes, hours, days or weeks (ms, \
             s, m, h, d, w)",
        ),
        ("format(at, 5, \"UTC\")", "format: the pattern is 5, not a text"),
        ("time(at, 5)", "time: the pattern is 5, not a text"),
    ]);
    // wherever the call is written
    for src in [
        "emit \"vx.o\", {x: f\"{format(at, \"mm\", \"UTC\")}\"}\n",
        "if yes:\n  for l in list:\n    x = later(at, \"soon\")\n  end\nend\n",
        "emit \"vx.o\", {x: [trim(format(day, \"mm\"))]}\n",
    ] {
        assert!(parse(src).is_err(), "{src}");
    }
}

#[test]
fn a_constant_the_flow_sets_once_is_looked_at_as_a_literal() {
    for (above, expr, want) in [
        (
            "FMT = \"dd/mm/yyyy\"\n",
            "day(local, FMT)",
            "line 2: day: FMT, the pattern \"dd/mm/yyyy\": `mm` is the minutes: the month is `MM`",
        ),
        (
            "ZONE = \"Paris\"\n",
            "format(at, \"yyyy\", ZONE)",
            "line 2: format: ZONE, the zone \"Paris\": no zone has that name: one of the IANA database \
             (\"Europe/Paris\"), \"UTC\", or an offset (\"+01:00\")",
        ),
        ("KEEP = 7\n", "later(at, KEEP)", "line 2: later: KEEP, the duration is 7, not a text"),
        (
            "UNIT = \"mois\"\n",
            "between(at, at, UNIT)",
            "line 2: between: UNIT, the unit \"mois\": it is no unit: milliseconds, seconds, minutes, hours, days or \
             weeks (ms, s, m, h, d, w)",
        ),
    ] {
        assert_eq!(parse(&format!("{above}x = {expr}\n")).err().as_deref(), Some(want), "{above}{expr}");
    }
    // written below its use, a constant is the same one
    assert!(parse("x = later(at, KEEP)\nKEEP = \"soon\"\n").is_err());
    assert_eq!(of_after("FMT = \"dd/MM/yyyy HH:mm\"\n", "time(local, FMT, \"UTC\")"), Ok(json!("2026-11-27T11:15:00.000Z")));
    // a name the flow sets twice holds what the run gives it
    let twice = "FMT = \"mm\"\nif yes:\n  FMT = \"yyyy\"\nend\n";
    assert_eq!(of_after(twice, "format(day, FMT)"), Ok(json!("2026")));
    // and one that fails in the run is quoted as the constant it is
    assert_eq!(
        of_after("FMT = \"yyyyMMdd\"\n", "day(day, FMT)"),
        Err("line 2: day: \"2026-01-31\" does not read by the pattern \"yyyyMMdd\": its character 5 does not begin \
             `MM`"
            .to_string())
    );
}

#[test]
fn a_name_that_does_not_exist_says_what_to_write() {
    let clock = "a flow has no clock: the time of its message is `envelope.time`, when it has one";
    let read = "`time(text, pattern, zone)` reads an instant, `day(text, pattern)` a day";
    let write = "`format(t, pattern, zone)` writes an instant, `format(d, pattern)` a day";
    let moved = "`later(t, \"3 days\")` and `earlier(t, \"12h\")` move a time";
    let counted = "`between(a, b, \"days\")` counts from one time to another";
    let cut = "`slice(text, from, to)` takes the characters from `from` up to `to`, the first being 0";
    for (names, instead) in [
        (&["now", "today"][..], clock),
        (&["date", "strptime", "parse_date", "to_date"], read),
        (&["strftime", "date_format", "format_date"], write),
        (&["date_add", "add_days", "dateadd"], moved),
        (&["date_diff", "datediff"], counted),
        (&["substring", "substr", "mid", "left", "right"], cut),
    ] {
        for name in names {
            let want = format!("line 1: there is no function `{name}`: {instead}");
            assert_eq!(parse(&format!("x = {name}(at)\n")).err(), Some(want), "{name}");
        }
    }
    let arity = |src: &str| parse(src).err().unwrap();
    assert_eq!(arity("x = time()\n"), "line 1: `time` takes 1 to 3 arguments, and has 0");
    assert_eq!(arity("x = slice(a)\n"), "line 1: `slice` takes 2 or 3 arguments, and has 1");
}

#[test]
fn a_flow_a_tool_an_api_and_a_service_call_them_alike() {
    let dir = std::env::temp_dir().join(format!("vejas-dated-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("services")).unwrap();
    std::fs::write(dir.join("services/due.vjs"), "due = later(day, \"30 days\")\nbad = later(day, \"1h\")\n").unwrap();
    std::fs::write(dir.join("services/week.vjs"), "due = format(later(day(d, \"yyyyMMdd\"), \"1w\"), \"dd.MM.yyyy\")\n")
        .unwrap();
    let mut engine = Engine::live(dir.clone(), "default".into());
    let call = "due = format(later(day(event.d ?? request.body.d ?? d, \"yyyyMMdd\"), \"1w\"), \"dd.MM.yyyy\")\n";
    for (head, event) in [
        ("source \"vx.a\"\n", json!({"d": "20261127"})),
        ("tool \"due\"\n", json!({"d": "20261127"})),
        ("api \"POST /due\"\n", json!({"request": {"body": {"d": "20261127"}}})),
        ("", json!({"d": "20261127"})),
    ] {
        let src = match head {
            "" => "invoke week(d: d)\nemit \"vx.o\", {due: due}\n".to_string(),
            head => format!("{head}{call}emit \"vx.o\", {{due: due}}\n"),
        };
        let ctx = run(&parse(&src).unwrap(), &event, &mut engine).unwrap();
        assert_eq!(ctx.emits[0].1["due"], "04.12.2026", "{src}");
    }
    // a service says its name and its line
    let src = "invoke due(day: d)\n";
    let failed = run(&parse(src).unwrap(), &json!({"d": "2026-11-27"}), &mut engine).err().unwrap();
    assert!(
        failed.contains("service due, line 2: later: \"2026-11-27\": a day holds no hour"),
        "{failed}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_catch_takes_a_text_that_is_no_date() {
    let src = "try:\n  at = time(word)\n  emit \"vx.o\", {at: at}\ncatch e:\n  emit \"vx.bad\", {why: e}\nend\n";
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    let ctx = run(&parse(src).unwrap(), &event(), &mut engine).unwrap();
    assert_eq!(ctx.emits[0].0, "vx.bad");
    assert!(ctx.emits[0].1["why"].to_string().contains("it is no time as"), "{:?}", ctx.emits[0].1);
}

/// What a call reads counts, so that a long text read over and over ends the
/// run.
#[test]
fn a_call_walks_what_it_reads() {
    let long = json!("x".repeat(1 << 20));
    let spent = |name: &str| {
        let mut meter = crate::budget::Meter::start(u64::MAX);
        let before = meter.spent();
        super::dated::charge(name, &[&long, &long], &mut meter).unwrap();
        meter.spent() - before
    };
    for name in super::dated::NAMES {
        assert!(spent(name) >= 2048, "{name}: {}", spent(name));
    }
    let src = "x = event.long\nfor i in event.times:\n  y = slice(x, 0, 1)\nend\n";
    let event = json!({"long": "x".repeat(1 << 20), "times": vec![1; 20_000]});
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    let failed = run(&parse(src).unwrap(), &event, &mut engine).err().unwrap();
    assert!(failed.contains("steps"), "{failed}");
}

/// A whole flow, and all that it emits: the same at each run of it.
#[test]
fn an_order_goes_out_in_the_dates_and_amounts_of_the_next_system() {
    let src = "source \"vx.orders\"\n\
               SHOP = \"Europe/Paris\"\n\
               TERMS = \"30 days\"\n\
               ordered = time(event.ordered, \"dd/MM/yyyy HH:mm\", SHOP)\n\
               due = later(format(ordered, \"yyyy-MM-dd\", SHOP), TERMS)\n\
               emit \"vx.billing\", {\n\
               \x20 ordered: ordered,\n\
               \x20 day: format(ordered, \"yyyyMMdd\", SHOP),\n\
               \x20 due: due,\n\
               \x20 remind: format(earlier(due, \"1w\"), \"EEE d MMM yyyy\"),\n\
               \x20 line: slice(event.ref, 0, 3) + format(event.qty, \"000000\"),\n\
               \x20 total: replace(format(event.total, \"0.00\"), \".\", \",\")\n\
               }\n";
    let event = json!({"ordered": "27/11/2026 00:30", "ref": "ORD-77", "qty": 42, "total": 1234.5});
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    let prog = parse(src).unwrap();
    for _ in 0..2 {
        let ctx = run(&prog, &event, &mut engine).unwrap();
        assert_eq!(
            ctx.emits[0].1,
            json!({
                "ordered": "2026-11-26T23:30:00.000Z",
                "day": "20261127",
                "due": "2026-12-27",
                "remind": "Sun 20 Dec 2026",
                "line": "ORD000042",
                "total": "1234,50",
            })
        );
    }
}
