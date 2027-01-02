use serde_json::{json, Value};

use super::records::{text, Cut, Part, Rules};
use crate::vjs::charsets::{decode, encode, Charset};
use crate::vjs::{parse, run, Engine};

/// A number of each step, the same at each run.
struct Drawn(u64);

impl Drawn {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) as usize) % n
    }
}

/// The event of a part, as a source would write it.
fn event(number: u64, last: bool, first_record: u64, body: &str) -> usize {
    let event = json!({"name": "é \"a\".csv", "size": 12, "modified": "2027-01-02T03:04:05.006Z",
        "part": number, "last": last, "first_record": first_record, "body": body});
    serde_json::to_vec(&event).unwrap().len()
}

fn rules() -> Rules {
    let frame = event(0, false, 0, "") - 2;
    Rules { most: 2, header: true, quotes: true, separator: ';', charset: Charset::Utf8, frame, room: 1 << 20 }
}

/// The parts of a file that is given in windows of the lengths of `windows`,
/// taken in turn, and the header.
fn cut_from(mut cut: Cut, bytes: &[u8], windows: &mut dyn FnMut() -> usize) -> Result<(Vec<Part>, Vec<u8>), String> {
    let mut parts = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        let window = &bytes[at..bytes.len().min(at + windows())];
        let (read, part) = cut.feed(window)?;
        assert!(read == window.len() || part.is_some());
        at += read;
        // what a part to come holds is not behind what was let go
        assert!(part.is_none_or(|part| cut.held_from() == part.end));
        parts.extend(part);
    }
    let (closed, last) = cut.end()?;
    let head = cut.head().to_vec();
    parts.extend(closed);
    parts.push(last);
    Ok((parts, head))
}

fn cut_by(rules: Rules, bytes: &[u8], window: usize) -> Result<(Vec<Part>, Vec<u8>), String> {
    cut_from(Cut::new(rules)?, bytes, &mut || window)
}

/// The text of each part, header included, by windows of each length and whole.
fn texts(rules: Rules, bytes: &[u8]) -> Result<Vec<String>, String> {
    let whole = cut_by(rules, bytes, usize::MAX >> 1);
    for window in 1..=bytes.len() {
        assert_eq!(cut_by(rules, bytes, window), whole, "windows of {window} of {bytes:?}");
        // one edge alone, at each place
        let mut first = Some(window);
        let edged = Cut::new(rules).and_then(|cut| cut_from(cut, bytes, &mut || first.take().unwrap_or(1 << 30)));
        assert_eq!(edged.map(|(parts, _)| parts), whole.clone().map(|(parts, _)| parts), "an edge at {window}");
    }
    let (parts, head) = whole?;
    Ok(parts
        .iter()
        .map(|part| {
            let body = text(&head, &bytes[part.begin as usize..part.end as usize], rules.charset).unwrap();
            assert_eq!(part.length, event(part.number, false, part.first_record, &body), "{part:?} {body:?}");
            assert!(part.length <= rules.room);
            body
        })
        .collect())
}

fn counts(rules: Rules, bytes: &[u8]) -> Vec<(u64, u64, u64)> {
    let (parts, _) = cut_by(rules, bytes, 3).unwrap();
    parts.iter().map(|part| (part.number, part.records, part.first_record)).collect()
}

#[test]
fn a_part_is_closed_at_its_records_and_the_header_stands_before_each() {
    let file = b"a;b\n1;2\r\n3;4\n5;6\n7;8\n9;0\n";
    assert_eq!(texts(rules(), file).unwrap(), ["a;b\n1;2\r\n3;4\n", "a;b\n5;6\n7;8\n", "a;b\n9;0\n"]);
    assert_eq!(counts(rules(), file), [(1, 2, 1), (2, 2, 3), (3, 1, 5)]);
    // as many records as fill the parts: no part of nothing follows
    assert_eq!(counts(rules(), b"a\n1\n2\n"), [(1, 2, 1)]);
    // no header: the first record is one of them
    let headless = Rules { header: false, ..rules() };
    assert_eq!(texts(headless, b"1\n2\n3\n").unwrap(), ["1\n2\n", "3\n"]);
    // the last record needs no line end
    assert_eq!(texts(rules(), b"a\n1\n2\n3").unwrap(), ["a\n1\n2\n", "a\n3"]);
}

#[test]
fn a_file_of_no_record_is_one_part() {
    for (file, body) in [("", ""), ("a;b", "a;b"), ("a;b\r\n", "a;b\r\n"), ("\n\r\n", "\n\r\n"), ("\na\n\n", "\na\n\n")] {
        assert_eq!(texts(rules(), file.as_bytes()).unwrap(), [body], "{file:?}");
        assert_eq!(counts(rules(), file.as_bytes()), [(1, 0, 1)], "{file:?}");
    }
}

#[test]
fn an_empty_line_is_no_record_and_stays_with_what_is_before_it() {
    let file = b"\na\n\n1\n\r\n2\n\n\n3\n\n";
    assert_eq!(texts(rules(), file).unwrap(), ["\na\n\n1\n\r\n2\n\n\n", "\na\n3\n\n"]);
    assert_eq!(counts(rules(), file), [(1, 2, 1), (2, 1, 3)]);
}

#[test]
fn a_quote_opens_a_field_only_where_the_field_begins() {
    let one = Rules { most: 1, ..rules() };
    let parts = |file: &str| texts(one, file.as_bytes()).unwrap();
    assert_eq!(parts("h\n\"x\ny\";\"\r\"\nz\n"), ["h\n\"x\ny\";\"\r\"\n", "h\nz\n"]);
    assert_eq!(parts("h\n1;\"\n\"\"\n;\"\nz"), ["h\n1;\"\n\"\"\n;\"\n", "h\nz"]);
    // in the middle of a field it is a character
    assert_eq!(parts("h\n5\" pipe;a\"\nz\n"), ["h\n5\" pipe;a\"\n", "h\nz\n"]);
    assert_eq!(parts("h\n ;x \"\nz\n"), ["h\n ;x \"\n", "h\nz\n"]);
    // a header of two lines
    assert_eq!(parts("\"a\nb\";c\n1\n2\n"), ["\"a\nb\";c\n1\n", "\"a\nb\";c\n2\n"]);
    // a separator at the very end, a closing quote at the very end
    assert_eq!(parts("h\n1;"), ["h\n1;"]);
    assert_eq!(parts("h\n\"1\""), ["h\n\"1\""]);
    assert_eq!(parts("h\n\"1\";\"\"\r\nz\n"), ["h\n\"1\";\"\"\r\n", "h\nz\n"]);
}

#[test]
fn without_quotes_each_line_is_a_record() {
    let lines = Rules { most: 1, header: false, quotes: false, ..rules() };
    let parts = texts(lines, b"{\"a\":\"\n\"b\r c\n\r\n\r\r\nd\r").unwrap();
    assert_eq!(parts, ["{\"a\":\"\n", "\"b\r c\n\r\n", "\r\r\n", "d\r"]);
}

#[test]
fn a_separator_of_several_bytes_and_one_of_the_charset() {
    let one = Rules { most: 1, separator: '€', ..rules() };
    assert_eq!(texts(one, "h\na€\"\n\"€x\nz\n".as_bytes()).unwrap(), ["h\na€\"\n\"€x\n", "h\nz\n"]);
    assert_eq!(texts(one, "h\n\"a\"€\"\n\"\nz\n".as_bytes()).unwrap(), ["h\n\"a\"€\"\n\"\n", "h\nz\n"]);
    // one byte of the separator and no more is a text after the quote
    for cut_short in ["h\n\"a\"\u{2020}x\n", "h\n\"a\"\u{ac}\n"] {
        assert!(texts(one, cut_short.as_bytes()).unwrap_err().contains("a text follows a closing quote"));
    }
    // in iso-8859-15 it is one byte, and its character takes three
    let latin = Rules { charset: Charset::Latin9, ..one };
    assert_eq!(texts(latin, b"h\n1\xa4\"\n\"\n2\n").unwrap(), ["h\n1€\"\n\"\n", "h\n2\n"]);
}

#[test]
fn what_cannot_be_cut_by_is_refused_at_the_start() {
    for (charset, separator, why) in [
        (Charset::Latin1, '€', "iso-8859-1 has no character U+20AC, the separator"),
        (Charset::Utf16, ';', "a file in utf-16 cannot be cut"),
        (Charset::Utf16Le, ';', "a file in utf-16le cannot be cut"),
        (Charset::Utf16Be, ';', "a file in utf-16be cannot be cut"),
        (Charset::Utf8, '"', "the separator is one character, no quote and no line break"),
        (Charset::Utf8, '\n', "the separator is one character, no quote and no line break"),
        (Charset::Utf8, '\r', "the separator is one character, no quote and no line break"),
    ] {
        assert_eq!(Cut::new(Rules { charset, separator, ..rules() }).err().as_deref(), Some(why));
    }
}

/// What `read_csv` says of a text of so many columns, each line read as a row:
/// its rows, or why it reads none.
fn read_csv(body: &str, separator: char, width: usize) -> Result<Vec<Value>, String> {
    let separator = match separator {
        '\t' => "\\t".to_string(),
        other => other.to_string(),
    };
    let model: Vec<String> = (0..width).map(|n| format!("c{n}: \"string\"")).collect();
    let src = format!(
        "emit \"vx.t\", {{x: read_csv(event.t, {{{}}}, {{separator: \"{separator}\", header: false}})}}\n",
        model.join(", ")
    );
    let program = parse(&src)?;
    let mut engine = Engine::live(std::env::temp_dir(), "default".into());
    let ctx = run(&program, &json!({"t": body}), &mut engine)?;
    Ok(ctx.emits[0].1["x"].as_array().unwrap().clone())
}

#[test]
fn what_read_csv_refuses_is_refused_in_its_words_with_its_line() {
    for file in [
        "h;i\n1;2\n\"3;4\n5;6\n",
        "h;i\n\"1\n1\";\"2\n\n",
        "h;i\n\n\"1\"x;2\n",
        "h;i\n\"1\n\"x;2\n",
        "h;i\n1;\"2\"\"\n",
        "h;i\n1;2\r3;4\n",
        "h;i\n1;2\r",
        "h;i\n\"1\n\n\";2\r\r\n",
        "h;i\n\"1\"\r;2\n",
        "h;i\n\r;2\n",
        "h;i\n1;2\n\r",
        "h\r1\r2\r",
        "h;i\n\"1\"\r",
    ] {
        let theirs = read_csv(file, ';', 2).unwrap_err();
        let ours = texts(rules(), file.as_bytes()).unwrap_err();
        assert!(theirs.ends_with(&ours), "{file:?}: {theirs} / {ours}");
    }
}

#[test]
fn a_byte_that_the_charset_does_not_have_is_named_with_its_line() {
    for (charset, file, why) in [
        (Charset::Ascii, &b"h\n1\n\xe9\n"[..], "line 3: us-ascii has no byte 0xE9, here byte 5 of the file"),
        (Charset::Windows1252, b"h\n\"\n\x81\"\n", "line 3: windows-1252 has no byte 0x81, here byte 5 of the file"),
        (Charset::Utf8, b"h\n\xe9\n", "line 2: these bytes are no utf-8 from byte 3 of the file"),
        (Charset::Utf8, b"h\n\xe2\x82", "line 2: these bytes are no utf-8 from byte 3 of the file"),
        (Charset::Utf8, b"\xef\xbb", "line 1: these bytes are no utf-8 from byte 1 of the file"),
    ] {
        assert_eq!(texts(Rules { charset, ..rules() }, file).unwrap_err(), why, "{file:?}");
    }
}

/// Bytes drawn of those that begin, go on and break characters of utf-8.
#[test]
fn utf_8_is_told_as_the_standard_library_tells_it() {
    const BYTES: [u8; 22] = [
        b'a', b'\n', 0x80, 0x8F, 0x90, 0x9F, 0xA0, 0xBB, 0xBF, 0xC1, 0xC2, 0xDF, 0xE0, 0xE2, 0xED, 0xEF, 0xF0, 0xF1,
        0xF4, 0xF5, 0x82, 0xAC,
    ];
    let lines = Rules { header: false, quotes: false, most: 1000, ..rules() };
    let mut drawn = Drawn(11);
    let (mut passed, mut refused) = (0, 0);
    for _ in 0..40_000 {
        let file: Vec<u8> = (0..drawn.below(9)).map(|_| BYTES[drawn.below(BYTES.len())]).collect();
        let window = 1 + drawn.below(4);
        let got = cut_by(lines, &file, window).map(drop);
        match std::str::from_utf8(&file) {
            Ok(_) => {
                passed += 1;
                assert_eq!(got, Ok(()), "{file:?}");
            }
            Err(e) => {
                refused += 1;
                let at = e.valid_up_to();
                let line = 1 + file[..at].iter().filter(|byte| **byte == b'\n').count();
                let why = format!("line {line}: these bytes are no utf-8 from byte {} of the file", at + 1);
                assert_eq!(got, Err(why), "{file:?}");
            }
        }
    }
    assert!(passed > 1000 && refused > 1000, "{passed} {refused}");
}

#[test]
fn a_mark_at_the_start_of_the_file_is_left_out_and_nowhere_else() {
    let one = Rules { most: 1, ..rules() };
    assert_eq!(texts(one, "\u{feff}\"h\n\"\n1\n\u{feff}2\n".as_bytes()).unwrap(), ["\"h\n\"\n1\n", "\"h\n\"\n\u{feff}2\n"]);
    let headless = Rules { header: false, ..one };
    assert_eq!(texts(headless, "\u{feff}1\n\u{feff}2\n".as_bytes()).unwrap(), ["1\n", "\u{feff}2\n"]);
    assert_eq!(texts(headless, "\u{feff}".as_bytes()).unwrap(), [""]);
    // what begins as a mark does and is none
    assert_eq!(texts(headless, "\u{fefc}\n".as_bytes()).unwrap(), ["\u{fefc}\n"]);
    // in another charset these are three characters
    let latin = Rules { charset: Charset::Latin1, ..headless };
    assert_eq!(texts(latin, b"\xef\xbb\xbf1\n").unwrap(), ["ï»¿1\n"]);
}

#[test]
fn each_byte_of_a_charset_of_one_takes_in_json_what_serde_writes() {
    for charset in [Charset::Ascii, Charset::Latin1, Charset::Latin9, Charset::Windows1252] {
        let all = Rules { charset, header: false, quotes: false, most: 1000, ..rules() };
        let has: Vec<u8> = (0..=255u8)
            .filter(|byte| decode(&[*byte], charset, &mut |_| Ok(())).unwrap().is_ok())
            .collect();
        assert!(has.len() >= 128);
        let (parts, _) = cut_by(all, &has, 7).unwrap();
        let body = text(b"", &has, charset).unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].length, event(1, false, 1, &body), "{}", charset.name());
    }
}

#[test]
fn a_part_is_closed_where_one_more_record_would_not_fit_a_message() {
    let many = Rules { most: 1000, ..rules() };
    // room for the header and two records of a quote each, to the byte
    let two = event(1, false, 1, "h\n\"\"\n\"\"\n");
    let file = b"h\n\"\"\n\"\"\n\"\"\n";
    assert_eq!(texts(Rules { room: two, ..many }, file).unwrap(), ["h\n\"\"\n\"\"\n", "h\n\"\"\n"]);
    assert_eq!(texts(Rules { room: two - 1, ..many }, file).unwrap(), ["h\n\"\"\n"; 3]);
    // the digits of the numbers count: the tenth part has a byte more
    let lines = format!("h\n{}", "x\n".repeat(12));
    let room = event(1, false, 1, "h\nx\n");
    let why = texts(Rules { room, most: 1, ..many }, lines.as_bytes()).unwrap_err();
    assert_eq!(why, format!("line 11: no message of the bus takes record 10: alone it makes one of {} bytes, and {room} at most", room + 2));
}

#[test]
fn a_record_or_a_header_that_no_message_takes_is_refused_with_its_line() {
    let file = format!("h\n1\n\n\"{}\n\n\"\n3\n", "x".repeat(300));
    let body = format!("h\n\"{}\n\n\"\n", "x".repeat(300));
    let length = event(2, false, 2, &body);
    let why = texts(Rules { room: 250, ..rules() }, file.as_bytes()).unwrap_err();
    assert_eq!(why, format!("line 4: no message of the bus takes record 2: alone it makes one of {length} bytes, and 250 at most"));
    // one byte of room decides it
    assert_eq!(texts(Rules { room: length, ..rules() }, file.as_bytes()).unwrap().len(), 3);
    assert!(texts(Rules { room: length - 1, ..rules() }, file.as_bytes()).is_err());

    let header = format!("\n{}\n1\n", "h".repeat(300));
    let length = event(1, false, 1, &header[..header.len() - 2]);
    let why = texts(Rules { room: 250, ..rules() }, header.as_bytes()).unwrap_err();
    assert_eq!(why, format!("line 2: the header leaves no room: with it alone a message has {length} bytes, and 250 at most"));
    // it is not held past what a message takes
    let mut cut = Cut::new(Rules { room: 250, ..rules() }).unwrap();
    cut.feed(&vec![b'h'; 100_000]).unwrap();
    assert!(cut.head().is_empty() && cut.end().is_err());
    // empty lines alone, more than a message takes
    assert!(texts(Rules { room: 250, ..rules() }, "\n".repeat(200).as_bytes()).unwrap_err().contains("leaves no room"));
}

/// Empty lines that a message does not take with what is before them begin the
/// next part, and none is lost.
#[test]
fn empty_lines_that_do_not_fit_begin_the_next_part() {
    let room = event(1, false, 1, "h\n1\n\n\n");
    let narrow = Rules { most: 1000, room, ..rules() };
    assert_eq!(texts(narrow, b"h\n1\n\n\n\n\n\n\n2\n").unwrap(), ["h\n1\n\n\n", "h\n\n\n\n", "h\n\n2\n"]);
    // a last part of empty lines alone
    assert_eq!(texts(narrow, b"h\n1\n\n\n\n").unwrap(), ["h\n1\n\n\n", "h\n\n"]);
    assert_eq!(counts(narrow, b"h\n1\n\n\n\n"), [(1, 1, 1), (2, 0, 2)]);
}

#[test]
fn a_cut_goes_on_from_the_end_of_any_part() {
    let file = "\u{feff}h;i\n1;\"a\nb\"\n\n2;é\r\n3;c\n\n\n4;d\n5;€\n6;f".as_bytes();
    for rules in [Rules { most: 1, ..rules() }, rules(), Rules { most: 9, room: event(1, false, 1, "h;i\n1;\"a\nb\"\n\n"), ..rules() }] {
        let (parts, head) = cut_by(rules, file, 5).unwrap();
        assert!(parts.len() > 2);
        let mut records = 0;
        for (nth, part) in parts[..parts.len() - 1].iter().enumerate() {
            records += part.records;
            let cut = Cut::resume(rules, &head, part.end, part.number, records).unwrap();
            assert_eq!(cut.head(), head);
            assert_eq!(cut.held_from(), part.end);
            let (rest, _) = cut_from(cut, &file[part.end as usize..], &mut || 2).unwrap();
            assert_eq!(rest, parts[nth + 1..], "from part {}", part.number);
        }
    }
}

/// A file of rows of one width, as its header and its records, and what it was
/// drawn with.
struct Drawing {
    rules: Rules,
    text: String,
    width: usize,
}

fn drawing(drawn: &mut Drawn) -> Drawing {
    let charset = [Charset::Utf8, Charset::Ascii, Charset::Latin1, Charset::Latin9, Charset::Windows1252][drawn.below(5)];
    let quotes = drawn.below(4) > 0;
    let mut separators = vec![',', ';', '\t', '|'];
    let mut characters = vec!['a', 'b', ' ', '0', '\\', '/', '\u{1}', '\u{8}', '\u{c}', '\u{1f}', '\u{7f}', '\t', ';', ',', '|'];
    if charset != Charset::Ascii {
        characters.extend(['é', 'ÿ', 'ï']);
    }
    if !matches!(charset, Charset::Ascii | Charset::Latin1) {
        characters.extend(['€', 'Š']);
        separators.push('€');
    }
    if charset == Charset::Utf8 {
        characters.extend(['𝄞', '\u{feff}', '\u{2028}', '→']);
        separators.extend(['→', '𝄞']);
    }
    let separator = separators[drawn.below(separators.len())];
    let width = 2 + drawn.below(3);
    let header = drawn.below(3) > 0;
    let mut out = String::new();
    if drawn.below(4) == 0 && charset == Charset::Utf8 {
        out.push('\u{feff}');
    }
    let rows = drawn.below(14);
    for row in 0..rows {
        while drawn.below(5) == 0 {
            out.push_str(["\n", "\r\n"][drawn.below(2)]);
        }
        for column in 0..width {
            if column > 0 {
                out.push(separator);
            }
            let quoted = quotes && drawn.below(3) == 0;
            let mut field = String::new();
            for _ in 0..drawn.below(5) {
                let c = match drawn.below(8) {
                    0 if quoted => '\n',
                    1 if quoted => separator,
                    2 if quoted => '\r',
                    3 if quoted => '"',
                    4 if !field.is_empty() => '"',
                    _ => characters[drawn.below(characters.len())],
                };
                if c != separator || quoted {
                    field.push(c);
                }
            }
            // a mark would be read as one at the start of the file
            if row == 0 && column == 0 {
                field = field.trim_start_matches('\u{feff}').trim_start_matches('"').to_string();
            }
            if quoted {
                out.push('"');
                out.push_str(&field.replace('"', "\"\""));
                out.push('"');
            } else {
                out.push_str(&field);
            }
        }
        // a last line may have no end
        if row + 1 < rows || drawn.below(3) > 0 {
            out.push_str(["\n", "\r\n"][drawn.below(2)]);
        }
    }
    let rules = Rules { most: 1 + drawn.below(6) as u64, header, quotes, separator, charset, ..rules() };
    Drawing { rules, text: out, width }
}

/// Each record and each empty line of the parts that hold a record each, and
/// whether it is a record.
fn lines_of(bytes: &[u8], parts: &[Part]) -> Vec<(u64, u64, bool)> {
    let mut lines = Vec::new();
    for part in parts {
        let (mut begin, mut end) = (part.begin as usize, part.end as usize);
        // empty lines stand before the first record alone
        while bytes[begin..end].starts_with(b"\n") || bytes[begin..end].starts_with(b"\r\n") {
            let length = if bytes[begin] == b'\n' { 1 } else { 2 };
            lines.push((begin as u64, (begin + length) as u64, false));
            begin += length;
        }
        let mut after = Vec::new();
        while let Some(before) = bytes[begin..end].strip_suffix(b"\n") {
            let before = before.strip_suffix(b"\r").unwrap_or(before);
            if !before.ends_with(b"\n") {
                break;
            }
            after.push(((begin + before.len()) as u64, end as u64, false));
            end = begin + before.len();
        }
        if part.records == 1 {
            lines.push((begin as u64, end as u64, true));
        }
        lines.extend(after.into_iter().rev());
    }
    lines
}

/// The parts together are the file, each part read by `read_csv` gives its
/// rows of the whole, a part holds all the records that it may, and the
/// windows change nothing.
#[test]
fn drawn_files_are_cut_into_what_read_csv_reads_of_the_whole() {
    let mut drawn = Drawn(5);
    let (mut several, mut narrow_ones) = (0, 0);
    for round in 0..6_000 {
        let Drawing { mut rules, text: source, width } = drawing(&mut drawn);
        let bytes = encode(&source, rules.charset, &mut |_| Ok(())).unwrap().unwrap();
        let mark = if source.starts_with('\u{feff}') { 3 } else { 0 };
        let at = format!("round {round}: {source:?} {:?} header {} quotes {}", rules.separator, rules.header, rules.quotes);
        // each record alone, with the empty lines after it
        let (records, head) = cut_by(Rules { most: 1, ..rules }, &bytes, 1 << 20).expect(&at);
        let of = |from: u64, to: u64| text(&head, &bytes[from as usize..to as usize], rules.charset).unwrap();
        if drawn.below(2) == 0 {
            let largest = records.iter().map(|part| part.length).max().unwrap();
            rules.room = largest + drawn.below(60);
            narrow_ones += 1;
        }

        // as many records to a part as `most` and the room let, by serde_json,
        // line by line
        let mut expected: Vec<(u64, u64, u64)> = Vec::new();
        let mut first = 1;
        for (begin, end, record) in lines_of(&bytes, &records) {
            let number = expected.len() as u64;
            let joins = expected.last().is_some_and(|&(from, _, count)| {
                let full = record && count == rules.most;
                !full && event(number, false, first - count, &of(from, end)) <= rules.room
            });
            match expected.last_mut() {
                Some(part) if joins => *part = (part.0, end, part.2 + u64::from(record)),
                _ => expected.push((begin, end, u64::from(record))),
            }
            first += u64::from(record);
        }
        if expected.is_empty() {
            expected.push((records[0].begin, records[0].end, 0));
        }

        let mut lengths = Drawn(drawn.below(1 << 30) as u64);
        let longest = 1 + drawn.below(9);
        let (mut parts, _) = cut_from(Cut::new(rules).expect(&at), &bytes, &mut || 1 + lengths.below(longest)).expect(&at);
        for window in [1, 1 << 20] {
            assert_eq!(cut_by(rules, &bytes, window).expect(&at).0, parts, "{at}");
        }
        assert_eq!(parts.iter().map(|part| (part.begin, part.end, part.records)).collect::<Vec<_>>(), expected, "{at}");
        several += usize::from(parts.len() > 1);

        // together they are the file, the header aside
        let mut together = head.clone();
        let mut seen = 0;
        for (nth, part) in parts.iter_mut().enumerate() {
            assert_eq!((part.number, part.first_record), (nth as u64 + 1, seen + 1), "{at}");
            seen += part.records;
            together.extend(&bytes[part.begin as usize..part.end as usize]);
            let body = of(part.begin, part.end);
            assert_eq!(part.length, event(part.number, false, part.first_record, &body), "{at}");
        }
        assert_eq!(together, bytes[mark..], "{at}");

        let whole = decode(&bytes, rules.charset, &mut |_| Ok(())).unwrap().map_err(drop).unwrap();
        if !rules.quotes {
            let lines = |body: &str| -> Vec<String> {
                let lines = body.split_inclusive('\n').map(|line| match line.strip_suffix('\n') {
                    Some(line) => line.strip_suffix('\r').unwrap_or(line),
                    None => line,
                });
                lines.filter(|line| !line.is_empty()).map(str::to_string).collect()
            };
            let header = if head.is_empty() { 0 } else { 1 };
            let read: Vec<String> = parts.iter().flat_map(|part| lines(&of(part.begin, part.end)).split_off(header)).collect();
            let mut all = lines(&whole);
            assert_eq!(read, all.split_off(header.min(all.len())), "{at}");
            assert_eq!(read.len() as u64, seen, "{at}");
            continue;
        }
        // `read_csv` leaves out one mark at the start of a text: it is given one,
        // so that the mark that a part begins with stays, as the file has it
        let rows_of = |body: &str| read_csv(&format!("\u{feff}{body}"), rules.separator, width).expect(&at);
        // the header's line is read as a row, of the file and of each part
        let rows = rows_of(&whole);
        let header = usize::from(!head.is_empty());
        let mut read = Vec::new();
        for part in &parts {
            let of_part = rows_of(&of(part.begin, part.end)).split_off(header);
            assert_eq!(of_part.len() as u64, part.records, "{at}");
            read.extend(of_part);
        }
        assert_eq!(read, rows[header.min(rows.len())..], "{at}");
        assert_eq!(read.len() as u64, seen, "{at}");
    }
    assert!(several > 2000 && narrow_ones > 2000, "{several} {narrow_ones}");
}
