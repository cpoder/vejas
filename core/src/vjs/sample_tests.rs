use super::*;

/// The model and the notes of a sample written here, in UTF-8.
fn drawn(sample: &str) -> (String, String) {
    let drawn = model_of(sample.as_bytes(), None).unwrap_or_else(|why| panic!("{sample:?}: {why}"));
    (drawn.model, drawn.notes)
}

fn refused(sample: &[u8], charset: Option<&str>) -> String {
    model_of(sample, charset).expect_err(&String::from_utf8_lossy(sample))
}

fn once(paths: &[&str]) -> String {
    match paths {
        [] => format!("{KINDS}\n"),
        _ => format!("{ONCE}\n{}{KINDS}\n", paths.iter().map(|p| format!("  {p}\n")).collect::<String>()),
    }
}

#[test]
fn the_model_of_an_order() {
    let sample = r#"<?xml version="1.0"?>
<o:order xmlns:o="http://example.com/orders" id="7">
  <customer>Ada</customer>
  <lines>
    <line sku="A1"><qty>2</qty><price currency="EUR">9.50</price></line>
    <line sku="B2"><qty>1</qty><price currency="EUR">3</price></line>
  </lines>
</o:order>"#;
    let model = r##"MODEL = {
  "o:order": {
    "@xmlns:o": "http://example.com/orders",
    "@id": "string",
    customer: "string",
    lines: {
      line: [{
        "@sku": "string",
        qty: "string",
        price: {"@currency": "string", "#text": "string"}
      }]
    }
  }
}
"##;
    let paths = ["o:order.customer", "o:order.lines", "o:order.lines.line.qty", "o:order.lines.line.price"];
    assert_eq!(drawn(sample), (model.into(), once(&paths)));
}

#[test]
fn what_each_xml_sample_gives() {
    for (sample, model, paths) in [
        ("<a/>", r#""string""#, &[][..]),
        ("<a>x</a>", r#""string""#, &[]),
        // the union of the occurrences, in the order each part first appears,
        // and a list once any one element holds two
        (
            "<r><a x='1'><b/></a><a y='2'><c/><b/><b/></a><a><b/></a></r>",
            "{\n    a: [{\n      \"@x\": \"string\",\n      b: [\"string\"],\n      \"@y\": \"string\",\n      c: \"string\"\n    }]\n  }",
            &["r.a.c"],
        ),
        // once in each of two parents is not a list
        ("<r><p><q/></p><p><q/></p></r>", "{\n    p: [{q: \"string\"}]\n  }", &["r.p.q"]),
        // a text is a part of a document alone
        ("<r><a>5</a><a u='e'>6</a></r>", "{\n    a: [{\"#text\": \"string\", \"@u\": \"string\"}]\n  }", &[]),
        ("<r><a>  </a><b u='e'> </b></r>", "{\n    a: \"string\",\n    b: {\"@u\": \"string\"}\n  }", &["r.a", "r.b"]),
        // a name with a prefix is one by its namespace, and one without by
        // its local name
        (
            "<r xmlns:p='u' xmlns:q='u'><p:a/><q:a/><a/></r>",
            "{\n    \"@xmlns:p\": \"u\",\n    \"@xmlns:q\": \"u\",\n    \"p:a\": [\"string\"],\n    a: \"string\"\n  }",
            &["r.a"],
        ),
        (
            "<r xmlns:p='u' xmlns:q='u' p:i='1'><c q:i='2'/></r>",
            "{\n    \"@xmlns:p\": \"u\",\n    \"@xmlns:q\": \"u\",\n    \"@p:i\": \"string\",\n    c: {\"@q:i\": \"string\"}\n  }",
            &["r.c"],
        ),
        // nil teaches the name alone
        (
            "<r xmlns:i='http://www.w3.org/2001/XMLSchema-instance'><a i:nil='true' u='1'/></r>",
            "{\"@xmlns:i\": \"http://www.w3.org/2001/XMLSchema-instance\", a: \"string\"}",
            &["r.a"],
        ),
        (
            "<r><a i:nil='1' xmlns:i='http://www.w3.org/2001/XMLSchema-instance'/><a i:nil='false' xmlns:i='http://www.w3.org/2001/XMLSchema-instance'>x</a></r>",
            "{\n    a: [\"string\"]\n  }",
            &[],
        ),
        // the declaration that an element with nothing in it needs for its
        // name is kept, and one that it does not need is not
        ("<r xmlns='u'><a xmlns='u' xmlns:z='v'/></r>", "{\"@xmlns\": \"u\", a: \"string\"}", &["r.a"]),
        ("<r><p:a xmlns:p='u'>x</p:a></r>", "{\n    \"p:a\": {\"@xmlns:p\": \"u\", \"#text\": \"string\"}\n  }", &["r.p:a"]),
        ("<r><a xmlns='u'/></r>", "{\n    a: {\"@xmlns\": \"u\"}\n  }", &["r.a"]),
        ("<r xml:lang='en'><end for='1'/></r>", "{\n    \"@xml:lang\": \"string\",\n    end: {\"@for\": \"string\"}\n  }", &["r.end"]),
        ("<r><é a.b='1' x-y='2' _u='3'/></r>", "{\n    \"é\": {\n      \"@a.b\": \"string\",\n      \"@x-y\": \"string\",\n      \"@_u\": \"string\"\n    }\n  }", &["r.é"]),
    ] {
        // a root that is a kind alone stands on one line
        let whole = match model {
            STRING => format!("MODEL = {{a: {model}}}\n"),
            _ => format!("MODEL = {{\n  r: {model}\n}}\n"),
        };
        assert_eq!(drawn(sample), (whole, once(paths)), "{sample}");
    }
}

#[test]
fn what_each_csv_sample_gives() {
    let call = |separator: &str| format!("{KINDS}\nRead it with: read_csv(text, MODEL, {{separator: {separator}}})\n");
    let two = "MODEL = {\n  id: \"string\",\n  name: \"string\"\n}\n";
    for (sample, model, notes) in [
        ("id,name\n1,Ada\n", two, once(&[])),
        ("\u{feff}\r\nid;name\r\n1;Ada\r\n", two, call("\";\"")),
        ("id\tname\n1\ta,b,c\n", two, call("\"\\t\"")),
        ("id|name", two, call("\"|\"")),
        // what stands between quotes counts for no separator
        ("\"a;b;c\",end,\"x \"\"y\"\"\"\n", "MODEL = {\n  \"a;b;c\": \"string\",\n  end: \"string\",\n  \"x \\\"y\\\"\": \"string\"\n}\n", once(&[])),
        ("5\";b;c\n", "MODEL = {\n  \"5\\\"\": \"string\",\n  b: \"string\",\n  c: \"string\"\n}\n", call("\";\"")),
        // nor does one that the lines after it do not have
        ("name, first name;city\nAda;Paris\n", "MODEL = {\n  \"name, first name\": \"string\",\n  city: \"string\"\n}\n", call("\";\"")),
        ("\"a;b\"\nx\n", "MODEL = {\n  \"a;b\": \"string\"\n}\n", call("\",\"")),
        ("password,\"a\nb\\{c}\",\n", "MODEL = {\n  password: \"string\",\n  \"a\\nb\\\\{c}\": \"string\",\n  \"\": \"string\"\n}\n", once(&[])),
    ] {
        assert_eq!(drawn(sample), (model.to_string(), notes), "{sample:?}");
    }
}

#[test]
fn what_is_refused() {
    let deep = format!("{}{}", "<a>".repeat(100_000), "</a>".repeat(100_000));
    // lists in lists: the model counts two levels for each
    let nested = (0..40).fold("<a/>".to_string(), |held, _| format!("<a>{held}<a/></a>"));
    for (sample, why) in [
        ("", "the file is empty"),
        (" \r\n\t", "the file is empty"),
        ("\u{feff}\n", "the file is empty"),
        (" {\"a\": 1}", "this is JSON, which a flow reads as it is: it takes no model"),
        ("[1]", "this is JSON, which a flow reads as it is: it takes no model"),
        ("<a>\n<b></a>", "line 2: </`a`> closes `b`"),
        ("<!DOCTYPE a><a/>", "line 1: a document type is not read"),
        (
            "<r xmlns:i='http://www.w3.org/2001/XMLSchema-instance'><a i:nil='true'>x</a></r>",
            "line 1, `r.a`: `xsi:nil` is true, and the element holds something",
        ),
        (
            "<r><a><b xmlns:p='u' p:x='1'/></a>\n<a><b xmlns:p='v' p:x='1'/></a></r>",
            "line 2, `r.a.b`: the prefix `p` is declared with two addresses: that model is written by hand",
        ),
        (
            "<r><a xmlns='u' x='1'/><a xmlns='v' x='1'/></r>",
            "line 1, `r.a`: the default namespace is declared with two addresses: that model is written by hand",
        ),
        (
            "<r><p:a xmlns:p='u'/><p:a xmlns:p='v'/></r>",
            "line 1, `r.p:a`: one name stands for two namespaces: that model is written by hand",
        ),
        // a flow would write them all in one namespace
        (
            "<r><a/><a xmlns='u'/></r>",
            "line 1, `r.a`: one name stands for two namespaces: that model is written by hand",
        ),
        (
            "<r><a><b/></a>\n<a xmlns='u'><b xmlns=''/></a></r>",
            "line 2, `r.a`: one name stands for two namespaces: that model is written by hand",
        ),
        // what one occurrence declares would stand for the others in the model
        (
            "<r xmlns:p='u'><q:a xmlns:q='w' xmlns:p='v'><b/></q:a><q:a xmlns:q='w'><p:c/></q:a></r>",
            "`r.q:a.p:c`: the prefix `p` is declared with two addresses: that model is written by hand",
        ),
        (
            "<r xmlns:p='u'><a xmlns:p='v'><b/></a><a p:i='1'/></r>",
            "`r.a.@p:i`: the prefix `p` is declared with two addresses: that model is written by hand",
        ),
        (
            "<r><p:a xmlns:p='w' xmlns='u'><p:c/></p:a><p:a xmlns:p='w'><b/></p:a></r>",
            "`r.p:a.b`: the default namespace is declared with two addresses: that model is written by hand",
        ),
        (&deep, "line 1: the elements nest more than 64 deep, which the model of a flow cannot"),
        ("id,id\n", "line 1: the column `id` comes twice"),
        ("a,b;c\n1\n", "a flow cannot read this sample with its model: read_csv: line 2 has 1 field, and line 1 has 2"),
        ("a,b\n1,2\n3\n", "a flow cannot read this sample with its model: read_csv: line 3 has 1 field, and line 1 has 2"),
    ] {
        assert_eq!(refused(sample.as_bytes(), None), why, "{:.80}", sample);
    }
    // what the loading of a flow refuses
    for sample in [&nested[..], "<r xmlns='u' xmlns:p='u'><p:a/><a/></r>"] {
        let why = refused(sample.as_bytes(), None);
        assert!(why.starts_with("a flow cannot load the model of this sample: "), "{why}");
    }
}

#[test]
fn the_bytes_are_read_in_the_encoding_that_is_said() {
    let latin = b"<?xml version='1.0' encoding='ISO-8859-1'?><\xe9/>";
    let model = "MODEL = {\"é\": \"string\"}\n";
    assert_eq!(model_of(latin, None).unwrap().model, model);
    assert_eq!(model_of(b"<\xe9/>", Some("latin-none")).unwrap_err(), "\"latin-none\" is no encoding that it knows");
    assert_eq!(model_of(b"<\xe9/>", Some("windows-1252")).unwrap().model, model);
    let say = ": say the encoding of the file with --charset <name>";
    assert_eq!(refused(b"<\xe9/>", None), format!("these bytes are no utf-8 from byte 2{say}"));
    assert_eq!(refused(b"a,\xe9\n", None), format!("these bytes are no utf-8 from byte 3{say}"));
    assert_eq!(refused(b"a\xe9", Some("us-ascii")), format!("us-ascii has no byte 0xE9, here byte 2{say}"));
    assert_eq!(
        refused(b"<?xml version='1.0' encoding='koi8-r'?><a/>", None),
        "its declaration says \"koi8-r\", no encoding that it knows: say one with --charset <name>"
    );
    let wide = |little: bool, mark: bool| {
        let text = format!("{}<a/>", if mark { "\u{feff}" } else { "" });
        text.encode_utf16()
            .flat_map(|unit| if little { unit.to_le_bytes() } else { unit.to_be_bytes() })
            .collect::<Vec<u8>>()
    };
    for (little, mark) in [(true, true), (false, true), (true, false), (false, false)] {
        assert_eq!(model_of(&wide(little, mark), None).unwrap().model, "MODEL = {a: \"string\"}\n");
    }
    assert_eq!(model_of(b"\xef\xbb\xbf<a/>", None).unwrap().model, "MODEL = {a: \"string\"}\n");
}

#[test]
fn a_key_is_bare_when_the_language_takes_it_so() {
    let names = ["a", "_u", "end", "for", "true", "null", "emit", "try", "a1", "é", "a.b", "x-y", "1a", "", " a", "a b",
                 "a#b", "f\"x\"", "\u{feff}a", "a\u{1}\r\n\t\"\\{}"];
    for name in names {
        let written = key(name);
        let flow = format!("X = {{{written}: 1}}\nemit \"vx.a\", {{x: X}}\n");
        let prog = parse(&flow).unwrap_or_else(|why| panic!("{name:?}: {why}"));
        let mut engine = Engine::shadow(".".into(), "default".into());
        let ran = run(&prog, &json!({}), &mut engine).unwrap();
        let held = ran.emits[0].1["x"].as_object().unwrap();
        assert_eq!(held.keys().collect::<Vec<_>>(), [name], "{written}");
    }
    assert_eq!(["end", "a.b", "é"].map(key), ["end", "\"a.b\"", "\"é\""]);
}

/// The documents drawn for `read_xml` that it reads: the model of each is
/// loaded and reads it, and what is read is read again once written. Their
/// own model named a part of them, so some hold what no model of all their
/// parts says, and one is nil at its root, which `write_xml` has no root to
/// write for.
#[test]
fn the_model_of_a_drawn_document_writes_what_it_reads() {
    const OTHERWISE: [&str; 3] =
        ["one name stands for two namespaces", "`xsi:nil` is true, and the element holds", "there is no root to write"];
    let (mut read, mut otherwise, mut differ) = (0, [0; 3], Vec::new());
    for line in include_str!("xml_drawn.jsonl").lines() {
        let case: Value = serde_json::from_str(line).unwrap();
        if case.get("value").is_none() {
            continue;
        }
        let text = case["text"].as_str().unwrap();
        let again = model_of(text.as_bytes(), Some("utf-8")).and_then(|drawn| {
            let call = "read_xml(event.text, MODEL)";
            let first = read_with(&drawn.model, call, text)?;
            let call = "read_xml(write_xml(read_xml(event.text, MODEL), MODEL), MODEL)";
            Ok((first, read_with(&drawn.model, call, text)?, drawn.model))
        });
        match again {
            Ok((first, second, _)) if first == second => read += 1,
            Ok((first, second, model)) => differ.push(format!("{text:?}\n{model}{first}\n{second}")),
            Err(why) => match OTHERWISE.iter().position(|known| why.contains(known)) {
                Some(known) => otherwise[known] += 1,
                None => differ.push(format!("{text:?}\n{why}")),
            },
        }
    }
    assert!(differ.is_empty(), "{read} held, {} did not:\n{}", differ.len(), differ.join("\n\n"));
    assert_eq!((read, otherwise), (126, [2, 1, 1]));
}
