use super::*;

use crate::vjs;

/// A project in a folder of its own, with the files given.
fn project(name: &str, files: &[(&str, &str)]) -> PathBuf {
    let root = std::env::temp_dir().join(format!("vejas-configured-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    for (rel, text) in files {
        let path = root.join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    root
}

fn variables(set: &[(&str, &str)]) -> BTreeMap<String, String> {
    set.iter().map(|(name, value)| (name.to_string(), value.to_string())).collect()
}

fn table(root: &Path, set: Option<&str>, given: &[(&str, &str)]) -> Arc<Table> {
    Arc::new(Table::of(root, set, variables(given)))
}

const PROD: &str = r#"{"erp": {"url": "https://prod", "port": 443, "sites": ["a"], "off": null}}"#;
const DEFAULT: &str = r#"{"erp": {"url": "https://test", "only": "default"}}"#;
const TEST: &str = r#"{"erp": {"only": "test"}}"#;

fn two(name: &str) -> PathBuf {
    let files = [("environments/prod.json", PROD), ("environments/default.json", DEFAULT), ("environments/test.json", TEST)];
    project(name, &files)
}

fn why(table: &Table, name: &str) -> String {
    table.value(name).expect_err(name)
}

#[test]
fn a_value_is_the_variable_then_the_chosen_file_and_nothing_under_it() {
    let root = two("order");
    let file = |value: Value| Ok((value, Origin::File("environments/prod.json".into())));
    let plain = table(&root, Some("prod"), &[]);
    assert_eq!(plain.value("erp/url"), file("https://prod".into()));
    assert_eq!(plain.value("erp/sites"), file(serde_json::json!(["a"])));
    // nothing of default.json stands behind
    assert_eq!(
        why(&plain, "erp/only"),
        "config(\"erp/only\") has no value in environments/prod.json (default.json and test.json give one)"
    );
    assert_eq!(why(&plain, "erp/off"), "config(\"erp/off\") has no value in environments/prod.json");
    assert_eq!(why(&plain, "erp/url/x"), "config(\"erp/url/x\") has no value in environments/prod.json");
    assert!(why(&plain, "erp url").contains("a name is letters"));
    // unset: default.json
    assert_eq!(table(&root, None, &[]).value("erp/url").unwrap().0, "https://test");
    assert_eq!(table(&root, Some(""), &[]).name(), "default");

    // the variable wins, and is read as the kind the file has
    let over = table(
        &root,
        Some("prod"),
        &[("VEJAS_CONFIG_ERP_URL", "9"), ("VEJAS_CONFIG_ERP_PORT", "8443"), ("VEJAS_CONFIG_ERP_SITES", "[\"b\"]"), ("VEJAS_CONFIG_NEW", "true")],
    );
    let of = |value: Value, variable: &str| Ok((value, Origin::Variable(variable.into())));
    assert_eq!(over.value("erp/url"), of("9".into(), "VEJAS_CONFIG_ERP_URL"));
    assert_eq!(over.value("erp/port"), of(8443.into(), "VEJAS_CONFIG_ERP_PORT"));
    assert_eq!(over.value("erp/sites"), of(serde_json::json!(["b"]), "VEJAS_CONFIG_ERP_SITES"));
    assert_eq!(over.value("new"), of("true".into(), "VEJAS_CONFIG_NEW"));
    for (text, name) in [("x", "erp/port"), ("\"8\"", "erp/port"), ("{}", "erp/sites")] {
        let variable = variable_of(name);
        let said = why(&table(&root, Some("prod"), &[(&variable, text)]), name);
        assert!(said.starts_with(&format!("{variable} is not a ")), "{said}");
        assert!(said.ends_with(&format!("which environments/prod.json has under {name}")), "{said}");
    }
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn a_file_that_is_not_there() {
    let root = two("absent");
    let given = [("VEJAS_CONFIG_ERP_URL", "u")];
    // one that is named gives nothing, a variable neither
    let chosen = table(&root, Some("prdo"), &given);
    let said = "environments/prdo.json is not there, and VEJAS_ENVIRONMENT names it (there are: default, prod, test)";
    assert_eq!(why(&chosen, "erp/url"), said);
    assert_eq!(chosen.unreadable().as_deref(), Some(said));
    // none is named: the variables give, and a missing name says the file
    let bare = project("bare", &[]);
    let none = table(&bare, None, &given);
    assert_eq!(none.value("erp/url").unwrap().0, "u");
    assert_eq!(why(&none, "erp/port"), "config(\"erp/port\") has no value: environments/default.json is not there");
    assert_eq!((none.unreadable(), table(&bare, None, &[]).said_at_start()), (None, None));
    let said = table(&root, Some("prod"), &[]).said_at_start();
    assert_eq!(said.as_deref(), Some("environment prod: 3 values, environments/prod.json"));
    let bad = table(&root, Some("../x"), &[]);
    assert!(why(&bad, "erp/url").contains("letters, digits"));
    std::fs::remove_dir_all(&root).unwrap();
    std::fs::remove_dir_all(&bare).unwrap();
}

#[test]
fn a_file_that_is_not_as_meant_is_refused_with_the_name() {
    let rows = [
        (r#"{"erp/url": "x"}"#, "the key \"erp/url\" holds a `/`"),
        (r#"{"erp": {"url": 1, "url": 2}}"#, "the key \"erp/url\" is written twice"),
        (r#"{"a": [{"b": 1, "b": 1}]}"#, "the key \"a/0/b\" is written twice"),
        (r#"{"erp": {"password": "Zk9-qq71x!"}}"#, "erp/password reads as a credential"),
        (r#"{"token": ["Zk9-qq71x!"]}"#, "token/0 reads as a credential"),
        (r#"{"tls": "-----BEGIN PRIVATE KEY-----"}"#, "tls reads as a credential"),
        ("[1]", "it holds one document"),
        ("{} {}", "invalid JSON"),
        ("{", "invalid JSON"),
    ];
    let bare = Table::of(Path::new("/nonexistent"), None, variables(&[]));
    for (text, says) in rows {
        let refused = bare.with_text("prod", text).err().expect(text);
        assert!(refused.starts_with("environments/prod.json: ") && refused.contains(says), "{text}: {refused}");
        assert!(!refused.contains("Zk9"), "{refused}");
        assert_eq!(crate::record::shown().text(&refused, false), refused);
    }
    // a plain word under such a name is a word of a configuration
    assert!(bare.with_text("prod", r#"{"auth": "basic", "token": "", "password_field": "password"}"#).is_ok());
    let secret = table(Path::new("/nonexistent"), None, &[("VEJAS_CONFIG_API_TOKEN", "Zk9-qq71x!")]);
    assert!(why(&secret, "api/token").starts_with("VEJAS_CONFIG_API_TOKEN: api/token reads as a credential"));
}

#[test]
fn a_reading_that_is_not_as_meant_leaves_the_former() {
    let root = two("former");
    let former = table(&root, Some("prod"), &[]);
    std::fs::write(root.join("environments/prod.json"), "{").unwrap();
    let (runs, said) = former.then(Table::of(&root, Some("prod"), variables(&[])));
    assert!(Arc::ptr_eq(&runs, &former) && said.unwrap().starts_with("environments/prod.json: invalid JSON"));
    std::fs::remove_file(root.join("environments/prod.json")).unwrap();
    let (runs, said) = former.then(Table::of(&root, Some("prod"), variables(&[])));
    assert!(Arc::ptr_eq(&runs, &former) && said.unwrap().contains("is not there"));
    std::fs::write(root.join("environments/prod.json"), r#"{"erp": {"url": "next"}}"#).unwrap();
    let (runs, said) = former.then(Table::of(&root, Some("prod"), variables(&[])));
    assert_eq!((runs.value("erp/url").unwrap().0, said), ("next".into(), None));
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn one_threads_table_is_not_another_s() {
    let root = two("threads");
    let (prod, default) = (table(&root, Some("prod"), &[]), table(&root, None, &[]));
    let url = || vjs::parse("URL = config(\"erp/url\")\n").map(|prog| prog.surface[0].value.clone());
    let both = std::sync::Barrier::new(2);
    std::thread::scope(|s| {
        let seen = [(&prod, "https://prod"), (&default, "https://test")].map(|(table, wanted)| {
            let (both, url) = (&both, &url);
            s.spawn(move || {
                under(table, || {
                    both.wait();
                    assert_eq!(url().unwrap(), wanted);
                })
            })
        });
        seen.map(|thread| thread.join().unwrap());
    });
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn a_constant_takes_its_value_from_the_environment() {
    let root = two("language");
    let prod = table(&root, Some("prod"), &[]);
    under(&prod, || {
        let src = "URL = config(\"erp/url\")\nHEADERS = {\"X-Site\": config(\"erp/sites\"), \"n\": [1, config(\"erp/port\")]}\n";
        let prog = vjs::parse(src).unwrap();
        assert_eq!(prog.surface[0].value, "https://prod");
        assert_eq!(prog.surface[1].value, serde_json::json!({"X-Site": ["a"], "n": [1, 443]}));
        let span = prog.surface[0].value_span;
        assert_eq!(&src[span.0..span.1], "config(\"erp/url\")");
        let read: Vec<(&str, String, &str)> =
            prog.configured.iter().map(|c| (c.constant.as_str(), c.at.join("."), c.name.as_str())).collect();
        let wanted = [("URL", "", "erp/url"), ("HEADERS", "X-Site", "erp/sites"), ("HEADERS", "n.1", "erp/port")];
        assert_eq!(read, wanted.map(|(c, at, name)| (c, at.to_string(), name)));

        // a name without a value is the file's error, at its line
        let refused = |src: &str| vjs::parse(src).err().expect(src);
        let missing = "line 2: config(\"erp/nope\") has no value in environments/prod.json";
        assert_eq!(refused("A = 1\nB = config(\"erp/nope\")\n"), missing);
        assert_eq!(refused("A = 1\nB = {k: [config(\"erp/nope\")]}\n"), missing);
        // anywhere else
        let place = "config(...) gives a constant its value: write URL = config(\"erp/url\")";
        for (line, src) in [
            (1, "url = config(\"erp/url\")\n"),
            (1, "URL = config(\"erp/url\") + \"/a\"\n"),
            (1, "URL = config(\"erp/nope\") + \"/a\"\n"),
            (1, "URL = config(name)\n"),
            (2, "source \"vx.a\"\nemit \"vx.b\", {u: config(\"erp/url\")}\n"),
            (1, "H = {a: config(\"erp/url\"), b: event.b}\n"),
        ] {
            let said = refused(src);
            assert!(said.starts_with(&format!("line {line}: {place}")), "{src}: {said}");
        }
        // what the environment gives is not written in the file
        let prog = vjs::parse("API_TOKEN = config(\"erp/url\")\nB = {token: config(\"erp/url\"), auth: \"x1y2z3-made\"}\n").unwrap();
        let written: Vec<String> = prog.written_texts().into_iter().map(|w| w.at).collect();
        assert_eq!(written, ["B.auth"]);
    });
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn a_model_that_the_environment_gives_is_read() {
    let root = project("model", &[("environments/default.json", r#"{"shape": {"id": "string"}}"#)]);
    under(&table(&root, None, &[]), || {
        vjs::parse("source \"vx.a\"\nEVENT = config(\"shape\")\n").unwrap();
        let prog = vjs::parse("source \"vx.a\"\nEVENT = {ref: config(\"shape\")}\n").unwrap();
        assert_eq!(prog.configured.len(), 1);
    });
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn an_edit_in_place_leaves_what_the_environment_gives() {
    let root = two("edit");
    let prod = table(&root, Some("prod"), &[]);
    under(&prod, || {
        let src = "ERP_URL = config(\"erp/url\")\nT = {a: config(\"erp/port\"), b: 2}\n";
        let set = |name: &str, key: Option<&str>| vjs::set_literal(src, name, key, &serde_json::json!(7));
        let of_url = "ERP_URL comes from config(\"erp/url\"): change it in environments/prod.json";
        assert_eq!(set("ERP_URL", None), Err(of_url.to_string()));
        let of_row = Err("T.a comes from config(\"erp/port\"): change it in environments/prod.json".to_string());
        assert_eq!(set("T", Some("a")), of_row);
        assert_eq!(set("T", None), of_row);
        assert_eq!(vjs::remove_key(src, "T", "a"), of_row);
        assert_eq!(set("T", Some("b")).unwrap(), src.replace("b: 2", "b: 7"));
        assert_eq!(set("T", Some("c")).unwrap(), src.replace("b: 2", "b: 2, \"c\": 7"));
        assert_eq!(vjs::remove_key(src, "T", "b").unwrap(), src.replace(", b: 2", ""));
        assert_eq!(vjs::get_literal(src, "ERP_URL", None), Some("https://prod".into()));
    });
    std::fs::remove_dir_all(&root).unwrap();
}
