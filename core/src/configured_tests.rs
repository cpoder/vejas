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
    let file = |value: Value| {
        Ok((value, Origin { file: Some("environments/prod.json".into()), variables: vec![] }))
    };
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
        &[(variable_of("erp/url").as_str(), "9"), (variable_of("erp/port").as_str(), "8443"), (variable_of("erp/sites").as_str(), "[\"b\"]"), (variable_of("new").as_str(), "true")],
    );
    let of = |value: Value, variable: &str| {
        Ok((value, Origin { file: None, variables: vec![variable.to_string()] }))
    };
    assert_eq!(over.value("erp/url"), of("9".into(), &variable_of("erp/url")));
    assert_eq!(over.value("erp/port"), of(8443.into(), &variable_of("erp/port")));
    assert_eq!(over.value("erp/sites"), of(serde_json::json!(["b"]), &variable_of("erp/sites")));
    assert_eq!(over.value("new"), of("true".into(), &variable_of("new")));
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
    let url = variable_of("erp/url");
    let given = [(url.as_str(), "u")];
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
    let secret = table(Path::new("/nonexistent"), None, &[(variable_of("api/token").as_str(), "Zk9-qq71x!")]);
    assert!(why(&secret, "api/token").starts_with(&format!("{}: api/token reads as a credential", variable_of("api/token"))));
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
        seen.into_iter().for_each(|thread| thread.join().unwrap());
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

/// The names of a table of values have no order: what gives the columns of a
/// text is written in the flow, where a kind or the options may come from it.
#[test]
fn the_names_of_a_text_are_written_in_the_flow() {
    let values = r#"{"row": {"to": "string", "from": "string"}, "kind": "number", "how": {"separator": ";", "header": false}}"#;
    let root = project("columns", &[("environments/default.json", values)]);
    let load = |head: &str, call: &str| vjs::parse(&format!("source \"vx.a\"\n{head}\nx = {call}\n")).err();
    under(&table(&root, None, &[]), || {
        let none = "config() gives the names of the model in no order: write them in the flow";
        let said = load("ROW = config(\"row\")", "read_csv(text, ROW)");
        assert_eq!(said.unwrap(), format!("line 3: read_csv: {none}"));
        let said = load("ROW = {order: config(\"row\")}", "write_xml(doc, ROW)");
        assert_eq!(said.unwrap(), format!("line 3: write_xml: {none}"));
        let some = "ROW = {to: \"string\", sum: config(\"kind\")}\nHOW = config(\"how\")";
        assert_eq!(load(some, "read_csv(text, ROW, HOW)"), None);
        assert_eq!(load("ROW = config(\"row\")", "check(doc, ROW)"), None);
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

/// A project that runs one flow per value, and a registry of it.
fn running(name: &str) -> (PathBuf, crate::Registry) {
    let files = [
        ("environments/default.json", r#"{"a": 1, "b": 1, "unread": 1}"#),
        ("flows/a.vjs", "N = config(\"a\")\napi \"GET /a\"\nrespond 200, {n: N}\n"),
        ("flows/b.vjs", "N = config(\"b\")\napi \"GET /b\"\nrespond 200, {n: N}\n"),
    ];
    (project(name, &files), crate::Registry::default())
}

fn stop(registry: &crate::Registry) {
    for handle in registry.lock().unwrap().values() {
        handle.stop.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

#[test]
fn a_value_that_changed_starts_the_units_that_read_it_and_no_other() {
    let (root, registry) = running("restart");
    let file = root.join("environments/default.json");
    let reload = || under(&table(&root, None, &[]), || crate::units::reload_now(&registry, &root));
    assert_eq!(reload(), (2, 2, 0));
    // another value of the file, which nobody reads
    std::fs::write(&file, r#"{"a": 1, "b": 1, "unread": 2}"#).unwrap();
    let waits = |runs: &Arc<Table>| under(runs, || crate::units::not_reloaded(&registry, &root));
    assert_eq!(waits(&table(&root, None, &[])), Vec::<String>::new());
    assert_eq!(reload(), (2, 0, 0));
    std::fs::write(&file, r#"{"a": 2, "b": 1}"#).unwrap();
    assert_eq!(waits(&table(&root, None, &[])), ["flow:a"]);
    assert_eq!(reload(), (2, 1, 1));
    // and one that lost its value
    std::fs::write(&file, r#"{"a": 2}"#).unwrap();
    assert_eq!(reload().1, 1);
    // what a running program holds, which its file may not name: a version
    let handle = registry.lock().unwrap().get("flow:a").unwrap().clone();
    crate::units::set_state(&handle, |st| st.configured = vec![("other".into(), 1.into())]);
    assert_eq!(waits(&table(&root, None, &[])), ["flow:a"]);
    stop(&registry);
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn the_file_of_an_environment_is_written_by_the_doors() {
    let (root, registry) = running("doors");
    let runs = table(&root, None, &[]);
    under(&runs, || {
        crate::units::reload_now(&registry, &root);
        let path = crate::files::guard_path(&root, "environments/default.json").expect("a path");
        for other in ["environments/x.vjs", "environments/a/b.json", "environments/a b.json", "environments.json", "detects/x.json"] {
            assert_eq!(crate::files::guard_path(&root, other), None, "{other}");
        }
        let checked = |name: &str, text: &str| {
            crate::files::checked(&root, &root.join(file_of(name)), text).map(drop)
        };
        // a script that loads would not: its name
        let refused = checked("default", r#"{"a": 1}"#).unwrap_err();
        assert!(refused.starts_with("flows/b.vjs: line 1: config(\"b\") has no value"), "{refused}");
        assert!(checked("default", r#"{"a": 1, "b": {"x/y": 1}}"#).unwrap_err().contains("holds a `/`"));
        // another environment's file is read, and no script is asked
        assert_eq!(checked("prod", "{}"), Ok(()));
        // a script that is refused already does not stop the values being written
        std::fs::write(root.join("flows/c.vjs"), "X = config(\"c\")\nY = config(\"d\")\n").unwrap();
        assert_eq!(checked("default", r#"{"a": 1, "b": 2, "c": 3}"#), Ok(()));
        std::fs::remove_file(root.join("flows/c.vjs")).unwrap();
        // the file edited on the disk does not stand in the way of its own write
        std::fs::write(&path, r#"{"a": 5, "b": 1}"#).unwrap();
        under(&table(&root, None, &[]), || {
            let text = r#"{"a": 6, "b": 1}"#;
            let answer = crate::files::write_file(&registry, &root, &path, text, None, "test");
            let answer = answer.map_err(|refused| refused.1).expect("written");
            assert_eq!(answer["ok"], true);
            assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
        });
    });
    // the first file of a project makes its folder
    let bare = project("first", &[]);
    let path = crate::files::guard_path(&bare, "environments/default.json").expect("a path");
    crate::files::write_unit(&bare, &path, "{}").map_err(|refused| refused.1).unwrap();
    stop(&registry);
    std::fs::remove_dir_all(&root).unwrap();
    std::fs::remove_dir_all(&bare).unwrap();
}

#[test]
fn what_is_said_of_an_environment_is_its_name_a_count_and_a_digest() {
    let flow = "URL = config(\"erp/url\")\nHEADERS = {\"X-Site\": config(\"erp/site\"), \"n\": [config(\"erp/port\")]}\nPLAIN = \"p\"\napi \"GET /a\"\nrespond 200, {u: URL, h: HEADERS, p: PLAIN}\n";
    let connector = "driver \"nats-pub\"\nSUBJECT = config(\"erp/site\")\n";
    let values = r#"{"erp": {"url": "https://test", "site": "s1", "port": 1}}"#;
    let root = project("seen", &[("flows/a.vjs", flow), ("connectors/c.vjs", connector), ("environments/default.json", values)]);
    let site = variable_of("erp/site");
    let runs = table(&root, None, &[(&site, "s2")]);
    under(&runs, || {
        let surface = crate::topology::surface_json(&root).unwrap();
        let from = |file: &str, name: &str| {
            let cards = surface.as_array().unwrap().iter();
            let mut cards = cards.filter(|card| card["file"].as_str().unwrap().ends_with(file) && card["name"] == name);
            cards.next().unwrap_or_else(|| panic!("{file} {name}")).get("from").cloned()
        };
        let file = "environments/default.json";
        assert_eq!(from("a.vjs", "URL"), Some(serde_json::json!([{"at": "", "name": "erp/url", "file": file}])));
        assert_eq!(
            from("a.vjs", "HEADERS"),
            Some(serde_json::json!([
                {"at": "X-Site", "name": "erp/site", "variables": [site]},
                {"at": "n.0", "name": "erp/port", "file": file},
            ]))
        );
        assert_eq!(from("a.vjs", "PLAIN"), None);
        assert_eq!(from("c.vjs", "SUBJECT"), Some(serde_json::json!([{"at": "", "name": "erp/site", "variables": [site]}])));

        let said = said().expect("a project with the folder");
        let topology = crate::topology::topology_json(&crate::Registry::default(), &root);
        assert_eq!(
            topology["environment"],
            serde_json::json!({"name": "default", "file": file, "names": 3, "digest": said.digest})
        );
        let line = format!("vejas_environment_info{{name=\"default\",digest=\"{}\"}} 1\n", said.digest);
        assert!(crate::metrics::render(&[]).contains(&line), "{line}");
        // no value of a file or of a variable
        let told = topology["environment"].to_string() + &line;
        assert!(!told.contains("https://test") && !told.contains("s2"), "{told}");
    });
    // a file that does not read is said; a variable under a name the file has not is counted
    under(&table(&root, Some("prod"), &[("VEJAS_CONFIG_OTHER", "o")]), || {
        let environment = crate::topology::topology_json(&crate::Registry::default(), &root)["environment"].clone();
        assert_eq!(environment["names"], 1);
        assert!(environment["error"].as_str().unwrap().starts_with("environments/prod.json is not there"));
    });
    let bare = project("unseen", &[]);
    under(&table(&bare, None, &[]), || {
        assert_eq!(said(), None);
        let topology = crate::topology::topology_json(&crate::Registry::default(), &bare);
        assert_eq!(topology.get("environment"), None);
        assert!(!crate::metrics::render(&[]).contains("vejas_environment_info"));
    });
    std::fs::remove_dir_all(&root).unwrap();
    std::fs::remove_dir_all(&bare).unwrap();
}

#[test]
fn two_machines_with_the_same_values_have_the_same_digest() {
    let root = project(
        "digest",
        &[
            ("environments/default.json", r#"{"b": "x", "a": {"d": [2], "c": 1}}"#),
            ("environments/other.json", "{\n \"a\": {\"c\": 1, \"d\": [2]},\n \"b\": \"x\"\n}"),
            ("environments/changed.json", r#"{"b": "x", "a": {"d": [3], "c": 1}}"#),
        ],
    );
    let digest = |name: &str, given: &[(&str, &str)]| table(&root, Some(name), given).digest();
    let variable = [("VEJAS_CONFIG_E", "y")];
    // SHA-256 of [{"a":{"c":1,"d":[2]},"b":"x"},{"VEJAS_CONFIG_E":"y"}]
    assert_eq!(digest("default", &variable), "6b260237");
    assert_eq!(digest("other", &variable), "6b260237");
    assert_ne!(digest("changed", &variable), "6b260237");
    assert_ne!(digest("default", &[]), "6b260237");
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn a_governed_door_says_where_an_environment_s_file_changes() {
    let root = project("governed", &[("environments/prod.json", "{}")]);
    let way_out = crate::access::ENVIRONMENT_CHANGES;
    for clustered in [false, true] {
        let refused = crate::decide::proposal_file(&root, "environments/prod.json", clustered).unwrap_err();
        assert_eq!(refused, format!("environments/prod.json: {way_out}"));
    }
    let refused = crate::access::governed_refusal("vejas_write_flow", false).unwrap();
    assert!(refused.contains(&way_out[1..]), "{refused}");
    std::fs::remove_dir_all(&root).unwrap();
}

/// What only a process of its own can show: the table of the process, and a
/// cluster. This test starts itself again for it, with `CHILD` set.
#[test]
fn a_process_says_what_it_reads_again_and_writes_no_file_in_a_cluster() {
    const CHILD: &str = "VEJAS_TEST_ENVIRONMENT_CHILD";
    let test = "configured::tests::a_process_says_what_it_reads_again_and_writes_no_file_in_a_cluster";
    if std::env::var_os(CHILD).is_none() {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(CHILD, "1")
            .env("VEJAS_CLUSTER", "1")
            .env_remove("VEJAS_ENVIRONMENT")
            .env("VEJAS_CONFIG_ERP_ULR", "not-to-be-said")
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success() && said.contains("1 passed"), "{said}");
        let unread = "[vejas] environment default: no file reads VEJAS_CONFIG_ERP_ULR\n";
        assert_eq!(said.matches(unread).count(), 1, "{said}");
        assert!(!said.contains("not-to-be-said"), "{said}");
        return;
    }
    let flow = "N = config(\"n\")\napi \"GET /a\"\nrespond 200, {n: N}\n";
    let root = project("process", &[("flows/a.vjs", flow), ("environments/default.json", r#"{"n": 1}"#)]);
    let registry = crate::Registry::default();
    // a cluster runs no flow before it has read the table of the versions: an
    // empty one, on this thread
    crate::versions::kept::write(|table| *table = Some(Default::default()));
    // what is parsed of a file is kept once the file has settled
    let path = root.join("flows/a.vjs");
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
    std::fs::File::options().write(true).open(&path).unwrap().set_modified(old).unwrap();
    let value = || crate::versions::running(&root, &path).unwrap().prog.as_ref().unwrap().surface[0].value.clone();

    let write = |text: &str| std::fs::write(root.join("environments/default.json"), text).unwrap();
    let reload = || crate::units::reload_answer(&registry, &root);
    let environment = |answer: serde_json::Value| answer.get("environment").cloned();
    assert_eq!(environment(reload()), None);
    assert_eq!(value(), 1);
    write(r#"{"n": 2}"#);
    assert_eq!(value(), 1, "nothing is read again before a reload");
    assert_eq!(environment(reload()), None);
    assert_eq!(value(), 2);

    write("{");
    let refused = environment(reload()).expect("said");
    assert!(refused["error"].as_str().unwrap().starts_with("environments/default.json: invalid JSON"), "{refused}");
    assert_eq!(value(), 2, "the values that ran are kept");
    assert_eq!(said().unwrap().error.as_deref(), refused["error"].as_str());
    write(r#"{"n": 3}"#);
    assert_eq!(environment(reload()), None);
    assert_eq!(said().unwrap().error, None);

    // as that of a manifest
    for file in ["environments/default.json", "connectors/c.vjs"] {
        let args = serde_json::json!({"path": file, "content": "{}"});
        let refused = crate::mcp::mcp_call(&root, &registry, "vejas_write_flow", &args, None, None).unwrap_err();
        assert!(refused.starts_with("clustered: this instance will not mutate its local files"), "{refused}");
    }
    stop(&registry);
    std::fs::remove_dir_all(&root).unwrap();
}

const ERP: &str = r#"{"erp": {"url": "https://test", "page": 50, "sites": ["a"], "auth": {"kind": "basic"}}}"#;

/// `ERP` as `default.json`, with variables of the process.
fn erp(given: &[(&str, &str)]) -> Table {
    let given: Vec<(String, &str)> = given.iter().map(|(name, text)| (variable_of(name), *text)).collect();
    let given: Vec<(&str, &str)> = given.iter().map(|(name, text)| (name.as_str(), *text)).collect();
    let bare = Table::of(Path::new("/nonexistent"), None, variables(&given));
    bare.with_text("default", ERP).unwrap()
}

fn got(table: &Table, name: &str) -> Value {
    table.value(name).unwrap_or_else(|why| panic!("{why}")).0
}

#[test]
fn a_document_read_whole_has_the_variables_of_the_names_in_it() {
    let table = erp(&[("erp/url", "u"), ("erp/auth/kind", "token"), ("erp/new", "n"), ("erp/sites/0", "z")]);
    let whole = serde_json::json!({"url": "u", "page": 50, "sites": ["a"], "auth": {"kind": "token"}});
    assert_eq!(got(&table, "erp"), whole);
    assert_eq!(got(&table, "erp/auth"), serde_json::json!({"kind": "token"}));
    // a name that the document has not, and a place in a list
    assert_eq!((got(&table, "erp/new"), got(&table, "erp/sites/0")), ("n".into(), "z".into()));
}

#[test]
fn the_variable_of_a_document_gives_the_names_in_it() {
    let table = erp(&[("erp", r#"{"url": "d", "port": 1}"#)]);
    assert_eq!((got(&table, "erp/url"), got(&table, "erp/port")), ("d".into(), 1.into()));
    assert_eq!(why(&table, "erp/page"), "config(\"erp/page\") has no value in VEJAS_CONFIG_ERP");
}

#[test]
fn the_variable_with_the_more_precise_name_wins() {
    let table = erp(&[("erp", r#"{"url": "d", "auth": {"kind": "d", "n": 1}}"#), ("erp/auth", r#"{"kind": "a", "n": 2}"#), ("erp/auth/n", "3"), ("erp/url", "u")]);
    let whole = serde_json::json!({"url": "u", "auth": {"kind": "a", "n": 3}});
    assert_eq!(got(&table, "erp"), whole);
    assert_eq!((got(&table, "erp/url"), got(&table, "erp/auth/n"), got(&table, "erp/auth/kind")), ("u".into(), 3.into(), "a".into()));
}

#[test]
fn a_variable_of_another_kind_refuses_what_it_would_change_and_no_more() {
    let refused = |variable: &str, kind: &str, file: &str, name: &str| {
        format!("{variable} is not {kind}, which {file} has under {name}")
    };
    let file = "environments/default.json";
    let page = refused("VEJAS_CONFIG_ERP_PAGE", "a number", file, "erp/page");
    let table = erp(&[("erp/page", "many")]);
    assert_eq!((why(&table, "erp"), why(&table, "erp/page")), (page.clone(), page));
    assert_eq!(got(&table, "erp/url"), "https://test");
    let document = refused("VEJAS_CONFIG_ERP", "a document", file, "erp");
    let table = erp(&[("erp", "elsewhere")]);
    for name in ["erp", "erp/url", "erp/auth/kind"] {
        assert_eq!(why(&table, name), document);
    }
    // the kind is that of the document that is being read
    let table = erp(&[("erp", r#"{"url": 1}"#), ("erp/url", "u")]);
    assert_eq!(why(&table, "erp/url"), refused(&variable_of("erp/url"), "a number", "VEJAS_CONFIG_ERP", "erp/url"));
}

/// Draws in a fixed order.
struct Draw(u64);

impl Draw {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }

    fn document(&mut self, depth: usize) -> Value {
        let mut out = Map::new();
        for key in ["a", "b", "c"] {
            let value = match self.below(if depth < 2 { 12 } else { 7 }) {
                0 | 1 => continue,
                2 => "t".into(),
                3 => self.below(9).into(),
                4 => true.into(),
                5 => serde_json::json!(["l"]),
                6 => Value::Null,
                _ => self.document(depth + 1),
            };
            out.insert(key.to_string(), value);
        }
        Value::Object(out)
    }

    fn name(&mut self) -> String {
        let parts: Vec<&str> = (0..=self.below(3)).map(|_| ["a", "b", "c"][self.below(3)]).collect();
        parts.join("/")
    }
}

/// Each name of `value`, a document's and a value's alike.
fn names_in(above: &str, value: &Value, out: &mut std::collections::BTreeSet<String>) {
    for (key, value) in value.as_object().into_iter().flatten() {
        let name = if above.is_empty() { key.clone() } else { format!("{above}/{key}") };
        out.insert(name.clone());
        names_in(&name, value, out);
    }
}

/// A few hundred documents and sets of variables: what a document read whole
/// holds under a name is what `config` of that name gives.
#[test]
fn a_document_read_whole_and_the_names_in_it_agree() {
    let mut draw = Draw(0x9e37_79b9_7f4a_7c15);
    let texts = ["x", "7", "true", "[1]", "{}", r#"{"a": 1}"#, r#"{"b": {"c": "v"}, "a": "w"}"#, r#"{"c": {"a": true}}"#, " "];
    let bare = Table::of(Path::new("/nonexistent"), None, variables(&[]));
    let (mut agreed, mut refused) = (0, 0);
    for round in 0..600 {
        let document = draw.document(0);
        let mut names = std::collections::BTreeSet::new();
        names_in("", &document, &mut names);
        let mut given = BTreeMap::new();
        for _ in 0..draw.below(6) {
            let (name, text) = (draw.name(), texts[draw.below(texts.len())]);
            names.insert(name.clone());
            if let Ok(inside) = serde_json::from_str::<Value>(text) {
                names_in(&name, &inside, &mut names);
            }
            given.insert(variable_of(&name), text.to_string());
        }
        let mut table = bare.with_text("default", &document.to_string()).unwrap();
        table.variables = given.clone();
        table.variables.retain(|_, text| !text.trim().is_empty());
        for name in &names {
            let direct = table.value(name).map(|(value, _)| value);
            for (end, _) in name.match_indices('/') {
                let above = &name[..end];
                let said = format!("round {round}: {name} under {above}, {document} {given:?}");
                match table.value(above) {
                    Ok((whole, _)) => {
                        let walked = name[end + 1..].split('/').try_fold(&whole, |value, part| value.as_object()?.get(part));
                        match (walked.filter(|value| !value.is_null()), &direct) {
                            (Some(walked), Ok(direct)) => assert_eq!(walked, direct, "{said}"),
                            // a name that the document has not takes its variable
                            (None, Ok(_)) => assert!(table.variables.contains_key(&variable_of(name)), "{said}"),
                            (None, Err(_)) => {}
                            (Some(_), Err(why)) => panic!("{said}: {why}"),
                        }
                        agreed += 1;
                    }
                    // the one above has no value: only a variable of the name gives one
                    Err(why) if !why.starts_with(VARIABLE) => {
                        assert!(direct.is_err() || table.variables.contains_key(&variable_of(name)), "{said}: {why}");
                    }
                    // refused for this name, or for another that it holds
                    Err(why) => {
                        let below = format!("{above}/");
                        let other = names.iter().any(|other| {
                            other != name && other.starts_with(&below) && table.value(other).is_err_and(|why| why.starts_with(VARIABLE))
                        });
                        // nor is a name in what the file has no document of
                        let beside = !at(document.as_object().unwrap(), above).is_some_and(Value::is_object)
                            && table.variables.contains_key(&variable_of(name));
                        assert!(direct.is_err() || other || beside, "{said}: {why}");
                        refused += 1;
                    }
                }
            }
        }
    }
    assert!(agreed > 500 && refused > 100, "{agreed} {refused}");
}

#[test]
fn a_value_says_what_it_is_made_of() {
    let table = erp(&[("erp/url", "u"), ("erp/auth/kind", "token")]);
    let (url, kind) = (variable_of("erp/url"), variable_of("erp/auth/kind"));
    let file = "environments/default.json".to_string();
    let of = |name: &str| table.value(name).unwrap().1.places();
    assert_eq!(of("erp"), [file.clone(), kind.clone(), url.clone()]);
    assert_eq!((of("erp/auth"), of("erp/url")), (vec![kind], vec![url]));
    assert_eq!(of("erp/page"), [file]);
    // nothing of the file is left, nor of a document that is written over
    let table = erp(&[("erp", r#"{"url": "d"}"#)]);
    assert_eq!(table.value("erp").unwrap().1.places(), ["VEJAS_CONFIG_ERP"]);
    let table = erp(&[("erp", r#"{"url": "d"}"#), ("erp/url", "u")]);
    assert_eq!(table.value("erp").unwrap().1.places(), [variable_of("erp/url")]);
    // an edit of the constant is made where it is written
    under(&Arc::new(erp(&[("erp/url", "u")])), || {
        let src = "ERP = config(\"erp\")\n";
        let said = vjs::set_literal(src, "ERP", Some("page"), &serde_json::json!(7));
        let place = "environments/default.json and VEJAS_CONFIG_ERP_URL";
        assert_eq!(said, Err(format!("ERP comes from config(\"erp\"): change it in {place}")));
    });
}

#[test]
fn a_document_that_a_variable_gives_is_not_counted_again() {
    assert_eq!(erp(&[]).count(), 4);
    assert_eq!(erp(&[("erp", "{}"), ("erp/auth", "{}"), ("erp/url", "u")]).count(), 4);
    assert_eq!(erp(&[("erp/other", "o")]).count(), 5);
}

/// A flow that reads the document whole is started again for a variable of a
/// name in it, and an approval is bound to it.
#[test]
fn a_variable_of_a_name_in_a_document_moves_what_reads_the_document() {
    let flow = "ERP = config(\"erp\")\napi \"GET /a\"\nrespond 200, {erp: ERP}\n";
    let root = project("moved", &[("environments/default.json", ERP), ("flows/a.vjs", flow)]);
    let url = variable_of("erp/url");
    let (before, after) = (table(&root, None, &[]), table(&root, None, &[(&url, "u")]));
    let registry = crate::Registry::default();
    assert_eq!(under(&before, || crate::units::reload_now(&registry, &root)), (1, 1, 0));
    assert_eq!(under(&before, || crate::units::not_reloaded(&registry, &root)), Vec::<String>::new());
    assert_eq!(under(&after, || crate::units::not_reloaded(&registry, &root)), ["flow:a"]);
    assert_eq!(under(&after, || crate::units::reload_now(&registry, &root)), (1, 1, 1));
    stop(&registry);
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn an_approval_is_bound_to_the_variables_below_a_document() {
    let flow = "ERP = config(\"erp\")\ntool \"t\"\nrespond 200, {erp: ERP}\n";
    let root = project("approved", &[("environments/default.json", ERP), ("flows/a.vjs", flow)]);
    let sha = |given: &[(&str, &str)]| {
        under(&table(&root, None, given), || crate::tool_reach::reach(&root, &root.join("flows/a.vjs"), flow).0.sha())
    };
    let url = variable_of("erp/url");
    assert_ne!(sha(&[]), sha(&[(&url, "u")]));
    assert_eq!(sha(&[]), sha(&[(&url, "https://test")]));
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn a_default_json_that_is_no_longer_there_leaves_the_values_that_run() {
    let root = two("gone");
    let former = table(&root, None, &[]);
    std::fs::remove_file(root.join("environments/default.json")).unwrap();
    let (runs, said) = former.then(Table::of(&root, None, variables(&[])));
    assert_eq!(runs.value("erp/url").map(|got| got.0), Ok("https://test".into()));
    let gone = "environments/default.json is no longer there: the values that it gave still run";
    assert_eq!(said.as_deref(), Some(gone));
    // the folder and all
    std::fs::remove_dir_all(root.join("environments")).unwrap();
    let (runs, said) = former.then(Table::of(&root, None, variables(&[])));
    assert!(Arc::ptr_eq(&runs, &former) && said.as_deref() == Some(gone));
    // a start without the file starts without it, and a reload says nothing
    let started = table(&root, None, &[]);
    let (runs, said) = started.then(Table::of(&root, None, variables(&[])));
    assert_eq!((runs.value("erp/url").is_err(), said), (true, None));
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn a_blank_variable_is_no_value() {
    let table = erp(&[("erp/url", ""), ("erp/page", " \t"), ("erp", ""), ("erp/new", " ")]);
    assert_eq!((got(&table, "erp/url"), got(&table, "erp/page")), ("https://test".into(), 50.into()));
    assert_eq!(table.value("erp").unwrap().1.places(), ["environments/default.json"]);
    assert_eq!(why(&table, "erp/new"), "config(\"erp/new\") has no value in environments/default.json");
    assert_eq!((table.count(), table.digest()), (4, erp(&[]).digest()));
    // the file can give an empty text
    let bare = Table::of(Path::new("/nonexistent"), None, variables(&[("VEJAS_CONFIG_A", " ")]));
    assert_eq!(got(&bare.with_text("default", r#"{"a": ""}"#).unwrap(), "a"), "");
}

#[test]
fn a_variable_that_no_file_reads_is_named() {
    let table = erp(&[("erp/ulr", "secret-to-nobody"), ("erp/url", "u"), ("erp/auth/kind", "k"), ("erp/new", "n")]);
    let unread = |table: &Table, names: &[&str]| table.unread(&names.iter().map(|name| name.to_string()).collect());
    let line = |names: &str| Some(format!("environment default: no file reads {names}"));
    // a document read whole reads what it holds, and no name that it has not
    assert_eq!(unread(&table, &["erp"]), line("VEJAS_CONFIG_ERP_NEW and VEJAS_CONFIG_ERP_ULR"));
    assert_eq!(unread(&table, &["erp/new", "erp/auth"]), line("VEJAS_CONFIG_ERP_ULR and VEJAS_CONFIG_ERP_URL"));
    assert_eq!(unread(&table, &["erp", "erp/new", "erp/ulr"]), None);
    // the variable of a document above a name that is read
    let table = erp(&[("erp", r#"{"url": "d", "port": 1}"#), ("erp/port", "2"), ("erp/auth", "{}")]);
    assert_eq!(unread(&table, &["erp/url"]), line("VEJAS_CONFIG_ERP_AUTH and VEJAS_CONFIG_ERP_PORT"));
    assert_eq!(unread(&table, &["erp"]), line("VEJAS_CONFIG_ERP_AUTH"));
    // nor above a name, where the file has no document
    assert_eq!(unread(&erp(&[("erp/url", "u")]), &["erp/url/x"]), line(&variable_of("erp/url")));
    assert_eq!(unread(&erp(&[]), &[]), None);
}

/// The names are those of the files that the runtime loads.
#[test]
fn the_files_that_are_loaded_read_their_variables() {
    let read = |name: &str| format!("C = config(\"{name}\")\n");
    let files = [
        ("flows/a.vjs", read("a")),
        ("services/s.vjs", read("s")),
        ("connectors/c.vjs", read("c")),
        ("packages/p/flows/f.vjs", read("p")),
        ("packages/p/services/s.vjs", read("ps")),
        ("packages/off/package.vjs", "ENABLED = false\n".to_string()),
        ("packages/off/flows/f.vjs", read("off")),
        ("flows/_kept.vjs", read("kept")),
    ];
    let files: Vec<(&str, &str)> = files.iter().map(|(path, text)| (*path, text.as_str())).collect();
    let root = project("loaded", &files);
    let names: Vec<String> = crate::units::names_loaded(&root).into_iter().collect();
    assert_eq!(names, ["a", "c", "p", "ps", "s"]);
    std::fs::remove_dir_all(&root).unwrap();
}
