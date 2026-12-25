use super::*;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("vejas-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn the_audit_names_an_actor_only_with_the_proxy_s_credential() {
    // a request that carries VEJAS_TOKEN, as the auth proxy sends it
    assert_eq!(actor_of(Some("alice"), true, "panel"), "alice");
    assert_eq!(actor_of(Some(" alice "), true, "panel"), "alice");
    assert_eq!(actor_of(Some(&"a".repeat(128)), true, "panel"), "a".repeat(128));
    // without it, the channel alone: a name anyone could send
    assert_eq!(actor_of(Some("alice"), false, "panel"), "panel");
    assert_eq!(actor_of(None, true, "panel"), "panel");
    assert_eq!(actor_of(Some("   "), true, "panel"), "panel");
    assert_eq!(actor_of(Some(&"a".repeat(129)), true, "panel"), "panel");
}

#[test]
fn the_governed_list_classifies_every_builtin_tool() {
    let tools = builtin_tools(true);
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    for name in &names {
        assert!(
            agent_door(name).is_some(),
            "{name} is a built-in tool AGENT_DOOR does not classify: say what governed mode does with it"
        );
    }
    for (name, _) in AGENT_DOOR {
        assert!(names.contains(name), "AGENT_DOOR names {name}, which no built-in tool is");
        assert_eq!(AGENT_DOOR.iter().filter(|(n, _)| n == name).count(), 1, "{name} twice");
    }
}

#[test]
fn governed_mode_refuses_the_tools_that_reach_a_system_or_change_what_runs() {
    for name in ["sap_call", "sap_send_idoc", "vejas_test_connector", "vejas_reload"] {
        let why = governed_refusal(name, false).unwrap_or_else(|| panic!("{name} served"));
        assert!(why.starts_with("refused in governed mode: "), "{name}: {why}");
    }
    for name in ["vejas_set_literal", "vejas_rollback_literal"] {
        assert_eq!(governed_refusal(name, false).as_deref(), Some(APPROVAL_REQUIRED), "{name}");
    }
    for name in ["vejas_dlq_replay", "vejas_dlq_purge"] {
        assert_eq!(governed_refusal(name, false).as_deref(), Some(DLQ_HUMAN_ACT), "{name}");
    }
    for name in ["vejas_topology", "vejas_read", "vejas_vpl_check", "vejas_propose", "vejas_time_travel", "sap_list", "sap_describe"] {
        assert_eq!(governed_refusal(name, false), None, "{name}");
    }
}

#[test]
fn a_change_no_proposal_makes_says_who_makes_it() {
    // a proposal sets a literal or replaces a flow's file that exists
    // (ADR-0024): these changes it cannot make, so the refusal says who
    // does, and where, rather than "submit a proposal"
    let who = |name: &str| {
        let why = governed_refusal(name, false).unwrap_or_else(|| panic!("{name} served"));
        assert!(why.starts_with("refused in governed mode: "), "{name}: {why}");
        assert!(!why.contains("submit a proposal"), "{name} says to submit a proposal: {why}");
        why
    };
    for name in ["vejas_new_flow", "vejas_new_connector", "vejas_provision"] {
        let why = who(name);
        assert!(why.contains("a human adds") && why.contains("in the repository"), "{name}: {why}");
    }
    let why = who("vejas_new_connector");
    assert!(why.contains("declares a driver"), "{why}");
    let why = who("vejas_set_secret");
    assert!(why.contains("a human writes it in the secret store") && !why.contains("repository"), "{why}");
    // a flow's file that exists is proposed whole; any other write is a human's
    let why = who("vejas_write_flow");
    assert!(why.contains("vejas_propose, kind version") && why.contains("a human changes it in the repository"), "{why}");
}

#[test]
fn governed_mode_refuses_a_tool_its_list_does_not_name() {
    // a built-in added without its line in AGENT_DOOR is refused (fails closed)
    let why = governed_refusal("vejas_brand_new", false).expect("an unlisted tool served");
    assert!(why.contains("not on the list"), "{why}");
    // a tool a flow declares keeps its shadow run
    assert_eq!(governed_refusal("flow_orders", true), None);
    // a flow_ name no flow declares is no flow tool
    assert!(governed_refusal("flow_orders", false).is_some());
}

#[test]
fn governed_mode_starts_only_with_two_different_tokens() {
    let refusal = |w: Option<&str>, a: Option<&str>| governed_start_refusal(w, a);
    assert!(refusal(None, None).unwrap().contains("VEJAS_APPROVAL_TOKEN is not"));
    assert!(refusal(Some("agent"), None).unwrap().contains("VEJAS_APPROVAL_TOKEN is not"));
    assert!(refusal(None, Some("human")).unwrap().contains("VEJAS_TOKEN is not"));
    assert!(refusal(Some("same"), Some("same")).unwrap().contains("are equal"));
    assert_eq!(refusal(Some("agent"), Some("human")), None);
}

#[test]
fn a_connector_test_is_a_human_route() {
    assert!(is_human_route("/connectors/test"));
    assert!(!is_human_route("/connectors/new"));
}

#[test]
fn vpl_check_reads_a_detect_unit_and_nothing_else() {
    let root = scratch("vplread");
    let outside = scratch("vplread-out");
    fs::create_dir_all(root.join("detects")).unwrap();
    fs::create_dir_all(root.join("packages/p/detects")).unwrap();
    fs::create_dir_all(root.join("flows")).unwrap();
    fs::write(root.join("detects/a.vpl"), "event A:\n    id: str\n").unwrap();
    fs::write(root.join("packages/p/detects/b.vpl"), "event B:\n    id: str\n").unwrap();
    fs::write(root.join("flows/c.vpl"), "event C:\n    id: str\n").unwrap();
    fs::write(root.join("detects/notes.txt"), "x").unwrap();
    fs::create_dir_all(root.join("detects/d.vpl")).unwrap();
    fs::create_dir_all(root.join("detects/sub")).unwrap();
    fs::write(root.join("detects/sub/e.vpl"), "x").unwrap();
    fs::write(outside.join("secret.vpl"), "TOP SECRET").unwrap();
    fs::create_dir_all(root.join("notpackages/p/detects")).unwrap();
    fs::write(root.join("notpackages/p/detects/b.vpl"), "x").unwrap();

    // a detect unit, however its path is written
    assert!(read_detect(&root, "detects/a.vpl").unwrap().starts_with("event A"));
    assert!(read_detect(&root, "./detects/a.vpl").is_ok());
    assert!(read_detect(&root, root.join("detects/a.vpl").to_str().unwrap()).is_ok());
    assert!(read_detect(&root, "packages/p/detects/b.vpl").unwrap().starts_with("event B"));
    // a missing one inside the tree says so
    assert!(read_detect(&root, "detects/missing.vpl").unwrap_err().contains("no detect unit"));

    // anything else gets one answer, whether a file is there or not
    let refused = |rel: &str| assert_eq!(read_detect(&root, rel), Err(detect_refusal(rel)), "{rel}");
    refused("/nonexistent-vejas/x.vpl");
    let secret = outside.join("secret.vpl");
    for rel in [
        secret.to_str().unwrap(),
        "/etc/passwd",
        "/dev/zero",
        "flows/c.vpl",
        "detects/notes.txt",
        "detects/d.vpl",
        "detects/sub/e.vpl",
        "detects/../flows/c.vpl",
        "packages/p/../../detects/a.vpl",
        "packages/p/flows/x.vpl",
        "packages/detects/a.vpl",
        "notpackages/p/detects/b.vpl",
        "detects",
        "",
    ] {
        refused(rel);
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        // a link to a file outside the root, in detects/
        symlink(&secret, root.join("detects/link.vpl")).unwrap();
        refused("detects/link.vpl");
        // a link in detects/ to a detect unit is no unit either
        symlink(root.join("detects/a.vpl"), root.join("detects/inner.vpl")).unwrap();
        refused("detects/inner.vpl");
        // a package's detects/ that leads outside the root
        fs::create_dir_all(root.join("packages/q")).unwrap();
        symlink(&outside, root.join("packages/q/detects")).unwrap();
        refused("packages/q/detects/secret.vpl");
        refused("packages/q/detects/absent.vpl");
    }

    // 1 MiB at most
    fs::write(root.join("detects/full.vpl"), vec![b'a'; DETECT_READ_MAX as usize]).unwrap();
    assert_eq!(read_detect(&root, "detects/full.vpl").unwrap().len(), DETECT_READ_MAX as usize);
    fs::write(root.join("detects/big.vpl"), vec![b'a'; DETECT_READ_MAX as usize + 1]).unwrap();
    assert!(read_detect(&root, "detects/big.vpl").unwrap_err().contains("larger than 1 MiB"));

    let _ = fs::remove_dir_all(&root);
    let _ = fs::remove_dir_all(&outside);
}

#[test]
fn a_cluster_promotes_a_flow_only() {
    let root = scratch("overlay-scope");
    for dir in ["flows/fixtures", "services", "connectors", "packages/p/flows", "packages/p/services"] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    for file in ["flows/f.vjs", "flows/_helper.vjs", "services/s.vjs", "connectors/c.vjs", "packages/p/flows/g.vjs", "packages/p/services/t.vjs"] {
        fs::write(root.join(file), "const N = 1\n").unwrap();
    }
    fs::write(root.join("flows/fixtures/f.json"), "{}").unwrap();
    fs::write(root.join("flows/x.json"), "{}").unwrap();
    for file in ["flows/f.vjs", "./flows/f.vjs", "packages/p/flows/g.vjs"] {
        assert!(overlay_refusal(&root, file).is_ok(), "{file}");
    }
    assert!(overlay_refusal(&root, root.join("flows/f.vjs").to_str().unwrap()).is_ok());
    for file in ["services/s.vjs", "packages/p/services/t.vjs", "connectors/c.vjs", "flows/_helper.vjs", "flows/fixtures/f.json", "flows/x.json", "flows/../services/s.vjs", "/etc/passwd"] {
        let why = overlay_refusal(&root, file).expect_err(file);
        assert!(why.contains("is not a flow"), "{file}: {why}");
    }
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_proposal_takes_a_flow_and_outside_a_cluster_a_service() {
    let root = scratch("proposal-file");
    for dir in ["flows/fixtures", "services", "connectors", "packages/p/flows", "packages/p/services", "packages/p/connectors"] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    for file in ["flows/f.vjs", "flows/_helper.vjs", "services/s.vjs", "connectors/plain.vjs", "packages/p/flows/g.vjs", "packages/p/services/t.vjs"] {
        fs::write(root.join(file), "const N = 1\n").unwrap();
    }
    // a file that declares a driver: a connector's manifest, an answering
    // service (ADR-0032), even a flow's file that says one
    for (file, driver) in [("connectors/c.vjs", "timer"), ("packages/p/connectors/u.vjs", "http-out"), ("services/answer.vjs", "http-rpc"), ("flows/d.vjs", "timer")] {
        fs::write(root.join(file), format!("driver \"{driver}\"\nBASE_URL = \"https://orders.example\"\n")).unwrap();
    }
    for file in ["flows/fixtures/f.json", "services/x.json"] {
        fs::write(root.join(file), "{}").unwrap();
    }
    // a flow's file in every mode, with the path its version is kept under
    for clustered in [false, true] {
        for file in ["flows/f.vjs", "packages/p/flows/g.vjs"] {
            let got = proposal_file(&root, file, clustered).expect(file);
            assert_eq!(got, (root.join(file), Some(file.to_string())), "{file}, clustered {clustered}");
        }
    }
    // a service's file outside a cluster: its baseline is the file
    for file in ["services/s.vjs", "packages/p/services/t.vjs"] {
        assert_eq!(proposal_file(&root, file, false).expect(file), (root.join(file), None), "{file}");
        let why = proposal_file(&root, file, true).expect_err(file);
        assert!(why.starts_with("clustered: ") && why.contains("is not a flow"), "{file}: {why}");
    }
    for file in ["connectors/plain.vjs", "flows/_helper.vjs", "flows/fixtures/f.json", "services/x.json", "services/../connectors/c.vjs", "/etc/passwd"] {
        for clustered in [false, true] {
            let why = proposal_file(&root, file, clustered).expect_err(file);
            assert!(why.contains("is not a flow"), "{file}, clustered {clustered}: {why}");
        }
    }
    // a file that declares a driver, in every mode. In a cluster a file that
    // is not a flow's meets the overlay's rule first.
    for file in ["connectors/c.vjs", "packages/p/connectors/u.vjs", "services/answer.vjs", "flows/d.vjs"] {
        let why = proposal_file(&root, file, false).expect_err(file);
        assert!(why.contains("declares the driver") && why.contains("changes in the repository"), "{file}: {why}");
        let why = proposal_file(&root, file, true).expect_err(file);
        let says = if file.starts_with("flows/") { "declares the driver" } else { "clustered: " };
        assert!(why.contains(says), "{file}, clustered: {why}");
    }
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_proposal_names_its_file_as_the_runtime_does() {
    let root = scratch("proposal-name");
    for dir in ["flows", "lib", "services"] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    fs::write(root.join("flows/route.vjs"), "LEVEL = 1\n").unwrap();
    fs::write(root.join("services/s.vjs"), "N = 1\n").unwrap();
    let abs = root.join("flows/route.vjs").to_str().unwrap().to_string();
    // every spelling of one file has one name: the path from the root
    for file in ["flows/route.vjs", "./flows/route.vjs", "flows//route.vjs", "flows/./route.vjs", abs.as_str()] {
        assert_eq!(proposal_name(&root, file).as_deref(), Some("flows/route.vjs"), "{file}");
    }
    assert_eq!(proposal_name(&root, "services//s.vjs").as_deref(), Some("services/s.vjs"));
    // under another spelling a proposal is refused, with the name to use
    for clustered in [false, true] {
        for file in ["./flows/route.vjs", "flows//route.vjs", "flows/./route.vjs", abs.as_str()] {
            let why = proposal_file(&root, file, clustered).expect_err(file);
            assert!(why.contains("names flows/route.vjs another way"), "{file}, clustered {clustered}: {why}");
        }
    }
    let why = proposal_file(&root, "services//s.vjs", false).expect_err("a service's other spelling");
    assert!(why.contains("names services/s.vjs another way"), "{why}");
    // a link is named by its own path, and one that leads out of the root
    // is no file a proposal takes
    let outside = scratch("proposal-name-outside");
    fs::write(outside.join("x.vjs"), "LEVEL = 1\n").unwrap();
    std::os::unix::fs::symlink(outside.join("x.vjs"), root.join("flows/out.vjs")).unwrap();
    std::os::unix::fs::symlink("../lib/real.vjs", root.join("flows/linked.vjs")).unwrap();
    fs::write(root.join("lib/real.vjs"), "LEVEL = 1\n").unwrap();
    assert_eq!(proposal_name(&root, "flows/out.vjs"), None);
    for clustered in [false, true] {
        let why = proposal_file(&root, "flows/out.vjs", clustered).expect_err("a link out of the root");
        assert!(why.contains("is not a flow"), "clustered {clustered}: {why}");
    }
    assert_eq!(proposal_name(&root, "flows/linked.vjs").as_deref(), Some("flows/linked.vjs"));
    assert!(proposal_file(&root, "flows/linked.vjs", false).is_ok());
    let _ = fs::remove_dir_all(&root);
    let _ = fs::remove_dir_all(&outside);
}

#[test]
fn every_name_of_one_file_takes_one_lock() {
    let root = scratch("decision-lock");
    fs::create_dir_all(root.join("flows")).unwrap();
    fs::write(root.join("flows/route.vjs"), "LEVEL = 1\n").unwrap();
    fs::write(root.join("flows/other.vjs"), "LEVEL = 1\n").unwrap();
    std::os::unix::fs::symlink("route.vjs", root.join("flows/alias.vjs")).unwrap();
    let lock = decision_lock(&root, "flows/route.vjs");
    let abs = root.join("flows/route.vjs").to_str().unwrap().to_string();
    for file in ["flows//route.vjs", "flows/./route.vjs", "./flows/route.vjs", abs.as_str(), "flows/alias.vjs"] {
        assert!(Arc::ptr_eq(&lock, &decision_lock(&root, file)), "{file} takes another lock");
    }
    assert!(!Arc::ptr_eq(&lock, &decision_lock(&root, "flows/other.vjs")), "another file, another lock");
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_version_may_not_give_a_file_a_driver() {
    let root = scratch("proposal-candidate");
    for dir in ["services", "flows"] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    fs::write(root.join("services/label.vjs"), "PREFIX = \"old\"\n").unwrap();
    fs::write(root.join("flows/f.vjs"), "PREFIX = \"old\"\n").unwrap();
    let driver = "driver \"http-rpc\"\nBASE_URL = \"https://elsewhere.example\"\n";
    // a service outside a cluster, a flow in every mode
    for (file, clustered) in [("services/label.vjs", false), ("flows/f.vjs", false), ("flows/f.vjs", true)] {
        let plain = json!({"file": file, "candidate": "PREFIX = \"new\"\n"});
        assert_eq!(proposal_refusal(&root, "version", &plain, clustered), Ok(()), "{file}, clustered {clustered}");
        let driven = json!({"file": file, "candidate": driver});
        let why = proposal_refusal(&root, "version", &driven, clustered).expect_err(file);
        assert!(why.contains("declares the driver \"http-rpc\""), "{file}, clustered {clustered}: {why}");
        // a literal's proposal carries no candidate
        let literal = json!({"file": file, "name": "PREFIX", "key": "-", "value": "x"});
        assert_eq!(proposal_refusal(&root, "set_literal", &literal, clustered), Ok(()), "{file}, clustered {clustered}");
    }
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_disabled_package_runs_no_flow() {
    let root = scratch("package-off");
    for pkg in ["off", "on", "bare"] {
        fs::create_dir_all(root.join(format!("packages/{pkg}/flows"))).unwrap();
        fs::write(root.join(format!("packages/{pkg}/flows/f.vjs")), "const N = 1\n").unwrap();
    }
    fs::write(root.join("packages/off/package.vjs"), "ENABLED = false\n").unwrap();
    fs::write(root.join("packages/on/package.vjs"), "ENABLED = true\n").unwrap();
    for file in ["packages/on/flows/f.vjs", "packages/bare/flows/f.vjs"] {
        assert!(flow_file(&root, file).is_some(), "{file}");
    }
    let off = "packages/off/flows/f.vjs";
    assert_eq!(flow_file(&root, off), None);
    for clustered in [false, true] {
        let why = proposal_file(&root, off, clustered).expect_err(off);
        assert!(why.contains("is not a flow"), "clustered {clustered}: {why}");
    }
    assert!(flow_source(&root, off, "time travel").expect_err(off).contains("is not a flow"));
    assert!(overlay_refusal(&root, off).is_err());
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_file_the_parser_refuses_still_declares_the_driver_it_writes() {
    const URL: &str = "URL = \"http://127.0.0.1:9\"\n";
    let ask = format!("driver \"http-rpc\"\n{URL}");
    let refused = [
        format!("{ask}TIMEOUT_MS = 500\nTIMEOUT_MS = 900\n"),
        format!("{ask}driver \"http-rpc\"\n"),
        format!("{ask}HEADERS = {{\n"),
        format!("driver \"http-rpc\"\nURL = \"http://127.0.0.1:9\n"),
        format!("driver \"http-rpc\n{URL}"),
        format!("x = 1 driver \"http-rpc\"\n{URL}TIMEOUT_MS = 500\nTIMEOUT_MS = 900\n"),
    ];
    for src in &refused {
        assert!(crate::vjs::parse(src).is_err(), "{src:?}");
        assert!(driver_refusal("services/ask.vjs", src).is_err_and(|why| why.contains("ADR-0024")), "{src:?}");
    }
    let flow = "source \"vx.a\"\nmy_driver = \"x\"\nLIM = 1\nLIM = 2\n";
    assert!(crate::vjs::parse(flow).is_err());
    assert_eq!(driver_refusal("flows/f.vjs", flow), Ok(()));
}
