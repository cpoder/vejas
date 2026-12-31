use super::*;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("vejas-door-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// The door's answer to a request that presents `given`.
fn door(governed: bool, agent: Option<&str>, write: Option<&str>, given: Option<&str>) -> Result<McpCaller, (u16, String)> {
    mcp_door(governed, agent, write, |t| given == Some(t))
}

#[test]
fn in_governed_mode_mcp_takes_the_agents_credential_alone() {
    let governed = |agent, given| door(true, agent, Some("operator"), given);
    assert_eq!(governed(Some("agent"), Some("agent")), Ok(McpCaller::Agent));
    let (code, why) = governed(Some("agent"), Some("operator")).unwrap_err();
    assert_eq!(code, 403);
    assert!(why.contains("not VEJAS_TOKEN"), "{why}");
    for given in [Some("human"), Some("agent "), None] {
        let (code, why) = governed(Some("agent"), given).unwrap_err();
        assert_eq!(code, 401, "{given:?}");
        assert!(why.contains("send VEJAS_AGENT_TOKEN as a bearer token"), "{why}");
    }
    // without the agent's credential, /mcp is closed, and says why
    for given in [Some("operator"), Some("agent"), None] {
        assert_eq!(governed(None, given), Err((403, MCP_CLOSED.to_string())), "{given:?}");
    }
}

#[test]
fn outside_governed_mode_mcp_takes_either_credential() {
    assert_eq!(door(false, None, None, None), Ok(McpCaller::Open));
    assert_eq!(door(false, None, None, Some("x")), Ok(McpCaller::Open));
    assert_eq!(door(false, Some("agent"), None, Some("agent")), Ok(McpCaller::Agent));
    assert_eq!(door(false, Some("agent"), None, None).unwrap_err().0, 401);
    assert_eq!(door(false, None, Some("operator"), Some("operator")), Ok(McpCaller::Operator));
    assert_eq!(door(false, None, Some("operator"), Some("x")).unwrap_err().0, 401);
    let both = |given| door(false, Some("agent"), Some("operator"), given);
    assert_eq!(both(Some("agent")), Ok(McpCaller::Agent));
    assert_eq!(both(Some("operator")), Ok(McpCaller::Operator));
    assert_eq!(both(Some("human")).unwrap_err().0, 401);
}

#[test]
fn each_call_says_what_became_of_it() {
    let root = scratch("outcomes");
    for file in ["flows/x.vjs", "services/x.vjs"] {
        fs::create_dir_all(root.join(file).parent().unwrap()).unwrap();
        fs::write(root.join(file), "tool \"t\"\nrespond 200, {}\n").unwrap();
    }
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
    let call = |name: &str, args: Value| {
        mcp_dispatch(&root, &registry, &json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": args}}), None)
    };
    let (_, outcome) = mcp_dispatch(&root, &registry, &json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}), None);
    assert_eq!(outcome, AgentOutcome::Served);
    // a name two files give: refused by the door, in every mode
    let (reply, outcome) = call("flow_x", json!({}));
    assert_eq!(outcome, AgentOutcome::Door, "{reply:?}");
    // code past its size: served, and a bound stopped it
    let big = "#".repeat(CODE_MAX + 1);
    let (reply, outcome) = call("vejas_time_travel", json!({"file": "flows/x.vjs", "candidate": big}));
    assert_eq!(outcome, AgentOutcome::Budget, "{reply:?}");
    // what an earlier call left noted on the thread is not this one's
    budget::note();
    let (reply, outcome) = call("vejas_language", json!({}));
    assert_eq!(outcome, AgentOutcome::Served, "{reply:?}");
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn the_trace_names_the_call_and_never_its_arguments() {
    let call = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "vejas_read", "arguments": {"file": "flows/secret-path.vjs"}}});
    assert_eq!(mcp_named(&call), "tools/call vejas_read");
    assert_eq!(mcp_named(&json!({"method": "tools/list", "params": {"name": "x"}})), "tools/list");
    assert_eq!(mcp_named(&json!({"id": 1})), "(no method)");
    // one line each, whatever the agent's text holds
    assert_eq!(agent_named("tools/call a\nb\u{202e}"), "tools/call a\\u{a}b\\u{202e}");
    let long = "x".repeat(150);
    assert_eq!(agent_named(&long), format!("{}...", "x".repeat(100)));
}

#[test]
fn a_refusal_past_the_rate_writes_twenty_lines_a_minute() {
    let start = Instant::now();
    let mut minute = (None, 0);
    for n in 1..=25 {
        assert_eq!(in_its_minute(&mut minute, start + Duration::from_secs(n / 2)), n as u32);
    }
    // a minute after it started, another starts
    assert_eq!(in_its_minute(&mut minute, start + Duration::from_secs(60)), 1);
    assert_eq!(AGENT_LINES_A_MINUTE, 20);
    let unbounded: Vec<&str> = [
        AgentOutcome::Served,
        AgentOutcome::Door,
        AgentOutcome::Rate,
        AgentOutcome::Batch,
        AgentOutcome::Closed,
        AgentOutcome::Slots,
        AgentOutcome::Budget,
    ]
    .into_iter()
    .filter(|o| o.past_the_rate())
    .map(AgentOutcome::label)
    .collect();
    assert_eq!(unbounded, ["rate", "batch", "closed", "slots"]);
}

#[test]
fn the_sap_tools_reach_the_sap_bridge_alone() {
    let root = scratch("sap");
    let manifest = |file: &str, driver: &str, cmd: &str, subject: &str| {
        let path = root.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, format!("# connector: c\ndriver \"{driver}\"\nREQUEST_SUBJECT = \"{subject}\"\nCMD = \"{cmd}\"\n")).unwrap();
    };
    manifest("connectors/orders.vjs", "exec-rpc", "/usr/local/bin/orders-rpc", "vxrpc.orders");
    manifest("connectors/idocs.vjs", "exec-stream-source", "/opt/vejas/vejas-sap-rfc idoc-server", "vxrpc.idocs");
    let why = sap_subject(&root).unwrap_err();
    assert!(why.starts_with("no connector runs the SAP bridge: the sap_* tools reach only an exec-rpc connector whose CMD starts vejas-sap-rfc"), "{why}");
    manifest("connectors/sap.vjs", "exec-rpc", "/opt/vejas/vejas-sap-rfc", "vxrpc.sap");
    assert_eq!(sap_subject(&root), Ok("vxrpc.sap".to_string()));
    // a package that is off runs no connector
    manifest("packages/off/connectors/sap.vjs", "exec-rpc", "vejas-sap-rfc", "vxrpc.off");
    fs::write(root.join("packages/off/package.vjs"), "ENABLED = false\n").unwrap();
    assert_eq!(sap_subject(&root), Ok("vxrpc.sap".to_string()));
    manifest("packages/on/connectors/sap.vjs", "exec-rpc", "vejas-sap-rfc --trace", "vxrpc.on");
    let why = sap_subject(&root).unwrap_err();
    assert!(why.starts_with("2 connectors run the SAP bridge, "), "{why}");
    assert!(why.contains("connectors/sap.vjs") && why.contains("packages/on/connectors/sap.vjs"), "{why}");
    for cmd in ["/opt/vejas-sap-rfc-wrapper", "sh -c vejas-sap-rfc", "", "vejas-sap-rfc.sh"] {
        assert!(!starts_sap_bridge(cmd), "{cmd}");
    }
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn the_agents_credential_differs_from_the_two_others() {
    assert_eq!(agent_token_refusal(None, Some("w"), Some("a")), None);
    assert_eq!(agent_token_refusal(Some("g"), Some("w"), Some("a")), None);
    assert_eq!(agent_token_refusal(Some("g"), Some("w"), None), None);
    // without VEJAS_TOKEN every write is open, and the agent's credential
    // confines nothing
    for approval in [None, Some("a")] {
        let why = agent_token_refusal(Some("g"), None, approval).unwrap();
        assert!(why.starts_with("VEJAS_AGENT_TOKEN is set and VEJAS_TOKEN is not: refusing to start"), "{why}");
        assert!(why.contains("Set VEJAS_TOKEN too"), "{why}");
    }
    let why = agent_token_refusal(Some("same"), Some("same"), Some("a")).unwrap();
    assert!(why.starts_with("VEJAS_AGENT_TOKEN and VEJAS_TOKEN are equal"), "{why}");
    let why = agent_token_refusal(Some("same"), Some("w"), Some("same")).unwrap();
    assert!(why.starts_with("VEJAS_AGENT_TOKEN and VEJAS_APPROVAL_TOKEN are equal"), "{why}");
    // the refusal never shows a value
    assert!(!why.contains("same"), "{why}");
}

#[test]
fn the_agents_rate_is_a_whole_number() {
    assert_eq!(agent_rate(None), Ok(AGENT_RATE_DEFAULT));
    assert_eq!(agent_rate(Some("")), Ok(AGENT_RATE_DEFAULT));
    assert_eq!(agent_rate(Some("1")), Ok(1));
    assert_eq!(agent_rate(Some("10000")), Ok(AGENT_RATE_MAX));
    for bad in ["0", "10001", "abc", "+5", " 5", "5 ", "-1", "1.5", "60/min"] {
        let why = agent_rate(Some(bad)).expect_err(bad);
        assert!(why.starts_with(&format!("VEJAS_AGENT_RATE is {bad:?}: ")), "{why}");
    }
}

#[test]
fn the_agents_share_of_the_request_slots_is_a_whole_number() {
    assert_eq!(agent_inflight(None, 256), Ok(AGENT_INFLIGHT_DEFAULT));
    assert_eq!(agent_inflight(Some(""), 256), Ok(2));
    assert_eq!(agent_inflight(Some("1"), 256), Ok(1));
    assert_eq!(agent_inflight(Some("256"), 256), Ok(256));
    assert_eq!(agent_inflight(Some("32"), 32), Ok(32), "a public runtime's slots");
    for bad in ["0", "257", "abc", "+2", " 2", "2 ", "-1", "1.5", "99999999999999999999999"] {
        let why = agent_inflight(Some(bad), 256).expect_err(bad);
        assert!(why.starts_with(&format!("VEJAS_AGENT_INFLIGHT is {bad:?}: ")), "{why}");
        assert!(why.contains("from 1 to 256") && why.ends_with("Refusing to start."), "{why}");
    }
    assert!(agent_inflight(Some("33"), 32).is_err(), "past a public runtime's slots");
}

#[test]
fn the_agent_holds_its_share_and_never_the_last_slot() {
    assert_eq!(agent_share(256, AGENT_INFLIGHT_DEFAULT), 2, "the default binds");
    assert_eq!(agent_share(3, 2), 2);
    assert_eq!(agent_share(2, 2), 1, "the last slot binds");
    assert_eq!(agent_share(1, 2), 0, "one slot: none for the agent");
    assert_eq!(agent_share(256, 256), 255);
    // the refusal names the bound that holds
    let why = agent_inflight_refusal(agent_share(256, 2), 256);
    assert!(why.contains("at most 2 requests in flight (VEJAS_AGENT_INFLIGHT)"), "{why}");
    let why = agent_inflight_refusal(agent_share(2, 2), 2);
    assert!(why.contains("at most 1 request in flight, so that one of the 2 request slots (VEJAS_HTTP_MAX_INFLIGHT)"), "{why}");
}

#[test]
fn past_its_rate_a_call_is_refused_and_nothing_waits() {
    let mut calls = VecDeque::new();
    let start = Instant::now();
    for _ in 0..3 {
        assert_eq!(agent_call(&mut calls, 3, start), Ok(()));
    }
    assert_eq!(agent_call(&mut calls, 3, start), Err(Duration::from_secs(60)));
    let later = start + Duration::from_secs(59);
    assert_eq!(agent_call(&mut calls, 3, later), Err(Duration::from_secs(1)));
    // a refused call is not counted: a minute after the three, one more goes
    let minute = start + Duration::from_secs(60);
    assert_eq!(agent_call(&mut calls, 3, minute), Ok(()));
    assert_eq!(calls.len(), 1);
}

#[test]
fn in_governed_mode_tools_list_shows_the_door() {
    let root = scratch("list");
    fs::create_dir_all(root.join("flows")).unwrap();
    fs::write(root.join("flows/lookup.vjs"), "tool \"look an order up\"\nrespond 200, {}\n").unwrap();
    let names = |governed| -> Vec<String> {
        mcp_tools(&root, governed).unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect()
    };
    let mut served: Vec<String> = builtin_tools(agent_available())
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .filter(|n| agent_door(n) == Some(AgentDoor::Serves))
        .collect();
    served.push("flow_lookup".into());
    assert_eq!(names(true), served);
    let all = names(false);
    for refused in ["sap_call", "sap_send_idoc", "vejas_test_connector", "vejas_reload", "vejas_set_literal", "vejas_dlq_purge", "vejas_set_secret"] {
        assert!(!names(true).contains(&refused.to_string()), "{refused} listed in governed mode");
        assert!(all.contains(&refused.to_string()), "{refused} missing outside governed mode");
    }
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_tool_lives_in_a_file_the_runtime_runs() {
    let root = scratch("files");
    let tool = |file: &str| {
        let path = root.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, format!("tool \"{file}\"\nrespond 200, {{}}\n")).unwrap();
    };
    for file in ["flows/a.vjs", "flows/_b.vjs", "services/s.vjs", "services/_t.vjs", "packages/on/flows/c.vjs", "packages/off/flows/d.vjs", "packages/off/services/e.vjs"] {
        tool(file);
    }
    fs::write(root.join("packages/on/package.vjs"), "ENABLED = true\n").unwrap();
    fs::write(root.join("packages/off/package.vjs"), "ENABLED = false\n").unwrap();
    let (tools, collisions) = flow_tools(&root).unwrap();
    let names: Vec<&str> = tools.iter().map(|(n, _, _)| n.as_str()).collect();
    assert_eq!(names, ["flow_a", "flow_on_c", "flow_s"]);
    assert!(collisions.is_empty(), "{collisions:?}");
    for name in ["flow__b", "flow__t", "flow_off_d", "flow_off_e"] {
        assert_eq!(flow_tool_file(&root, name), Ok(None), "{name} served");
    }
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_tool_name_is_what_clients_take() {
    let root = scratch("names");
    let long = "x".repeat(60);
    let stems = ["a.b", "a b", "Foo", "foo", "caf\u{e9}", "cafe\u{301}", long.as_str(), "ok-1_x"];
    fs::create_dir_all(root.join("flows")).unwrap();
    for stem in stems {
        fs::write(root.join(format!("flows/{stem}.vjs")), "tool \"t\"\nrespond 200, {}\n").unwrap();
    }
    let (tools, refused) = flow_tools(&root).unwrap();
    let names: Vec<&str> = tools.iter().map(|(n, _, _)| n.as_str()).collect();
    assert_eq!(names, ["flow_ok-1_x"]);
    assert_eq!(refused.len(), 7, "{refused:?}");
    for stem in ["a.b", "a b", "caf\u{e9}", "cafe\u{301}"] {
        let why = flow_tool_file(&root, &format!("flow_{stem}")).unwrap_err();
        assert!(why.contains("holds a character outside A-Z, a-z, 0-9, _ and -"), "{why}");
    }
    let why = flow_tool_file(&root, &format!("flow_{long}")).unwrap_err();
    assert!(why.contains("takes 65 characters, and a client takes 64 at most"), "{why}");
    // one name to a client that ignores case: neither is served
    for name in ["flow_Foo", "flow_foo"] {
        let why = flow_tool_file(&root, name).unwrap_err();
        assert!(why.starts_with("refused: the tools flow_Foo and flow_foo, one name to a client that ignores case"), "{why}");
        assert!(why.contains("flows/Foo.vjs") && why.contains("flows/foo.vjs"), "{why}");
    }
    assert!(flow_tool_file(&root, "flow_ok-1_x").unwrap().is_some());
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn a_tool_name_two_files_give_serves_neither() {
    let root = scratch("collide");
    for file in ["flows/x.vjs", "services/x.vjs", "packages/a/flows/b_c.vjs", "packages/a_b/flows/c.vjs", "flows/y.vjs"] {
        let path = root.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, "tool \"t\"\nrespond 200, {}\n").unwrap();
    }
    let (tools, collisions) = flow_tools(&root).unwrap();
    let names: Vec<&str> = tools.iter().map(|(n, _, _)| n.as_str()).collect();
    assert_eq!(names, ["flow_y"]);
    assert_eq!(collisions.keys().collect::<Vec<_>>(), ["flow_a_b_c", "flow_x"]);
    let why = flow_tool_file(&root, "flow_x").unwrap_err();
    assert!(why.contains("flows/x.vjs and services/x.vjs") && why.contains("unique"), "{why}");
    let why = flow_tool_file(&root, "flow_a_b_c").unwrap_err();
    assert!(why.contains("packages/a/flows/b_c.vjs") && why.contains("packages/a_b/flows/c.vjs"), "{why}");
    // in every mode: the call is refused before any list is looked at
    let why = mcp_tool_door(&root, "flow_x").unwrap_err();
    assert!(why.starts_with("refused: the tool flow_x is declared by"), "{why}");
    let _ = fs::remove_dir_all(&root);
}

/// The book's MCP reference is what an agent reads in `tools/list`, tool by
/// tool and word for word, a `<` written `\<` so that the page shows it.
#[test]
fn the_book_lists_the_tools_agents_see() {
    let book = include_str!("../../../docs/book/src/reference/mcp-tools.md");
    let mut sections = book.split("\n## `").skip(1);
    for tool in builtin_tools(true) {
        let name = tool["name"].as_str().unwrap();
        let want = format!("{name}`\n\n{}\n", tool["description"].as_str().unwrap().replace('<', "\\<"));
        let got = sections.next().unwrap_or_else(|| panic!("the book stops before {name}"));
        assert_eq!(got.trim_end_matches('\n').to_string() + "\n", want, "docs/book/src/reference/mcp-tools.md, {name}");
    }
    assert!(sections.next().is_none(), "the book lists a tool the runtime does not serve");
}

/// A `key` that is neither a text nor null edits nothing, at the tools' door
/// and in a proposal's payload, where its change is taken, shown and approved.
#[test]
fn a_key_that_is_no_text_is_refused() {
    let refused = "`key` is a row's name in quotes, or null for the whole constant";
    let root = std::env::temp_dir().join(format!("vejas-key-{}", std::process::id()));
    let registry: Registry = Default::default();
    let args = json!({"file": "flows/x.vjs", "name": "T", "key": 5, "value": 1});
    for tool in ["vejas_set_literal", "vejas_replay_literal"] {
        assert_eq!(mcp_call(&root, &registry, tool, &args, None, None), Err(refused.to_string()), "{tool}");
    }
    // a rollback reads no value
    let unvalued = json!({"file": "flows/x.vjs", "name": "T", "key": 5});
    assert_eq!(mcp_call(&root, &registry, "vejas_rollback_literal", &unvalued, None, None), Err(refused.to_string()));
    let table = "T = {\"5\": 0}\n";
    assert_eq!(proposed_source("set_literal", &args, table), Err(refused.to_string()));
}
