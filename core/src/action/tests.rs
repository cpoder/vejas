use super::*;

/// The whole text of a card, which an approval names by its hash.
#[test]
fn a_card_reads_so() {
    let answer: Vec<u32> = (0..50).collect();
    let shown = json!({
        "calls": {"service": "crm:close", "args": {"ticket": 7}},
        "sends": [
            {"subject": "vx.tickets.closed", "payload": {"ticket": 7, "note": "a\nb"}, "key": "7",
             "headers": {"x-by": "agent"}, "time": 1000},
            {"subject": "vx.a b", "payload": null},
        ],
        "remembers": [{"key": "close:7", "for": "7d"}],
        "input": {"ticket": 7},
        "took": [
            {"service": "crm:get", "args": {"id": 7}, "at": 1_800_000_000u64 / 86_400 * 86_400 + 37_862, "answer": answer},
            {"service": "crm:list", "args": {}, "at": 0, "failed": "crm:list: HTTP 503"},
            {"seen": "close:7", "held": false},
        ],
        "files": [{"path": "packs/crm/flows/close.vjs", "sha256": "3f2a"}],
    });
    let mut facts = String::from("\n [");
    for n in 0..39 {
        facts += &format!("\n   {n},");
    }
    let expected = format!(
        r##"action close
@calls crm:close, with
+{{
+  "ticket": 7
+}}
@then sends vx.tickets.closed, with key "7", with headers {{"x-by":"agent"}}, with time 1000
+{{
+  "note": "a\nb",
+  "ticket": 7
+}}
@then sends "vx.a b"
+null
@then remembers "close:7" for 7d
@after crm:close it reads and answers: it sends and remembers nothing more
@the agent gave
 {{
   "ticket": 7
 }}
@it read crm:get, at 10:31:02 UTC, with
 {{
   "id": 7
 }}
@it was answered{facts}
 … 12 more lines, in the trace of this run
@it read crm:list, at 00:00:00 UTC, with
 {{}}
@it failed
 "crm:list: HTTP 503"
@it asked seen "close:7": no
@files
 packs/crm/flows/close.vjs 3f2a"##
    );
    assert_eq!(card("close", &shown).text("action", "close"), expected);
}

#[test]
fn a_card_with_no_call_says_what_is_sent_and_nothing_of_after() {
    let shown = json!({"calls": null, "sends": [{"subject": "vx.a", "payload": 1}], "remembers": [], "input": {}, "took": [], "files": []});
    assert_eq!(card("t", &shown).text("action", "t"), "action t\n@sends vx.a\n+1\n@the agent gave\n {}\n@files");
}
