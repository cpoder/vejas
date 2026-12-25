use super::*;

#[test]
fn a_rollback_reads_past_a_promote_s_intent() {
    let promote = |kind: Option<&str>, before: u32, after: u32| {
        let mut record = json!({"name": "LEVEL", "key": "-", "before": before, "after": after});
        if let Some(kind) = kind {
            record["kind"] = json!(kind);
        }
        record
    };
    // a promote that landed, then one whose intent alone is in the audit
    let records = [promote(None, 1, 2), promote(Some(PROMOTE_INTENT), 2, 3)];
    assert_eq!(last_promote(&records, "LEVEL", "-").map(|r| r["before"].clone()), Some(json!(1)));
    assert!(last_promote(&records[1..], "LEVEL", "-").is_none());
    assert!(last_promote(&records, "LIMIT", "-").is_none());
}

#[test]
fn a_rollback_puts_back_no_value_the_audit_did_not_keep() {
    let refused = "the former value of api_key was not kept, as it reads as a credential; set it by hand";
    let record = |masked: Value| json!({"name": "AUTH", "key": "api_key", "before": "<masked>", "masked": masked});
    assert_eq!(restorable(&record(json!(["before", "after"])), "AUTH", "api_key"), Err(refused.to_string()));
    assert!(restorable(&record(json!(["before"])), "API_KEY", "-").unwrap_err().contains("of API_KEY was"));
    // an answer is masked: the sentence comes through whole
    assert_eq!(crate::record::shown().error(refused), refused);
    // what was written may be masked, and the former value kept
    assert_eq!(restorable(&record(json!(["after"])), "AUTH", "api_key"), Ok(json!("<masked>")));
    // a record that says nothing of the masks, and a value that reads as a mark
    assert_eq!(restorable(&json!({"before": "<masked>"}), "LEVEL", "-"), Ok(json!("<masked>")));
}

#[test]
fn the_runtime_says_when_a_claim_lives_less_than_a_minute() {
    let age = |secs| proposals::Bounds { max_age_secs: secs, ..Default::default() };
    let said = short_age(&age(119)).expect("under 120");
    assert!(said.contains("VEJAS_PROPOSALS_MAX_AGE_SECS is 119 s") && said.contains("a claim lives 59 s"), "{said}");
    assert_eq!(short_age(&age(120)), None);
}

#[test]
fn the_runtime_says_when_its_clock_is_ahead_of_the_bus() {
    let bounds = proposals::Bounds::default();
    let bus = UNIX_EPOCH + Duration::from_secs(1_000_000);
    let said = clock_ahead(bus + Duration::from_millis(2_500), bus, &bounds).expect("2.5 s ahead");
    assert!(said.contains("2.5 s ahead of the bus's") && said.contains("that much early"), "{said}");
    assert_eq!(clock_ahead(bus + Duration::from_millis(1_900), bus, &bounds), None);
    assert_eq!(clock_ahead(bus - Duration::from_secs(30), bus, &bounds), None, "behind it");
}

// A kafka-in unit in the topology: its topic, each partition's holder as
// the view names it, or this instance for a partition it fetches, and
// the lag of those it fetches. A public page shows the topic alone.
#[test]
fn a_kafka_unit_shows_its_topic_its_holders_and_its_lags() {
    let mut k = metrics::Kafka { topic: "orders".into(), parts: 3, ..Default::default() };
    k.lag.insert(0, 5);
    k.holders = Some([(0, "stale".to_string()), (1, "B".to_string())].into_iter().collect());
    assert_eq!(
        kafka_topology(&k, "A", false),
        json!({"topic": "orders", "instance": "A", "partitions": [
            {"partition": 0, "holder": "A", "lag": 5},
            {"partition": 1, "holder": "B"},
            {"partition": 2, "holder": null},
        ]})
    );
    assert_eq!(kafka_topology(&k, "A", true), json!({"topic": "orders"}));
    let out = metrics::Kafka { topic: "orders.out".into(), parts: 3, out: true, ..Default::default() };
    assert_eq!(kafka_topology(&out, "A", false), json!({"topic": "orders.out"}));
    k.holders = None;
    assert_eq!(kafka_topology(&k, "A", false)["partitions"][1], json!({"partition": 1, "holder": null}));
}
