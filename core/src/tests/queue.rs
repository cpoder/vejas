use super::*;

#[test]
fn a_rollback_puts_back_no_value_the_audit_did_not_keep() {
    let refused = "the former value of api_key was not kept, as it reads as a credential; set it by hand";
    let record = |masked: Value| json!({"name": "AUTH", "key": "api_key", "before": "<masked>", "masked": masked});
    assert_eq!(restorable(&record(json!(["before", "after"])), "AUTH", Some("api_key")), Err(refused.to_string()));
    assert!(restorable(&record(json!(["before"])), "API_KEY", None).unwrap_err().contains("of API_KEY was"));
    // an answer is masked: the sentence comes through whole
    assert_eq!(crate::record::shown().error(refused), refused);
    // what was written may be masked, and the former value kept
    assert_eq!(restorable(&record(json!(["after"])), "AUTH", Some("api_key")), Ok(json!("<masked>")));
    // a record that says nothing of the masks, and a value that reads as a mark
    assert_eq!(restorable(&json!({"before": "<masked>"}), "LEVEL", None), Ok(json!("<masked>")));
}

#[test]
fn the_runtime_says_when_a_claim_lives_less_than_a_minute() {
    let age = |secs| proposals::Bounds { max_age_secs: secs, ..Default::default() };
    let said = short_age(&age(119)).expect("under 120");
    assert!(said.contains("VEJAS_PROPOSALS_MAX_AGE_SECS is 119 s") && said.contains("a claim lives 59 s"), "{said}");
    assert_eq!(short_age(&age(120)), None);
}

#[test]
fn the_runtime_says_when_its_clock_is_off_the_bus() {
    let bounds = proposals::Bounds::default();
    let bus = UNIX_EPOCH + Duration::from_secs(1_000_000);
    let off = |sent, got| clock_off(sent, got, bus, &bounds);
    let ms = Duration::from_millis;
    let said = off(bus + ms(2_500), bus + ms(2_600)).expect("2.5 s ahead");
    assert!(said.contains("2.5 s ahead of the bus's") && said.contains("that much early"), "{said}");
    let said = off(bus - ms(30_100), bus - ms(30_000)).expect("30 s behind");
    assert!(said.contains("30.0 s behind the bus's") && said.contains("that much late"), "{said}");
    assert!(said.contains("`remember`'s windows and a rule's timers"), "{said}");
    assert_eq!(off(bus + ms(1_900), bus + ms(2_100)), None);
    // a slow answer is no difference between the clocks
    assert_eq!(off(bus - ms(5_000), bus + ms(10)), None);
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
