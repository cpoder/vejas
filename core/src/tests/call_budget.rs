use super::*;

#[test]
fn a_call_takes_at_most_its_code() {
    let most = "x".repeat(CODE_MAX);
    assert_eq!(code_within("the candidate", &most), Ok(()));
    let e = code_within("the candidate", &(most + "x")).unwrap_err();
    assert_eq!(e, format!("the candidate holds {} bytes, and a call takes at most 1024 KiB of code", CODE_MAX + 1));
}

#[test]
fn a_call_shows_its_results_within_its_bound() {
    let result = json!({"seq": 1, "after": {"emits": ["x".repeat(100)]}});
    let size = budget::json_len(&result, usize::MAX).unwrap();
    let mut left = size + 10;
    assert_eq!(&*shown_within(result.clone(), &mut left, || json!({"seq": 1})).text, result.to_string());
    assert_eq!(left, 10, "what it showed is taken from what is left");
    let cut = shown_within(result, &mut left, || json!({"seq": 1, "changed": true}));
    let cut: Value = serde_json::from_str(&cut.text).unwrap();
    assert_eq!((cut["seq"].clone(), cut["changed"].clone()), (json!(1), json!(true)));
    assert!(cut["cut"].as_str().unwrap().contains("at most 64 MiB"), "{cut}");
    assert_eq!(left, 10, "a result cut takes nothing");
}

/// A canary that keeps nothing yet, running or stopped.
fn a_canary(id: u64, running: bool) -> Canary {
    Canary {
        id,
        candidate_hash: String::new(),
        started_at: 0,
        running: Arc::new(AtomicBool::new(running)),
        total: Arc::default(),
        changed: Arc::default(),
        not_recorded: Arc::default(),
        results: VecDeque::new(),
        dropped: 0,
        stop_reason: Arc::default(),
    }
}

#[test]
fn the_canaries_keep_their_last_results_within_their_bounds() {
    let row = |i: usize| ShownResult::of(json!({"seq": i, "text": "x".repeat(90)}), &record::shown(), json!({"seq": i}));
    let size = row(1).len();
    let seqs = |all: &Canaries, flow: &str| {
        let seq = |r: &Kept| serde_json::from_str::<Value>(&r.result.text).unwrap()["seq"].as_u64().unwrap();
        all.by_flow[flow].results.iter().map(seq).collect::<Vec<_>>()
    };
    let mut all = Canaries::default();
    all.start("a".into(), a_canary(1, true));
    for i in 1..=5 {
        all.keep("a", 1, row(i), 3, usize::MAX);
    }
    assert_eq!(seqs(&all, "a"), [3, 4, 5], "the last rows");
    assert_eq!((all.by_flow["a"].dropped, all.kept), (0, 3 * size), "a ring past its rows drops nothing");
    // all rings within the bytes: a stopped canary's results go first,
    // oldest first, then a running one's, oldest first
    all.start("b".into(), a_canary(2, false));
    all.keep("b", 2, row(6), 100, 5 * size);
    all.keep("b", 2, row(7), 100, 5 * size);
    all.start("c".into(), a_canary(3, true));
    all.keep("c", 3, row(8), 100, 5 * size);
    assert_eq!((seqs(&all, "a"), seqs(&all, "b"), seqs(&all, "c")), (vec![3, 4, 5], vec![7], vec![8]));
    assert_eq!((all.by_flow["a"].dropped, all.by_flow["b"].dropped, all.kept), (0, 1, 5 * size));
    all.keep("c", 3, row(9), 100, 4 * size);
    assert_eq!((seqs(&all, "a"), seqs(&all, "b"), seqs(&all, "c")), (vec![4, 5], vec![], vec![8, 9]));
    let dropped = |all: &Canaries| ["a", "b", "c"].map(|f| all.by_flow[f].dropped);
    assert_eq!((dropped(&all), all.kept), ([1, 2, 0], 4 * size));
    // a canary started again on a flow lets go of what the one before
    // kept, and the thread of the one before keeps nothing more
    all.start("c".into(), a_canary(4, true));
    assert_eq!(all.kept, 2 * size);
    all.keep("c", 3, row(10), 100, usize::MAX);
    assert!(seqs(&all, "c").is_empty());
    assert_eq!(all.kept, 2 * size);
}

/// A list of `n` zeros, which takes 16 times its JSON as values.
fn zeros(n: usize) -> Value {
    Value::Array(vec![json!(0); n])
}

#[test]
fn a_shown_run_gives_its_emits_as_the_run_left_them() {
    // the run reads a list of 2^16 numbers and emits it: what the shown
    // run gives holds no more than the run held
    let event = json!({"l": zeros(1 << 16)});
    let size = budget::measure(&event["l"], usize::MAX).0;
    let prog = vjs::parse("source \"vx.moved\"\nemit \"vx.out\", {l: event.l}\n").unwrap();
    let root = std::env::temp_dir();
    let (ran, _, run) = budget::held_while(|| {
        vjs::run_with(&prog, &event, serde_json::Map::new(), &mut vjs::Engine::shadow(root.clone(), String::new()))
    });
    assert!(ran.is_ok());
    drop(ran);
    let (out, _, shown) =
        budget::held_while(|| shadow_emits(&prog, &event, &root, "", None, None, &mut budget::Call::default()));
    assert_eq!(out["emits"][0]["payload"]["l"], event["l"]);
    assert!(shown < run + size / 2, "the run held {run} bytes at most, and its shown run {shown}: a list is {size}");
}

#[test]
fn a_result_takes_the_emits_of_its_runs_as_they_are() {
    let emits = || json!({"emits": [{"subject": "vx.out", "payload": {"l": zeros(1 << 16)}}], "error": null});
    let (before, after) = (emits(), emits());
    let size = budget::measure(&before, usize::MAX).0;
    let (result, _, most) = budget::held_while(|| run_result(json!({"seq": 1}), before, after, false, vec![]));
    assert_eq!(result["after"]["emits"][0]["payload"]["l"].as_array().map(Vec::len), Some(1 << 16));
    assert!(most < size / 4, "{most} bytes more at most, for two runs' emits of {size} bytes each");
}

#[test]
fn an_answer_is_masked_as_the_masks_stand_when_it_is_written() {
    let later = "Ans-handed-later-5582";
    let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"note": later}}]}});
    let kept = ShownResult::of(result, &record::shown(), json!({"seq": 1}));
    assert!(kept.text.contains(later), "no store handed it out yet");
    crate::secrets::hand_out(later);
    let answer = answer_with(json!({"events": 1}), vec![kept]);
    assert!(!answer.contains(later), "{answer}");
}

#[test]
fn a_result_is_kept_as_its_text_and_its_values_are_held_once_on_the_way() {
    let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"l": zeros(1 << 16)}}]}});
    let size = budget::measure(&result, usize::MAX).0;
    let json = budget::json_len(&result, usize::MAX).unwrap();
    let scrub = record::shown();
    let (kept, held, most) = budget::held_while(|| ShownResult::of(result, &scrub, json!({"seq": 1})));
    assert_eq!(kept.len(), json);
    // the values went, and its text stays: 16 times less
    assert!(held < json as isize - size as isize + 4096, "held {held} more bytes, for {json} of JSON and {size} of values");
    // masked, then written: the payload is never held twice
    assert!(most < size / 2, "{most} bytes more at most, for {size} of values");
}

#[test]
fn an_answer_written_from_texts_is_the_answer_its_values_gave() {
    let handed = "Q7#zk-answer-9031";
    crate::secrets::hand_out(handed);
    let scrub = record::shown();
    let results = [
        json!({"seq": 1, "subject": format!("vx.a.{handed}"), "preview": "{\"k\":1}",
               "before": {"emits": [], "error": null},
               "after": {"emits": [{"subject": "vx.b", "payload": {"k": handed, "n": [1.5, -2, "x"]}}], "error": null},
               "changed": true, "hidden": ["password"]}),
        json!({"seq": 2, "subject": "vx.a", "changed": false, "cut": "the call shows at most 64 MiB"}),
    ];
    let head = json!({"file": "flows/a.vjs", "events": 2, "changed": 1, "not_recorded": 0,
                      "stopped": "steps", "subject": format!("vx.{handed}")});
    let texts: Vec<ShownResult> = results.iter().map(|r| ShownResult::of(r.clone(), &scrub, json!({}))).collect();
    let mut whole = head.clone();
    whole["results"] = Value::Array(results.to_vec());
    let written = answer_of(head, &texts, &scrub, usize::MAX);
    assert_eq!(written, as_shown_with(whole, &scrub).to_string());
    assert!(!written.contains(handed), "{written}");
}

#[test]
fn a_status_lists_the_results_that_changed_first() {
    let mut all = Canaries::default();
    all.start("flow:many".into(), a_canary(1, true));
    for seq in 1..=150u64 {
        let brief = json!({"seq": seq, "changed": seq <= 10});
        all.keep("flow:many", 1, ShownResult::of(brief.clone(), &record::shown(), brief), 500, usize::MAX);
    }
    let read: Value = serde_json::from_str(&canary_status(&Mutex::new(all), "flow:many", &record::shown(), usize::MAX)).unwrap();
    let listed: Vec<u64> = read["results"].as_array().unwrap().iter().map(|r| r["seq"].as_u64().unwrap()).collect();
    let expected: Vec<u64> = (1..=10).rev().chain((61..=150).rev()).collect();
    assert_eq!((listed, &read["results_kept"]), (expected, &json!(150)));
}

#[test]
fn a_result_kept_before_a_value_was_handed_out_is_masked_when_it_is_shown() {
    let later = "Lt9-handed-later-4471";
    let mut all = Canaries::default();
    all.start("flow:late".into(), a_canary(1, true));
    let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"note": later}}]}});
    all.keep("flow:late", 1, ShownResult::of(result, &record::shown(), json!({"seq": 1})), 10, usize::MAX);
    let before = all.kept;
    let all = Mutex::new(all);
    assert!(canary_status(&all, "flow:late", &record::shown(), usize::MAX).contains(later), "no store handed it out yet");
    crate::secrets::hand_out(later);
    let read = canary_status(&all, "flow:late", &record::shown(), usize::MAX);
    assert!(!read.contains(later), "{read}");
    let all = all.into_inner().unwrap();
    // kept at its new size, and counted so
    let now = all.by_flow["flow:late"].results[0].result.len();
    assert!(now < before, "{now} bytes, from {before}");
    assert_eq!((all.kept, all.by_flow["flow:late"].results[0].bytes), (now, now));
}

#[test]
fn the_results_masked_again_stay_within_the_bound_of_the_canaries() {
    // four bytes shown as `<secret>`, eight: each result grows when the
    // masks learn of them
    let short = "Rv5%";
    let result = |seq: u64| json!({"seq": seq, "after": {"emits": [{"subject": "vx.out", "payload": {"k": vec![short; 50]}}]}});
    let mut all = Canaries::default();
    all.start("flow:grows".into(), a_canary(1, true));
    let size = ShownResult::of(result(1), &record::shown(), json!({"seq": 1})).len();
    for seq in 1..=3 {
        all.keep("flow:grows", 1, ShownResult::of(result(seq), &record::shown(), json!({"seq": seq})), 10, 3 * size);
    }
    assert_eq!((all.kept, all.by_flow["flow:grows"].dropped), (3 * size, 0));
    crate::secrets::hand_out(short);
    let all = Mutex::new(all);
    let read: Value = serde_json::from_str(&canary_status(&all, "flow:grows", &record::shown(), 3 * size)).unwrap();
    let all = all.into_inner().unwrap();
    // the oldest went: the two newest, masked, take more than three did
    assert!(all.kept <= 3 * size, "{} bytes kept, past {}", all.kept, 3 * size);
    assert_eq!(read["dropped"], 1, "{read}");
    assert_eq!(read["results"].as_array().map(|r| r.iter().map(|r| r["seq"].clone()).collect::<Vec<_>>()), Some(vec![json!(3), json!(2)]));
}

#[test]
fn a_result_that_cannot_be_read_back_to_be_masked_again_is_withheld() {
    let later = "Wh8-withheld-6620";
    // a text no reader takes back: 129 lists deep
    let deep = format!("{}\"{later}\"{}", "[".repeat(129), "]".repeat(129));
    let kept = ShownResult {
        text: format!("{{\"seq\":1,\"deep\":{deep}}}").into(),
        masks: record::shown().generation(),
        brief: json!({"seq": 1, "changed": true}),
    };
    crate::secrets::hand_out(later);
    let again = kept.again(&record::shown()).expect("the masks moved");
    assert!(!again.text.contains(later), "{}", again.text);
    // its brief in its place, for good: the text it had is gone
    let shown: Value = serde_json::from_str(&again.text).unwrap();
    assert_eq!((shown["seq"].clone(), shown["changed"].clone(), shown.get("deep")), (json!(1), json!(true), None));
    assert!(shown["withheld"].as_str().is_some_and(|why| why.contains("could not be read again")), "{shown}");
}

#[test]
fn a_value_handed_out_later_that_holds_one_masked_before_goes_whole() {
    let first = "Ov7aKnownFirst1234";
    crate::secrets::hand_out(first);
    let later = format!("PreZebra4471{first}PostZebra9902");
    let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"conn": later}}]}});
    let kept = ShownResult::of(result, &record::shown(), json!({"seq": 1}));
    assert!(kept.text.contains("PreZebra4471<secret>PostZebra9902"), "{}", kept.text);
    crate::secrets::hand_out(&later);
    let again = kept.again(&record::shown()).expect("the masks moved");
    assert!(!again.text.contains("Zebra"), "{}", again.text);
}

#[test]
fn a_result_masked_again_reads_as_one_masked_once_with_the_masks_as_they_stand() {
    let first = "Rp5-first-value-8812";
    let later = "Rp5-later-value-3307";
    crate::secrets::hand_out(first);
    let payload = json!({first: "kept", "note": format!("{first} then {later}"), "q": "user=bob&password=Hunter2x"});
    let options = json!({"headers": {first: "kept", "authorization": "Bearer x"}});
    let emit = json!({"subject": "vx.out", "payload": payload, "options": options});
    let result = json!({"seq": 1, "preview": format!("the key {first} was rotated"), "after": {"emits": [emit]}});
    let kept = ShownResult::of(result.clone(), &record::shown(), json!({"seq": 1}));
    crate::secrets::hand_out(later);
    let scrub = record::shown();
    let again = kept.again(&scrub).expect("the masks moved");
    // `<secret>` as the first masks wrote it reads as no name
    assert_eq!(&*again.text, as_shown_with(result, &scrub).to_string());
    assert!(!again.text.contains(later), "{}", again.text);
}

#[test]
fn a_result_that_may_hold_no_value_handed_out_since_is_not_read_again() {
    let kept = ShownResult::of(json!({"seq": 1}), &record::shown(), json!({"seq": 1}));
    crate::secrets::hand_out("Nr8-elsewhere-5561");
    let read = std::rc::Rc::new(std::cell::Cell::new(false));
    let seen = std::rc::Rc::clone(&read);
    MASKING.with(|masking| *masking.borrow_mut() = Some(Box::new(move || seen.set(true))));
    let again = kept.again(&record::shown());
    MASKING.with(|masking| *masking.borrow_mut() = None);
    let again = again.expect("the masks moved");
    assert!(Arc::ptr_eq(&again.text, &kept.text) && !read.get(), "read again: {}", again.text);
}

#[test]
fn a_result_masked_again_goes_back_only_where_its_text_still_is() {
    let mut all = Canaries::default();
    all.start("flow:back".into(), a_canary(1, true));
    let kept = ShownResult::of(json!({"seq": 1, "n": 1}), &record::shown(), json!({"seq": 1}));
    all.keep("flow:back", 1, kept.clone(), 10, usize::MAX);
    let (_, taken) = all.status("flow:back").unwrap();
    let place = taken[0].0;
    let first = ShownResult::of(json!({"seq": 1, "n": "first"}), &record::shown(), json!({"seq": 1}));
    let second = ShownResult::of(json!({"seq": 1, "n": "the second, longer"}), &record::shown(), json!({"seq": 1}));
    all.put_back("flow:back", vec![(place, Arc::clone(&kept.text), first.clone())], usize::MAX);
    // a read that took the result out before the first put it back
    all.put_back("flow:back", vec![(place, Arc::clone(&kept.text), second)], usize::MAX);
    let now = &all.by_flow["flow:back"].results[0];
    assert!(Arc::ptr_eq(&now.result.text, &first.text), "{}", now.result.text);
    assert_eq!((all.kept, now.bytes), (first.len(), first.len()));
}

#[test]
fn a_result_kept_while_a_read_masks_is_masked_as_the_read_masks() {
    let later = "Kw4-kept-meanwhile-7120";
    let all: &'static Mutex<Canaries> = Box::leak(Box::new(Mutex::new(Canaries::default())));
    let result = |seq: u64| json!({"seq": seq, "after": {"emits": [{"subject": "vx.out", "payload": {"note": later}}]}});
    let older = record::shown();
    {
        let mut all = all.lock().unwrap();
        all.start("flow:meanwhile".into(), a_canary(1, true));
        all.keep("flow:meanwhile", 1, ShownResult::of(result(1), &older, json!({"seq": 1})), 10, usize::MAX);
    }
    let meanwhile = ShownResult::of(result(2), &older, json!({"seq": 2}));
    crate::secrets::hand_out(later);
    // the canary's thread keeps its next result, masked before the value
    // was handed out, while the read masks the first again
    MASKING.with(|masking| {
        *masking.borrow_mut() = Some(Box::new(move || {
            if let Ok(mut all) = all.try_lock() {
                all.keep("flow:meanwhile", 1, meanwhile.clone(), 10, usize::MAX);
            }
        }))
    });
    let read = canary_status(all, "flow:meanwhile", &record::shown(), usize::MAX);
    MASKING.with(|masking| *masking.borrow_mut() = None);
    assert!(read.contains("\"seq\":2") && !read.contains(later), "{read}");
}

#[test]
fn a_status_read_masks_again_outside_the_lock_of_the_canaries() {
    let later = "Lk2-masked-outside-3391";
    let all: &'static Mutex<Canaries> = Box::leak(Box::new(Mutex::new(Canaries::default())));
    let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"note": later}}]}});
    {
        let mut all = all.lock().unwrap();
        all.start("flow:lock".into(), a_canary(1, true));
        all.keep("flow:lock", 1, ShownResult::of(result, &record::shown(), json!({"seq": 1})), 10, usize::MAX);
    }
    crate::secrets::hand_out(later);
    let free = std::rc::Rc::new(std::cell::Cell::new(None));
    let seen = std::rc::Rc::clone(&free);
    MASKING.with(|masking| *masking.borrow_mut() = Some(Box::new(move || seen.set(Some(all.try_lock().is_ok())))));
    let read = canary_status(all, "flow:lock", &record::shown(), usize::MAX);
    MASKING.with(|masking| *masking.borrow_mut() = None);
    assert!(!read.contains(later), "{read}");
    assert_eq!(free.get(), Some(true), "the lock was free while the result was masked again");
}

#[test]
fn an_answer_is_measured_again_once_its_results_are_masked_again() {
    // four bytes shown as `<secret>`, eight
    let short = "Gw7%";
    let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"k": vec![short; 50]}}]}});
    let kept = ShownResult::of(result, &record::shown(), json!({"seq": 1, "changed": true}));
    let bound = kept.len();
    let fits: Value = serde_json::from_str(&answer_of(json!({"events": 1}), &[kept.clone()], &record::shown(), bound)).unwrap();
    assert_eq!(fits["results"][0]["after"]["emits"][0]["payload"]["k"][0], short, "{fits}");
    crate::secrets::hand_out(short);
    let scrub = record::shown();
    let again = kept.again(&scrub).expect("the masks moved");
    assert!(again.len() > bound, "{} bytes, from {bound}", again.len());
    let answer: Value = serde_json::from_str(&answer_of(json!({"events": 1}), &[again], &scrub, bound)).unwrap();
    let shown = &answer["results"][0];
    assert_eq!((shown["seq"].clone(), shown["changed"].clone()), (json!(1), json!(true)), "{answer}");
    assert!(shown["cut"].as_str().is_some_and(|why| why.contains("at most 64 MiB")), "{answer}");
}

#[test]
fn a_result_its_masks_take_past_what_is_left_is_cut() {
    // five bytes shown as `<secret>`, eight
    let short = "Zk4#m";
    crate::secrets::hand_out(short);
    let result = json!({"seq": 1, "after": {"emits": [{"subject": "vx.out", "payload": {"k": short}}]}});
    let mut left = budget::json_len(&result, usize::MAX).unwrap();
    let shown = shown_within(result, &mut left, || json!({"seq": 1}));
    assert!(shown.text.contains("\"cut\":") && !shown.text.contains(short), "{}", shown.text);
}

#[test]
fn the_canaries_run_two_at_once_and_a_thread_ended_gives_its_place_back() {
    let mut all = Canaries::default();
    assert_eq!(canaries_at_once(None), Ok(CANARIES_DEFAULT));
    assert_eq!(CANARIES_DEFAULT, 2);
    assert!(all.place(2) && all.place(2), "two places");
    assert!(!all.place(2), "a third canary");
    assert_eq!(all.live, 2, "a canary refused takes no place");
    all.leave();
    assert!(all.place(2), "the place of a thread that ended");
    assert!(!all.place(2));
    assert!(all.place(3), "a third place when three run at once");
    // the refusal says what bounds it and that nothing waits
    let why = canaries_refusal(2);
    assert!(why.contains("at most 2 canaries run at once (VEJAS_CANARIES)") && why.contains("nothing waits"), "{why}");
    assert!(canaries_refusal(1).contains("at most 1 canary runs at once"), "{}", canaries_refusal(1));
}

#[test]
fn a_canary_the_bus_refuses_a_reader_stops_and_says_why() {
    let canary = a_canary(1, true);
    refused_a_reader(&canary.running, &canary.stop_reason, "stream not found");
    assert!(!canary.running.load(Ordering::SeqCst), "it stops");
    let why = canary.stop_reason.lock().unwrap().clone();
    assert_eq!(why.as_deref(), Some("the bus refused the canary its reader: stream not found"));
    // stopped, its results go before a running canary's
    let mut all = Canaries::default();
    all.start("a".into(), a_canary(2, true));
    all.keep("a", 2, ShownResult::of(json!({"seq": 1}), &record::shown(), json!({"seq": 1})), 10, usize::MAX);
    all.start("b".into(), canary);
    all.keep("b", 1, ShownResult::of(json!({"seq": 2}), &record::shown(), json!({"seq": 2})), 10, usize::MAX);
    assert_eq!(all.first_to_go().as_deref(), Some("b"));
}

#[test]
fn a_canary_that_lost_its_reader_stops_and_says_why() {
    let canary = a_canary(1, true);
    lost_its_reader(&canary.running, &canary.stop_reason, "consumer gone: consumer not found");
    assert!(!canary.running.load(Ordering::SeqCst), "it stops");
    let why = canary.stop_reason.lock().unwrap().clone();
    assert_eq!(why.as_deref(), Some("the canary lost its reader: consumer gone: consumer not found"));
}

#[test]
fn the_canaries_at_once_are_a_whole_number_from_1_to_64() {
    assert_eq!(canaries_at_once(Some("")), Ok(2));
    assert_eq!(canaries_at_once(Some("1")), Ok(1));
    assert_eq!(canaries_at_once(Some("64")), Ok(64));
    for bad in ["0", "65", "abc", "+2", " 2", "2 ", "-1", "1.5", "99999999999999999999999"] {
        let why = canaries_at_once(Some(bad)).expect_err(bad);
        assert!(why.starts_with(&format!("VEJAS_CANARIES is {bad:?}: ")), "{why}");
        assert!(why.contains("from 1 to 64") && why.ends_with("Refusing to start."), "{why}");
    }
}

/// A flow whose run holds 2 MiB and more, so that the shared bound refuses it
/// when others hold all of it but 1 MiB.
const HOLDS_2_MIB: &str = "source \"vx.rp.full\"\nTH = 1\ns = \"xxxxxxxxxxxxxxxx\"\n\
    for i in [1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17]:\n  s = s + s\nend\nemit \"vx.out\", {n: len(s), th: TH}\n";

#[test]
fn a_shown_run_the_shared_bound_refused_ends_its_call() {
    let root = std::env::temp_dir().join(format!("vejas-full-{}", std::process::id()));
    std::fs::create_dir_all(root.join("flows")).unwrap();
    std::fs::write(root.join("flows/full_probe.vjs"), HOLDS_2_MIB).unwrap();
    let fixture = fixture_path_for(&root.join("flows/full_probe.vjs"));
    std::fs::create_dir_all(fixture.parent().unwrap()).unwrap();
    std::fs::write(fixture, "{}").unwrap();
    record_trace("flow:full_probe", "vx.rp.full", true, None, vec![], "{}".into(), Some(processed(json!({}))), None, None);
    let replay = || replay_literal(&root, "flows/full_probe.vjs", "TH", None, &json!(2), 20);
    let preview = || preview_json(&root, "flows/full_probe.vjs");
    let run = || run_flow_on_input(&root, "flows/full_probe.vjs", &json!({}), None, 0);
    assert!(replay().is_ok() && preview().is_ok() && run().is_ok(), "there is room");
    for why in [
        budget::crowded_while(1 << 20, replay).unwrap_err(),
        budget::crowded_while(1 << 20, preview).unwrap_err(),
        budget::crowded_while(1 << 20, run).unwrap_err(),
    ] {
        assert!(why.contains("VEJAS_RUNS_MAX_BYTES"), "{why}");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_version_that_does_not_run_a_message_was_not_refused() {
    let prog = vjs::parse(HOLDS_2_MIB).unwrap();
    let root = std::env::temp_dir();
    let mut call = budget::Call::default();
    budget::crowded_while(1 << 20, || {
        let mut shadow = |data: &[u8]| Message::of(data).shadow(&prog, &json!({}), &root, "default", None, None, &mut call);
        assert!(unrefused(shadow(b"{}")).is_err());
        // not JSON, which this flow leaves to the dead letters: no run
        assert!(unrefused(shadow(b"text")).is_ok());
    });
}
