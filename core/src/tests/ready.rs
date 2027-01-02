use super::*;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Barrier};

#[test]
fn each_answer() {
    let not_asked = || -> bool { panic!("the bus is not asked") };
    assert_eq!(why(true, true, true, not_asked, true, not_asked), Some("stopping"));
    assert_eq!(why(true, false, false, not_asked, false, not_asked), Some("stopping"));
    assert_eq!(why(false, false, true, not_asked, false, not_asked), Some("starting"));
    assert_eq!(why(false, true, false, not_asked, false, not_asked), Some("the bus is not reached"));
    assert_eq!(why(false, true, true, || false, false, not_asked), Some("the bus does not answer"));
    assert_eq!(why(false, true, true, || true, false, not_asked), Some("the published versions are not read yet"));
    assert_eq!(why(false, true, true, || true, true, || false), Some("the bus has no leader"));
    assert_eq!(why(false, true, true, || true, true, || true), None);
}

/// What the questions say when they are answered `good` or not, each at its
/// second.
fn there(leader: &Leader, start: Instant, second: u64, good: bool) -> bool {
    leader.there(start + Duration::from_secs(second), || good)
}

#[test]
fn ten_seconds_without_a_good_answer_are_said() {
    let (leader, start) = (Leader::new(), Instant::now());
    assert!(there(&leader, start, 0, true));
    for second in [2, 4, 6, 8, 10] {
        assert!(there(&leader, start, second, false), "{second}");
    }
    assert!(!there(&leader, start, 12, false));
    assert!(!there(&leader, start, 14, false));
    assert!(there(&leader, start, 16, true), "one good answer ends it");
    // an election: a few seconds, and the ten count again from its first
    for second in [18, 20, 22, 24, 26] {
        assert!(there(&leader, start, second, false), "{second}");
    }
    assert!(!there(&leader, start, 28, false));
}

#[test]
fn a_bus_that_never_gave_a_good_answer_is_not_judged() {
    let (leader, start) = (Leader::new(), Instant::now());
    for second in (0..120).step_by(2) {
        assert!(there(&leader, start, second, false), "{second}");
    }
}

#[test]
fn it_is_asked_every_two_seconds_at_most() {
    let (leader, start) = (Leader::new(), Instant::now());
    assert!(there(&leader, start, 8, true));
    assert!(there(&leader, start, 10, false));
    let early = start + Duration::from_millis(11_900);
    assert!(leader.there(early, || panic!("asked again within its time")));
    assert!(there(&leader, start, 12, false));
    assert!(!there(&leader, start, 22, false));
    assert!(!leader.there(start + Duration::from_millis(23_000), || panic!("asked again within its time")));
}

#[test]
fn one_server_is_asked_for_no_leader() {
    assert!(led(false, &Leader::new(), || panic!("asked outside a cluster")));
    let asked = std::cell::Cell::new(false);
    assert!(led(true, &Leader::new(), || !asked.replace(true)));
    assert!(asked.get());
}

#[test]
fn a_balancer_that_asks_every_five_minutes_hears_it_at_the_second_question() {
    let (leader, start) = (Leader::new(), Instant::now());
    assert!(there(&leader, start, 0, true));
    assert!(there(&leader, start, 300, false));
    assert!(!there(&leader, start, 600, false));
}

#[test]
fn a_long_silence_of_the_askers_starts_over() {
    let (leader, start) = (Leader::new(), Instant::now());
    assert!(there(&leader, start, 0, true));
    assert!(there(&leader, start, 2, false));
    // nobody asked for eleven minutes, and the answers may have been good
    // meanwhile
    assert!(there(&leader, start, 662, false));
    assert!(there(&leader, start, 670, false));
    assert!(!there(&leader, start, 672, false));
}

#[test]
fn a_request_does_not_wait_for_the_question_of_another() {
    let leader = Arc::new(Leader::new());
    let (asking, started) = std::sync::mpsc::channel();
    let (answer, answered) = std::sync::mpsc::channel::<bool>();
    let one = {
        let leader = leader.clone();
        std::thread::spawn(move || {
            leader.there(Instant::now(), || {
                asking.send(()).unwrap();
                answered.recv().unwrap()
            })
        })
    };
    started.recv().unwrap();
    assert!(leader.there(Instant::now(), || panic!("asked twice at once")));
    answer.send(true).unwrap();
    assert!(one.join().unwrap());
}

#[test]
fn a_thousand_requests_at_once_ask_the_bus_once() {
    let question = Arc::new(Question::new());
    assert!(question.ask(Duration::ZERO, || true));
    // as if the last answer were past its time
    *question.asked.lock().unwrap() = None;
    let asked = Arc::new(AtomicUsize::new(0));
    let start = Arc::new(Barrier::new(1000));
    let requests: Vec<_> = (0..1000)
        .map(|_| {
            let (question, asked, start) = (question.clone(), asked.clone(), start.clone());
            std::thread::Builder::new()
                .stack_size(64 * 1024)
                .spawn(move || {
                    start.wait();
                    question.ask(Duration::from_secs(60), || {
                        asked.fetch_add(1, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(200));
                        true
                    })
                })
                .unwrap()
        })
        .collect();
    assert!(requests.into_iter().all(|r| r.join().unwrap()));
    assert_eq!(asked.load(Ordering::SeqCst), 1);
}

#[test]
fn one_request_asks_and_the_others_take_the_last_answer() {
    let question = Arc::new(Question::new());
    assert!(question.ask(Duration::ZERO, || true));
    let (asking, started) = std::sync::mpsc::channel();
    let (answer, answered) = std::sync::mpsc::channel::<bool>();
    let one = {
        let question = question.clone();
        std::thread::spawn(move || {
            question.ask(Duration::ZERO, || {
                asking.send(()).unwrap();
                answered.recv().unwrap()
            })
        })
    };
    started.recv().unwrap();
    assert!(question.ask(Duration::ZERO, || panic!("asked twice at once")));
    answer.send(false).unwrap();
    assert!(!one.join().unwrap());
    assert!(!question.ask(Duration::from_secs(60), || panic!("asked again within its time")));
    assert!(question.ask(Duration::ZERO, || true));
}

#[test]
fn a_stop_waits_for_its_drain_and_not_for_a_second_ask() {
    static AT_ONCE: AtomicBool = AtomicBool::new(true);
    Stop(AtomicBool::new(false)).ask(Duration::ZERO, &AT_ONCE);
    assert!(!AT_ONCE.load(Ordering::SeqCst));

    static DRAINED: AtomicBool = AtomicBool::new(true);
    let stop = Stop(AtomicBool::new(false));
    let asked = Instant::now();
    stop.ask(Duration::from_millis(300), &DRAINED);
    assert!(stop.0.load(Ordering::SeqCst) && DRAINED.load(Ordering::SeqCst));
    while DRAINED.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(asked.elapsed() >= Duration::from_millis(300));

    static AGAIN: AtomicBool = AtomicBool::new(true);
    let stop = Stop(AtomicBool::new(false));
    stop.ask(Duration::from_secs(300), &AGAIN);
    stop.ask(Duration::from_secs(300), &AGAIN);
    assert!(!AGAIN.load(Ordering::SeqCst));
}
