use super::*;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Barrier};

#[test]
fn each_answer() {
    let not_asked = || -> bool { panic!("the bus is not asked") };
    assert_eq!(why(true, true, true, not_asked, true), Some("stopping"));
    assert_eq!(why(true, false, false, not_asked, false), Some("stopping"));
    assert_eq!(why(false, false, true, not_asked, false), Some("starting"));
    assert_eq!(why(false, true, false, not_asked, false), Some("the bus is not reached"));
    assert_eq!(why(false, true, true, || false, false), Some("the bus does not answer"));
    assert_eq!(why(false, true, true, || true, false), Some("the published versions are not read yet"));
    assert_eq!(why(false, true, true, || true, true), None);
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
