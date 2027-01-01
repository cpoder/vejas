use super::*;
use crate::machines::invitation::tests::{invitation, PASSWORD};
use std::cell::{Cell, RefCell};

const NOW: u64 = 1_800_000_000_000;

fn place() -> Place {
    let machine = |name: &str, address: &str| Machine { name: name.into(), address: address.parse().unwrap() };
    Place { name: "m3".into(), others: vec![machine("m1", "10.0.0.1"), machine("m2", "10.0.0.2")], servers: 5 }
}

/// The files' text of these tests: 2500 bytes, no two parts of them the same.
fn text() -> Vec<u8> {
    (0..2500u32).map(|n| (n * 7 % 251) as u8).collect()
}

fn sent() -> Result<Sent, String> {
    Ok(Sent { text: text(), files: 3, bytes: 1800 })
}

/// An inviter whose parts are short: the files make three.
fn inviter<'a>(invitation: &'a Invitation, place: &'a Place, files: &'a dyn Fn() -> Result<Sent, String>) -> Inviter<'a> {
    Inviter { part: 1000, ..Inviter::new(invitation, place, false, files) }
}

/// What happens to a request, or to its answer, on the way.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    None,
    RequestLost,
    AnswerLost,
    /// The request comes twice: the second answer is the one that is heard.
    Twice,
    /// An answer of before comes instead.
    Late,
    RequestChanged(usize),
    AnswerChanged(usize),
    /// Nobody listens at that moment.
    Nobody,
}

/// The bus between the two, with the fault of each request in turn.
struct Wire<'a, 'b> {
    to: &'a RefCell<Inviter<'b>>,
    faults: Box<dyn FnMut() -> Fault + 'a>,
    /// Every request that was sent and every answer that was given.
    asked: Vec<Vec<u8>>,
    given: Vec<(Vec<u8>, Vec<u8>)>,
    happened: Vec<Happened>,
    said: Vec<String>,
}

impl<'a, 'b> Wire<'a, 'b> {
    fn new(to: &'a RefCell<Inviter<'b>>, faults: impl FnMut() -> Fault + 'a) -> Wire<'a, 'b> {
        Wire { to, faults: Box::new(faults), asked: vec![], given: vec![], happened: vec![], said: vec![] }
    }

    fn deliver(&mut self, request: &[u8]) -> Option<Vec<u8>> {
        // its clock goes on: an answer that is made again would show it
        let now = NOW + self.asked.len() as u64;
        let (answer, happened) = self.to.borrow_mut().heard(request, now);
        self.happened.extend(happened);
        self.given.extend(answer.clone().map(|answer| (request.to_vec(), answer)));
        answer
    }
}

fn changed(bytes: &[u8], at: usize) -> Vec<u8> {
    let mut bytes = bytes.to_vec();
    let at = at % bytes.len();
    bytes[at] ^= 0x20;
    bytes
}

impl Door for Wire<'_, '_> {
    fn ask(&mut self, request: &[u8]) -> Heard {
        self.asked.push(request.to_vec());
        let heard = |answer: Option<Vec<u8>>| answer.map_or(Heard::Nothing, Heard::Answer);
        match (self.faults)() {
            Fault::None => heard(self.deliver(request)),
            Fault::RequestLost => Heard::Nothing,
            Fault::AnswerLost => {
                self.deliver(request);
                Heard::Nothing
            }
            Fault::Twice => {
                self.deliver(request);
                heard(self.deliver(request))
            }
            Fault::Late => {
                let before = self.given.first().map(|(_, answer)| answer.clone());
                self.deliver(request);
                heard(before)
            }
            Fault::RequestChanged(at) => heard(self.deliver(&changed(request, at))),
            Fault::AnswerChanged(at) => heard(self.deliver(request).map(|answer| changed(&answer, at))),
            Fault::Nobody => Heard::Nobody,
        }
    }

    fn say(&mut self, line: &str) {
        self.said.push(line.into());
    }
}

/// A whole run of `join`: its place, the files, and whether it was heard to
/// have them.
fn joins(wire: &mut Wire, invitation: &Invitation, run: u8, address: &str) -> Result<(Given, Vec<u8>, bool), String> {
    let mut joiner = Joiner::new(wire, invitation, [run; 16]);
    let given = joiner.place(address.parse().unwrap())?;
    let files = joiner.files(&given)?;
    let heard = joiner.written(&given);
    Ok((given, files, heard))
}

/// No two texts have been sealed under one counter of one key.
fn one_seal_a_counter(wire: &Wire) {
    let mut seals: HashMap<(bool, Vec<u8>), &[u8]> = HashMap::new();
    let under = |request: &[u8]| request[..20].to_vec();
    let asked = wire.asked.iter().map(|request| ((true, under(request)), &request[20..]));
    let given = wire.given.iter().map(|(request, answer)| ((false, under(request)), &answer[..]));
    for (counter, sealed) in asked.chain(given) {
        assert_eq!(*seals.entry(counter).or_insert(sealed), sealed, "two texts under one counter");
    }
}

#[test]
fn a_new_machine_gets_its_place_and_the_files() {
    let (invitation, place, read) = (invitation("10.0.0.1:4222"), place(), Cell::new(0));
    let files = || {
        read.set(read.get() + 1);
        sent()
    };
    let to = RefCell::new(inviter(&invitation, &place, &files));
    let mut wire = Wire::new(&to, || Fault::None);
    let (given, came, heard) = joins(&mut wire, &invitation, 1, "10.0.0.3").unwrap();
    assert_eq!((given.place, given.now), (self::place(), NOW + 1));
    assert!(came == text() && heard);
    assert_eq!(wire.happened, [Happened::Asks("10.0.0.3".parse().unwrap()), Happened::Given, Happened::Written]);
    assert_eq!((wire.asked.len(), read.get()), (5, 1), "its place, three parts, and that they are written");
    assert!(wire.said.is_empty(), "{:?}", wire.said);
    one_seal_a_counter(&wire);
    // nothing that goes over the bus shows what it is
    let all: Vec<u8> = wire.asked.iter().cloned().chain(wire.given.iter().map(|(_, answer)| answer.clone())).flatten().collect();
    for known in [&b"10.0.0.3"[..], b"m3", b"machines", &text()[..16]] {
        assert!(!all.windows(known.len()).any(|part| part == known), "{:?}", String::from_utf8_lossy(known));
    }
}

#[test]
fn files_of_another_length_than_was_said_are_refused() {
    let (invitation, place) = (invitation("10.0.0.1:4222"), place());
    for apart in [-1, 1] {
        let to = RefCell::new(inviter(&invitation, &place, &sent));
        let mut wire = Wire::new(&to, || Fault::None);
        let mut joiner = Joiner::new(&mut wire, &invitation, [1; 16]);
        let mut given = joiner.place("10.0.0.3".parse().unwrap()).unwrap();
        given.bytes = given.bytes.checked_add_signed(apart).unwrap();
        assert_eq!(joiner.files(&given).unwrap_err(), format!("what 10.0.0.1 sent is not what it said: {TWO_VERSIONS}"));
    }
}

/// Whatever one message meets, the machine gets the same, and what was sealed
/// once is not sealed in another form.
#[test]
fn a_message_that_is_lost_late_twice_or_changed_is_asked_again() {
    let (invitation, place) = (invitation("10.0.0.1:4222"), place());
    let mut faults = vec![Fault::RequestLost, Fault::AnswerLost, Fault::Twice, Fault::Late, Fault::Nobody];
    // in the run, the counter, the sealed text and its tag
    faults.extend([0, 15, 16, 19, 20, 21, 35, 36, 60].into_iter().flat_map(|at| [Fault::RequestChanged(at), Fault::AnswerChanged(at)]));
    for fault in faults {
        for at in 0..5 {
            let to = RefCell::new(inviter(&invitation, &place, &sent));
            let mut count = 0;
            let mut wire = Wire::new(&to, move || {
                count += 1;
                if count == at + 1 { fault } else { Fault::None }
            });
            let (_, came, heard) = joins(&mut wire, &invitation, 1, "10.0.0.3").unwrap_or_else(|why| panic!("{fault:?} at {at}: {why}"));
            assert!(came == text() && heard, "{fault:?} at {at}");
            one_seal_a_counter(&wire);
            assert_eq!(wire.happened.len(), 3, "{fault:?} at {at}: {:?}", wire.happened);
            let again = usize::from(fault != Fault::Twice && !(fault == Fault::Late && at == 0));
            assert_eq!(wire.asked.len(), if fault == Fault::Late && at == 0 { 6 } else { 5 + again }, "{fault:?} at {at}");
        }
    }
}

/// Numbers that are the same at each run of the test (splitmix64).
struct Numbers(u64);

impl Numbers {
    fn next(&mut self, below: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % below
    }
}

/// Through any faults a machine has all the files or an error, never others.
#[test]
fn a_bus_at_its_worst_gives_the_files_or_nothing() {
    let (invitation, place) = (invitation("10.0.0.1:4222"), place());
    let (mut whole, mut failed) = (0, 0);
    for seed in 0..600 {
        let to = RefCell::new(inviter(&invitation, &place, &sent));
        let mut numbers = Numbers(seed);
        // from a bus that is nearly sound to one that lets nearly nothing by
        let sound = seed % 10;
        let mut wire = Wire::new(&to, move || match numbers.next(10) {
            n if n < sound => Fault::None,
            _ => match numbers.next(7) {
                0 => Fault::RequestLost,
                1 => Fault::AnswerLost,
                2 => Fault::Twice,
                3 => Fault::Late,
                4 => Fault::RequestChanged(numbers.next(5000) as usize),
                5 => Fault::AnswerChanged(numbers.next(5000) as usize),
                _ => Fault::Nobody,
            },
        });
        match joins(&mut wire, &invitation, 1, "10.0.0.3") {
            Ok((given, came, _)) => {
                assert!(came == text() && given.place == self::place(), "seed {seed}");
                whole += 1;
            }
            Err(why) => {
                assert!(why.contains("10.0.0.1"), "{why}");
                failed += 1;
            }
        }
        one_seal_a_counter(&wire);
        let asks = wire.happened.iter().filter(|happened| matches!(happened, Happened::Asks(_))).count();
        assert!(asks <= 1 && !wire.happened.contains(&Happened::Another), "seed {seed}: {:?}", wire.happened);
    }
    assert!(whole > 300 && failed > 10, "{whole} whole, {failed} failed: the faults are not what they should be");
}

/// Two machines ask at once: the first gets the files, the second nothing, and
/// the person at the first machine is told once.
#[test]
fn an_invitation_serves_one_run() {
    let (invitation, place) = (invitation("10.0.0.1:4222"), place());
    let to = RefCell::new(inviter(&invitation, &place, &sent));
    let (mut one, mut two) = (Wire::new(&to, || Fault::None), Wire::new(&to, || Fault::None));
    let mut first = Joiner::new(&mut one, &invitation, [1; 16]);
    let given = first.place("10.0.0.3".parse().unwrap()).unwrap();
    let why = joins(&mut two, &invitation, 2, "10.0.0.4").unwrap_err();
    assert_eq!(first.files(&given).unwrap(), text());
    // even from the address of the first: its run is what it is known by
    let mut three = Wire::new(&to, || Fault::None);
    assert!(joins(&mut three, &invitation, 3, "10.0.0.3").is_err());
    assert!(first.written(&given));
    let mut four = Wire::new(&to, || Fault::None);
    assert!(joins(&mut four, &invitation, 4, "10.0.0.5").is_err(), "nor once it is used");
    assert!(two.given.is_empty() && three.given.is_empty() && four.given.is_empty(), "no answer at all");
    assert_eq!((two.happened, three.happened), (vec![Happened::Another], vec![Happened::Another]));
    assert_eq!(two.asked.len(), TIMES);
    assert!(two.asked.iter().all(|request| *request == two.asked[0]), "the same bytes each time");
    assert_eq!(
        why,
        "10.0.0.1 has not answered in a minute. An invitation answers one run of `join`, the first: was there another? \
         Make a new invitation there with `vejas-runtime cluster invite`, and run `join` with it"
    );
    assert_eq!(two.said, ["10.0.0.1 does not answer yet: asking again for a minute. An invitation answers one run of `join`, the first."]);
}

/// A machine that cannot come is told why, and the invitation waits for one
/// that can: `join` is run again with another address.
#[test]
fn a_machine_that_the_cluster_cannot_take_is_told_why() {
    let (invitation, place) = (invitation("10.0.0.1:4222"), place());
    let to = RefCell::new(inviter(&invitation, &place, &sent));
    for (run, address, why) in [
        (1, "10.0.0.2", "10.0.0.2 is the address of m2: run `join` on the new machine, or give its own with --address"),
        (2, "203.0.113.5", "203.0.113.5 is not an address of a private network, and this cluster was made for one: give another with --address"),
        (3, "0.0.0.0", "0.0.0.0 is not the address of one machine: give the one that the others reach this one at"),
    ] {
        // the first answer is lost: the second is the same
        let mut lost = true;
        let mut wire = Wire::new(&to, move || if std::mem::take(&mut lost) { Fault::AnswerLost } else { Fault::None });
        assert_eq!(joins(&mut wire, &invitation, run, address).unwrap_err(), format!("10.0.0.1 refuses: {why}"));
        assert_eq!(wire.happened, [Happened::Refused(why.into())], "said once");
        assert_eq!(wire.given.len(), 2);
        one_seal_a_counter(&wire);
    }
    let mut wire = Wire::new(&to, || Fault::None);
    assert!(joins(&mut wire, &invitation, 4, "10.0.0.3").is_ok());
    // a cluster on a public network takes the address
    let to = RefCell::new(Inviter { public: true, ..inviter(&invitation, &place, &sent) });
    assert!(joins(&mut Wire::new(&to, || Fault::None), &invitation, 2, "203.0.113.5").is_ok());
}

/// The number of a request that another version makes.
#[test]
fn two_programs_that_differ_are_told_so() {
    let (invitation, place) = (invitation("10.0.0.1:4222"), place());
    let mut to = inviter(&invitation, &place, &sent);
    for (run, asked) in [
        (1, r#"{"address": "10.0.0.3", "exchange": 2}"#),
        (2, r#"{"address": "10.0.0.3"}"#),
        (3, r#"{"address": "db3", "exchange": 1}"#),
        (4, "[]"),
        (5, "not JSON"),
        (6, ""),
    ] {
        let mut keys = invitation.keys(&[run; 16]);
        let request = [&[run; 16][..], &[0; 4], &keys.ask.seal(0, asked.as_bytes()).unwrap()].concat();
        let (answer, happened) = to.heard(&request, NOW);
        let answer: Value = serde_json::from_slice(&keys.give.open(0, &answer.unwrap()).unwrap()).unwrap();
        let why = "the two programs differ: use the same version of vejas-runtime on both machines";
        assert_eq!(answer, json!({"refused": why}), "{asked}");
        assert_eq!(happened, Some(Happened::Refused(why.into())));
    }
    // and the other way: what the new machine does not understand
    struct Says(Invitation, &'static str);
    impl Door for Says {
        fn ask(&mut self, request: &[u8]) -> Heard {
            let run = request[..16].try_into().unwrap();
            Heard::Answer(self.0.keys(&run).give.seal(0, self.1.as_bytes()).unwrap())
        }
        fn say(&mut self, _: &str) {}
    }
    let whole = r#"{"name": "m3", "machines": [{"name": "m1", "address": "10.0.0.1"}], "servers": 3, "parts": 1, "bytes": 9, "now": 5}"#;
    let place = |answer| {
        let mut says = Says(self::invitation("10.0.0.1:4222"), answer);
        Joiner::new(&mut says, &invitation, [1; 16]).place("10.0.0.3".parse().unwrap())
    };
    assert!(place(whole).is_ok());
    for (from, to) in [
        ("m3", "../m3"), ("m3", "m3\\\"\\nlisten: x"), ("m3", ""), ("\"m1\"", "\"m 1\""), ("10.0.0.1", "db1"),
        ("\"parts\": 1", "\"parts\": 0"), ("\"parts\": 1", "\"parts\": 513"), ("\"parts\": 1", "\"parts\": 4294967297"),
        ("\"servers\": 3", "\"servers\": 1"), ("\"servers\": 3", "\"servers\": 1001"), ("\"servers\": 3, ", ""),
        ("\"bytes\": 9", "\"bytes\": -1"), ("\"now\": 5", "\"later\": 5"), (r#"{"name": "m1", "address": "10.0.0.1"}"#, ""),
        (whole, "[]"), (whole, "not JSON"), (whole, ""),
    ] {
        let answer: &'static str = whole.replacen(from, to, 1).leak();
        let why = place(answer).unwrap_err();
        assert!(why.starts_with("what 10.0.0.1 answers is not understood: the two programs differ"), "{answer}: {why}");
    }
    // a refusal cannot write on the terminal as it likes
    let why = place(r#"{"refused": "no\u000a\u001b[2Jroom"}"#).unwrap_err();
    assert_eq!(why, "10.0.0.1 refuses: no[2Jroom");
}

/// Without the invitation's key, or out of its turn, a request has no answer.
#[test]
fn what_the_key_did_not_seal_is_not_answered() {
    let (invitation, place) = (invitation("10.0.0.1:4222"), place());
    let mut to = inviter(&invitation, &place, &sent);
    let asked = json!({"address": "10.0.0.3", "exchange": EXCHANGE}).to_string();
    let request = |of: &Invitation, run: u8, counter: u32, text: &str| {
        let sealed = of.keys(&[run; 16]).ask.seal(counter, text.as_bytes()).unwrap();
        [&[run; 16][..], &counter.to_be_bytes(), &sealed].concat()
    };
    let other = Invitation::new(invitation.at, PASSWORD, [8; 32]).unwrap_or_else(|why| panic!("{why}"));
    assert_eq!(to.heard(&request(&other, 1, 0, &asked), NOW), (None, None));
    // a part before the place was given, and the end before anything
    for counter in [1, 2, 4, u32::MAX] {
        assert_eq!(to.heard(&request(&invitation, 1, counter, ""), NOW), (None, None));
    }
    let first = request(&invitation, 1, 0, &asked);
    for cut in 0..first.len() {
        assert_eq!(to.heard(&first[..cut], NOW), (None, None), "cut at {cut}");
    }
    assert!(to.guest.is_none() && to.refused.is_empty(), "none of them bound the invitation");
    let (answer, happened) = to.heard(&first, NOW);
    assert!(answer.is_some() && happened == Some(Happened::Asks("10.0.0.3".parse().unwrap())));
    // a number that the exchange does not have
    for counter in [5, 6, u32::MAX] {
        assert_eq!(to.heard(&request(&invitation, 1, counter, ""), NOW), (None, None));
    }
    // the parts come in any order, and no more once they are written
    for (counter, happened) in [(3, None), (3, None), (1, None), (2, Some(Happened::Given)), (1, None), (4, Some(Happened::Written)), (4, None)] {
        let heard = to.heard(&request(&invitation, 1, counter, ""), NOW);
        assert!(heard.0.is_some() && heard.1 == happened, "{counter}: {:?}", heard.1);
    }
    for counter in [1, 2, 3] {
        assert_eq!(to.heard(&request(&invitation, 1, counter, ""), NOW), (None, None));
    }
}

/// The person who invites is stopped, or stops: what the new machine says.
#[test]
fn an_inviter_that_is_gone_is_said_soon() {
    let (invitation, place) = (invitation("10.0.0.1:4222"), place());
    let to = RefCell::new(inviter(&invitation, &place, &sent));
    let mut nobody = Wire::new(&to, || Fault::Nobody);
    let why = joins(&mut nobody, &invitation, 1, "10.0.0.3").unwrap_err();
    assert_eq!(
        why,
        "nobody waits for this invitation at 10.0.0.1: it was used, it was withdrawn, or its time is over. \
         Make a new invitation there with `vejas-runtime cluster invite`, and run `join` with it"
    );
    assert_eq!(nobody.asked.len(), NOBODY);
    // in the middle of the files
    for (fault, line, times) in [
        (Fault::Nobody, "`cluster invite` has ended at 10.0.0.1 before all the files were here", NOBODY),
        (Fault::RequestLost, "10.0.0.1 has stopped answering before all the files were here", TIMES),
    ] {
        let to = RefCell::new(inviter(&invitation, &place, &sent));
        let mut count = 0;
        let mut wire = Wire::new(&to, move || {
            count += 1;
            if count > 2 { fault } else { Fault::None }
        });
        assert_eq!(joins(&mut wire, &invitation, 1, "10.0.0.3").unwrap_err(), line);
        assert_eq!(wire.asked.len(), 2 + times);
        assert_eq!(wire.said, ["10.0.0.1 does not answer: asking again for a minute"], "said once");
    }
}

#[test]
fn files_that_cannot_be_read_are_said_on_both_sides() {
    let (invitation, place) = (invitation("10.0.0.1:4222"), place());
    let unread = || Err("`workspace/x` is a symbolic link".to_string());
    let to = RefCell::new(inviter(&invitation, &place, &unread));
    let mut wire = Wire::new(&to, || Fault::None);
    let why = joins(&mut wire, &invitation, 1, "10.0.0.3").unwrap_err();
    assert_eq!(why, "10.0.0.1 refuses: its files cannot be sent, and `cluster invite` says why there");
    assert_eq!(wire.happened, [Happened::Unsent("`workspace/x` is a symbolic link".into())]);
}

/// Someone who has the invitation cannot make this machine keep, or say, more
/// than so much.
#[test]
fn strangers_are_counted_up_to_a_point() {
    let (invitation, place) = (invitation("10.0.0.1:4222"), place());
    let ask = |to: &mut Inviter, run: u32, address: &str| {
        let run: Run = [&run.to_be_bytes()[..], &[9; 12]].concat().try_into().unwrap();
        let asked = json!({"address": address, "exchange": EXCHANGE}).to_string();
        let sealed = invitation.keys(&run).ask.seal(0, asked.as_bytes()).unwrap();
        to.heard(&[&run[..], &[0; 4], &sealed].concat(), NOW)
    };
    let mut to = inviter(&invitation, &place, &sent);
    let refused = (0..100).filter(|run| ask(&mut to, *run, "10.0.0.1").0.is_some()).count();
    assert_eq!((refused, to.refused.len()), (STRANGERS, STRANGERS));
    assert!(ask(&mut to, 200, "10.0.0.3").0.is_some(), "a machine that can come still does");
    let said = (300..400).filter(|run| ask(&mut to, *run, "10.0.0.4").1.is_some()).count();
    assert_eq!((said, to.others.len()), (STRANGERS, STRANGERS));
}

/// The parts of the longest text are as many as a new machine takes, and an
/// answer goes in a message of the bus.
#[test]
fn the_longest_text_fits() {
    assert_eq!(LONGEST.div_ceil(PART), PARTS as usize);
    assert!(PART + 16 < 1024 * 1024);
}
