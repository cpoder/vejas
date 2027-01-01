use super::*;

/// The password of `join`, as `cluster init` writes one.
pub(crate) const PASSWORD: &str = "AAECAwQFBgcICQoLDA0ODw";

pub(crate) fn invitation(at: &str) -> Invitation {
    Invitation::new(at.parse().unwrap(), PASSWORD, [7; 32]).unwrap_or_else(|why| panic!("{why}"))
}

fn why(word: &str) -> String {
    Invitation::read(word).err().unwrap_or_else(|| panic!("{word} is read"))
}

#[test]
fn an_invitation_is_a_word_that_says_all_a_new_machine_needs() {
    for at in ["10.0.0.1:4222", "[fd00::1]:65535"] {
        let given = invitation(at);
        let word = given.word();
        assert!(word.starts_with("vj1") && word[3..].chars().all(|c| c.is_ascii_alphanumeric() || "-_".contains(c)), "{word}");
        let read = Invitation::read(&word).unwrap_or_else(|why| panic!("{why}"));
        assert_eq!((read.at, read.password().as_str(), read.key), (at.parse().unwrap(), PASSWORD, [7; 32]));
        assert_eq!(read.subject(), given.subject());
    }
    // its form does not change: a program of another day reads it
    assert_eq!(
        invitation("10.0.0.1:4222").word(),
        "vj1BAoAAAEQfgABAgMEBQYHCAkKCwwNDg8HBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHB8zeJTY"
    );
}

#[test]
fn a_cut_or_changed_copy_is_said_and_never_quoted() {
    let word = invitation("10.0.0.1:4222").word();
    let not_whole = "this invitation is not whole: copy it again, up to its last letter";
    for end in 3..word.len() {
        assert_eq!(why(&word[..end]), not_whole, "{end}");
    }
    for at in 3..word.len() {
        for other in ['A', 'B', '-', '=', ' '] {
            let mut changed: Vec<char> = word.chars().collect();
            if changed[at] == other {
                continue;
            }
            changed[at] = other;
            assert_eq!(why(&changed.into_iter().collect::<String>()), not_whole, "{at}");
        }
    }
    assert_eq!(why(&format!("{word}A")), not_whole);
    assert_eq!(why(&format!("{word}{word}")), not_whole);
    // a word that is whole and has a machine of no kind
    let whole = |said: &[u8]| {
        let check = digest(&SHA256, said);
        format!("{HEAD}{}", URL_SAFE_NO_PAD.encode([said, &check.as_ref()[..CHECK]].concat()))
    };
    for said in [&[][..], &[4], &[5; 55], &[4; 54], &[4; 56], &[6; 55], &[6; 68]] {
        assert_eq!(why(&whole(said)), not_whole);
    }
    assert!(Invitation::read(&whole(&[4; 55])).is_ok() && Invitation::read(&whole(&[6; 67])).is_ok());
    let not_one = "this is not an invitation: `vejas-runtime cluster invite` prints one, which begins with vj1";
    for word in ["", "10.0.0.1", "vj2AAAA", "VJ1AAAA", &word[1..]] {
        assert_eq!(why(word), not_one);
    }
}

#[test]
fn a_password_that_init_did_not_make_is_refused() {
    let at: SocketAddr = "10.0.0.1:4222".parse().unwrap();
    for password in ["", "secret", "AAECAwQFBgcICQoLDA0ODxA", "AAECAwQFBgcICQoLDA0OD=="] {
        let why = Invitation::new(at, password, [7; 32]).err().unwrap();
        assert_eq!(why, "the password of `join` in cluster.json is not one that `cluster init` makes");
    }
}

/// The subject is on the network in clear, and so is a run.
#[test]
fn where_the_machines_meet_says_nothing_of_the_key() {
    let given = invitation("10.0.0.1:4222");
    let id = given.subject().strip_prefix("vejas.join.").unwrap().to_string();
    assert!(id.len() == 16 && id.chars().all(|c| c.is_ascii_hexdigit()), "{id}");
    assert_ne!(id, "07".repeat(8));
    let other = Invitation { key: [8; 32], ..invitation("10.0.0.1:4222") };
    assert_ne!(other.subject(), given.subject());
}

#[test]
fn what_is_sealed_opens_with_its_own_key_under_its_own_counter() {
    let given = invitation("10.0.0.1:4222");
    let mut keys = given.keys(&[1; 16]);
    let sealed = keys.ask.seal(3, b"a text").unwrap();
    assert_eq!(sealed.len(), 6 + CHACHA20_POLY1305.tag_len());
    assert!(!sealed.windows(6).any(|part| part == b"a text"));
    // the other side has the same keys
    let there = given.keys(&[1; 16]);
    assert_eq!(there.ask.open(3, &sealed).unwrap(), b"a text");
    assert!(there.ask.open(4, &sealed).is_none(), "another counter");
    assert!(there.give.open(3, &sealed).is_none(), "the key of the other way");
    assert!(given.keys(&[2; 16]).ask.open(3, &sealed).is_none(), "another run");
    let other = Invitation { key: [8; 32], ..invitation("10.0.0.1:4222") };
    assert!(other.keys(&[1; 16]).ask.open(3, &sealed).is_none(), "another invitation");
    for at in 0..sealed.len() {
        let mut changed = sealed.clone();
        changed[at] ^= 1;
        assert!(there.ask.open(3, &changed).is_none(), "byte {at} changed");
        assert!(there.ask.open(3, &sealed[..at]).is_none(), "cut at {at}");
    }
    assert_eq!(there.ask.open(3, &keys.ask.seal(3, b"a text").unwrap()).unwrap(), b"a text");
}

/// Two texts under one nonce would give both away, and the key of the seals.
#[test]
fn a_counter_has_one_text() {
    let mut keys = invitation("10.0.0.1:4222").keys(&[1; 16]);
    let first = keys.give.seal(0, b"one").unwrap();
    assert!(keys.give.seal(0, b"two").is_none());
    assert_eq!(keys.give.seal(0, b"one").unwrap(), first, "the same bytes again");
    assert!(keys.give.seal(0, b"").is_none());
    assert!(keys.give.seal(1, b"two").is_some());
    assert!(keys.ask.seal(0, b"two").is_some(), "the other key has counters of its own");
}
