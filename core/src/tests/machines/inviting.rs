use super::*;
use crate::machines::folder::Machine;
use crate::machines::invitation::tests::{invitation, PASSWORD};

fn place(name: &str) -> Place {
    Place { name: name.into(), others: vec![Machine { name: "m1".into(), address: "10.0.0.1".parse().unwrap() }] }
}

#[test]
fn what_is_printed_once_the_invitation_waits() {
    let invitation = invitation("10.0.0.1:4222");
    let word = invitation.word();
    let text = said(&place("m2"), false, &[], &invitation, "registry.lan/vejas:1", Duration::from_secs(900));
    let expected = format!(
        "\
The new machine will be m2. On the new machine, in the folder that will be its own:

  vejas-runtime cluster join {word}

or, without the program:

  docker run --rm --network host --user \"$(id -u):$(id -g)\" -v \"$PWD\":/node -w /node registry.lan/vejas:1 vejas-runtime cluster join {word}

Whoever has this line gets the passwords of the cluster: send it by a private way.
It works once, for 15 minutes. Ctrl+C withdraws it.

"
    );
    assert_eq!(text, expected);
    assert!(!text.contains(PASSWORD), "the password is in the invitation alone");
}

#[test]
fn a_successor_and_what_it_cannot_have_are_said_first() {
    let lost = ["LABELS".to_string(), "TAXES".to_string()];
    let text = said(&place("m2"), true, &lost, &invitation("10.0.0.1:4222"), "", Duration::from_secs(3600));
    let first: Vec<&str> = text.lines().take(3).collect();
    assert_eq!(
        first,
        [
            "LABELS had its only copy on m2: its successor begins it empty. If the disk of m2 can be read, start m2 again instead.",
            "TAXES had its only copy on m2: its successor begins it empty. If the disk of m2 can be read, start m2 again instead.",
            "The new machine takes the place of m2, which must not be started again. On the new machine, in the folder that will be its own:",
        ]
    );
    assert!(text.contains("\nIt works once, for 1 hour. "), "{text}");
}

#[test]
fn a_time_is_written_as_a_person_says_it() {
    for (minutes, written) in [(1, "1 minute"), (15, "15 minutes"), (60, "1 hour"), (90, "90 minutes"), (120, "2 hours"), (1440, "24 hours")] {
        assert_eq!(lasting(Duration::from_secs(minutes * 60)), written);
    }
}

/// What stops the command before there is an invitation.
#[test]
fn a_folder_that_is_not_a_machines_invites_nobody() {
    let invite = Invite { dir: "/nonexistent".into(), instead: None, within: Duration::from_secs(60) };
    let why = invite.run().unwrap_err();
    assert!(why.contains("`cluster.json` cannot be read") && why.contains("--dir"), "{why}");
}
