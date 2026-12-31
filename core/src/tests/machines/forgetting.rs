use super::*;

/// What stops the command before a server is asked.
#[test]
fn a_folder_that_is_not_a_machines_forgets_nobody() {
    let why = Forget { name: "m2".into(), dir: "/nonexistent".into(), only_copies: false }.run().unwrap_err();
    assert!(why.contains("`cluster.json` cannot be read") && why.contains("--dir"), "{why}");
    assert_eq!(up("m2"), "m2 is up. If it is to go, there first: `docker compose down`");
}

#[test]
fn what_is_said_of_a_name_that_is_given_again() {
    let said = "If m4 is started again, it comes back as one more machine: remove its folder there before another machine gets its name.";
    assert_eq!(again("m4"), said);
}
