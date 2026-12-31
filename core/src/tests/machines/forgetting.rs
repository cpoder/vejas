use super::*;

/// What stops the command before a server is asked.
#[test]
fn a_folder_that_is_not_a_machines_forgets_nobody() {
    let why = Forget { name: "m2".into(), dir: "/nonexistent".into(), only_copies: false }.run().unwrap_err();
    assert!(why.contains("`cluster.json` cannot be read") && why.contains("--dir"), "{why}");
    assert_eq!(up("m2"), "m2 is up. If it is to go, there first: `docker compose down`");
}
