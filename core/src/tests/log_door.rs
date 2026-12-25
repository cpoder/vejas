//! Every line of the runtime's log goes through one door
//! (`vejas_connector::said`), which masks it.

use std::path::{Path, PathBuf};

/// The files under `dir` that write on the standard error beside the door.
fn beside(dir: &Path, others: &mut Vec<PathBuf>) {
    // written in two halves, so that this file is not one that names them
    let doors = [concat!("std::", "eprintln"), concat!("std", "err()")];
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            beside(&path, others);
        } else if path.extension().is_some_and(|e| e == "rs") {
            let text = std::fs::read_to_string(&path).unwrap();
            if doors.iter().any(|door| text.contains(door)) {
                others.push(path);
            }
        }
    }
}

#[test]
fn every_line_of_the_runtime_goes_through_the_door() {
    let mut others = Vec::new();
    beside(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), &mut others);
    assert!(others.is_empty(), "{others:?} write beside said.rs");
}

#[test]
fn a_units_name_at_the_start_of_a_line_is_no_key() {
    let why = "cannot read field \"x\" of 5";
    let line = format!("[vejas] flow:auth: {why}");
    assert_eq!(crate::log_line(&line), line);
    // what follows is masked as the error it is
    let shown = crate::log_line("[vejas] flow:auth: password: Kr41-door-0041");
    assert!(shown.starts_with("[vejas] flow:auth: password: ") && !shown.contains("Kr41"), "{shown}");
}
