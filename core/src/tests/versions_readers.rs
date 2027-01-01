//! Every reader of a flow gets what runs: the version made from the file, with
//! or without a cluster.

use super::*;

const FILE: &str = "flows/level.vjs";

fn source(level: u32) -> String {
    format!("tool \"level {level}\"\napi \"GET /level\"\nLEVEL = {level}\nemit \"vx.level.{level}\", event\nrespond 200, {{level: LEVEL}}\n")
}

/// What each reader makes of the flow: the level it was given, or why none.
fn read(root: &Path) -> Vec<(&'static str, Result<String, String>)> {
    let api = match_api_route(root, "GET", "level").map(|found| found.expect("the route").3.src.clone());
    let level_of = |surface: Value| {
        let entries = surface.as_array().cloned().unwrap_or_default();
        entries.iter().find(|e| e["name"] == "LEVEL").expect("LEVEL")["value"].to_string()
    };
    vec![
        ("the api route", api),
        ("the OpenAPI document", openapi_json(root, None).map(|doc| doc["paths"]["/level"]["get"]["summary"].to_string())),
        ("the flow's tool", flow_tools(root).map(|(tools, _)| tools[0].2.clone())),
        ("a shown run", run_flow_on_input(root, FILE, &json!({}), None, 0).map(|shown| shown.emits[0]["subject"].to_string())),
        ("the surface", surface_json(root).map(level_of)),
        ("the graph", graph_json(root).map(|graph| graph["flows"][0]["emits"].to_string())),
        ("the file", guard_path(root, FILE).ok_or("path".into()).and_then(|path| shown_source(root, &path))),
        ("the shape", shape_json(root, FILE)),
        ("the rules", rules_json(root, FILE).and_then(|_| shape_json(root, FILE))),
        ("the preview on the fixture", preview_json(root, FILE)),
    ]
}

#[test]
fn every_reader_gets_the_version_that_runs_with_or_without_a_cluster() {
    let root = std::env::temp_dir().join(format!("vejas-readers-{}", std::process::id()));
    std::fs::create_dir_all(root.join("flows/fixtures")).unwrap();
    std::fs::write(root.join(FILE), source(1)).unwrap();
    std::fs::write(root.join("flows/fixtures/level.json"), "{}").unwrap();
    let record = versions::version_record(FILE, "flow:level", &source(2), &versions::hash_content(&source(1)), "panel", 1);
    let table: versions::Entries =
        [(versions::key_for(FILE), versions::held(Some(record.to_string().as_bytes()), 1))].into();
    // a level is read off each answer: LEVEL, the tool's words or the subject
    let is = |said: &str, level: u32| {
        said == level.to_string()
            || said.contains(&format!("level {level}"))
            || said.contains(&format!("vx.level.{level}"))
    };
    // without a cluster the version a time in one left runs too, and the file
    // until the table is filled
    for (clustered, filled, level) in [(false, false, 1), (false, true, 2), (true, true, 2)] {
        versions::kept::set_clustered(clustered);
        versions::kept::write(|kept| *kept = filled.then(|| table.clone()));
        for (reader, said) in read(&root) {
            let said = said.unwrap_or_else(|why| panic!("{reader}: {why}"));
            assert!(is(&said, level), "clustered {clustered}, filled {filled}, {reader}: {said}");
        }
    }
    // a cluster that has not read the versions: an error, never the file
    versions::kept::write(|table| *table = None);
    for (reader, said) in read(&root) {
        assert_eq!(said.err().as_deref(), Some(versions::NOT_READ), "{reader}");
    }
    std::fs::remove_dir_all(&root).ok();
}
