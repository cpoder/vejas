//! The bridge's start (ADR-0020): a value of `VEJAS_CLUSTER` the runtime
//! refuses, the bridge refuses too, before it reads anything else.

use std::io::Read;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// Start the bridge with `VEJAS_CLUSTER` set to `cluster` and nothing else in
/// its environment: its exit code and what it wrote on stderr, or None when it
/// still ran after 20 s (it is then stopped).
fn start(cluster: &str) -> Option<(Option<i32>, String)> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_vejas-amqp"))
        .env_clear()
        .env("VEJAS_CLUSTER", cluster)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the bridge starts");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(status) = child.try_wait().expect("the bridge's status") {
            let mut err = String::new();
            child.stderr.take().expect("its stderr").read_to_string(&mut err).expect("its stderr reads");
            return Some((status.code(), err));
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_cluster_flag_the_runtime_refuses_refuses_the_start() {
    for value in ["TRUE", "yes", "1 "] {
        let (code, err) = start(value).unwrap_or_else(|| panic!("VEJAS_CLUSTER={value:?}: the bridge ran"));
        assert_eq!(code, Some(2), "VEJAS_CLUSTER={value:?}: {err}");
        assert!(err.contains(&format!("VEJAS_CLUSTER is {value:?}")), "VEJAS_CLUSTER={value:?}: {err}");
    }
    // a value it takes goes on to the bridge's own settings, here missing
    for value in ["1", "true", "0", "false"] {
        let (code, err) = start(value).unwrap_or_else(|| panic!("VEJAS_CLUSTER={value:?}: the bridge ran"));
        assert_eq!(code, Some(2), "VEJAS_CLUSTER={value:?}: {err}");
        assert!(err.contains("VEJAS_AMQP_MODE") && !err.contains("VEJAS_CLUSTER"), "VEJAS_CLUSTER={value:?}: {err}");
    }
}
