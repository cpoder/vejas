//! Faults a test puts in a detect unit (feature `test-faults`).

/// `VEJAS_TEST_PANIC_FEED`: a message whose payload holds this text
/// panics as the engine takes it in.
pub fn feed(payload: &[u8]) {
    panic_on("VEJAS_TEST_PANIC_FEED", payload);
}

/// `VEJAS_TEST_PANIC_RUN`: a message whose payload holds this text
/// panics as a flow runs it, once its run held its emits.
pub fn run(payload: &[u8]) {
    panic_on("VEJAS_TEST_PANIC_RUN", payload);
}

/// `VEJAS_TEST_PANIC_CONFIRM`: a flow's round that ran a message whose
/// payload holds this text panics once the bus confirmed the round's
/// emits, before its runs are settled: no message is in hand then.
pub fn confirm<'a>(payloads: impl IntoIterator<Item = &'a [u8]>) {
    for payload in payloads {
        panic_on("VEJAS_TEST_PANIC_CONFIRM", payload);
    }
}

fn panic_on(var: &str, payload: &[u8]) {
    let Ok(mark) = std::env::var(var) else {
        return;
    };
    if !mark.is_empty() && payload.windows(mark.len()).any(|w| w == mark.as_bytes()) {
        panic!("test fault: the payload holds {mark}");
    }
}

/// `VEJAS_TEST_FAIL_REQUEST`: a request of the panel and API server whose
/// path holds this text stops on an error as its handling starts.
pub fn request(path: &str) {
    panic_on("VEJAS_TEST_FAIL_REQUEST", path.as_bytes());
}

/// `VEJAS_TEST_FAIL_API_FLOW`: a request to an `api` flow whose body
/// holds this text stops on an error once its run's marks are held,
/// before its emits leave.
pub fn api_flow(body: &[u8]) {
    panic_on("VEJAS_TEST_FAIL_API_FLOW", body);
}

/// `VEJAS_TEST_FAIL_API_FLOW_EMITTED`: a request to an `api` flow whose
/// body holds this text stops on an error once its emits are stored,
/// before its marks are written.
pub fn api_flow_emitted(body: &[u8]) {
    panic_on("VEJAS_TEST_FAIL_API_FLOW_EMITTED", body);
}

/// `VEJAS_TEST_PANIC_RESTORE`: the unit of this name panics as it
/// restores its snapshot.
pub fn restore(unit: &str) {
    if std::env::var("VEJAS_TEST_PANIC_RESTORE").is_ok_and(|u| u == unit) {
        panic!("test fault: {unit} restores its snapshot");
    }
}

/// `VEJAS_TEST_BATCH_MAX`: at most this many messages in a batch, else
/// `default`. With 1, a message the engine panicked on is always first
/// in its batch, as it is when it opens a pull round.
pub fn batch_max(default: usize) -> usize {
    std::env::var("VEJAS_TEST_BATCH_MAX").ok().and_then(|v| v.parse().ok()).filter(|&n| n >= 1).unwrap_or(default)
}

/// `VEJAS_TEST_DLQ_REFUSED`: while the file it names exists, the dead
/// letter queue refuses every letter written once (`letter_once`).
pub fn letter() -> Result<(), String> {
    match std::env::var("VEJAS_TEST_DLQ_REFUSED") {
        Ok(path) if std::path::Path::new(&path).exists() => Err("test fault: the queue refuses the letter".into()),
        _ => Ok(()),
    }
}

/// `VEJAS_TEST_SNAPSHOT_REFUSED`: while the file it names exists, the
/// store refuses every snapshot. `VEJAS_TEST_SNAPSHOT_SLOW_MS`: every
/// snapshot takes that much longer.
pub fn snapshot() -> Result<(), String> {
    if let Some(ms) = std::env::var("VEJAS_TEST_SNAPSHOT_SLOW_MS").ok().and_then(|ms| ms.parse().ok()) {
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
    match std::env::var("VEJAS_TEST_SNAPSHOT_REFUSED") {
        Ok(path) if std::path::Path::new(&path).exists() => Err("test fault: the store refuses the snapshot".into()),
        _ => Ok(()),
    }
}
