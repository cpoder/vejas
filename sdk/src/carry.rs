//! A deployment whose stream has another name than the default one kept its
//! buckets under the default names when an earlier release ran it. At its
//! first start with names of its own, it takes what they hold.
//!
//! Its own stream says whether it ran before: one that stored a message, or
//! has a consumer, did. That is decided once, before anything makes the
//! stream, and kept in its offsets bucket. Each bucket it takes is marked when
//! it is whole: one that is not marked is filled again.

use std::sync::{Mutex, OnceLock, PoisonError};

use crate::bus;
use crate::names::{self, DEFAULT_STREAM};

/// The key, or the object, that says a bucket was filled.
pub const COPIED: &str = "_copied";
/// The key of the offsets bucket that says whether the deployment ran before.
const RAN: &str = "_deployment";

/// Whether this deployment may have something to take: the default names are
/// nobody's to copy from.
fn named() -> bool {
    names::here().stream != DEFAULT_STREAM
}

/// `stream`: what the deployment's own stream says, its last sequence and its
/// consumers, None when it is not there.
fn ran(stream: Result<Option<(u64, u64)>, String>) -> Result<bool, String> {
    Ok(stream?.is_some_and(|(last_seq, consumers)| last_seq > 0 || consumers > 0))
}

/// Did this deployment run before it had names of its own? An error decides
/// nothing: it is asked again.
pub fn ran_before(js: &bus::JetStream) -> Result<bool, String> {
    static DECIDED: OnceLock<bool> = OnceLock::new();
    if !named() {
        return Ok(false);
    }
    if let Some(ran) = DECIDED.get() {
        return Ok(*ran);
    }
    let here = names::here();
    let kv = js.try_key_value(&bus::KvConfig { bucket: here.offsets.clone(), history: 1, ..Default::default() })?;
    let kept = |kv: &bus::Kv| kv.get(RAN).map(|value| value.map(|v| &v[..] == b"ran"));
    let decided = match kept(&kv)? {
        Some(decided) => decided,
        None => {
            let stream = js.stream_state_if_any(&here.stream).map(|s| s.map(|s| (s.last_seq, s.consumers)));
            let decided = ran(stream)?;
            // two instances that start together: the first write holds
            match kv.create(RAN, if decided { "ran" } else { "new" }) {
                Ok(_) => decided,
                Err(e) => kept(&kv)?.ok_or(e)?,
            }
        }
    };
    Ok(*DECIDED.get_or_init(|| decided))
}

/// The default name of this deployment's bucket `bucket`.
fn older_name(bucket: &str) -> Option<String> {
    let rest = bucket.strip_prefix(&names::here().stream)?;
    Some(format!("{DEFAULT_STREAM}{rest}"))
}

/// One copy at a time: two threads open one bucket.
static COPYING: Mutex<()> = Mutex::new(());

/// Fill `into`, this deployment's `bucket`, with the current value of every
/// key of the bucket of the default name. A key `into` holds keeps its value.
pub fn kv(js: &bus::JetStream, into: &bus::Kv, bucket: &str) -> Result<(), String> {
    let Some(older) = older_name(bucket).filter(|_| named()) else { return Ok(()) };
    if !ran_before(js)? {
        return Ok(());
    }
    let _one = COPYING.lock().unwrap_or_else(PoisonError::into_inner);
    if into.get(COPIED)?.is_some() {
        return Ok(());
    }
    if js.stream_state_if_any(&format!("KV_{older}"))?.is_some() {
        let from = js.open_key_value(&older)?;
        let mut copied = 0;
        // the names the leader holds: a key that a listing lacked would never be
        // copied. A deleted one is among them, and has no value.
        let prefix = format!("$KV.{older}.");
        for subject in js.subjects_held(&format!("KV_{older}"), &format!("{prefix}>"))? {
            let Some(key) = subject.strip_prefix(&prefix) else { continue };
            let Some(value) = from.get(key)? else { continue };
            match into.create(key, &value) {
                Ok(_) => copied += 1,
                Err(e) if into.get(key)?.is_none() => return Err(format!("{key} of {older} cannot be copied to {bucket}: {e}")),
                Err(_) => {}
            }
        }
        eprintln!("[vejas] {copied} keys of {older} copied to {bucket} (this deployment's own from here on)");
    }
    into.put(COPIED, "copied").map(|_| ())
}

/// A flow's `remember` bucket is made by its first mark, and read before it:
/// when the default name holds one for the flow, this deployment's is made and
/// filled first.
pub fn memory(js: &bus::JetStream, bucket: &str) -> Result<(), String> {
    let Some(older) = older_name(bucket).filter(|_| named()) else { return Ok(()) };
    if !ran_before(js)? {
        return Ok(());
    }
    let Some(kept) = js.stream_state_if_any(&format!("KV_{older}"))? else { return Ok(()) };
    let config = bus::KvConfig { bucket: bucket.to_string(), history: 1, max_age: kept.max_age, ..Default::default() };
    let into = js.try_key_value(&config)?;
    kv(js, &into, bucket)
}

/// [`kv`] for an object store: the objects `wanted` says are this
/// deployment's, from their metadata and bytes.
pub fn objects(js: &bus::JetStream, into: &bus::Objects, bucket: &str, wanted: impl Fn(&bus::ObjectEntry, &[u8]) -> bool) -> Result<(), String> {
    let Some(older) = older_name(bucket).filter(|_| named()) else { return Ok(()) };
    if !ran_before(js)? {
        return Ok(());
    }
    let _one = COPYING.lock().unwrap_or_else(PoisonError::into_inner);
    if into.get(COPIED).map_err(|e| e.to_string())?.is_some() {
        return Ok(());
    }
    let here = into.held(|_| true)?;
    if js.stream_state_if_any(&format!("OBJ_{older}"))?.is_some() {
        let from = js.object_store(&older)?;
        let mut copied = 0;
        for object in from.held(|_| true)? {
            if here.iter().any(|kept| kept.name == object.name) {
                continue;
            }
            let Some(bytes) = from.get(&object.name).map_err(|e| format!("{} of {older} cannot be read: {e}", object.name))? else { continue };
            if !wanted(&object, &bytes) {
                continue;
            }
            let metadata: Vec<(&str, &str)> = object.metadata.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            into.put_with(&object.name, &bytes, &metadata)?;
            copied += 1;
        }
        eprintln!("[vejas] {copied} keys of {older} copied to {bucket} (this deployment's own from here on)");
    }
    into.put(COPIED, b"copied")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deployment_that_ran_before_is_told_by_its_own_stream() {
        // new: no stream, or one made and never used
        assert_eq!(ran(Ok(None)), Ok(false));
        assert_eq!(ran(Ok(Some((0, 0)))), Ok(false));
        // ran: alone or beside the default one, its stream says so
        assert_eq!(ran(Ok(Some((12, 0)))), Ok(true));
        assert_eq!(ran(Ok(Some((0, 2)))), Ok(true));
        // a bus that does not answer decides nothing
        assert_eq!(ran(Err("no answer".into())), Err("no answer".into()));
    }
}
