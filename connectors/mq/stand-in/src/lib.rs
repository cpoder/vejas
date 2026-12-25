//! The eight MQI calls that `../src/mqi.rs` loads, over queues in a folder, so
//! that the connector's tests run it with no queue manager
//! (`VEJAS_MQ_LIB=…/libmq_stand_in.so`). Never shipped.
//!
//! The folder is `MQ_STANDIN_DIR`:
//! - `q/<QUEUE>/<order>.msg`: one message a file: its descriptor (the 324
//!   bytes of an MQMD), the length of its properties (4 bytes), its
//!   properties, its body. A got message is renamed until its unit of work
//!   ends, a put one has another name until then. What a process that is gone
//!   left open is taken back.
//! - `calls`: one line a call, for the tests.
//! - `faults`: what goes wrong, read at each call. `K` is the call of that
//!   kind, counted in this process from 1, or a range `K-L`.
//!   `fail CALL K CC RC` answers that and does nothing (2003 at `cmit` or
//!   `put` rolls the unit of work back); `after CALL K CC RC` does the call
//!   and then answers that; `break CALL K` breaks the connection, whose
//!   handles never work again (`break cmit K kept`: once the commit is done);
//!   `restart CALL K` restarts the queue manager: every connection breaks and
//!   what is not persistent is gone; `slow CALL MS`: each such call takes that
//!   long; `full QUEUE N` and `maxlen N`.
//!
//! As the real one: a put is seen after its commit, a got message comes back
//! at a backout or when the connection ends without one, MQDISC commits what
//! is open, and a handle belongs to its connection and to its thread.

use std::collections::{BTreeMap, HashMap};
use std::ffi::c_void;
use std::fs;
use std::io::Write as _;
use std::os::raw::c_char;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

type Long = i32;
const OK: Long = 0;
const WARNING: Long = 1;
const FAILED: Long = 2;
const BACKED_OUT: Long = 2003;
const BROKEN: Long = 2009;
const HCONN: Long = 2018;
const HOBJ: Long = 2019;
const MSG_TOO_BIG: Long = 2030;
const NO_MSG: Long = 2033;
const Q_FULL: Long = 2053;
const TRUNCATED: Long = 2080;
const FORMAT_ERROR: Long = 2110;
const NOT_CONVERTED: Long = 2119;
const CONVERTED_TOO_BIG: Long = 2120;
const UNKNOWN_QUEUE: Long = 2085;

const GMO_CONVERT: Long = 0x4000;
const GMO_NO_PROPERTIES: Long = 0x0400_0000;
const PMO_NEW_MSG_ID: Long = 0x40;
/// The CCSID of this queue manager, as one on Linux has by default.
const OWN_CCSID: Long = 819;

const MD: usize = 324;
const AT_ENCODING: usize = 24;
const AT_CCSID: usize = 28;
const AT_FORMAT: usize = 32;
const AT_PERSISTENCE: usize = 44;
const AT_MSG_ID: usize = 48;
const AT_USER: usize = 196;
const AT_DATE: usize = 304;

/// Code page 500 to Latin-1.
const CP500: [u8; 256] = [
    0x00, 0x01, 0x02, 0x03, 0x9c, 0x09, 0x86, 0x7f, 0x97, 0x8d, 0x8e, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
    0x10, 0x11, 0x12, 0x13, 0x9d, 0x85, 0x08, 0x87, 0x18, 0x19, 0x92, 0x8f, 0x1c, 0x1d, 0x1e, 0x1f,
    0x80, 0x81, 0x82, 0x83, 0x84, 0x0a, 0x17, 0x1b, 0x88, 0x89, 0x8a, 0x8b, 0x8c, 0x05, 0x06, 0x07,
    0x90, 0x91, 0x16, 0x93, 0x94, 0x95, 0x96, 0x04, 0x98, 0x99, 0x9a, 0x9b, 0x14, 0x15, 0x9e, 0x1a,
    0x20, 0xa0, 0xe2, 0xe4, 0xe0, 0xe1, 0xe3, 0xe5, 0xe7, 0xf1, 0x5b, 0x2e, 0x3c, 0x28, 0x2b, 0x21,
    0x26, 0xe9, 0xea, 0xeb, 0xe8, 0xed, 0xee, 0xef, 0xec, 0xdf, 0x5d, 0x24, 0x2a, 0x29, 0x3b, 0x5e,
    0x2d, 0x2f, 0xc2, 0xc4, 0xc0, 0xc1, 0xc3, 0xc5, 0xc7, 0xd1, 0xa6, 0x2c, 0x25, 0x5f, 0x3e, 0x3f,
    0xf8, 0xc9, 0xca, 0xcb, 0xc8, 0xcd, 0xce, 0xcf, 0xcc, 0x60, 0x3a, 0x23, 0x40, 0x27, 0x3d, 0x22,
    0xd8, 0x61, 0x62, 0x63, 0x64, 0x65, 0x66, 0x67, 0x68, 0x69, 0xab, 0xbb, 0xf0, 0xfd, 0xfe, 0xb1,
    0xb0, 0x6a, 0x6b, 0x6c, 0x6d, 0x6e, 0x6f, 0x70, 0x71, 0x72, 0xaa, 0xba, 0xe6, 0xb8, 0xc6, 0xa4,
    0xb5, 0x7e, 0x73, 0x74, 0x75, 0x76, 0x77, 0x78, 0x79, 0x7a, 0xa1, 0xbf, 0xd0, 0xdd, 0xde, 0xae,
    0xa2, 0xa3, 0xa5, 0xb7, 0xa9, 0xa7, 0xb6, 0xbc, 0xbd, 0xbe, 0xac, 0x7c, 0xaf, 0xa8, 0xb4, 0xd7,
    0x7b, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0xad, 0xf4, 0xf6, 0xf2, 0xf3, 0xf5,
    0x7d, 0x4a, 0x4b, 0x4c, 0x4d, 0x4e, 0x4f, 0x50, 0x51, 0x52, 0xb9, 0xfb, 0xfc, 0xf9, 0xfa, 0xff,
    0x5c, 0xf7, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5a, 0xb2, 0xd4, 0xd6, 0xd2, 0xd3, 0xd5,
    0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0xb3, 0xdb, 0xdc, 0xd9, 0xda, 0x9f,
];

#[derive(Default)]
struct Conn {
    thread: Option<ThreadId>,
    dead: bool,
    user: String,
    /// What is got and what is put in the unit of work, in order.
    got: Vec<PathBuf>,
    put: Vec<PathBuf>,
    objects: HashMap<Long, String>,
}

#[derive(Default)]
struct Manager {
    conns: BTreeMap<Long, Conn>,
    last_handle: Long,
    calls: HashMap<&'static str, u64>,
    made: u64,
}

static MANAGER: Mutex<Option<Manager>> = Mutex::new(None);

fn manager<T>(with: impl FnOnce(&mut Manager) -> T) -> T {
    with(MANAGER.lock().unwrap_or_else(PoisonError::into_inner).get_or_insert_with(Manager::default))
}

fn dir() -> PathBuf {
    PathBuf::from(std::env::var_os("MQ_STANDIN_DIR").expect("MQ_STANDIN_DIR"))
}

fn faults() -> Vec<Vec<String>> {
    let text = fs::read_to_string(dir().join("faults")).unwrap_or_default();
    text.lines().map(|l| l.split_whitespace().map(str::to_string).collect()).filter(|w: &Vec<String>| !w.is_empty()).collect()
}

fn limit(kind: &str, queue: &str) -> Option<usize> {
    faults().iter().find_map(|f| match (f[0].as_str(), f.len()) {
        ("full", 3) if kind == "full" && f[1] == queue => f[2].parse().ok(),
        ("maxlen", 2) if kind == "maxlen" => f[1].parse().ok(),
        _ => None,
    })
}

fn at(range: &str, k: u64) -> bool {
    let (from, to) = range.split_once('-').unwrap_or((range, range));
    from.parse().is_ok_and(|from: u64| from <= k) && to.parse().is_ok_and(|to: u64| k <= to)
}

fn log(line: String) {
    if let Ok(mut file) = fs::OpenOptions::new().create(true).append(true).open(dir().join("calls")) {
        let _ = writeln!(file, "{line}");
    }
}

/// The messages of a queue's folder whose name `of` takes, in order.
fn files(queue: &Path, of: impl Fn(&str) -> bool) -> Vec<PathBuf> {
    let mut found: Vec<PathBuf> = fs::read_dir(queue)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(&of))
        .collect();
    found.sort();
    found
}

/// What a process that is gone left open: its gets come back, its puts go.
fn take_back(queue: &Path) {
    for path in files(queue, |n| !n.ends_with(".msg")) {
        let name = path.to_string_lossy().into_owned();
        let Some((stem, rest)) = name.split_once(".msg.") else { continue };
        let mut words = rest.split('.');
        let (how, pid) = (words.next().unwrap_or_default(), words.next().unwrap_or_default());
        if Path::new("/proc").join(pid).exists() {
            continue;
        }
        let _ = match how {
            "got" => fs::rename(&path, format!("{stem}.msg")),
            _ => fs::remove_file(&path),
        };
    }
}

/// A name that sorts after those made before.
fn order(m: &mut Manager) -> String {
    m.made += 1;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
    format!("{now:020}-{:06}", m.made)
}

/// `path` without what says that a unit of work has it.
fn settled(path: &Path) -> PathBuf {
    let name = path.to_string_lossy();
    PathBuf::from(format!("{}.msg", name.split_once(".msg.").map_or(&*name, |(stem, _)| stem)))
}

fn commit(m: &mut Manager, h: Long) {
    let Some(conn) = m.conns.get_mut(&h) else { return };
    let (got, put) = (std::mem::take(&mut conn.got), std::mem::take(&mut conn.put));
    for path in got {
        let _ = fs::remove_file(path);
    }
    // seen from now on, in the order they were put
    for path in put {
        if let Some(queue) = path.parent() {
            let _ = fs::rename(&path, queue.join(format!("{}.msg", order(m))));
        }
    }
}

fn backout(m: &mut Manager, h: Long) {
    let Some(conn) = m.conns.get_mut(&h) else { return };
    for path in conn.got.drain(..) {
        let _ = fs::rename(&path, settled(&path));
    }
    for path in conn.put.drain(..) {
        let _ = fs::remove_file(path);
    }
}

fn kill(m: &mut Manager, h: Long) {
    backout(m, h);
    if let Some(conn) = m.conns.get_mut(&h) {
        conn.dead = true;
    }
}

fn restart(m: &mut Manager) {
    let all: Vec<Long> = m.conns.keys().copied().collect();
    for h in all {
        kill(m, h);
    }
    for queue in fs::read_dir(dir().join("q")).into_iter().flatten().flatten() {
        for path in files(&queue.path(), |n| n.ends_with(".msg")) {
            let persistent = fs::read(&path).is_ok_and(|b| b.len() > MD && long(&b, AT_PERSISTENCE) == 1);
            if !persistent {
                let _ = fs::remove_file(path);
            }
        }
    }
}

/// Make the call `call` on the connection `h` (0: none yet) with what the
/// faults say of it, and answer in `cc` and `rc`.
unsafe fn call(call: &'static str, h: Long, cc: *mut Long, rc: *mut Long, run: impl FnOnce(&mut Manager) -> (Long, Long, String)) {
    if let Some(ms) = faults().iter().find_map(|f| (f.len() == 3 && f[0] == "slow" && f[1] == call).then(|| f[2].parse().ok())?) {
        thread::sleep(Duration::from_millis(ms));
    }
    let answer = manager(|m| {
        let k = {
            let k = m.calls.entry(call).or_default();
            *k += 1;
            *k
        };
        let what = faults().into_iter().find(|f| {
            matches!(f[0].as_str(), "fail" | "after" | "break" | "restart") && f.len() > 2 && f[1] == call && at(&f[2], k)
        });
        if h != 0 {
            match m.conns.get(&h) {
                None => return (FAILED, HCONN, String::new()),
                Some(c) if c.thread != Some(thread::current().id()) => return (FAILED, HCONN, "another thread".into()),
                Some(c) if c.dead => return (FAILED, BROKEN, String::new()),
                Some(_) => {}
            }
        }
        let code = |f: &[String], at: usize| f.get(at).and_then(|w| w.parse().ok()).unwrap_or(0);
        match what {
            None => run(m),
            Some(f) if f[0] == "fail" => {
                if code(&f, 4) == BACKED_OUT {
                    backout(m, h);
                }
                (code(&f, 3), code(&f, 4), "fault".into())
            }
            Some(f) if f[0] == "after" => {
                run(m);
                (code(&f, 3), code(&f, 4), "fault".into())
            }
            Some(f) if f[0] == "restart" => {
                restart(m);
                (FAILED, BROKEN, "restart".into())
            }
            Some(f) => {
                if f.get(3).is_some_and(|w| w == "kept") {
                    run(m);
                }
                kill(m, h);
                (FAILED, BROKEN, "break".into())
            }
        }
    });
    *cc = answer.0;
    *rc = answer.1;
    log(format!("{call} pid={} conn={h} cc={} rc={} {}", std::process::id(), answer.0, answer.1, answer.2));
}

fn long(bytes: &[u8], at: usize) -> Long {
    bytes.get(at..at + 4).map_or(0, |b| Long::from_le_bytes([b[0], b[1], b[2], b[3]]))
}

fn set_long(bytes: &mut [u8], at: usize, value: Long) {
    bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
}

/// A blank-padded name, as MQI holds one.
unsafe fn name(at: *const u8, max: usize) -> String {
    let bytes = std::slice::from_raw_parts(at, max);
    String::from_utf8_lossy(bytes).trim_end_matches([' ', '\0']).to_string()
}

/// `MQPUT`'s date and time, GMT: `YYYYMMDD` and `HHMMSSTH`.
fn put_date_and_time() -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let (mut days, secs) = (now.as_secs() / 86_400, now.as_secs() % 86_400);
    let leap = |y: u64| y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    let mut year = 1970;
    while days >= 365 + u64::from(leap(year)) {
        days -= 365 + u64::from(leap(year));
        year += 1;
    }
    let months = [31, 28 + u64::from(leap(year)), 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    let mut month = 0;
    while days >= months[month] {
        days -= months[month];
        month += 1;
    }
    let hundredths = now.subsec_millis() / 10;
    format!("{year:04}{:02}{:02}{:02}{:02}{:02}{hundredths:02}", month + 1, days + 1, secs / 3600, secs / 60 % 60, secs % 60)
}

/// The text `body` in `from`, in the CCSID `to`: None for one it cannot.
fn convert(body: &[u8], from: Long, to: Long) -> Option<Vec<u8>> {
    let text: String = match from {
        819 => body.iter().map(|b| *b as char).collect(),
        500 => body.iter().map(|b| CP500[*b as usize] as char).collect(),
        1208 => String::from_utf8(body.to_vec()).ok()?,
        _ => return None,
    };
    match to {
        1208 => Some(text.into_bytes()),
        819 => text.chars().map(|c| u8::try_from(c).ok()).collect(),
        _ => None,
    }
}

/// An MQRFH2 header with `properties` as its one folder, before a body of the
/// format, CCSID and encoding that `md` says.
fn rfh2(md: &[u8], properties: &[u8]) -> Vec<u8> {
    let mut folder = properties.to_vec();
    folder.resize(folder.len().div_ceil(4) * 4, b' ');
    let mut out = b"RFH ".to_vec();
    for field in [2, 40 + folder.len() as Long, long(md, AT_ENCODING), long(md, AT_CCSID)] {
        out.extend(field.to_le_bytes());
    }
    out.extend(&md[AT_FORMAT..AT_FORMAT + 8]);
    for field in [0, 1208, folder.len() as Long] {
        out.extend(field.to_le_bytes());
    }
    out.extend(folder);
    out
}

#[no_mangle]
pub unsafe extern "C" fn MQCONNX(_qmgr: *const c_char, cno: *mut u8, hconn: *mut Long, cc: *mut Long, rc: *mut Long) {
    let mut user = String::new();
    if long(std::slice::from_raw_parts(cno, 8), 4) >= 5 {
        let csp = std::ptr::read_unaligned(cno.add(192) as *const *const u8);
        if !csp.is_null() {
            let id = std::ptr::read_unaligned(csp.add(16) as *const *const u8);
            let len = std::ptr::read_unaligned(csp.add(28) as *const Long);
            user = name(id, len.max(0) as usize);
        }
    }
    let mut given = -1;
    call("connx", 0, cc, rc, |m| {
        m.last_handle += 1;
        given = m.last_handle;
        let conn = Conn { thread: Some(thread::current().id()), user: user.clone(), ..Conn::default() };
        m.conns.insert(given, conn);
        (OK, 0, format!("new={given} user={user}"))
    });
    *hconn = given;
}

#[no_mangle]
pub unsafe extern "C" fn MQOPEN(h: Long, od: *const u8, _options: Long, hobj: *mut Long, cc: *mut Long, rc: *mut Long) {
    let queue = name(od.add(12), 48);
    call("open", h, cc, rc, |m| {
        let path = dir().join("q").join(&queue);
        if queue.is_empty() || fs::create_dir_all(&path).is_err() {
            return (FAILED, UNKNOWN_QUEUE, queue);
        }
        m.last_handle += 1;
        *hobj = m.last_handle;
        m.conns.get_mut(&h).expect("checked").objects.insert(m.last_handle, queue.clone());
        (OK, 0, queue)
    });
}

/// The queue of the object `o` of the connection `h`.
fn queue_of(m: &Manager, h: Long, o: Long) -> Option<(String, PathBuf)> {
    let queue = m.conns.get(&h)?.objects.get(&o)?.clone();
    let path = dir().join("q").join(&queue);
    Some((queue, path))
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn MQGET(
    h: Long,
    o: Long,
    md: *mut u8,
    gmo: *const u8,
    buffer_len: Long,
    buffer: *mut u8,
    data_len: *mut Long,
    cc: *mut Long,
    rc: *mut Long,
) {
    let (options, wait) = {
        let gmo = std::slice::from_raw_parts(gmo, 16);
        (long(gmo, 8), long(gmo, 12))
    };
    let md = std::slice::from_raw_parts_mut(md, MD);
    let (encoding, ccsid) = (long(md, AT_ENCODING), long(md, AT_CCSID));
    let room = buffer_len.max(0) as usize;
    // wait for a message outside the lock, unless one is there
    let began = Instant::now();
    let until = Duration::from_millis(if wait < 0 { u64::MAX } else { wait as u64 });
    while let Some((_, path)) = manager(|m| queue_of(m, h, o)) {
        take_back(&path);
        if !files(&path, |n| n.ends_with(".msg")).is_empty() || began.elapsed() >= until {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    *data_len = 0;
    call("get", h, cc, rc, |m| {
        let Some((_, queue)) = queue_of(m, h, o) else { return (FAILED, HOBJ, String::new()) };
        let Some(path) = files(&queue, |n| n.ends_with(".msg")).into_iter().next() else {
            return (FAILED, NO_MSG, String::new());
        };
        let Ok(stored) = fs::read(&path) else { return (FAILED, NO_MSG, String::new()) };
        let (mut head, rest) = (stored[..MD].to_vec(), &stored[MD..]);
        let properties = &rest[4..4 + long(rest, 0) as usize];
        let mut body = rest[4 + properties.len()..].to_vec();
        if !properties.is_empty() && options & GMO_NO_PROPERTIES == 0 {
            body = [rfh2(&head, properties), body].concat();
            head[AT_FORMAT..AT_FORMAT + 8].copy_from_slice(b"MQHRF2  ");
        }
        let told = |len: usize| format!("options={options:#x} ccsid={ccsid} room={room} len={len}");
        if body.len() > room {
            *data_len = body.len() as Long;
            return (WARNING, TRUNCATED, told(body.len()));
        }
        let (mut code, mut reason) = (OK, 0);
        let stored_in = long(&head, AT_CCSID);
        if options & GMO_CONVERT != 0 && stored_in != ccsid {
            if &head[AT_FORMAT..AT_FORMAT + 8] == b"        " {
                (code, reason) = (WARNING, FORMAT_ERROR);
            } else {
                match convert(&body, stored_in, ccsid) {
                    None => (code, reason) = (WARNING, NOT_CONVERTED),
                    Some(text) if text.len() > room => (code, reason) = (WARNING, CONVERTED_TOO_BIG),
                    Some(text) => {
                        body = text;
                        set_long(&mut head, AT_CCSID, ccsid);
                        set_long(&mut head, AT_ENCODING, encoding);
                    }
                }
            }
        }
        md.copy_from_slice(&head);
        *data_len = body.len() as Long;
        std::ptr::copy_nonoverlapping(body.as_ptr(), buffer, body.len());
        let taken = PathBuf::from(format!("{}.got.{}.{h}", path.display(), std::process::id()));
        if fs::rename(&path, &taken).is_err() {
            return (FAILED, NO_MSG, String::new());
        }
        m.conns.get_mut(&h).expect("checked").got.push(taken);
        (code, reason, told(body.len()))
    });
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn MQPUT(h: Long, o: Long, md: *mut u8, pmo: *const u8, len: Long, buffer: *const c_void, cc: *mut Long, rc: *mut Long) {
    let md = std::slice::from_raw_parts_mut(md, MD);
    let options = long(std::slice::from_raw_parts(pmo, 12), 8);
    let body = std::slice::from_raw_parts(buffer as *const u8, len.max(0) as usize);
    call("put", h, cc, rc, |m| {
        let Some((queue, path)) = queue_of(m, h, o) else { return (FAILED, HOBJ, String::new()) };
        let mut head = md.to_vec();
        if long(&head, AT_CCSID) == 0 {
            set_long(&mut head, AT_CCSID, OWN_CCSID);
        }
        // the queue's default: not persistent, as DEFPSIST(NO)
        if long(&head, AT_PERSISTENCE) == 2 {
            set_long(&mut head, AT_PERSISTENCE, 0);
        }
        let told = format!(
            "len={} persistence={} ccsid={} options={options:#x}",
            body.len(),
            long(&head, AT_PERSISTENCE),
            long(&head, AT_CCSID)
        );
        if limit("maxlen", &queue).is_some_and(|max| body.len() > max) {
            return (FAILED, MSG_TOO_BIG, told);
        }
        if let Some(max) = limit("full", &queue) {
            take_back(&path);
            if files(&path, |n| n.ends_with(".msg") || n.contains(".msg.")).len() >= max {
                return (FAILED, Q_FULL, told);
            }
        }
        let number = order(m);
        if options & PMO_NEW_MSG_ID != 0 || head[AT_MSG_ID..AT_MSG_ID + 24].iter().all(|b| *b == 0) {
            let id = format!("AMQ {number:<24}");
            head[AT_MSG_ID..AT_MSG_ID + 24].copy_from_slice(&id.as_bytes()[..24]);
        }
        let conn = m.conns.get_mut(&h).expect("checked");
        let user = format!("{:<12}", if conn.user.is_empty() { "app" } else { &conn.user });
        head[AT_USER..AT_USER + 12].copy_from_slice(&user.as_bytes()[..12]);
        head[AT_DATE..AT_DATE + 16].copy_from_slice(put_date_and_time().as_bytes());
        md.copy_from_slice(&head);
        let staged = path.join(format!("{number}.msg.put.{}.{h}", std::process::id()));
        head.extend(0i32.to_le_bytes());
        head.extend(body);
        if fs::write(&staged, head).is_err() {
            return (FAILED, Q_FULL, told);
        }
        conn.put.push(staged);
        (OK, 0, told)
    });
}

#[no_mangle]
pub unsafe extern "C" fn MQCMIT(h: Long, cc: *mut Long, rc: *mut Long) {
    call("cmit", h, cc, rc, |m| {
        commit(m, h);
        (OK, 0, String::new())
    });
}

#[no_mangle]
pub unsafe extern "C" fn MQBACK(h: Long, cc: *mut Long, rc: *mut Long) {
    call("back", h, cc, rc, |m| {
        backout(m, h);
        (OK, 0, String::new())
    });
}

#[no_mangle]
pub unsafe extern "C" fn MQCLOSE(h: Long, o: *mut Long, _options: Long, cc: *mut Long, rc: *mut Long) {
    let object = *o;
    call("close", h, cc, rc, |m| {
        match m.conns.get_mut(&h).and_then(|c| c.objects.remove(&object)) {
            Some(_) => (OK, 0, String::new()),
            None => (FAILED, HOBJ, String::new()),
        }
    });
}

#[no_mangle]
pub unsafe extern "C" fn MQDISC(h: *mut Long, cc: *mut Long, rc: *mut Long) {
    let handle = *h;
    call("disc", handle, cc, rc, |m| {
        commit(m, handle);
        (OK, 0, String::new())
    });
    // a broken connection is let go of as well
    manager(|m| m.conns.remove(&handle));
    *h = -1;
}
