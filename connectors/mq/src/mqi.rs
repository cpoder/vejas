//! The MQI FFI — hand-declared, `dlopen`'d at runtime, never in the Vejas core.
//!
//! IBM ships no pure-Rust MQ client; the supported path is the C MQI. Rather than
//! a build-time `-sys` crate (ADR-0023 open question 1), we take the move the SAP
//! connector already made (ADR-0014): declare the handful of MQI calls and their
//! structures as `#[repr(C)]` and resolve the symbols from `libmqic_r.so` at
//! startup. The crate then builds with NO MQ headers or libraries present; only
//! *running* needs the client, installed where the recipe runs.
//!
//! The struct layouts are the version-1 shapes from `cmqc.h` — stable since MQ v5.
//! We set each descriptor's `Version` field to 1 so the queue manager reads only
//! the fields declared here; later-version tails are deliberately absent. These
//! layouts are verified by published spec, not against a live queue manager in CI
//! (ADR-0023: real-QM certification is the declared exception, like SAP).

#![allow(non_snake_case, non_upper_case_globals, dead_code)]

use std::ffi::CString;
use std::os::raw::{c_char, c_int, c_void};
use std::time::Duration;

// MQI scalar types.
type MqLong = i32; // MQLONG — 32-bit signed
type MqHconn = i32; // MQHCONN — connection handle
type MqHobj = i32; // MQHOBJ — object handle

// ───────────────────────── constants (cmqc.h) ─────────────────────────
// Completion codes / reasons.
pub const MQCC_OK: MqLong = 0;
pub const MQCC_WARNING: MqLong = 1;
pub const MQCC_FAILED: MqLong = 2;
pub const MQRC_NONE: MqLong = 0;
pub const MQRC_NO_MSG_AVAILABLE: MqLong = 2033;
pub const MQRC_TRUNCATED_MSG_FAILED: MqLong = 2080;
pub const MQRC_BACKED_OUT: MqLong = 2003;
/// The converted text is longer than the buffer: the message came as it was.
const MQRC_CONVERTED_MSG_TOO_BIG: MqLong = 2120;
const MQRC_CONVERTED_STRING_TOO_BIG: MqLong = 2190;

/// The reasons the loops tell apart, and what each says of them.
const REASONS: &[(MqLong, &str)] = &[
    (2003, "the unit of work was backed out"),
    (2009, "the connection is broken"),
    (2018, "the connection's handle is no longer good"),
    (2024, "the unit of work takes no more messages"),
    (2030, "the message is longer than the queue takes"),
    (2031, "the message is longer than the queue manager takes"),
    (2035, "not authorised"),
    (2048, "the queue takes no persistent message"),
    (2051, "puts to the queue are inhibited"),
    (2053, "the queue is full"),
    (2056, "no space is left for the queue"),
    (2059, "the queue manager is not available"),
    (2102, "the system has not enough resources"),
    (2123, "the outcome of the unit of work is mixed"),
    (2124, "the outcome of the unit of work is not known yet"),
    (2161, "the queue manager is quiescing"),
    (2162, "the queue manager is stopping"),
    (2192, "the queue manager's storage is full"),
    (2202, "the connection is quiescing"),
    (2203, "the connection is stopping"),
    (2218, "the message is longer than the channel takes"),
    (2279, "the channel was stopped"),
    (2537, "the channel is not available"),
    (2538, "the host is not available"),
];

// Struct versions.
const MQCNO_VERSION_1: MqLong = 1;
const MQCNO_VERSION_5: MqLong = 5;
const MQCSP_VERSION_1: MqLong = 1;
const MQCSP_AUTH_NONE: MqLong = 0;
const MQCSP_AUTH_USER_ID_AND_PWD: MqLong = 1;
const MQOD_VERSION_1: MqLong = 1;
const MQMD_VERSION_1: MqLong = 1;
const MQGMO_VERSION_1: MqLong = 1;
const MQPMO_VERSION_1: MqLong = 1;

// Object type / open options.
const MQOT_Q: MqLong = 1;
const MQOO_INPUT_AS_Q_DEF: MqLong = 0x0000_0001;
const MQOO_OUTPUT: MqLong = 0x0000_0010;
const MQOO_FAIL_IF_QUIESCING: MqLong = 0x0000_2000;
const MQCO_NONE: MqLong = 0;

// Connect options.
const MQCNO_NONE: MqLong = 0;

// Get-message options.
const MQGMO_WAIT: MqLong = 0x0000_0001;
const MQGMO_SYNCPOINT: MqLong = 0x0000_0002;
const MQGMO_FAIL_IF_QUIESCING: MqLong = 0x0000_2000;
const MQGMO_CONVERT: MqLong = 0x0000_4000;
const MQGMO_NO_PROPERTIES: MqLong = 0x0400_0000;

// Put-message options.
const MQPMO_SYNCPOINT: MqLong = 0x0000_0002;
const MQPMO_FAIL_IF_QUIESCING: MqLong = 0x0000_2000;
const MQPMO_NEW_MSG_ID: MqLong = 0x0000_0040;

// Message type / format / persistence.
const MQMT_DATAGRAM: MqLong = 8;
const MQFMT_STRING: &[u8; 8] = b"MQSTR   ";
const MQFMT_NONE: &[u8; 8] = b"        ";
const MQPER_PERSISTENT: MqLong = 1;
/// UTF-8.
const UTF_8: MqLong = 1208;
/// `MQENC_NATIVE`: how this machine holds its numbers.
pub const NATIVE_ENCODING: MqLong = if cfg!(target_endian = "big") { 273 } else { 546 };

// ───────────────────────── descriptor structs ─────────────────────────
// Every char array is fixed-size and space-padded per MQI convention. Layouts are
// the v1 shapes; field order and widths are the ABI contract — do not reorder.

// The v5 layout (fields through SecurityParmsPtr) so we can point at an MQCSP for
// user/password auth. The struct is physically v5-sized, but `Version` governs what
// the queue manager reads: it stays 1 (v1 behaviour) unless credentials are set, in
// which case it becomes 5 and SecurityParmsPtr is honoured. Field order/width is the
// cmqc.h ABI — do not reorder (verified by the size assertion below).
#[repr(C)]
struct Mqcno {
    StrucId: [c_char; 4],          // "CNO "
    Version: MqLong,               // 1, or 5 when SecurityParmsPtr is set
    Options: MqLong,               // MQCNO_NONE
    ClientConnOffset: MqLong,      // v2
    ClientConnPtr: *mut c_void,    // v2 (MQPTR)
    ConnTag: [u8; 128],            // v3 (MQBYTE128)
    SSLConfigPtr: *mut c_void,     // v4 (MQPTR)
    SSLConfigOffset: MqLong,       // v4
    ConnectionId: [u8; 24],        // v5 (MQBYTE24, OUTPUT) — sits BEFORE SecurityParms
    SecurityParmsOffset: MqLong,   // v5
    SecurityParmsPtr: *mut c_void, // v5 (MQPTR → MQCSP)
}
impl Default for Mqcno {
    fn default() -> Self {
        Mqcno {
            StrucId: cc(b"CNO "),
            Version: MQCNO_VERSION_1,
            Options: MQCNO_NONE,
            ClientConnOffset: 0,
            ClientConnPtr: std::ptr::null_mut(),
            ConnTag: [0; 128],
            SSLConfigPtr: std::ptr::null_mut(),
            SSLConfigOffset: 0,
            ConnectionId: [0; 24],
            SecurityParmsOffset: 0,
            SecurityParmsPtr: std::ptr::null_mut(),
        }
    }
}

/// Connection Security Parameters — carries the user id and password for MQCONNX
/// authentication (most enterprise queue managers set CHCKCLNT(REQUIRED)). The
/// strings are passed by pointer+length (not null-terminated); the buffers must
/// outlive the MQCONNX call.
#[repr(C)]
struct Mqcsp {
    StrucId: [c_char; 4],           // "CSP "
    Version: MqLong,                // 1
    AuthenticationType: MqLong,     // MQCSP_AUTH_USER_ID_AND_PWD
    Reserved1: [u8; 4],
    CSPUserIdPtr: *mut c_void,      // MQPTR
    CSPUserIdOffset: MqLong,
    CSPUserIdLength: MqLong,
    Reserved2: [u8; 8],
    CSPPasswordPtr: *mut c_void,    // MQPTR
    CSPPasswordOffset: MqLong,
    CSPPasswordLength: MqLong,
}
impl Default for Mqcsp {
    fn default() -> Self {
        Mqcsp {
            StrucId: cc(b"CSP "),
            Version: MQCSP_VERSION_1,
            AuthenticationType: MQCSP_AUTH_NONE,
            Reserved1: [0; 4],
            CSPUserIdPtr: std::ptr::null_mut(),
            CSPUserIdOffset: 0,
            CSPUserIdLength: 0,
            Reserved2: [0; 8],
            CSPPasswordPtr: std::ptr::null_mut(),
            CSPPasswordOffset: 0,
            CSPPasswordLength: 0,
        }
    }
}

#[repr(C)]
struct Mqod {
    StrucId: [c_char; 4], // "OD  "
    Version: MqLong,      // 1
    ObjectType: MqLong,   // MQOT_Q
    ObjectName: [c_char; 48],
    ObjectQMgrName: [c_char; 48],
    DynamicQName: [c_char; 48],
    AlternateUserId: [c_char; 12],
}
impl Default for Mqod {
    fn default() -> Self {
        Mqod {
            StrucId: cc(b"OD  "),
            Version: MQOD_VERSION_1,
            ObjectType: MQOT_Q,
            ObjectName: [b' ' as c_char; 48],
            ObjectQMgrName: [b' ' as c_char; 48],
            DynamicQName: cc48(b"AMQ.*"),
            AlternateUserId: [b' ' as c_char; 12],
        }
    }
}

#[repr(C)]
struct Mqmd {
    StrucId: [c_char; 4], // "MD  "
    Version: MqLong,      // 1
    Report: MqLong,
    MsgType: MqLong,
    Expiry: MqLong,
    Feedback: MqLong,
    Encoding: MqLong,
    CodedCharSetId: MqLong,
    Format: [c_char; 8],
    Priority: MqLong,
    Persistence: MqLong,
    MsgId: [u8; 24],
    CorrelId: [u8; 24],
    BackoutCount: MqLong,
    ReplyToQ: [c_char; 48],
    ReplyToQMgr: [c_char; 48],
    UserIdentifier: [c_char; 12],
    AccountingToken: [u8; 32],
    ApplIdentityData: [c_char; 32],
    PutApplType: MqLong,
    PutApplName: [c_char; 28],
    PutDate: [c_char; 8],
    PutTime: [c_char; 8],
    ApplOriginData: [c_char; 4],
}
impl Default for Mqmd {
    fn default() -> Self {
        // A get is told the CCSID it wants, a put what its body is
        // (MQCCSI_Q_MGR = 0: the queue manager's).
        Mqmd {
            StrucId: cc(b"MD  "),
            Version: MQMD_VERSION_1,
            Report: 0,
            MsgType: MQMT_DATAGRAM,
            Expiry: -1, // MQEI_UNLIMITED
            Feedback: 0,
            Encoding: NATIVE_ENCODING,
            CodedCharSetId: 0, // MQCCSI_Q_MGR
            Format: cc8(MQFMT_STRING),
            Priority: -1, // MQPRI_PRIORITY_AS_Q_DEF
            Persistence: 2, // MQPER_PERSISTENCE_AS_Q_DEF
            MsgId: [0; 24],
            CorrelId: [0; 24],
            BackoutCount: 0,
            ReplyToQ: [b' ' as c_char; 48],
            ReplyToQMgr: [b' ' as c_char; 48],
            UserIdentifier: [b' ' as c_char; 12],
            AccountingToken: [0; 32],
            ApplIdentityData: [b' ' as c_char; 32],
            PutApplType: 0,
            PutApplName: [b' ' as c_char; 28],
            PutDate: [b' ' as c_char; 8],
            PutTime: [b' ' as c_char; 8],
            ApplOriginData: [b' ' as c_char; 4],
        }
    }
}

#[repr(C)]
struct Mqgmo {
    StrucId: [c_char; 4], // "GMO "
    Version: MqLong,      // 1
    Options: MqLong,
    WaitInterval: MqLong, // ms
    Signal1: MqLong,
    Signal2: MqLong,
    ResolvedQName: [c_char; 48],
}
impl Mqgmo {
    fn get_under_syncpoint(wait_ms: MqLong) -> Self {
        Mqgmo {
            StrucId: cc(b"GMO "),
            Version: MQGMO_VERSION_1,
            Options: MQGMO_SYNCPOINT | MQGMO_WAIT | MQGMO_FAIL_IF_QUIESCING | MQGMO_CONVERT | MQGMO_NO_PROPERTIES,
            WaitInterval: wait_ms,
            Signal1: 0,
            Signal2: 0,
            ResolvedQName: [b' ' as c_char; 48],
        }
    }
}

#[repr(C)]
struct Mqpmo {
    StrucId: [c_char; 4], // "PMO "
    Version: MqLong,      // 1
    Options: MqLong,      // MQPMO_SYNCPOINT | MQPMO_FAIL_IF_QUIESCING
    Timeout: MqLong,
    Context: MqHobj,
    KnownDestCount: MqLong,
    UnknownDestCount: MqLong,
    InvalidDestCount: MqLong,
    ResolvedQName: [c_char; 48],
    ResolvedQMgrName: [c_char; 48],
}
impl Default for Mqpmo {
    fn default() -> Self {
        Mqpmo {
            StrucId: cc(b"PMO "),
            Version: MQPMO_VERSION_1,
            Options: MQPMO_SYNCPOINT | MQPMO_FAIL_IF_QUIESCING | MQPMO_NEW_MSG_ID,
            Timeout: -1,
            Context: 0,
            KnownDestCount: 0,
            UnknownDestCount: 0,
            InvalidDestCount: 0,
            ResolvedQName: [b' ' as c_char; 48],
            ResolvedQMgrName: [b' ' as c_char; 48],
        }
    }
}

// Space-pad a 4-byte struct id into a c_char array.
fn cc(s: &[u8; 4]) -> [c_char; 4] {
    [s[0] as c_char, s[1] as c_char, s[2] as c_char, s[3] as c_char]
}
// An 8-byte format field (MQCHAR8), e.g. MQFMT_STRING.
fn cc8(s: &[u8; 8]) -> [c_char; 8] {
    let mut out = [b' ' as c_char; 8];
    for (i, b) in s.iter().enumerate() {
        out[i] = *b as c_char;
    }
    out
}
// Left-justify + space-pad into a 48-char field (MQI convention).
fn cc48(s: &[u8]) -> [c_char; 48] {
    let mut out = [b' ' as c_char; 48];
    for (i, b) in s.iter().take(48).enumerate() {
        out[i] = *b as c_char;
    }
    out
}
/// The text of a field: without the blanks and nulls that pad it.
fn text_of(field: &[c_char]) -> String {
    let bytes: Vec<u8> = field.iter().map(|c| *c as u8).collect();
    String::from_utf8_lossy(&bytes).trim_end_matches([' ', '\0']).to_string()
}

// ───────────────────────── FFI: dlopen + MQI ─────────────────────────
extern "C" {
    fn dlopen(filename: *const c_char, flag: c_int) -> *mut c_void;
    fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
    fn dlerror() -> *mut c_char;
}
const RTLD_NOW: c_int = 2;

type FnConnx =
    unsafe extern "C" fn(*const c_char, *mut Mqcno, *mut MqHconn, *mut MqLong, *mut MqLong);
type FnOpen =
    unsafe extern "C" fn(MqHconn, *mut Mqod, MqLong, *mut MqHobj, *mut MqLong, *mut MqLong);
type FnGet = unsafe extern "C" fn(
    MqHconn,
    MqHobj,
    *mut Mqmd,
    *mut Mqgmo,
    MqLong,
    *mut c_void,
    *mut MqLong,
    *mut MqLong,
    *mut MqLong,
);
type FnPut = unsafe extern "C" fn(
    MqHconn,
    MqHobj,
    *mut Mqmd,
    *mut Mqpmo,
    MqLong,
    *mut c_void,
    *mut MqLong,
    *mut MqLong,
);
type FnCmit = unsafe extern "C" fn(MqHconn, *mut MqLong, *mut MqLong);
type FnBack = unsafe extern "C" fn(MqHconn, *mut MqLong, *mut MqLong);
type FnClose = unsafe extern "C" fn(MqHconn, *mut MqHobj, MqLong, *mut MqLong, *mut MqLong);
type FnDisc = unsafe extern "C" fn(*mut MqHconn, *mut MqLong, *mut MqLong);

/// The eight calls of the client library.
#[derive(Clone, Copy)]
pub struct Mqi {
    connx: FnConnx,
    open: FnOpen,
    get: FnGet,
    put: FnPut,
    cmit: FnCmit,
    back: FnBack,
    close: FnClose,
    disc: FnDisc,
}

fn dl_err() -> String {
    unsafe {
        let e = dlerror();
        if e.is_null() {
            "unknown".into()
        } else {
            std::ffi::CStr::from_ptr(e).to_string_lossy().into_owned()
        }
    }
}

impl Mqi {
    pub fn load() -> Result<Mqi, String> {
        let lib = std::env::var("VEJAS_MQ_LIB").unwrap_or_else(|_| "libmqic_r.so".into());
        let cpath = CString::new(lib.clone()).unwrap();
        let handle = unsafe { dlopen(cpath.as_ptr(), RTLD_NOW) };
        if handle.is_null() {
            return Err(format!("dlopen({lib}) failed: {} — install the IBM MQ client and set VEJAS_MQ_LIB", dl_err()));
        }
        macro_rules! sym {
            ($name:literal, $ty:ty) => {{
                let s = CString::new($name).unwrap();
                let p = unsafe { dlsym(handle, s.as_ptr()) };
                if p.is_null() {
                    return Err(format!("dlsym({}) failed: {}", $name, dl_err()));
                }
                unsafe { std::mem::transmute::<*mut c_void, $ty>(p) }
            }};
        }
        Ok(Mqi {
            connx: sym!("MQCONNX", FnConnx),
            open: sym!("MQOPEN", FnOpen),
            get: sym!("MQGET", FnGet),
            put: sym!("MQPUT", FnPut),
            cmit: sym!("MQCMIT", FnCmit),
            back: sym!("MQBACK", FnBack),
            close: sym!("MQCLOSE", FnClose),
            disc: sym!("MQDISC", FnDisc),
        })
    }
}

// ───────────────────────── the Broker seam ─────────────────────────
/// A message as a source got it: its body, and what its descriptor says.
#[derive(Clone, Debug, Default)]
pub struct MqMessage {
    pub body: Vec<u8>,
    /// Of the body: a message that was converted says what was asked.
    pub ccsid: i32,
    pub encoding: i32,
    pub format: String,
    /// The body is not in the CCSID asked: it is as it was on the queue.
    pub unconverted: bool,
    pub msg_id: [u8; 24],
    pub correl_id: [u8; 24],
    pub reply_to_queue: String,
    pub reply_to_qmgr: String,
    pub user: String,
    /// GMT: `YYYYMMDD` and `HHMMSSTH`.
    pub put_date: String,
    pub put_time: String,
    /// How many units of work got it and gave it back.
    pub backout_count: i32,
}

/// A message as a sink puts it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Outgoing<'a> {
    pub body: &'a [u8],
    /// None: the queue manager makes one.
    pub msg_id: Option<[u8; 24]>,
    pub correl_id: [u8; 24],
    pub reply_to_queue: &'a str,
    pub reply_to_qmgr: &'a str,
}

#[derive(Clone, Debug)]
pub struct MqError {
    pub op: &'static str,
    pub comp_code: i32,
    pub reason: i32,
}
impl std::fmt::Display for MqError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MQ {} failed: {}", self.op, self.reason)?;
        match REASONS.iter().find(|(reason, _)| *reason == self.reason) {
            Some((_, words)) => write!(f, ", {words}"),
            None => write!(f, " (CompCode {})", self.comp_code),
        }
    }
}
impl std::error::Error for MqError {}

/// What a get under syncpoint gave ([`Broker::get_syncpoint`]).
#[derive(Clone, Debug)]
pub enum Got {
    /// No message within the wait.
    Nothing,
    /// A message, whole, held under the unit of work until `commit` or
    /// `backout`.
    Message(MqMessage),
    /// The next message is longer than the buffer: this many bytes. It stays
    /// on the queue, and nothing was taken.
    Larger(usize),
}

/// What an MQGET call says, read from its completion code, its reason, the
/// length of the message it found and the length of the buffer it was given.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// No message within the wait (`MQRC_NO_MSG_AVAILABLE`).
    Nothing,
    /// A message of this many bytes, whole in the buffer.
    Whole(usize),
    /// A message of this many bytes, more than the buffer: the queue manager
    /// left it on the queue (`MQRC_TRUNCATED_MSG_FAILED`).
    Larger(usize),
    /// A message of this many bytes, more than the buffer, taken under the
    /// unit of work with what the buffer held of it: a backout gives it back.
    Cut(usize),
    /// The call failed.
    Failed,
}

/// Read an MQGET's answer. Only the bytes of a message whole in the buffer
/// are ever read as its body.
pub fn outcome(comp_code: MqLong, reason: MqLong, data_len: MqLong, buf_len: usize) -> Outcome {
    let Ok(len) = usize::try_from(data_len) else {
        return if comp_code == MQCC_FAILED && reason == MQRC_NO_MSG_AVAILABLE { Outcome::Nothing } else { Outcome::Failed };
    };
    match (comp_code, reason) {
        (MQCC_FAILED, MQRC_NO_MSG_AVAILABLE) => Outcome::Nothing,
        (MQCC_FAILED, _) => Outcome::Failed,
        // DataLength is the message's own length
        (MQCC_WARNING, MQRC_TRUNCATED_MSG_FAILED) if len > buf_len => Outcome::Larger(len),
        // a length that fits the buffer the call said too small: an answer
        // that contradicts itself
        (MQCC_WARNING, MQRC_TRUNCATED_MSG_FAILED) => Outcome::Failed,
        // completed, or with a warning on a message it took
        _ if len <= buf_len => Outcome::Whole(len),
        _ => Outcome::Cut(len),
    }
}

/// The transactional queue seam. The source and sink loops are written
/// against this trait so the commit-ordering invariant can be exercised against
/// an in-memory fake with fault injection (the ADR's no-loss claim) without a
/// live queue manager; the real MQI implementation is `MqiQueue`. Its calls
/// are made on the thread that connected: a handle belongs to its thread.
pub trait Broker {
    /// MQGET one message under syncpoint into a buffer of `room` bytes, waiting
    /// up to `wait`, its text asked for in UTF-8 and without its properties.
    /// A message is got whole, and held under the unit of work until
    /// `commit`/`backout`; a longer one stays on the queue ([`Got::Larger`]).
    fn get_syncpoint(&mut self, wait: Duration, room: usize) -> Result<Got, MqError>;
    /// MQPUT one persistent message under syncpoint (staged in the unit of work).
    fn put_syncpoint(&mut self, msg: &Outgoing) -> Result<(), MqError>;
    /// MQCMIT — make the staged get/put permanent. An error says that it did
    /// not, or that nobody knows.
    fn commit(&mut self) -> Result<(), MqError>;
    /// MQBACK — roll the unit of work back (a got message returns to the queue).
    fn backout(&mut self) -> Result<(), MqError>;
}

/// The real MQI-backed queue: an open connection + object handle. Connects as a
/// client via the standard MQSERVER/CCDT environment (no MQCD struct); the
/// queue manager name may be empty to take the default.
pub struct MqiQueue {
    mqi: Mqi,
    hconn: MqHconn,
    hobj: MqHobj,
    read_buf: Vec<u8>,
}

impl MqiQueue {
    /// Connect to `qmgr` and open `queue` for input (get) or output (put).
    pub fn open(mqi: Mqi, qmgr: &str, queue: &str, for_output: bool) -> Result<MqiQueue, MqError> {
        let mut hconn: MqHconn = -1;
        let (mut cc, mut rc): (MqLong, MqLong) = (0, 0);
        let mut cno = Mqcno::default();
        // user/password auth (MQCSP) when VEJAS_MQ_USER/VEJAS_MQ_PASSWORD are set —
        // enterprise QMs run CHCKCLNT(REQUIRED). The buffers and the MQCSP must
        // outlive the MQCONNX call below (they do — same scope).
        let user = std::env::var("VEJAS_MQ_USER").ok().filter(|s| !s.is_empty());
        let pass = std::env::var("VEJAS_MQ_PASSWORD").ok().filter(|s| !s.is_empty());
        // Fixed, zero-padded buffers (MQ_USER_ID / MQ_CSP_PASSWORD max lengths) —
        // like the IBM sample's char[] rather than an exact-length slice. The
        // client's password protection can read the buffer beyond the declared
        // length, so slack + NUL padding matters (an exact-length Vec yields 2139).
        let mut ubuf = [0u8; 64];
        let mut pbuf = [0u8; 256];
        let mut csp = Mqcsp::default();
        if let (Some(u), Some(p)) = (&user, &pass) {
            let ul = u.len().min(ubuf.len());
            let pl = p.len().min(pbuf.len());
            ubuf[..ul].copy_from_slice(&u.as_bytes()[..ul]);
            pbuf[..pl].copy_from_slice(&p.as_bytes()[..pl]);
            csp.AuthenticationType = MQCSP_AUTH_USER_ID_AND_PWD;
            csp.CSPUserIdPtr = ubuf.as_ptr() as *mut c_void;
            csp.CSPUserIdLength = ul as MqLong;
            csp.CSPPasswordPtr = pbuf.as_ptr() as *mut c_void;
            csp.CSPPasswordLength = pl as MqLong;
            cno.Version = MQCNO_VERSION_5;
            cno.SecurityParmsPtr = (&mut csp) as *mut Mqcsp as *mut c_void;
        }
        let qmgr_c = cc48(qmgr.as_bytes());
        unsafe { (mqi.connx)(qmgr_c.as_ptr(), &mut cno, &mut hconn, &mut cc, &mut rc) };
        if cc == MQCC_FAILED {
            return Err(MqError { op: "MQCONNX", comp_code: cc, reason: rc });
        }
        let mut od = Mqod::default();
        od.ObjectName = cc48(queue.as_bytes());
        let open_opts = if for_output {
            MQOO_OUTPUT | MQOO_FAIL_IF_QUIESCING
        } else {
            MQOO_INPUT_AS_Q_DEF | MQOO_FAIL_IF_QUIESCING
        };
        let mut hobj: MqHobj = -1;
        unsafe { (mqi.open)(hconn, &mut od, open_opts, &mut hobj, &mut cc, &mut rc) };
        if cc == MQCC_FAILED {
            let failed = MqError { op: "MQOPEN", comp_code: cc, reason: rc };
            unsafe { (mqi.disc)(&mut hconn, &mut cc, &mut rc) };
            return Err(failed);
        }
        Ok(MqiQueue { mqi, hconn, hobj, read_buf: Vec::new() })
    }

    /// One MQGET into the buffer: its descriptor, completion code, reason and
    /// the message's length.
    fn get(&mut self, wait: Duration) -> (Mqmd, MqLong, MqLong, MqLong) {
        let mut md = Mqmd { CodedCharSetId: UTF_8, ..Mqmd::default() };
        let mut gmo = Mqgmo::get_under_syncpoint(wait.as_millis().min(i32::MAX as u128) as MqLong);
        let (mut cc, mut rc, mut data_len): (MqLong, MqLong, MqLong) = (0, 0, 0);
        unsafe {
            (self.mqi.get)(
                self.hconn,
                self.hobj,
                &mut md,
                &mut gmo,
                self.read_buf.len() as MqLong,
                self.read_buf.as_mut_ptr() as *mut c_void,
                &mut data_len,
                &mut cc,
                &mut rc,
            )
        };
        (md, cc, rc, data_len)
    }

    fn resize(&mut self, room: usize) {
        if self.read_buf.len() != room {
            self.read_buf = vec![0u8; room];
        }
    }
}

impl Broker for MqiQueue {
    fn get_syncpoint(&mut self, wait: Duration, room: usize) -> Result<Got, MqError> {
        self.resize(room);
        let (mut md, mut cc, mut rc, mut data_len) = self.get(wait);
        // the converted text does not fit: once more, with room for it
        if cc == MQCC_WARNING && matches!(rc, MQRC_CONVERTED_MSG_TOO_BIG | MQRC_CONVERTED_STRING_TOO_BIG) {
            self.backout()?;
            let longer = usize::try_from(data_len).unwrap_or(0).saturating_mul(4);
            self.resize(longer.clamp(room, i32::MAX as usize));
            (md, cc, rc, data_len) = self.get(wait);
        }
        match outcome(cc, rc, data_len, self.read_buf.len()) {
            Outcome::Nothing => Ok(Got::Nothing), // idle: no message within the wait, not an error
            Outcome::Whole(n) => Ok(Got::Message(MqMessage {
                body: self.read_buf[..n].to_vec(),
                ccsid: md.CodedCharSetId,
                encoding: md.Encoding,
                format: text_of(&md.Format),
                // a warning on a message it took: not converted
                unconverted: cc == MQCC_WARNING,
                msg_id: md.MsgId,
                correl_id: md.CorrelId,
                reply_to_queue: text_of(&md.ReplyToQ),
                reply_to_qmgr: text_of(&md.ReplyToQMgr),
                user: text_of(&md.UserIdentifier),
                put_date: text_of(&md.PutDate),
                put_time: text_of(&md.PutTime),
                backout_count: md.BackoutCount,
            })),
            Outcome::Larger(len) => Ok(Got::Larger(len)),
            // the unit of work gives it back, and it is read again whole
            Outcome::Cut(len) => self.backout().map(|()| Got::Larger(len)),
            Outcome::Failed => Err(MqError { op: "MQGET", comp_code: cc, reason: rc }),
        }
    }

    fn put_syncpoint(&mut self, msg: &Outgoing) -> Result<(), MqError> {
        let mut md = Mqmd {
            Persistence: MQPER_PERSISTENT,
            CorrelId: msg.correl_id,
            ReplyToQ: cc48(msg.reply_to_queue.as_bytes()),
            ReplyToQMgr: cc48(msg.reply_to_qmgr.as_bytes()),
            ..Mqmd::default()
        };
        if std::str::from_utf8(msg.body).is_ok() {
            md.CodedCharSetId = UTF_8;
        } else {
            md.Format = cc8(MQFMT_NONE);
        }
        let mut pmo = Mqpmo::default();
        if let Some(id) = msg.msg_id {
            md.MsgId = id;
            pmo.Options &= !MQPMO_NEW_MSG_ID;
        }
        let Ok(len) = MqLong::try_from(msg.body.len()) else {
            // no queue manager takes it
            return Err(MqError { op: "MQPUT", comp_code: MQCC_FAILED, reason: 2031 });
        };
        let (mut cc, mut rc): (MqLong, MqLong) = (0, 0);
        // MQPUT reads the buffer and does not write it
        unsafe {
            (self.mqi.put)(
                self.hconn,
                self.hobj,
                &mut md,
                &mut pmo,
                len,
                msg.body.as_ptr() as *mut c_void,
                &mut cc,
                &mut rc,
            )
        };
        if cc == MQCC_FAILED || (cc != MQCC_OK && rc == MQRC_BACKED_OUT) {
            return Err(MqError { op: "MQPUT", comp_code: cc, reason: rc });
        }
        Ok(())
    }

    fn commit(&mut self) -> Result<(), MqError> {
        let (mut cc, mut rc): (MqLong, MqLong) = (0, 0);
        unsafe { (self.mqi.cmit)(self.hconn, &mut cc, &mut rc) };
        // a warning too: the unit of work was backed out, or nobody knows
        if cc != MQCC_OK {
            return Err(MqError { op: "MQCMIT", comp_code: cc, reason: rc });
        }
        Ok(())
    }

    fn backout(&mut self) -> Result<(), MqError> {
        let (mut cc, mut rc): (MqLong, MqLong) = (0, 0);
        unsafe { (self.mqi.back)(self.hconn, &mut cc, &mut rc) };
        if cc == MQCC_FAILED {
            return Err(MqError { op: "MQBACK", comp_code: cc, reason: rc });
        }
        Ok(())
    }
}

/// MQBACK first: MQDISC commits the unit of work in progress.
impl Drop for MqiQueue {
    fn drop(&mut self) {
        let (mut cc, mut rc): (MqLong, MqLong) = (0, 0);
        unsafe {
            (self.mqi.back)(self.hconn, &mut cc, &mut rc);
            (self.mqi.close)(self.hconn, &mut self.hobj, MQCO_NONE, &mut cc, &mut rc);
            (self.mqi.disc)(&mut self.hconn, &mut cc, &mut rc);
        }
    }
}

#[cfg(test)]
mod layout {
    use super::*;
    // The MQI v1 descriptor lengths are fixed by cmqc.h (MQ*_LENGTH_1). All fields
    // are 4-byte-or-multiple scalars or byte arrays, so a correct #[repr(C)] has NO
    // padding and must hit these exactly — a mismatch means a layout bug that would
    // corrupt memory against a real queue manager. This is the layout verification
    // the ADR promised, done without a live QM.
    #[test]
    fn descriptor_lengths_match_cmqc() {
        // MQOD/MQMD/MQGMO/MQPMO are the v1 shapes; MQCNO is physically v5 and MQCSP
        // v1 — 64-bit lengths (8-byte MQPTR). A mismatch = a padding/order bug.
        assert_eq!(std::mem::size_of::<Mqod>(), 168, "MQOD_LENGTH_1");
        assert_eq!(std::mem::size_of::<Mqmd>(), 324, "MQMD_LENGTH_1");
        assert_eq!(std::mem::size_of::<Mqgmo>(), 72, "MQGMO_LENGTH_1");
        assert_eq!(std::mem::size_of::<Mqpmo>(), 128, "MQPMO_LENGTH_1");
        assert_eq!(std::mem::size_of::<Mqcno>(), 200, "MQCNO_LENGTH_5 (64-bit)");
        assert_eq!(std::mem::size_of::<Mqcsp>(), 56, "MQCSP_LENGTH_1 (64-bit)");
    }
}

#[cfg(test)]
mod outcomes {
    use super::*;

    #[test]
    fn a_message_whole_in_the_buffer_is_read_at_its_length() {
        assert_eq!(outcome(MQCC_OK, MQRC_NONE, 5, 4096), Outcome::Whole(5));
        assert_eq!(outcome(MQCC_OK, MQRC_NONE, 4096, 4096), Outcome::Whole(4096));
        assert_eq!(outcome(MQCC_OK, MQRC_NONE, 0, 4096), Outcome::Whole(0));
    }

    #[test]
    fn a_message_longer_than_the_buffer_stays_on_the_queue_with_its_length() {
        assert_eq!(outcome(MQCC_WARNING, MQRC_TRUNCATED_MSG_FAILED, 4097, 4096), Outcome::Larger(4097));
        assert_eq!(outcome(MQCC_WARNING, MQRC_TRUNCATED_MSG_FAILED, 100 << 20, 4 << 20), Outcome::Larger(100 << 20));
        // a length that fits the buffer the call said too small
        assert_eq!(outcome(MQCC_WARNING, MQRC_TRUNCATED_MSG_FAILED, 4096, 4096), Outcome::Failed);
        assert_eq!(outcome(MQCC_WARNING, MQRC_TRUNCATED_MSG_FAILED, -1, 4096), Outcome::Failed);
    }

    #[test]
    fn a_message_taken_longer_than_the_buffer_is_never_read_as_whole() {
        // a warning on a message it took (MQRC_TRUNCATED_MSG_ACCEPTED, 2079)
        assert_eq!(outcome(MQCC_WARNING, 2079, 4097, 4096), Outcome::Cut(4097));
        // any other warning on a message whole in the buffer
        assert_eq!(outcome(MQCC_WARNING, 2110, 10, 4096), Outcome::Whole(10));
        assert_eq!(outcome(MQCC_OK, MQRC_NONE, 4097, 4096), Outcome::Cut(4097));
    }

    #[test]
    fn no_message_and_a_failure_are_told_apart() {
        assert_eq!(outcome(MQCC_FAILED, MQRC_NO_MSG_AVAILABLE, 0, 4096), Outcome::Nothing);
        assert_eq!(outcome(MQCC_FAILED, MQRC_NO_MSG_AVAILABLE, -1, 4096), Outcome::Nothing);
        assert_eq!(outcome(MQCC_FAILED, 2009, 0, 4096), Outcome::Failed);
        assert_eq!(outcome(MQCC_FAILED, MQRC_TRUNCATED_MSG_FAILED, 4097, 4096), Outcome::Failed);
    }
}

/// What the calls ask of the queue manager, against eight functions in the
/// place of those of the library, which note what they are asked.
#[cfg(test)]
mod reading {
    use super::*;
    use std::cell::{Cell, RefCell};

    thread_local! {
        static CALLS: RefCell<Vec<&'static str>> = const { RefCell::new(Vec::new()) };
        static GETS: RefCell<Vec<(MqLong, MqLong, MqLong)>> = const { RefCell::new(Vec::new()) }; // options, CCSID, room
        static PUT: Cell<(MqLong, MqLong, MqLong)> = const { Cell::new((-1, -1, -1)) }; // CCSID, persistence, options
        static COMMIT: Cell<(MqLong, MqLong)> = const { Cell::new((0, 0)) };
        /// What the next get answers: body, format, CCSID, code and reason.
        static WAITING: RefCell<Vec<(Vec<u8>, [u8; 8], MqLong, MqLong, MqLong)>> = const { RefCell::new(Vec::new()) };
    }
    fn called(what: &'static str) {
        CALLS.with_borrow_mut(|c| c.push(what));
    }
    unsafe extern "C" fn connx(_: *const c_char, _: *mut Mqcno, h: *mut MqHconn, cc: *mut MqLong, rc: *mut MqLong) {
        (*h, *cc, *rc) = (1, MQCC_OK, MQRC_NONE);
    }
    unsafe extern "C" fn open(_: MqHconn, _: *mut Mqod, _: MqLong, h: *mut MqHobj, cc: *mut MqLong, rc: *mut MqLong) {
        (*h, *cc, *rc) = (1, MQCC_OK, MQRC_NONE);
    }
    #[allow(clippy::too_many_arguments)]
    unsafe extern "C" fn get(
        _: MqHconn,
        _: MqHobj,
        md: *mut Mqmd,
        gmo: *mut Mqgmo,
        room: MqLong,
        buf: *mut c_void,
        len: *mut MqLong,
        cc: *mut MqLong,
        rc: *mut MqLong,
    ) {
        called("MQGET");
        GETS.with_borrow_mut(|g| g.push(((*gmo).Options, (*md).CodedCharSetId, room)));
        let (body, format, ccsid, code, reason) = WAITING.with_borrow_mut(|w| w.remove(0));
        std::ptr::copy_nonoverlapping(body.as_ptr(), buf as *mut u8, body.len().min(room as usize));
        (*md).Format = cc8(&format);
        (*md).CodedCharSetId = ccsid;
        (*len, *cc, *rc) = (body.len() as MqLong, code, reason);
    }
    unsafe extern "C" fn put(
        _: MqHconn,
        _: MqHobj,
        md: *mut Mqmd,
        pmo: *mut Mqpmo,
        _: MqLong,
        _: *mut c_void,
        cc: *mut MqLong,
        rc: *mut MqLong,
    ) {
        called("MQPUT");
        PUT.set(((*md).CodedCharSetId, (*md).Persistence, (*pmo).Options));
        (*cc, *rc) = (MQCC_OK, MQRC_NONE);
    }
    unsafe extern "C" fn cmit(_: MqHconn, cc: *mut MqLong, rc: *mut MqLong) {
        called("MQCMIT");
        (*cc, *rc) = COMMIT.get();
    }
    unsafe extern "C" fn back(_: MqHconn, cc: *mut MqLong, rc: *mut MqLong) {
        called("MQBACK");
        (*cc, *rc) = (MQCC_OK, MQRC_NONE);
    }
    unsafe extern "C" fn close(_: MqHconn, _: *mut MqHobj, _: MqLong, cc: *mut MqLong, rc: *mut MqLong) {
        called("MQCLOSE");
        (*cc, *rc) = (MQCC_OK, MQRC_NONE);
    }
    unsafe extern "C" fn disc(_: *mut MqHconn, cc: *mut MqLong, rc: *mut MqLong) {
        called("MQDISC");
        (*cc, *rc) = (MQCC_OK, MQRC_NONE);
    }
    fn queue() -> MqiQueue {
        CALLS.with_borrow_mut(Vec::clear);
        GETS.with_borrow_mut(Vec::clear);
        COMMIT.set((MQCC_OK, MQRC_NONE));
        MqiQueue { mqi: Mqi { connx, open, get, put, cmit, back, close, disc }, hconn: 1, hobj: 1, read_buf: Vec::new() }
    }
    fn answers(body: &[u8], format: &[u8; 8], ccsid: MqLong, code: MqLong, reason: MqLong) {
        WAITING.with_borrow_mut(|w| w.push((body.to_vec(), *format, ccsid, code, reason)));
    }
    fn got(q: &mut MqiQueue, room: usize) -> MqMessage {
        match q.get_syncpoint(Duration::ZERO, room).unwrap() {
            Got::Message(m) => m,
            other => panic!("{other:?}"),
        }
    }
    fn put_of(body: &[u8], msg_id: Option<[u8; 24]>) -> (MqLong, MqLong, MqLong) {
        queue().put_syncpoint(&Outgoing { body, msg_id, ..Outgoing::default() }).unwrap();
        PUT.get()
    }

    #[test]
    fn a_commit_that_was_rolled_back_is_an_error() {
        for (code, reason) in [(MQCC_WARNING, 2003), (MQCC_WARNING, 2124), (MQCC_FAILED, 2009)] {
            let mut q = queue();
            COMMIT.set((code, reason));
            assert!(q.commit().is_err(), "{code}/{reason}");
        }
    }

    #[test]
    fn a_reason_is_said_in_words_and_another_as_its_number() {
        let said = |reason| MqError { op: "MQPUT", comp_code: MQCC_FAILED, reason }.to_string();
        assert_eq!(said(2053), "MQ MQPUT failed: 2053, the queue is full");
        assert_eq!(said(2085), "MQ MQPUT failed: 2085 (CompCode 2)");
    }

    #[test]
    fn a_get_asks_for_utf8_without_properties() {
        let mut q = queue();
        answers(b"{}", MQFMT_STRING, UTF_8, MQCC_OK, MQRC_NONE);
        let message = got(&mut q, 16);
        assert!(!message.unconverted && message.ccsid == UTF_8 && message.format == "MQSTR");
        let (options, ccsid, _) = GETS.with_borrow(|g| g[0]);
        assert_eq!(options & (MQGMO_CONVERT | MQGMO_NO_PROPERTIES), MQGMO_CONVERT | MQGMO_NO_PROPERTIES);
        assert_eq!(ccsid, UTF_8);
    }

    #[test]
    fn a_message_that_could_not_be_converted_says_so() {
        let mut q = queue();
        answers(b"x", MQFMT_NONE, 819, MQCC_WARNING, 2110);
        let message = got(&mut q, 16);
        assert!(message.unconverted && message.ccsid == 819 && message.format.is_empty());
    }

    #[test]
    fn a_text_that_grows_past_the_buffer_is_given_back_and_read_again_once() {
        for reason in [MQRC_CONVERTED_MSG_TOO_BIG, MQRC_CONVERTED_STRING_TOO_BIG] {
            let mut q = queue();
            answers(&[0xe9; 10], MQFMT_STRING, 819, MQCC_WARNING, reason);
            answers("éé".as_bytes(), MQFMT_STRING, UTF_8, MQCC_OK, MQRC_NONE);
            assert_eq!(got(&mut q, 12).body, "éé".as_bytes());
            assert_eq!(CALLS.with_borrow(Clone::clone), ["MQGET", "MQBACK", "MQGET"]);
            assert_eq!(GETS.with_borrow(|g| g.iter().map(|g| g.2).collect::<Vec<_>>()), [12, 40]);
        }
        // and what comes then is taken, converted or not
        let mut q = queue();
        answers(b"abc", MQFMT_STRING, 819, MQCC_WARNING, MQRC_CONVERTED_MSG_TOO_BIG);
        answers(b"abc", MQFMT_STRING, 819, MQCC_WARNING, MQRC_CONVERTED_MSG_TOO_BIG);
        assert!(got(&mut q, 12).unconverted);
    }

    #[test]
    fn a_put_says_its_text_is_utf8_and_is_persistent() {
        let (ccsid, persistence, options) = put_of("é".as_bytes(), None);
        assert_eq!((ccsid, persistence, options & MQPMO_NEW_MSG_ID), (UTF_8, MQPER_PERSISTENT, MQPMO_NEW_MSG_ID));
        // bytes that are no text are not labelled as one
        let (ccsid, _, options) = put_of(&[0xff], Some([7; 24]));
        assert_eq!((ccsid, options & MQPMO_NEW_MSG_ID), (0, 0));
    }

    #[test]
    fn a_queue_dropped_after_a_get_gives_the_message_back_first() {
        let mut q = queue();
        answers(b"{}", MQFMT_STRING, UTF_8, MQCC_OK, MQRC_NONE);
        got(&mut q, 16);
        drop(q);
        assert_eq!(CALLS.with_borrow(Clone::clone), ["MQGET", "MQBACK", "MQCLOSE", "MQDISC"]);
    }
}
