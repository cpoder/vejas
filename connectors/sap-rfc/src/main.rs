//! Vejas SAP connector — native Rust over the SAP NW RFC SDK (`libsapnwrfc`).
//!
//! ADR-0014: no JVM, no Python; our code is Rust, the vendor library is the
//! official SAP C SDK. ADR-0011: this runs as an **isolated exec process**, the
//! FFI/`dlopen` lives here, never in the Vejas runtime — a native crash takes
//! down only this connector, which the runtime supervises and restarts.
//!
//! We `dlopen` `libsapnwrfc.so` at runtime (found via `SAP_LIB` or the loader's
//! `LD_LIBRARY_PATH`), so there is **no build-time SAP dependency**: the binary
//! builds anywhere and runs on any host where the SDK is present (it ships with
//! the SAP kernel).
//!
//! Three modes, by the first argument or `SAP_MODE`, each for one driver:
//! - none, for `exec-rpc`: one JSON request a line on stdin, one JSON reply a
//!   line on stdout;
//! - `sink`, for `exec-sink`: the whole of stdin is one request, and the status
//!   says what became of it (see `status`);
//! - `idoc-server`, for `exec-stream-source` with `CONFIRM = true`: each call SAP
//!   makes is one line on stdout, answered to SAP once the runtime says the bus
//!   has it.
//!
//! Requests:
//!   {"op":"ping"}
//!   {"op":"describe","func":"BAPI_USER_GETLIST"}
//!   {"op":"list","pattern":"STFC*"}
//!   {"op":"call","func":"RFC_READ_TABLE","import":{"QUERY_TABLE":"T000"},"max_rows":50}
//!   {"op":"calls","calls":[{"func":…,"import":…},…],"commit":true}
//!   {"op":"send_idoc","control":{…},"data":[…],"tid":"…"}
//!   {"op":"confirm","tid":"…"}
//! `call` auto-marshals every EXPORT/CHANGING and TABLES parameter from the
//! function's own metadata — the caller need not know types. With `commit`, the
//! BAPI and its commit are one unit of work: SAP keeps a BAPI's change only so.
//! Replies: {"ok":true, ...} | {"ok":false,"stage":"...","code":N,"key":"...","message":"..."}
//!
//! One RFC connection is kept for the life of the process. If it sits idle for
//! more than a minute it is pinged before use, and a request that finds the
//! conversation gone (RFC_COMMUNICATION_FAILURE, RFC_CLOSED, RFC_INVALID_HANDLE)
//! reopens it and is sent once more — except a `call`, which may have been done.
//! SAP_RFC_TEST_HOOKS=1 enables {"op":"_drop"} to exercise that path.
//!
//! Credentials come from the environment (the runtime injects `secret()` values,
//! never literals — ADR-0008): SAP_ASHOST, SAP_SYSNR, SAP_CLIENT, SAP_USER,
//! SAP_PASSWD, SAP_LANG.

use serde_json::{json, Value};
use std::ffi::{c_void, CString};
use std::io::{self, BufRead, Read, Write};
use std::os::raw::{c_char, c_int, c_uint};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Mutex, OnceLock};

/// The SDK is process-global so the C server callback (an `extern "C" fn` with
/// no user-data pointer) can reach the marshalling helpers.
static SDK: OnceLock<Sdk> = OnceLock::new();
fn sdk() -> &'static Sdk {
    SDK.get().expect("sdk not loaded")
}

// ─────────────────────────── FFI: types ───────────────────────────
// SAP_UC on Linux is UTF-16LE (2 bytes). Proven against a live NPL system.
type SapUc = u16;
type RfcRc = c_int; // enum; 0 = RFC_OK
type RfcHandle = *mut c_void;

const RFC_BUFFER_TOO_SMALL: RfcRc = 23;

// RFC_DIRECTION
const RFC_IMPORT: c_uint = 1;
const RFC_EXPORT: c_uint = 2;
const RFC_CHANGING: c_uint = 3;
const RFC_TABLES: c_uint = 7;

// RFCTYPE (the ones that are read their own way)
const RFCTYPE_TABLE: c_uint = 5;
const RFCTYPE_STRUCTURE: c_uint = 17;
const RFCTYPE_STRING: c_uint = 29;
/// BCD, FLOAT, INT, INT2, INT1, DECF16, DECF34, INT8.
const RFCTYPE_NUMBERS: [c_uint; 8] = [2, 7, 8, 9, 10, 23, 24, 31];

#[repr(C)]
struct RfcConnParam {
    name: *const SapUc,
    value: *const SapUc,
}

#[repr(C)]
struct RfcErrorInfo {
    code: RfcRc,
    group: c_int,
    key: [SapUc; 128],
    message: [SapUc; 512],
    abap_msg_class: [SapUc; 21],
    abap_msg_type: [SapUc; 2],
    abap_msg_number: [SapUc; 4],
    abap_msg_v1: [SapUc; 51],
    abap_msg_v2: [SapUc; 51],
    abap_msg_v3: [SapUc; 51],
    abap_msg_v4: [SapUc; 51],
}
impl RfcErrorInfo {
    fn zeroed() -> Self {
        unsafe { std::mem::zeroed() }
    }
    fn to_json(&self, stage: &str) -> Value {
        let mut m = serde_json::Map::new();
        m.insert("ok".into(), Value::Bool(false));
        m.insert("stage".into(), Value::String(stage.to_string()));
        m.insert("code".into(), json!(self.code));
        m.insert("group".into(), json!(self.group));
        m.insert("key".into(), Value::String(from_uc(&self.key)));
        m.insert("message".into(), Value::String(from_uc(&self.message)));
        // Surface the ABAP message coordinates when the failure is an ABAP raise.
        let cls = from_uc(&self.abap_msg_class);
        if !cls.is_empty() {
            m.insert("abap_msg".into(), json!({
                "class": cls,
                "type": from_uc(&self.abap_msg_type),
                "number": from_uc(&self.abap_msg_number),
                "v1": from_uc(&self.abap_msg_v1),
                "v2": from_uc(&self.abap_msg_v2),
                "v3": from_uc(&self.abap_msg_v3),
                "v4": from_uc(&self.abap_msg_v4),
            }));
        }
        Value::Object(m)
    }
}

// RFC_PARAMETER_DESC — layout from sapnwrfc.h; #[repr(C)] matches the C ABI.
#[repr(C)]
struct RfcParameterDesc {
    name: [SapUc; 31],
    rtype: c_uint,     // RFCTYPE
    direction: c_uint, // RFC_DIRECTION
    nuc_length: c_uint,
    uc_length: c_uint,
    decimals: c_uint,
    type_desc_handle: RfcHandle,
    default_value: [SapUc; 31],
    parameter_text: [SapUc; 80],
    optional: u8,
    extended_description: *mut c_void,
}
impl RfcParameterDesc {
    fn zeroed() -> Self {
        unsafe { std::mem::zeroed() }
    }
}

// RFC_FIELD_DESC — layout from sapnwrfc.h.
#[repr(C)]
struct RfcFieldDesc {
    name: [SapUc; 31],
    rtype: c_uint,
    nuc_length: c_uint,
    nuc_offset: c_uint,
    uc_length: c_uint,
    uc_offset: c_uint,
    decimals: c_uint,
    type_desc_handle: RfcHandle,
    extended_description: *mut c_void,
}
impl RfcFieldDesc {
    fn zeroed() -> Self {
        unsafe { std::mem::zeroed() }
    }
}

/// `RFC_SERVER_CONTEXT`, of which the call's type and transaction id are read.
#[repr(C)]
struct RfcServerContext {
    call_type: c_uint,
    tid: [SapUc; 25],
    /// the rest of the structure, which the library writes too
    rest: [u64; 64],
}
/// `RFC_CALL_TYPE`: transactional and queued, the calls that have an id.
const RFC_TRANSACTIONAL: c_uint = 1;
const RFC_QUEUED: c_uint = 2;

// ─────────────────────────── FFI: dlopen ───────────────────────────
extern "C" {
    fn dlopen(filename: *const c_char, flag: c_int) -> *mut c_void;
    fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
    fn dlerror() -> *mut c_char;
}
const RTLD_NOW: c_int = 2;

type FnOpen = unsafe extern "C" fn(*const RfcConnParam, c_uint, *mut RfcErrorInfo) -> RfcHandle;
type FnPing = unsafe extern "C" fn(RfcHandle, *mut RfcErrorInfo) -> RfcRc;
type FnClose = unsafe extern "C" fn(RfcHandle, *mut RfcErrorInfo) -> RfcRc;
type FnGetFuncDesc = unsafe extern "C" fn(RfcHandle, *const SapUc, *mut RfcErrorInfo) -> RfcHandle;
type FnCreateFunc = unsafe extern "C" fn(RfcHandle, *mut RfcErrorInfo) -> RfcHandle;
type FnDestroyFunc = unsafe extern "C" fn(RfcHandle, *mut RfcErrorInfo) -> RfcRc;
type FnInvoke = unsafe extern "C" fn(RfcHandle, RfcHandle, *mut RfcErrorInfo) -> RfcRc;
type FnSetString =
    unsafe extern "C" fn(RfcHandle, *const SapUc, *const SapUc, c_uint, *mut RfcErrorInfo) -> RfcRc;
type FnGetString = unsafe extern "C" fn(
    RfcHandle,
    *const SapUc,
    *mut SapUc,
    c_uint,
    *mut c_uint,
    *mut RfcErrorInfo,
) -> RfcRc;
type FnGetParamCount = unsafe extern "C" fn(RfcHandle, *mut c_uint, *mut RfcErrorInfo) -> RfcRc;
type FnGetParamDescByIndex =
    unsafe extern "C" fn(RfcHandle, c_uint, *mut RfcParameterDesc, *mut RfcErrorInfo) -> RfcRc;
type FnGetFieldCount = unsafe extern "C" fn(RfcHandle, *mut c_uint, *mut RfcErrorInfo) -> RfcRc;
type FnGetFieldDescByIndex =
    unsafe extern "C" fn(RfcHandle, c_uint, *mut RfcFieldDesc, *mut RfcErrorInfo) -> RfcRc;
type FnDescribeType = unsafe extern "C" fn(RfcHandle, *mut RfcErrorInfo) -> RfcHandle;
type FnGetStructure =
    unsafe extern "C" fn(RfcHandle, *const SapUc, *mut RfcHandle, *mut RfcErrorInfo) -> RfcRc;
type FnGetTable =
    unsafe extern "C" fn(RfcHandle, *const SapUc, *mut RfcHandle, *mut RfcErrorInfo) -> RfcRc;
type FnGetRowCount = unsafe extern "C" fn(RfcHandle, *mut c_uint, *mut RfcErrorInfo) -> RfcRc;
type FnMoveTo = unsafe extern "C" fn(RfcHandle, c_uint, *mut RfcErrorInfo) -> RfcRc;
type FnGetCurrentRow = unsafe extern "C" fn(RfcHandle, *mut RfcErrorInfo) -> RfcHandle;
type FnAppendNewRow = unsafe extern "C" fn(RfcHandle, *mut RfcErrorInfo) -> RfcHandle;
// Server side (registered server program — how SAP calls us, e.g. IDocs).
type FnDescribeFunction = unsafe extern "C" fn(RfcHandle, *mut RfcErrorInfo) -> RfcHandle;
type FnGetFunctionName = unsafe extern "C" fn(RfcHandle, *mut SapUc, *mut RfcErrorInfo) -> RfcRc;
/// RFC_SERVER_FUNCTION: (serverConnection, funcHandle, errorInfo) -> RFC_RC.
type ServerFn = unsafe extern "C" fn(RfcHandle, RfcHandle, *mut RfcErrorInfo) -> RfcRc;
type FnRegisterServer = unsafe extern "C" fn(*const RfcConnParam, c_uint, *mut RfcErrorInfo) -> RfcHandle;
type FnInstallServerFunction =
    unsafe extern "C" fn(*const SapUc, RfcHandle, ServerFn, *mut RfcErrorInfo) -> RfcRc;
type FnListenAndDispatch = unsafe extern "C" fn(RfcHandle, c_int, *mut RfcErrorInfo) -> RfcRc;
// tRFC (transactional RFC) — how we SEND an IDoc into SAP exactly-once.
type FnGetTransactionID = unsafe extern "C" fn(RfcHandle, *mut SapUc, *mut RfcErrorInfo) -> RfcRc;
type FnCreateTransaction =
    unsafe extern "C" fn(RfcHandle, *const SapUc, *const SapUc, *mut RfcErrorInfo) -> RfcHandle;
type FnInvokeInTransaction = unsafe extern "C" fn(RfcHandle, RfcHandle, *mut RfcErrorInfo) -> RfcRc;
/// submit / destroy share this shape.
type FnTxnOp = unsafe extern "C" fn(RfcHandle, *mut RfcErrorInfo) -> RfcRc;
type FnConfirmTransactionID =
    unsafe extern "C" fn(RfcHandle, *const SapUc, *mut RfcErrorInfo) -> RfcRc;
type FnGetServerContext =
    unsafe extern "C" fn(RfcHandle, *mut RfcServerContext, *mut RfcErrorInfo) -> RfcRc;

/// Function pointers resolved from `libsapnwrfc` at startup.
struct Sdk {
    open: FnOpen,
    ping: FnPing,
    close: FnClose,
    get_func_desc: FnGetFuncDesc,
    create_func: FnCreateFunc,
    destroy_func: FnDestroyFunc,
    invoke: FnInvoke,
    set_string: FnSetString,
    get_string: FnGetString,
    get_param_count: FnGetParamCount,
    get_param_desc: FnGetParamDescByIndex,
    get_field_count: FnGetFieldCount,
    get_field_desc: FnGetFieldDescByIndex,
    describe_type: FnDescribeType,
    get_structure: FnGetStructure,
    get_table: FnGetTable,
    get_row_count: FnGetRowCount,
    move_to: FnMoveTo,
    get_current_row: FnGetCurrentRow,
    append_new_row: FnAppendNewRow,
    describe_function: FnDescribeFunction,
    get_function_name: FnGetFunctionName,
    register_server: FnRegisterServer,
    install_server_function: FnInstallServerFunction,
    listen_and_dispatch: FnListenAndDispatch,
    get_transaction_id: FnGetTransactionID,
    create_transaction: FnCreateTransaction,
    invoke_in_transaction: FnInvokeInTransaction,
    submit_transaction: FnTxnOp,
    destroy_transaction: FnTxnOp,
    // What an older library may lack.
    confirm_transaction_id: Option<FnConfirmTransactionID>,
    get_server_context: Option<FnGetServerContext>,
    reset_server_context: Option<FnPing>,
}

impl Sdk {
    fn load() -> Result<Sdk, String> {
        let lib = std::env::var("SAP_LIB").unwrap_or_else(|_| "libsapnwrfc.so".into());
        let cpath = CString::new(lib.clone()).unwrap();
        let handle = unsafe { dlopen(cpath.as_ptr(), RTLD_NOW) };
        if handle.is_null() {
            return Err(format!("dlopen({lib}) failed: {}", dl_err()));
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
        macro_rules! optional {
            ($name:literal, $ty:ty) => {{
                let s = CString::new($name).unwrap();
                let p = unsafe { dlsym(handle, s.as_ptr()) };
                (!p.is_null()).then(|| unsafe { std::mem::transmute::<*mut c_void, $ty>(p) })
            }};
        }
        Ok(Sdk {
            open: sym!("RfcOpenConnection", FnOpen),
            ping: sym!("RfcPing", FnPing),
            close: sym!("RfcCloseConnection", FnClose),
            get_func_desc: sym!("RfcGetFunctionDesc", FnGetFuncDesc),
            create_func: sym!("RfcCreateFunction", FnCreateFunc),
            destroy_func: sym!("RfcDestroyFunction", FnDestroyFunc),
            invoke: sym!("RfcInvoke", FnInvoke),
            set_string: sym!("RfcSetString", FnSetString),
            get_string: sym!("RfcGetString", FnGetString),
            get_param_count: sym!("RfcGetParameterCount", FnGetParamCount),
            get_param_desc: sym!("RfcGetParameterDescByIndex", FnGetParamDescByIndex),
            get_field_count: sym!("RfcGetFieldCount", FnGetFieldCount),
            get_field_desc: sym!("RfcGetFieldDescByIndex", FnGetFieldDescByIndex),
            describe_type: sym!("RfcDescribeType", FnDescribeType),
            get_structure: sym!("RfcGetStructure", FnGetStructure),
            get_table: sym!("RfcGetTable", FnGetTable),
            get_row_count: sym!("RfcGetRowCount", FnGetRowCount),
            move_to: sym!("RfcMoveTo", FnMoveTo),
            get_current_row: sym!("RfcGetCurrentRow", FnGetCurrentRow),
            append_new_row: sym!("RfcAppendNewRow", FnAppendNewRow),
            describe_function: sym!("RfcDescribeFunction", FnDescribeFunction),
            get_function_name: sym!("RfcGetFunctionName", FnGetFunctionName),
            register_server: sym!("RfcRegisterServer", FnRegisterServer),
            install_server_function: sym!("RfcInstallServerFunction", FnInstallServerFunction),
            listen_and_dispatch: sym!("RfcListenAndDispatch", FnListenAndDispatch),
            get_transaction_id: sym!("RfcGetTransactionID", FnGetTransactionID),
            create_transaction: sym!("RfcCreateTransaction", FnCreateTransaction),
            invoke_in_transaction: sym!("RfcInvokeInTransaction", FnInvokeInTransaction),
            submit_transaction: sym!("RfcSubmitTransaction", FnTxnOp),
            destroy_transaction: sym!("RfcDestroyTransaction", FnTxnOp),
            confirm_transaction_id: optional!("RfcConfirmTransactionID", FnConfirmTransactionID),
            get_server_context: optional!("RfcGetServerContext", FnGetServerContext),
            reset_server_context: optional!("RfcResetServerContext", FnPing),
        })
    }
}

fn dl_err() -> String {
    let p = unsafe { dlerror() };
    if p.is_null() {
        return "unknown".into();
    }
    unsafe { std::ffi::CStr::from_ptr(p) }
        .to_string_lossy()
        .into_owned()
}

// ─────────────────────────── UC helpers ───────────────────────────
/// UTF-8 str → NUL-terminated UTF-16 vector (kept alive by the caller).
fn to_uc(s: &str) -> Vec<SapUc> {
    s.encode_utf16().chain(std::iter::once(0)).collect()
}
/// UTF-16 buffer (NUL- or slice-terminated) → String, as it is.
fn whole_uc(buf: &[SapUc]) -> String {
    let end = buf.iter().position(|&c| c == 0).unwrap_or(buf.len());
    String::from_utf16_lossy(&buf[..end])
}
/// The same, trailing blanks trimmed.
fn from_uc(buf: &[SapUc]) -> String {
    whole_uc(buf).trim_end().to_string()
}

fn dir_name(d: c_uint) -> &'static str {
    match d {
        RFC_IMPORT => "import",
        RFC_EXPORT => "export",
        RFC_CHANGING => "changing",
        RFC_TABLES => "tables",
        _ => "?",
    }
}
fn type_name(t: c_uint) -> String {
    let s = match t {
        0 => "CHAR",
        1 => "DATE",
        2 => "BCD",
        3 => "TIME",
        4 => "BYTE",
        5 => "TABLE",
        6 => "NUM",
        7 => "FLOAT",
        8 => "INT",
        9 => "INT2",
        10 => "INT1",
        17 => "STRUCTURE",
        23 => "DECF16",
        24 => "DECF34",
        29 => "STRING",
        30 => "XSTRING",
        31 => "INT8",
        32 => "UTCLONG",
        _ => return format!("TYPE{t}"),
    };
    s.to_string()
}

// ─────────────────────────── connection ───────────────────────────
fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

/// Open one RFC connection from the environment. Params proven against NPL.
fn open_connection(sdk: &Sdk) -> Result<RfcHandle, Value> {
    let pairs = [
        ("ashost", env_or("SAP_ASHOST", "localhost")),
        ("sysnr", env_or("SAP_SYSNR", "00")),
        ("client", env_or("SAP_CLIENT", "001")),
        ("user", env_or("SAP_USER", "")),
        ("passwd", env_or("SAP_PASSWD", "")),
        ("lang", env_or("SAP_LANG", "EN")),
    ];
    let bufs: Vec<(Vec<SapUc>, Vec<SapUc>)> =
        pairs.iter().map(|(k, v)| (to_uc(k), to_uc(v))).collect();
    let params: Vec<RfcConnParam> = bufs
        .iter()
        .map(|(k, v)| RfcConnParam {
            name: k.as_ptr(),
            value: v.as_ptr(),
        })
        .collect();

    let mut err = RfcErrorInfo::zeroed();
    let h = unsafe { (sdk.open)(params.as_ptr(), params.len() as c_uint, &mut err) };
    if h.is_null() {
        return Err(err.to_json("open"));
    }
    Ok(h)
}

// ─────────────────────── field-level reads ───────────────────────
/// Read any elementary field as a string (the SDK converts CHAR/NUM/DATE/INT/…),
/// with the blanks at its end.
fn get_string(sdk: &Sdk, container: RfcHandle, field: &str) -> Result<String, Value> {
    let name = to_uc(field);
    // Probe the length (bufferLength 0 → SDK reports needed stringLength).
    let mut needed: c_uint = 0;
    let mut e = RfcErrorInfo::zeroed();
    let mut tmp: [SapUc; 1] = [0];
    let rc = unsafe {
        (sdk.get_string)(container, name.as_ptr(), tmp.as_mut_ptr(), 0, &mut needed, &mut e)
    };
    if rc != 0 && rc != RFC_BUFFER_TOO_SMALL {
        return Err(e.to_json(&format!("get_string:{field}")));
    }
    let mut buf = vec![0 as SapUc; (needed as usize) + 2];
    let mut got: c_uint = 0;
    let mut e2 = RfcErrorInfo::zeroed();
    let rc2 = unsafe {
        (sdk.get_string)(
            container,
            name.as_ptr(),
            buf.as_mut_ptr(),
            buf.len() as c_uint,
            &mut got,
            &mut e2,
        )
    };
    if rc2 != 0 {
        return Err(e2.to_json(&format!("get_string:{field}")));
    }
    let n = (got as usize).min(buf.len());
    Ok(whole_uc(&buf[..n]))
}

/// The fields of a structure or a row, with their types.
fn fields(sdk: &Sdk, container: RfcHandle) -> Result<Vec<(String, c_uint)>, Value> {
    let mut e = RfcErrorInfo::zeroed();
    let td = unsafe { (sdk.describe_type)(container, &mut e) };
    if td.is_null() {
        return Err(e.to_json("describe_type"));
    }
    let mut count: c_uint = 0;
    let mut e2 = RfcErrorInfo::zeroed();
    if unsafe { (sdk.get_field_count)(td, &mut count, &mut e2) } != 0 {
        return Err(e2.to_json("get_field_count"));
    }
    let mut out = Vec::with_capacity(count as usize);
    for i in 0..count {
        let mut fd = RfcFieldDesc::zeroed();
        let mut e3 = RfcErrorInfo::zeroed();
        if unsafe { (sdk.get_field_desc)(td, i, &mut fd, &mut e3) } != 0 {
            return Err(e3.to_json("get_field_desc"));
        }
        out.push((from_uc(&fd.name), fd.rtype));
    }
    Ok(out)
}

/// A number with the digits SAP gives: a sign at the end goes first, the zeros
/// before it go. A text that is no number stays a text.
fn number(text: &str) -> Value {
    let t = text.trim();
    let (sign, digits) = match t.strip_suffix('-').or_else(|| t.strip_prefix('-')) {
        Some(digits) => ("-", digits.trim()),
        None => ("", t),
    };
    let digits = digits.trim_start_matches('0');
    let zero = if digits.is_empty() || digits.starts_with(['.', 'e', 'E']) { "0" } else { "" };
    match serde_json::from_str::<serde_json::Number>(&format!("{sign}{zero}{digits}")) {
        Ok(n) if !t.is_empty() => Value::Number(n),
        _ => Value::String(text.to_string()),
    }
}

/// A parameter or a field as JSON, by its type. `max_rows` caps each table.
fn read_value(sdk: &Sdk, container: RfcHandle, name: &str, rtype: c_uint, max_rows: usize) -> Result<Value, Value> {
    match rtype {
        RFCTYPE_STRUCTURE => {
            let n = to_uc(name);
            let mut h: RfcHandle = std::ptr::null_mut();
            let mut e = RfcErrorInfo::zeroed();
            if unsafe { (sdk.get_structure)(container, n.as_ptr(), &mut h, &mut e) } != 0 {
                return Err(e.to_json(&format!("get_structure:{name}")));
            }
            read_record(sdk, h, &fields(sdk, h)?, max_rows)
        }
        RFCTYPE_TABLE => read_table(sdk, container, name, max_rows),
        _ => {
            let text = get_string(sdk, container, name)?;
            Ok(match rtype {
                RFCTYPE_STRING => Value::String(text),
                t if RFCTYPE_NUMBERS.contains(&t) => number(text.trim_end()),
                _ => Value::String(text.trim_end().to_string()),
            })
        }
    }
}

/// A structure or a row as a JSON object.
fn read_record(sdk: &Sdk, record: RfcHandle, fields: &[(String, c_uint)], max_rows: usize) -> Result<Value, Value> {
    let mut obj = serde_json::Map::new();
    for (name, rtype) in fields {
        obj.insert(name.clone(), read_value(sdk, record, name, *rtype, max_rows)?);
    }
    Ok(Value::Object(obj))
}

/// A table as `{"rows","total","returned"}`, empty too.
fn read_table(sdk: &Sdk, container: RfcHandle, name: &str, max_rows: usize) -> Result<Value, Value> {
    let n = to_uc(name);
    let mut table: RfcHandle = std::ptr::null_mut();
    let mut e = RfcErrorInfo::zeroed();
    if unsafe { (sdk.get_table)(container, n.as_ptr(), &mut table, &mut e) } != 0 {
        return Err(e.to_json(&format!("get_table:{name}")));
    }
    let mut rows: c_uint = 0;
    let mut e2 = RfcErrorInfo::zeroed();
    if unsafe { (sdk.get_row_count)(table, &mut rows, &mut e2) } != 0 {
        return Err(e2.to_json(&format!("get_row_count:{name}")));
    }
    let total = rows as usize;
    let limit = total.min(max_rows);
    let mut cols = Vec::new();
    let mut arr = Vec::with_capacity(limit);
    for r in 0..limit {
        let mut er = RfcErrorInfo::zeroed();
        if unsafe { (sdk.move_to)(table, r as c_uint, &mut er) } != 0 {
            return Err(er.to_json(&format!("move_to:{name}")));
        }
        let mut er = RfcErrorInfo::zeroed();
        let row = unsafe { (sdk.get_current_row)(table, &mut er) };
        if row.is_null() {
            return Err(er.to_json(&format!("get_current_row:{name}")));
        }
        if r == 0 {
            cols = fields(sdk, row)?;
        }
        arr.push(read_record(sdk, row, &cols, max_rows)?);
    }
    Ok(json!({"rows": arr, "total": total, "returned": limit}))
}

// ─────────────────────── field-level writes ───────────────────────
/// A request that no retry would pass.
fn refused(why: impl Into<String>) -> Value {
    json!({"ok": false, "stage": "request", "error": why.into()})
}

/// Set an input parameter/field from JSON, recursively: a JSON object fills a
/// STRUCTURE, a JSON array fills a TABLE (one appended row per element), null
/// sets nothing, a boolean is ABAP's ("X" or empty) and any other scalar is set
/// as a string (the SDK converts to the field's real type).
fn set_field(sdk: &Sdk, container: RfcHandle, name: &str, value: &Value) -> Result<(), Value> {
    let n = to_uc(name);
    let mut e = RfcErrorInfo::zeroed();
    match value {
        Value::Null => Ok(()),
        Value::Array(rows) => {
            let mut table: RfcHandle = std::ptr::null_mut();
            if unsafe { (sdk.get_table)(container, n.as_ptr(), &mut table, &mut e) } != 0 {
                return Err(e.to_json(&format!("set:{name}")));
            }
            for (i, row) in rows.iter().enumerate() {
                let Value::Object(m) = row else {
                    return Err(refused(format!("{name}: row {} is not an object", i + 1)));
                };
                let mut er = RfcErrorInfo::zeroed();
                let rh = unsafe { (sdk.append_new_row)(table, &mut er) };
                if rh.is_null() {
                    return Err(er.to_json(&format!("append_row:{name}")));
                }
                for (k, v) in m {
                    set_field(sdk, rh, k, v)?;
                }
            }
            Ok(())
        }
        Value::Object(m) => {
            let mut st: RfcHandle = std::ptr::null_mut();
            if unsafe { (sdk.get_structure)(container, n.as_ptr(), &mut st, &mut e) } != 0 {
                return Err(e.to_json(&format!("set:{name}")));
            }
            for (k, v) in m {
                set_field(sdk, st, k, v)?;
            }
            Ok(())
        }
        scalar => {
            let val = match scalar {
                Value::String(s) => s.clone(),
                Value::Bool(yes) => if *yes { "X" } else { "" }.to_string(),
                other => other.to_string(),
            };
            let vu = to_uc(&val);
            let len = vu.len().saturating_sub(1) as c_uint; // exclude NUL
            if unsafe { (sdk.set_string)(container, n.as_ptr(), vu.as_ptr(), len, &mut e) } != 0 {
                return Err(e.to_json(&format!("set:{name}")));
            }
            Ok(())
        }
    }
}

// ─────────────────────────── ops ───────────────────────────
fn op_ping(sdk: &Sdk, conn: RfcHandle) -> Value {
    let mut err = RfcErrorInfo::zeroed();
    if unsafe { (sdk.ping)(conn, &mut err) } != 0 {
        return err.to_json("ping");
    }
    json!({"ok": true})
}

/// Enumerate a function's parameters via metadata (no invoke). Powers `describe`
/// and the auto-marshalling in `call`.
fn parameters(sdk: &Sdk, desc: RfcHandle) -> Result<Vec<RfcParameterDesc>, Value> {
    let mut count: c_uint = 0;
    let mut e = RfcErrorInfo::zeroed();
    if unsafe { (sdk.get_param_count)(desc, &mut count, &mut e) } != 0 {
        return Err(e.to_json("get_param_count"));
    }
    let mut out = Vec::with_capacity(count as usize);
    for i in 0..count {
        let mut pd = RfcParameterDesc::zeroed();
        let mut e2 = RfcErrorInfo::zeroed();
        if unsafe { (sdk.get_param_desc)(desc, i, &mut pd, &mut e2) } != 0 {
            return Err(e2.to_json("get_param_desc"));
        }
        out.push(pd);
    }
    Ok(out)
}

fn func_desc(sdk: &Sdk, conn: RfcHandle, func: &str) -> Result<RfcHandle, Value> {
    let name = to_uc(func);
    let mut e = RfcErrorInfo::zeroed();
    let d = unsafe { (sdk.get_func_desc)(conn, name.as_ptr(), &mut e) };
    if d.is_null() {
        return Err(e.to_json("get_func_desc"));
    }
    Ok(d)
}

fn op_describe(sdk: &Sdk, conn: RfcHandle, req: &Value) -> Value {
    let Some(func) = req.get("func").and_then(|v| v.as_str()) else {
        return refused("missing 'func'");
    };
    let desc = match func_desc(sdk, conn, func) {
        Ok(d) => d,
        Err(e) => return e,
    };
    let params = match parameters(sdk, desc) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let list: Vec<Value> = params
        .iter()
        .map(|p| {
            json!({
                "name": from_uc(&p.name),
                "direction": dir_name(p.direction),
                "type": type_name(p.rtype),
                "length": p.uc_length,
                "decimals": p.decimals,
                "optional": p.optional != 0,
                "text": from_uc(&p.parameter_text),
            })
        })
        .collect();
    json!({"ok": true, "func": func, "parameters": list})
}

/// Invoke one function module and read every output. An error of the invoke
/// itself is marked `invoked`: the function may have run.
fn invoke(sdk: &Sdk, conn: RfcHandle, req: &Value) -> Value {
    let Some(func) = req.get("func").and_then(|v| v.as_str()) else {
        return refused("missing 'func'");
    };
    let imports = match req.get("import") {
        None | Some(Value::Null) => None,
        Some(Value::Object(m)) => Some(m),
        Some(_) => return refused("'import' is not an object"),
    };
    let max_rows = req.get("max_rows").and_then(|v| v.as_u64()).unwrap_or(1000) as usize;

    let desc = match func_desc(sdk, conn, func) {
        Ok(d) => d,
        Err(e) => return e,
    };
    let mut e = RfcErrorInfo::zeroed();
    let f = unsafe { (sdk.create_func)(desc, &mut e) };
    if f.is_null() {
        return e.to_json("create_func");
    }
    let out = (|| {
        // Set imports (scalars, structures, and tables — recursively).
        for (k, v) in imports.into_iter().flatten() {
            set_field(sdk, f, k, v)?;
        }
        let mut ei = RfcErrorInfo::zeroed();
        if unsafe { (sdk.invoke)(conn, f, &mut ei) } != 0 {
            let mut out = ei.to_json("invoke");
            out["invoked"] = json!(true);
            return Err(out);
        }
        // Auto-marshal outputs from metadata.
        let mut export = serde_json::Map::new();
        let mut tables = serde_json::Map::new();
        for p in &parameters(sdk, desc)? {
            let name = from_uc(&p.name);
            // all of a RETURN: what SAP refused may be anywhere in it
            let rows = if name == "RETURN" { usize::MAX } else { max_rows };
            match p.direction {
                RFC_TABLES => {
                    tables.insert(name.clone(), read_table(sdk, f, &name, rows)?);
                }
                RFC_EXPORT | RFC_CHANGING => {
                    export.insert(name.clone(), read_value(sdk, f, &name, p.rtype, rows)?);
                }
                _ => {}
            }
        }
        Ok(json!({"ok": true, "func": func, "export": export, "tables": tables}))
    })();
    unsafe { (sdk.destroy_func)(f, &mut RfcErrorInfo::zeroed()) };
    out.unwrap_or_else(|e| e)
}

/// The messages of a function's RETURN that say it did not pass: type E or A.
fn refusals(out: &Value) -> Vec<String> {
    let found = out["export"].get("RETURN").or_else(|| out["tables"].get("RETURN"));
    let Some(ret) = found else { return Vec::new() };
    let rows = match ret.get("rows").and_then(Value::as_array) {
        Some(rows) => rows.as_slice(),
        None => std::slice::from_ref(ret),
    };
    let text = |row: &Value, field: &str| row[field].as_str().unwrap_or("").to_string();
    rows.iter()
        .filter(|row| matches!(row["TYPE"].as_str(), Some("E" | "A")))
        .map(|row| match text(row, "MESSAGE") {
            m if m.is_empty() => format!("SAP message {} {}", text(row, "ID"), text(row, "NUMBER")),
            m => m,
        })
        .collect()
}

/// `invoke`, `ok:false` when its RETURN says so and `read_return` asks.
fn invoke_read(sdk: &Sdk, conn: RfcHandle, req: &Value, read_return: bool) -> Value {
    let mut out = invoke(sdk, conn, req);
    if read_return && out["ok"] == true {
        let why = refusals(&out);
        if !why.is_empty() {
            out["ok"] = json!(false);
            out["error"] = json!(why.join("; "));
            out["messages"] = json!(why);
        }
    }
    out
}

/// Whether a function is the commit or the rollback of a unit of work.
fn ends_a_unit(func: &str) -> bool {
    let func = func.trim();
    func.eq_ignore_ascii_case("BAPI_TRANSACTION_COMMIT") || func.eq_ignore_ascii_case("BAPI_TRANSACTION_ROLLBACK")
}

/// `call` and `calls`: the calls one after the other, then with `commit` their
/// commit, all in this session. SAP keeps a BAPI's change only when the session
/// that made it commits.
fn op_unit(sdk: &Sdk, conn: RfcHandle, req: &Value, sink: bool) -> Value {
    let commit = match req.get("commit") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(commit)) => *commit,
        Some(_) => return refused("'commit' is not true or false"),
    };
    let many = req["op"] == "calls";
    let calls = match (many, req.get("calls").and_then(Value::as_array)) {
        (false, _) => std::slice::from_ref(req),
        (true, Some(calls)) if !calls.is_empty() => calls.as_slice(),
        (true, _) => return refused("missing 'calls'"),
    };
    if calls.iter().any(|c| c["func"].as_str().is_some_and(ends_a_unit)) {
        return refused("a commit by itself saves nothing: put \"commit\": true in the call it is for");
    }
    let rollback = || invoke(sdk, conn, &json!({"func": "BAPI_TRANSACTION_ROLLBACK"}));
    let mut results = Vec::with_capacity(calls.len());
    for (i, call) in calls.iter().enumerate() {
        let mut out = invoke_read(sdk, conn, call, commit || sink);
        if out["ok"] != true {
            if connection_lost(&out) {
                if i > 0 || out["invoked"] == true {
                    may_be_done(&mut out);
                }
            } else if commit {
                rollback();
            }
            if many {
                out["at"] = json!(i);
            }
            return out;
        }
        results.push(out);
    }
    if commit {
        let mut done = invoke_read(sdk, conn, &json!({"func": "BAPI_TRANSACTION_COMMIT", "import": {"WAIT": "X"}}), true);
        if done["ok"] != true {
            if connection_lost(&done) {
                may_be_done(&mut done);
            } else {
                rollback();
            }
            return done;
        }
    }
    let mut out = match results.pop() {
        Some(only) if !many => only,
        last => {
            results.extend(last);
            json!({"ok": true, "results": results})
        }
    };
    if commit {
        out["committed"] = json!(true);
    }
    out
}

fn may_be_done(out: &mut Value) {
    out["error"] = json!("the connection was lost during the call: it may have been done");
}

// ─────────────────────────── IDocs ───────────────────────────
/// SHA-256 (FIPS 180-4).
fn sha256(data: &[u8]) -> [u32; 8] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
        0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
        0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
        0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
        0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
        0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
        0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
    ];
    let mut h: [u32; 8] = [0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19];
    let mut padded = data.to_vec();
    padded.push(0x80);
    padded.resize((padded.len() + 8).div_ceil(64) * 64 - 8, 0);
    padded.extend((data.len() as u64 * 8).to_be_bytes());
    for block in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for (word, bytes) in w.iter_mut().zip(block.chunks_exact(4)) {
            *word = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
        }
        let mut v = h;
        for i in 0..64 {
            let [a, b, c, d, e, f, g, last] = v;
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let choice = (e & f) ^ (!e & g);
            let t1 = last.wrapping_add(s1).wrapping_add(choice).wrapping_add(K[i]).wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let majority = (a & b) ^ (a & c) ^ (b & c);
            v = [t1.wrapping_add(s0).wrapping_add(majority), a, b, c, d.wrapping_add(t1), e, f, g];
        }
        for (sum, part) in h.iter_mut().zip(v) {
            *sum = sum.wrapping_add(part);
        }
    }
    h
}

/// 24 hexadecimal digits of a text's SHA-256.
fn hashed_tid(text: &str) -> String {
    let h = sha256(text.as_bytes());
    format!("{:08X}{:08X}{:08X}", h[0], h[1], h[2])
}

/// The transaction id a request names (RFC_TID: 24 characters): its `tid` when
/// it has that length, else 24 digits of its SHA-256.
fn named_tid(req: &Value) -> Option<String> {
    let text = match req.get("tid")? {
        Value::Null => return None,
        Value::String(s) if s.is_empty() => return None,
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    Some(if text.len() == 24 && text.bytes().all(|b| b.is_ascii_graphic()) { text } else { hashed_tid(&text) })
}

/// Send an IDoc INTO SAP via tRFC: call IDOC_INBOUND_ASYNCHRONOUS with the
/// control (EDI_DC40) and data (EDI_DD40) records, under a transaction id. SAP
/// keeps the id and takes one IDoc for it, until the id is confirmed: it is not
/// confirmed here, since the same request may come again. In a sink, a request
/// with no `tid` has one from the message's id, the same at each delivery.
/// Without one, SAP gives a new id, which is written in the request, so that
/// sending it again on a new connection sends the same one.
fn op_send_idoc(sdk: &Sdk, conn: RfcHandle, req: &mut Value, sink: bool) -> Value {
    let desc = match func_desc(sdk, conn, "IDOC_INBOUND_ASYNCHRONOUS") {
        Ok(d) => d,
        Err(e) => return e,
    };
    let mut e = RfcErrorInfo::zeroed();
    let f = unsafe { (sdk.create_func)(desc, &mut e) };
    if f.is_null() {
        return e.to_json("create_func");
    }
    let out = submit(sdk, conn, f, req, sink);
    unsafe { (sdk.destroy_func)(f, &mut RfcErrorInfo::zeroed()) };
    out.map_or_else(|e| e, |tid| json!({"ok": true, "func": "IDOC_INBOUND_ASYNCHRONOUS", "tid": tid}))
}

/// Fill the call and submit it: the transaction id it went under.
fn submit(sdk: &Sdk, conn: RfcHandle, f: RfcHandle, req: &mut Value, sink: bool) -> Result<String, Value> {
    // Control record: a single object becomes the one-row IDOC_CONTROL_REC_40.
    if let Some(ctrl) = req.get("control") {
        set_field(sdk, f, "IDOC_CONTROL_REC_40", &Value::Array(vec![ctrl.clone()]))?;
    }
    if let Some(data) = req.get("data") {
        set_field(sdk, f, "IDOC_DATA_REC_40", data)?;
    }
    let message = || ["VEJAS_EMIT_ID", "VEJAS_MESSAGE"].iter().find_map(|v| std::env::var(v).ok().filter(|v| !v.is_empty()));
    let named = named_tid(req).or_else(|| sink.then(message).flatten().map(|id| hashed_tid(&id)));
    let tid = match named {
        Some(tid) => tid,
        None => {
            let mut new = [0 as SapUc; 25];
            let mut e = RfcErrorInfo::zeroed();
            if unsafe { (sdk.get_transaction_id)(conn, new.as_mut_ptr(), &mut e) } != 0 {
                return Err(e.to_json("get_transaction_id"));
            }
            from_uc(&new)
        }
    };
    req["tid"] = json!(tid);

    let uc = to_uc(&tid);
    let mut ec = RfcErrorInfo::zeroed();
    let th = unsafe { (sdk.create_transaction)(conn, uc.as_ptr(), std::ptr::null(), &mut ec) };
    if th.is_null() {
        return Err(ec.to_json("create_transaction"));
    }
    let sent = (|| {
        let mut e1 = RfcErrorInfo::zeroed();
        if unsafe { (sdk.invoke_in_transaction)(th, f, &mut e1) } != 0 {
            return Err(e1.to_json("invoke_in_transaction"));
        }
        let mut e2 = RfcErrorInfo::zeroed();
        if unsafe { (sdk.submit_transaction)(th, &mut e2) } != 0 {
            return Err(e2.to_json("submit_transaction"));
        }
        Ok(tid)
    })();
    unsafe { (sdk.destroy_transaction)(th, &mut RfcErrorInfo::zeroed()) };
    sent
}

/// `confirm`: for a caller that has noted that its request passed. SAP then
/// forgets the id.
fn op_confirm(sdk: &Sdk, conn: RfcHandle, req: &Value) -> Value {
    let Some(tid) = named_tid(req) else { return refused("missing 'tid'") };
    let Some(confirm) = sdk.confirm_transaction_id else {
        return refused("this library has no RfcConfirmTransactionID");
    };
    let mut e = RfcErrorInfo::zeroed();
    if unsafe { confirm(conn, to_uc(&tid).as_ptr(), &mut e) } != 0 {
        return e.to_json("confirm");
    }
    json!({"ok": true, "tid": tid})
}

/// List function modules matching a pattern, via the ABAP `RFC_FUNCTION_SEARCH`.
fn op_list(sdk: &Sdk, conn: RfcHandle, req: &Value) -> Value {
    let pattern = req
        .get("pattern")
        .and_then(|v| v.as_str())
        .unwrap_or("*")
        .to_string();
    let call = json!({
        "func": "RFC_FUNCTION_SEARCH",
        "import": {"FUNCNAME": pattern},
        "max_rows": req.get("max_rows").cloned().unwrap_or(json!(200)),
    });
    let mut res = invoke(sdk, conn, &call);
    // Surface the FUNCTIONS table at top level for convenience.
    if let Some(obj) = res.as_object_mut() {
        if let Some(tables) = obj.get("tables").and_then(|t| t.as_object()) {
            if let Some(funcs) = tables.get("FUNCTIONS").cloned() {
                obj.insert("functions".into(), funcs);
            }
        }
    }
    res
}

// ─────────────────── server mode (SAP calls us: IDocs) ───────────────────
// RFC_RC values that are branched on.
const RFC_OK: RfcRc = 0;
const RFC_COMMUNICATION_FAILURE: RfcRc = 1;
const RFC_LOGON_FAILURE: RfcRc = 2;
const RFC_CLOSED: RfcRc = 6;
const RFC_TIMEOUT: RfcRc = 8;
const RFC_INVALID_HANDLE: RfcRc = 13;
const RFC_RETRY: RfcRc = 14;
const RFC_EXTERNAL_FAILURE: RfcRc = 15;
/// Invalid parameter, codepage conversion, conversion, buffer too small.
const RFC_BAD_VALUE: std::ops::RangeInclusive<RfcRc> = 20..=23;
/// `RFC_ERROR_GROUP`s.
const LOGON_GROUP: i64 = 3;
const EXTERNAL_APPLICATION_GROUP: c_int = 6;

/// The runtime's answers, a line each, and whether they have ended: it stops, or
/// it is gone.
static ANSWERS: OnceLock<Mutex<mpsc::Receiver<String>>> = OnceLock::new();
static ENDED: AtomicBool = AtomicBool::new(false);

fn read_answers() {
    let (answers, receiver) = mpsc::channel();
    let _ = ANSWERS.set(Mutex::new(receiver));
    std::thread::spawn(move || {
        for line in io::stdin().lock().lines() {
            let Ok(line) = line else { break };
            if answers.send(line).is_err() {
                break;
            }
        }
        ENDED.store(true, Ordering::SeqCst);
    });
}

/// The event of a call SAP makes: every input (IMPORT/CHANGING, TABLES) of the
/// function, from its metadata, and the transaction id when the library tells it.
/// For IDOC_INBOUND_ASYNCHRONOUS the IDoc rides in the tables
/// IDOC_CONTROL_REC_40 / IDOC_DATA_REC_40.
fn received(sdk: &Sdk, conn: RfcHandle, func: RfcHandle) -> Result<Value, Value> {
    let mut e = RfcErrorInfo::zeroed();
    let fd = unsafe { (sdk.describe_function)(func, &mut e) };
    if fd.is_null() {
        return Err(e.to_json("describe_function"));
    }
    let mut namebuf = [0 as SapUc; 31];
    let mut e = RfcErrorInfo::zeroed();
    if unsafe { (sdk.get_function_name)(fd, namebuf.as_mut_ptr(), &mut e) } != RFC_OK {
        return Err(e.to_json("get_function_name"));
    }
    let mut import = serde_json::Map::new();
    let mut tables = serde_json::Map::new();
    for p in &parameters(sdk, fd)? {
        let name = from_uc(&p.name);
        match p.direction {
            RFC_TABLES => {
                tables.insert(name.clone(), read_table(sdk, func, &name, usize::MAX)?);
            }
            RFC_IMPORT | RFC_CHANGING => {
                import.insert(name.clone(), read_value(sdk, func, &name, p.rtype, usize::MAX)?);
            }
            _ => {}
        }
    }
    let mut event = json!({"stream": true, "kind": "call", "func": from_uc(&namebuf), "import": import, "tables": tables});
    if let Some(context) = sdk.get_server_context {
        let mut c = RfcServerContext { call_type: 0, tid: [0; 25], rest: [0; 64] };
        let rc = unsafe { context(conn, &mut c, &mut RfcErrorInfo::zeroed()) };
        if rc == RFC_OK && matches!(c.call_type, RFC_TRANSACTIONAL | RFC_QUEUED) {
            event["tid"] = json!(from_uc(&c.tid));
        }
    }
    Ok(event)
}

/// Print the call and wait for the runtime to say that the bus has it.
fn hand_over(sdk: &Sdk, conn: RfcHandle, func: RfcHandle) -> Result<(), String> {
    let event = received(sdk, conn, func).map_err(|e| reason(&e))?;
    let gone = "the runtime stopped before the bus had the call";
    if ENDED.load(Ordering::SeqCst) {
        return Err(gone.to_string());
    }
    if let Err(e) = print(&event) {
        ENDED.store(true, Ordering::SeqCst);
        return Err(format!("the call cannot be handed to the runtime: {e}"));
    }
    let answer = ANSWERS.get().and_then(|a| a.lock().ok()?.recv().ok()).ok_or(gone)?;
    let answer: Value = serde_json::from_str(&answer).unwrap_or(Value::Null);
    match answer["ok"] == true {
        true => Ok(()),
        false => Err(answer["error"].as_str().unwrap_or("the bus did not take the call").to_string()),
    }
}

/// The server function SAP invokes on our registered program. SAP is told
/// RFC_OK only for a call the bus has: after anything else it keeps the call and
/// makes it again.
extern "C" fn on_server_call(conn: RfcHandle, func: RfcHandle, err: *mut RfcErrorInfo) -> RfcRc {
    let Err(why) = hand_over(sdk(), conn, func) else { return RFC_OK };
    emit_err(&json!({"ok": false, "stage": "call", "message": why}));
    // SAFETY: the library's own structure for this call, or null.
    if let Some(err) = unsafe { err.as_mut() } {
        err.code = RFC_EXTERNAL_FAILURE;
        err.group = EXTERNAL_APPLICATION_GROUP;
        let room = err.message.len() - 1;
        for (place, unit) in err.message.iter_mut().zip(why.encode_utf16().take(room).chain([0])) {
            *place = unit;
        }
    }
    RFC_EXTERNAL_FAILURE
}

/// Register at the SAP gateway as a server program and stream every call SAP
/// makes to us. This is the long-running exec-stream-source shape (one JSON line
/// per event on stdout, one answer line per event on stdin).
fn run_server() -> ! {
    let sdk = sdk();
    read_answers();

    // A client (logon) connection to pull the metadata for the functions we
    // serve — the server itself needs no logon.
    let client = match open_connection(sdk) {
        Ok(c) => c,
        Err(je) => fatal(&je, false, if status(&je) == 77 { 77 } else { 1 }),
    };
    // Functions SAP may call on us. IDOC_INBOUND_ASYNCHRONOUS is the real target;
    // STFC_CONNECTION lets an admin validate dispatch from SE37/SM59 easily.
    for fname in ["IDOC_INBOUND_ASYNCHRONOUS", "STFC_CONNECTION"] {
        match func_desc(sdk, client, fname) {
            Ok(fd) => {
                let mut e = RfcErrorInfo::zeroed();
                let rc = unsafe {
                    (sdk.install_server_function)(std::ptr::null(), fd, on_server_call, &mut e)
                };
                if rc != RFC_OK {
                    emit_err(&e.to_json(&format!("install:{fname}")));
                }
            }
            Err(je) => emit_err(&json!({"ok": false, "stage": format!("metadata:{fname}"), "detail": je})),
        }
    }

    // Register at the gateway.
    let program_id = env_or("SAP_PROGRAM_ID", "VEJAS_IDOC");
    let gwhost = env_or("SAP_GWHOST", &env_or("SAP_ASHOST", "localhost"));
    let gwserv = env_or("SAP_GWSERV", &format!("sapgw{}", env_or("SAP_SYSNR", "00")));
    let pairs = [
        ("program_id", program_id.clone()),
        ("gwhost", gwhost.clone()),
        ("gwserv", gwserv.clone()),
    ];
    let bufs: Vec<(Vec<SapUc>, Vec<SapUc>)> =
        pairs.iter().map(|(k, v)| (to_uc(k), to_uc(v))).collect();
    let params: Vec<RfcConnParam> = bufs
        .iter()
        .map(|(k, v)| RfcConnParam {
            name: k.as_ptr(),
            value: v.as_ptr(),
        })
        .collect();

    let mut e = RfcErrorInfo::zeroed();
    let server = unsafe { (sdk.register_server)(params.as_ptr(), params.len() as c_uint, &mut e) };
    if server.is_null() {
        fatal(&e.to_json("register_server"), false, 1);
    }
    emit_err(&json!({
        "ok": true, "ready": true, "mode": "idoc-server",
        "program_id": program_id, "gwhost": gwhost, "gwserv": gwserv,
        "connector": "sap-rfc",
    }));

    // Dispatch loop. RFC_RETRY = no call arrived; keep waiting. Any code but
    // these two leaves the connection closed or unusable: the program ends and
    // the runtime starts it again.
    while !ENDED.load(Ordering::SeqCst) {
        let mut e = RfcErrorInfo::zeroed();
        let rc = unsafe { (sdk.listen_and_dispatch)(server, 1, &mut e) };
        if rc != RFC_OK && rc != RFC_RETRY {
            emit_err(&e.to_json("listen"));
            std::process::exit(1);
        }
    }
    std::process::exit(0);
}

// ───────────────────── connection upkeep (RPC client mode) ─────────────────────
/// After this much idle time the connection is pinged before use.
const IDLE_CHECK_AFTER: std::time::Duration = std::time::Duration::from_secs(60);

fn dispatch(sdk: &Sdk, conn: RfcHandle, req: &mut Value, sink: bool) -> Value {
    match req["op"].as_str().unwrap_or("") {
        "ping" => op_ping(sdk, conn),
        "describe" => op_describe(sdk, conn, req),
        "list" => op_list(sdk, conn, req),
        "call" | "calls" => op_unit(sdk, conn, req, sink),
        "send_idoc" => op_send_idoc(sdk, conn, req, sink),
        "confirm" => op_confirm(sdk, conn, req),
        other => refused(format!("unknown op: {other}")),
    }
}

/// A failed reply whose RFC_RC says the connection itself is gone.
fn connection_lost(out: &Value) -> bool {
    out.get("ok") == Some(&Value::Bool(false))
        && matches!(
            out.get("code").and_then(Value::as_i64),
            Some(c) if c == RFC_COMMUNICATION_FAILURE as i64 || c == RFC_CLOSED as i64 || c == RFC_INVALID_HANDLE as i64
        )
}

fn connection_alive(sdk: &Sdk, conn: RfcHandle) -> bool {
    let mut err = RfcErrorInfo::zeroed();
    let rc = unsafe { (sdk.ping)(conn, &mut err) };
    rc == RFC_OK
}

/// Close what is left of `old` and open a fresh connection with the same parameters.
fn reopen(sdk: &Sdk, old: RfcHandle, why: &str) -> Result<RfcHandle, Value> {
    unsafe { (sdk.close)(old, &mut RfcErrorInfo::zeroed()) };
    eprintln!("[sap-rfc] reopening the RFC connection ({why})");
    open_connection(sdk)
}

/// One request, on a connection that is opened again when it is found lost. A
/// call is made once: what the session did before it is reset first, and a lost
/// connection found then is opened again before the call.
fn answer(sdk: &Sdk, conn: &mut RfcHandle, req: &mut Value, sink: bool) -> Value {
    let call = matches!(req["op"].as_str(), Some("call" | "calls"));
    // a sink's session is its own, and new
    if let (true, false, Some(reset)) = (call, sink, sdk.reset_server_context) {
        let mut e = RfcErrorInfo::zeroed();
        if unsafe { reset(*conn, &mut e) } != 0 && connection_lost(&e.to_json("reset")) {
            match reopen(sdk, *conn, "conversation lost before a call") {
                Ok(c) => *conn = c,
                Err(je) => return je,
            }
        }
    }
    let out = dispatch(sdk, *conn, req, sink);
    if !connection_lost(&out) || (sink && call) {
        return out;
    }
    match reopen(sdk, *conn, "conversation lost during a request") {
        Ok(c) => {
            *conn = c;
            if call {
                out
            } else {
                dispatch(sdk, *conn, req, sink)
            }
        }
        Err(_) if call => out,
        Err(je) => je,
    }
}

fn with_id(req: &Value, out: Value) -> Value {
    match (req.get("id"), out) {
        (Some(id), Value::Object(mut m)) => {
            m.insert("id".into(), id.clone());
            Value::Object(m)
        }
        (_, o) => o,
    }
}

// ─────────────────────────── what is said ───────────────────────────
/// The status of a sink for its answer: 0 taken; 65 no retry would pass it; 75
/// SAP cannot be reached; 77 the logon is refused; 1 SAP answered an error.
fn status(out: &Value) -> i32 {
    if out["ok"] == true {
        return 0;
    }
    let code = out["code"].as_i64().and_then(|c| RfcRc::try_from(c).ok());
    let stage = out["stage"].as_str().unwrap_or("");
    if code == Some(RFC_LOGON_FAILURE) || out["group"].as_i64() == Some(LOGON_GROUP) {
        77
    } else if connection_lost(out) || code == Some(RFC_TIMEOUT) {
        75
    } else if stage == "request" || stage.starts_with("set:") && code.is_some_and(|c| RFC_BAD_VALUE.contains(&c)) {
        65
    } else {
        1
    }
}

/// Why a request did not pass, on one line.
fn reason(out: &Value) -> String {
    let text = |field: &str| out[field].as_str().unwrap_or("");
    let why = match text("error") {
        "" => format!("{}: {} {}", text("stage"), text("message"), text("key")),
        error => error.to_string(),
    };
    why.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The program cannot go on: standard error, and in request/reply, whose caller
/// reads standard output, there too.
fn fatal(out: &Value, rpc: bool, status: i32) -> ! {
    if rpc {
        reply(out);
    }
    let _ = writeln!(io::stderr(), "{}", reason(out));
    std::process::exit(status)
}

/// `sink`: the whole of standard input is one request, and the program ends with
/// its status.
fn run_sink() -> ! {
    let sdk = sdk();
    let mut body = String::new();
    let request = io::stdin().read_to_string(&mut body).map_err(|e| e.to_string());
    let request = request.and_then(|_| serde_json::from_str::<Value>(&body).map_err(|e| e.to_string()));
    let (req, out) = match request {
        Err(e) => (Value::Null, refused(format!("bad json: {e}"))),
        Ok(mut req) => {
            let mut conn = open_connection(sdk).unwrap_or_else(|je| fatal(&je, false, status(&je)));
            let out = answer(sdk, &mut conn, &mut req, true);
            unsafe { (sdk.close)(conn, &mut RfcErrorInfo::zeroed()) };
            (req, out)
        }
    };
    let status = status(&out);
    reply(&with_id(&req, out.clone()));
    if status != 0 {
        let _ = writeln!(io::stderr(), "{}", reason(&out));
    }
    std::process::exit(status)
}

// ─────────────────────────── main loop ───────────────────────────
/// Data channel: request/reply results (RPC) and streamed events (server mode)
/// go to stdout — this is what the runtime's exec-stream-source publishes.
fn print(v: &Value) -> io::Result<()> {
    let mut out = io::stdout().lock();
    writeln!(out, "{v}")?;
    out.flush()
}
/// An answer: a caller that is gone reads none.
fn reply(v: &Value) {
    let _ = print(v);
}
/// Status channel: readiness and operational errors go to stderr, so stdout in
/// server mode stays a pure event stream for the bus.
fn emit_err(v: &Value) {
    let mut out = io::stderr().lock();
    let _ = writeln!(out, "{v}");
    let _ = out.flush();
}

/// Whether the standard input is something that is written to: the runtime gives
/// an exec-stream-source a pipe with `CONFIRM = true`, and nothing without.
fn input_is_a_pipe() -> bool {
    use std::os::fd::AsFd;
    use std::os::unix::fs::FileTypeExt;
    let input = io::stdin().as_fd().try_clone_to_owned().map(std::fs::File::from);
    input.and_then(|f| f.metadata()).is_ok_and(|m| m.file_type().is_fifo() || m.file_type().is_socket())
}

fn main() {
    // Mode: `idoc-server` (register at the gateway, stream calls SAP makes to us),
    // `sink` (one request, its status) or the default request/reply RPC client.
    // Selected by argv[1] or SAP_MODE.
    let mode = std::env::args()
        .nth(1)
        .or_else(|| std::env::var("SAP_MODE").ok())
        .unwrap_or_default();
    let server = mode == "idoc-server" || mode == "serve";
    let sink = mode == "sink";
    let rpc = !server && !sink;
    if server && !input_is_a_pipe() {
        let why = json!({"ok": false, "error": "CONFIRM = true is wanted in the manifest of an idoc-server"});
        fatal(&why, false, 1);
    }
    match Sdk::load() {
        Ok(s) => {
            let _ = SDK.set(s);
        }
        Err(e) => fatal(&json!({"ok": false, "fatal": true, "error": e}), rpc, if sink { 75 } else { 1 }),
    }
    let sdk = sdk();
    if server {
        run_server();
    }
    if sink {
        run_sink();
    }

    let mut conn = match open_connection(sdk) {
        Ok(c) => c,
        Err(je) => fatal(&je, true, if status(&je) == 77 { 77 } else { 1 }),
    };
    reply(&json!({"ok": true, "ready": true, "connector": "sap-rfc"}));
    // SAP_RFC_TEST_HOOKS=1 enables `{"op":"_drop"}`, which closes the RFC
    // connection behind the loop's back to exercise the reconnect path.
    let test_hooks = std::env::var("SAP_RFC_TEST_HOOKS")
        .map(|v| v == "1")
        .unwrap_or(false);
    let mut last_use = std::time::Instant::now();

    let stdin = io::stdin();
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let mut req: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(err) => {
                reply(&refused(format!("bad json: {err}")));
                continue;
            }
        };
        if test_hooks && req["op"] == "_drop" {
            unsafe { (sdk.close)(conn, &mut RfcErrorInfo::zeroed()) };
            reply(&json!({"ok": true, "dropped": true}));
            continue;
        }
        // The gateway (or a NAT in between) closes RFC conversations that stay idle;
        // the next request would then fail with RFC_COMMUNICATION_FAILURE ("no
        // conversation found"). Check an idle connection first.
        if last_use.elapsed() >= IDLE_CHECK_AFTER && !connection_alive(sdk, conn) {
            conn = match reopen(sdk, conn, "idle check failed") {
                Ok(c) => c,
                Err(je) => {
                    reply(&with_id(&req, je));
                    continue;
                }
            };
        }
        let out = answer(sdk, &mut conn, &mut req, false);
        last_use = std::time::Instant::now();
        reply(&with_id(&req, out));
    }

    unsafe { (sdk.close)(conn, &mut RfcErrorInfo::zeroed()) };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_number_keeps_its_digits_and_its_sign_goes_first() {
        for (from, to) in [("90.50-", "-90.50"), ("0.000", "0.000"), (" 007", "7"), ("0", "0"), ("-12", "-12"), ("9007199254740993", "9007199254740993"), ("123456789012345.67890", "123456789012345.67890")] {
            assert_eq!(number(from).to_string(), to, "{from:?}");
        }
        assert_eq!(number("").to_string(), "\"\"");
        assert_eq!(number("NaN").to_string(), "\"NaN\"");
    }

    #[test]
    fn a_tid_is_24_characters() {
        // the first 24 digits of the SHA-256 of "abc" (FIPS 180-2, B.1)
        assert_eq!(hashed_tid("abc"), "BA7816BF8F01CFEA414140DE");
        // a text that fills its block, with and without its length, and one past it
        for (length, digits) in [(55, "EB2C86E932179F4BA13FE871"), (56, "A5FC6E203A4C2B657D0D1538"), (64, "A0FAB1377F49A759B57F6331"), (200, "AAEBC35C4C4E2CC7AC7C6581")] {
            assert_eq!(hashed_tid(&"b".repeat(length)), digits);
        }
        assert_eq!(named_tid(&json!({"tid": "0123456789ABCDEF01234567"})).unwrap(), "0123456789ABCDEF01234567");
        let (a, b) = (named_tid(&json!({"tid": "VEJAS:1042:0:sf_to_sap_idoc:9a"})), named_tid(&json!({"tid": "VEJAS:1042:0:sf_to_sap_idoc:7b"})));
        assert_ne!(a, b);
        assert_eq!(named_tid(&json!({"tid": ""})), None);
        assert_eq!(named_tid(&json!({})), None);
    }

    #[test]
    fn the_status_of_an_answer() {
        for (want, out) in [
            (0, json!({"ok": true})),
            (65, refused("unknown op: x")),
            (65, json!({"ok": false, "stage": "set:QTY", "code": 22})),
            (1, json!({"ok": false, "stage": "get_string:QTY", "code": 22})),
            (75, json!({"ok": false, "stage": "open", "code": 1})),
            (75, json!({"ok": false, "stage": "invoke", "code": 8})),
            (77, json!({"ok": false, "stage": "open", "code": 2, "group": 3})),
            (1, json!({"ok": false, "stage": "invoke", "code": 5})),
        ] {
            assert_eq!(status(&out), want, "{out}");
        }
    }

    #[test]
    fn a_return_of_type_e_or_a_says_why() {
        let one = json!({"export": {"RETURN": {"TYPE": "E", "MESSAGE": "no such customer"}}, "tables": {}});
        assert_eq!(refusals(&one), ["no such customer"]);
        let table = json!({"export": {}, "tables": {"RETURN": {"rows": [{"TYPE": "S"}, {"TYPE": "A", "ID": "V1", "NUMBER": "384", "MESSAGE": ""}]}}});
        assert_eq!(refusals(&table), ["SAP message V1 384"]);
        assert!(refusals(&json!({"export": {"RETURN": {"TYPE": "W"}}, "tables": {}})).is_empty());
    }
}
