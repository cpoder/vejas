//! A stand-in for `libsapnwrfc`, given to the real `vejas-sap-rfc` by `SAP_LIB`.
//! It has the functions the connector loads and a small SAP behind them. It is
//! for tests, and is never shipped.
//!
//! What SAP has goes to `$STANDIN_DIR/sap.log`, one JSON object a line, which the
//! tests read. A BAPI's change is kept only by a commit in its session. An IDoc
//! is kept once for one transaction id, until the id is confirmed. The gateway
//! plays the calls of `$STANDIN_DIR/calls`, one `{"id","tid","tables",…}` a line,
//! and notes what each was answered: a call answered anything but 0 is given
//! again to the next server, after those that were not tried yet.
//!
//! Faults, all from the environment:
//!   STANDIN_LOGON=refused   STANDIN_GONE=1        no connection
//!   STANDIN_LOSE_AT=k       the k-th invoke or submit is done, and its connection lost
//!   STANDIN_REFUSE=1        SAP refuses each invoke and submit
//!                           (an IDoc holding REFUSE-ME is refused without it)
//!   STANDIN_SECS=n          each invoke and submit takes n seconds
//!   STANDIN_STALE_AT=k      the k-th reset of a session finds its connection lost
//!   STANDIN_UNREADABLE=NAME a field that cannot be read
//!   STANDIN_NO_METADATA=1   a call from SAP whose function cannot be described
//!   STANDIN_LISTEN=rc       what listening returns once the calls are played

#![allow(non_snake_case, clippy::missing_safety_doc)]

use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

type Uc = u16;
type Rc = i32;
type Handle = *mut Data;

const OK: Rc = 0;
const COMMUNICATION_FAILURE: Rc = 1;
const LOGON_FAILURE: Rc = 2;
const ABAP_EXCEPTION: Rc = 5;
const INVALID_HANDLE: Rc = 13;
const RETRY: Rc = 14;
const INVALID_PARAMETER: Rc = 20;
const CONVERSION_FAILURE: Rc = 22;
const BUFFER_TOO_SMALL: Rc = 23;

const CHAR: u32 = 0;
const DATE: u32 = 1;
const BCD: u32 = 2;
const TABLE: u32 = 5;
const NUM: u32 = 6;
const FLOAT: u32 = 7;
const INT: u32 = 8;
const STRUCTURE: u32 = 17;
const STRING: u32 = 29;
const INT8: u32 = 31;

const IMPORT: u32 = 1;
const EXPORT: u32 = 2;
const TABLES: u32 = 7;

#[repr(C)]
pub struct ConnParam {
    name: *const Uc,
    value: *const Uc,
}

#[repr(C)]
pub struct ErrorInfo {
    code: Rc,
    group: i32,
    key: [Uc; 128],
    message: [Uc; 512],
    abap_msg_class: [Uc; 21],
    abap_msg_type: [Uc; 2],
    abap_msg_number: [Uc; 4],
    abap_msg_v: [[Uc; 51]; 4],
}

#[repr(C)]
pub struct ParameterDesc {
    name: [Uc; 31],
    rtype: u32,
    direction: u32,
    nuc_length: u32,
    uc_length: u32,
    decimals: u32,
    type_desc_handle: *mut u8,
    default_value: [Uc; 31],
    parameter_text: [Uc; 80],
    optional: u8,
    extended_description: *mut u8,
}

#[repr(C)]
pub struct FieldDesc {
    name: [Uc; 31],
    rtype: u32,
    nuc_length: u32,
    nuc_offset: u32,
    uc_length: u32,
    uc_offset: u32,
    decimals: u32,
    type_desc_handle: *mut u8,
    extended_description: *mut u8,
}

/// What a handle points to: a function, a structure, a row, a table or a field.
#[derive(Clone)]
pub enum Data {
    Scalar(u32, Option<String>),
    /// The name is a function's, empty for a structure or a row.
    Record(String, Vec<Field>),
    /// The row of the type, the rows, the current one.
    Table(Vec<Field>, Vec<Box<Data>>, usize),
}

#[derive(Clone)]
pub struct Field {
    name: String,
    direction: u32,
    data: Box<Data>,
}

fn f(name: &str, rtype: u32) -> Field {
    field(name, Data::Scalar(rtype, None))
}
fn v(name: &str, rtype: u32, value: &str) -> Field {
    field(name, Data::Scalar(rtype, Some(value.into())))
}
fn s(name: &str, fields: Vec<Field>) -> Field {
    field(name, Data::Record(String::new(), fields))
}
fn t(name: &str, row: Vec<Field>, rows: Vec<Vec<Field>>) -> Field {
    let rows = rows.into_iter().map(|r| Box::new(Data::Record(String::new(), r))).collect();
    field(name, Data::Table(row, rows, 0))
}
fn field(name: &str, data: Data) -> Field {
    Field { name: name.into(), direction: IMPORT, data: Box::new(data) }
}
fn dir(direction: u32, fields: Vec<Field>) -> impl Iterator<Item = Field> {
    fields.into_iter().map(move |f| Field { direction, ..f })
}

fn bapiret() -> Vec<Field> {
    vec![f("TYPE", CHAR), f("ID", CHAR), f("NUMBER", NUM), f("MESSAGE", CHAR)]
}

/// The functions this SAP has, with their parameters and what they give back
/// before anything is done.
fn function(name: &str) -> Option<Data> {
    let fields: Vec<Field> = match name {
        "STFC_CONNECTION" => dir(IMPORT, vec![f("REQUTEXT", CHAR)])
            .chain(dir(EXPORT, vec![f("ECHOTEXT", CHAR)]))
            .collect(),
        "IDOC_INBOUND_ASYNCHRONOUS" => dir(
            TABLES,
            vec![
                t("IDOC_CONTROL_REC_40", ["TABNAM", "DOCNUM", "MESTYP", "IDOCTYP", "SNDPRN", "SNDPRT", "RCVPRN", "RCVPRT", "DIRECT"].map(|n| f(n, CHAR)).to_vec(), vec![]),
                t("IDOC_DATA_REC_40", ["SEGNAM", "SEGNUM", "DOCNUM", "SDATA"].map(|n| f(n, CHAR)).to_vec(), vec![]),
            ],
        )
        .collect(),
        "BAPI_SALESORDER_CREATEFROMDAT2" => dir(
            IMPORT,
            vec![
                s("ORDER_HEADER_IN", vec![f("DOC_TYPE", CHAR), f("NAME_2", CHAR), f("FLAG", CHAR), f("QTY", BCD), s("PARTNER", vec![f("NUMB", NUM)])]),
                f("PO", CHAR),
            ],
        )
        .chain(dir(EXPORT, vec![f("SALESDOCUMENT", CHAR), s("RETURN", bapiret())]))
        .chain(dir(TABLES, vec![t("ORDER_ITEMS_IN", vec![f("MATERIAL", CHAR), f("QTY", BCD)], vec![])]))
        .collect(),
        "Z_BAPI_TABLE" => dir(IMPORT, vec![f("PO", CHAR)])
            .chain(dir(TABLES, vec![t("RETURN", bapiret(), vec![])]))
            .collect(),
        "BAPI_TRANSACTION_COMMIT" => dir(IMPORT, vec![f("WAIT", CHAR)])
            .chain(dir(EXPORT, vec![s("RETURN", bapiret())]))
            .collect(),
        "BAPI_TRANSACTION_ROLLBACK" => dir(EXPORT, vec![s("RETURN", bapiret())]).collect(),
        "Z_VALUES" => dir(
            EXPORT,
            vec![
                v("COUNT", INT, "42"),
                v("BIG", INT8, "9007199254740993"),
                v("RATE", FLOAT, "1.5000000000000000E+01"),
                v("AMOUNT", BCD, "90.50-"),
                v("ZERO", BCD, "0.000"),
                v("CODE", NUM, "000123"),
                v("DAY", DATE, "20261225"),
                v("NOTE", STRING, "kept  "),
                v("NAME", CHAR, "Ada   "),
                t("ET_ITEMS", vec![f("MATNR", CHAR), f("MENGE", BCD)], vec![vec![v("MATNR", CHAR, "M-1"), v("MENGE", BCD, "10.000")]]),
                t("ET_NONE", vec![f("MATNR", CHAR)], vec![]),
                s("DEEP", vec![v("A", CHAR, "a"), s("INNER", vec![v("B", INT, "7")]), t("LINES", vec![f("N", INT)], vec![vec![v("N", INT, "1")]])]),
            ],
        )
        .collect(),
        "RFC_FUNCTION_SEARCH" => dir(IMPORT, vec![f("FUNCNAME", CHAR)])
            .chain(dir(TABLES, vec![t("FUNCTIONS", vec![f("FUNCNAME", CHAR)], vec![])]))
            .collect(),
        _ => return None,
    };
    Some(Data::Record(name.into(), fields))
}

// ─────────────────────────── what SAP has ───────────────────────────

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}
fn env_n(name: &str) -> Option<usize> {
    env(name)?.parse().ok()
}
fn dir_path(file: &str) -> String {
    format!("{}/{file}", env("STANDIN_DIR").unwrap_or_else(|| ".".into()))
}
fn note(what: Value) {
    let file = std::fs::OpenOptions::new().create(true).append(true).open(dir_path("sap.log"));
    if let Ok(mut file) = file {
        let _ = file.write_all(format!("{what}\n").as_bytes());
    }
}
fn noted() -> Vec<Value> {
    let text = std::fs::read_to_string(dir_path("sap.log")).unwrap_or_default();
    text.lines().filter_map(|l| serde_json::from_str(l).ok()).collect()
}

/// A connection, its unit of work and whether it is lost.
struct Session {
    pending: Vec<String>,
    lost: bool,
}
static SESSIONS: Mutex<Vec<Session>> = Mutex::new(Vec::new());
static RESETS: AtomicUsize = AtomicUsize::new(0);

fn session<T>(conn: usize, f: impl FnOnce(&mut Session) -> T) -> Option<T> {
    let mut sessions = SESSIONS.lock().unwrap();
    sessions.get_mut(conn.wrapping_sub(1)).map(f)
}

// ─────────────────────────── text and errors ───────────────────────────

unsafe fn text(p: *const Uc, len: Option<usize>) -> String {
    let mut units = Vec::new();
    while len.is_none_or(|len| units.len() < len) {
        match *p.add(units.len()) {
            0 if len.is_none() => break,
            unit => units.push(unit),
        }
    }
    String::from_utf16_lossy(&units)
}
fn put(to: &mut [Uc], text: &str) {
    let last = to.len() - 1;
    for (place, unit) in to.iter_mut().zip(text.encode_utf16().take(last).chain(std::iter::once(0))) {
        *place = unit;
    }
}
unsafe fn fail(e: *mut ErrorInfo, code: Rc, key: &str, message: &str) -> Rc {
    if !e.is_null() {
        std::ptr::write_bytes(e, 0, 1);
        (*e).code = code;
        (*e).group = match code {
            LOGON_FAILURE => 3,
            COMMUNICATION_FAILURE => 4,
            ABAP_EXCEPTION => 1,
            _ => 5,
        };
        put(&mut (*e).key, key);
        put(&mut (*e).message, message);
    }
    code
}
unsafe fn lost(e: *mut ErrorInfo) -> Rc {
    fail(e, COMMUNICATION_FAILURE, "RFC_COMMUNICATION_FAILURE", "connection to partner broken")
}
/// The session of a connection that can still be used.
unsafe fn usable(conn: usize, e: *mut ErrorInfo) -> Result<(), Rc> {
    match session(conn, |s| s.lost) {
        Some(false) => Ok(()),
        Some(true) => Err(lost(e)),
        None => Err(fail(e, INVALID_HANDLE, "RFC_INVALID_HANDLE", "no such connection")),
    }
}

// ─────────────────────────── connections ───────────────────────────

#[no_mangle]
pub unsafe extern "C" fn RfcOpenConnection(_: *const ConnParam, _: u32, e: *mut ErrorInfo) -> usize {
    if env("STANDIN_LOGON").as_deref() == Some("refused") {
        note(json!({"logon": false}));
        fail(e, LOGON_FAILURE, "RFC_LOGON_FAILURE", "Name or password is incorrect (repeat logon)");
        return 0;
    }
    if env("STANDIN_GONE").is_some() {
        fail(e, COMMUNICATION_FAILURE, "RFC_COMMUNICATION_FAILURE", "partner not reached");
        return 0;
    }
    let mut sessions = SESSIONS.lock().unwrap();
    sessions.push(Session { pending: Vec::new(), lost: false });
    note(json!({"logon": true}));
    sessions.len()
}

#[no_mangle]
pub unsafe extern "C" fn RfcPing(conn: usize, e: *mut ErrorInfo) -> Rc {
    usable(conn, e).err().unwrap_or(OK)
}

#[no_mangle]
pub unsafe extern "C" fn RfcCloseConnection(conn: usize, _: *mut ErrorInfo) -> Rc {
    session(conn, |s| {
        s.pending.clear();
        s.lost = true;
    });
    OK
}

#[no_mangle]
pub unsafe extern "C" fn RfcResetServerContext(conn: usize, e: *mut ErrorInfo) -> Rc {
    if env_n("STANDIN_STALE_AT") == Some(RESETS.fetch_add(1, Ordering::SeqCst) + 1) {
        session(conn, |s| s.lost = true);
    }
    if let Err(rc) = usable(conn, e) {
        return rc;
    }
    session(conn, |s| s.pending.clear());
    OK
}

// ─────────────────────────── descriptions and data ───────────────────────────

#[no_mangle]
pub unsafe extern "C" fn RfcGetFunctionDesc(conn: usize, name: *const Uc, e: *mut ErrorInfo) -> Handle {
    let name = text(name, None);
    if usable(conn, e).is_err() {
        return std::ptr::null_mut();
    }
    match function(&name) {
        Some(data) => Box::into_raw(Box::new(data)),
        None => {
            fail(e, ABAP_EXCEPTION, "FU_NOT_FOUND", &format!("function module {name} not found"));
            std::ptr::null_mut()
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn RfcCreateFunction(desc: Handle, _: *mut ErrorInfo) -> Handle {
    Box::into_raw(Box::new((*desc).clone()))
}

#[no_mangle]
pub unsafe extern "C" fn RfcDestroyFunction(function: Handle, _: *mut ErrorInfo) -> Rc {
    drop(Box::from_raw(function));
    OK
}

fn fields(data: &mut Data) -> Option<&mut Vec<Field>> {
    match data {
        Data::Record(_, fields) => Some(fields),
        _ => None,
    }
}
unsafe fn named<'a>(container: Handle, name: *const Uc, e: *mut ErrorInfo) -> Result<&'a mut Data, Rc> {
    let name = text(name, None);
    fields(&mut *container)
        .and_then(|fields| fields.iter_mut().find(|f| f.name == name))
        .map(|f| &mut *f.data)
        .ok_or_else(|| fail(e, INVALID_PARAMETER, "RFC_INVALID_PARAMETER", &format!("field {name} not found")))
}

#[no_mangle]
pub unsafe extern "C" fn RfcSetString(container: Handle, name: *const Uc, value: *const Uc, len: u32, e: *mut ErrorInfo) -> Rc {
    let data = match named(container, name, e) {
        Ok(data) => data,
        Err(rc) => return rc,
    };
    let value = text(value, Some(len as usize));
    match data {
        Data::Scalar(rtype, slot) => {
            if matches!(*rtype, BCD | INT | INT8 | FLOAT | NUM) && !value.is_empty() && value.trim().parse::<f64>().is_err() {
                return fail(e, CONVERSION_FAILURE, "RFC_CONVERSION_FAILURE", &format!("not a number: {value}"));
            }
            *slot = Some(value);
            OK
        }
        _ => fail(e, CONVERSION_FAILURE, "RFC_CONVERSION_FAILURE", "not an elementary field"),
    }
}

#[no_mangle]
pub unsafe extern "C" fn RfcGetString(container: Handle, name: *const Uc, buffer: *mut Uc, room: u32, length: *mut u32, e: *mut ErrorInfo) -> Rc {
    if env("STANDIN_UNREADABLE") == Some(text(name, None)) {
        return fail(e, CONVERSION_FAILURE, "RFC_CONVERSION_FAILURE", "the field cannot be read");
    }
    let data = match named(container, name, e) {
        Ok(data) => data,
        Err(rc) => return rc,
    };
    let Data::Scalar(_, value) = data else {
        return fail(e, CONVERSION_FAILURE, "RFC_CONVERSION_FAILURE", "not an elementary field");
    };
    let units: Vec<Uc> = value.as_deref().unwrap_or("").encode_utf16().collect();
    *length = units.len() as u32;
    if (room as usize) <= units.len() {
        return fail(e, BUFFER_TOO_SMALL, "RFC_BUFFER_TOO_SMALL", "buffer too small");
    }
    std::ptr::copy_nonoverlapping(units.as_ptr(), buffer, units.len());
    *buffer.add(units.len()) = 0;
    OK
}

fn rtype(data: &Data) -> u32 {
    match data {
        Data::Scalar(rtype, _) => *rtype,
        Data::Record(..) => STRUCTURE,
        Data::Table(..) => TABLE,
    }
}

#[no_mangle]
pub unsafe extern "C" fn RfcGetParameterCount(desc: Handle, count: *mut u32, _: *mut ErrorInfo) -> Rc {
    *count = fields(&mut *desc).map_or(0, |f| f.len()) as u32;
    OK
}

#[no_mangle]
pub unsafe extern "C" fn RfcGetParameterDescByIndex(desc: Handle, i: u32, out: *mut ParameterDesc, e: *mut ErrorInfo) -> Rc {
    let Some(field) = fields(&mut *desc).and_then(|f| f.get(i as usize)) else {
        return fail(e, INVALID_PARAMETER, "RFC_INVALID_PARAMETER", "no such parameter");
    };
    put(&mut (*out).name, &field.name);
    (*out).rtype = rtype(&field.data);
    (*out).direction = field.direction;
    OK
}

#[no_mangle]
pub unsafe extern "C" fn RfcDescribeType(container: Handle, _: *mut ErrorInfo) -> Handle {
    container
}

#[no_mangle]
pub unsafe extern "C" fn RfcGetFieldCount(desc: Handle, count: *mut u32, e: *mut ErrorInfo) -> Rc {
    RfcGetParameterCount(desc, count, e)
}

#[no_mangle]
pub unsafe extern "C" fn RfcGetFieldDescByIndex(desc: Handle, i: u32, out: *mut FieldDesc, e: *mut ErrorInfo) -> Rc {
    let Some(field) = fields(&mut *desc).and_then(|f| f.get(i as usize)) else {
        return fail(e, INVALID_PARAMETER, "RFC_INVALID_PARAMETER", "no such field");
    };
    put(&mut (*out).name, &field.name);
    (*out).rtype = rtype(&field.data);
    OK
}

#[no_mangle]
pub unsafe extern "C" fn RfcGetStructure(container: Handle, name: *const Uc, out: *mut Handle, e: *mut ErrorInfo) -> Rc {
    match named(container, name, e) {
        Ok(data @ Data::Record(..)) => {
            *out = data;
            OK
        }
        Ok(_) => fail(e, CONVERSION_FAILURE, "RFC_CONVERSION_FAILURE", "not a structure"),
        Err(rc) => rc,
    }
}

#[no_mangle]
pub unsafe extern "C" fn RfcGetTable(container: Handle, name: *const Uc, out: *mut Handle, e: *mut ErrorInfo) -> Rc {
    if env("STANDIN_UNREADABLE") == Some(text(name, None)) {
        return fail(e, CONVERSION_FAILURE, "RFC_CONVERSION_FAILURE", "the table cannot be read");
    }
    match named(container, name, e) {
        Ok(data @ Data::Table(..)) => {
            *out = data;
            OK
        }
        Ok(_) => fail(e, CONVERSION_FAILURE, "RFC_CONVERSION_FAILURE", "not a table"),
        Err(rc) => rc,
    }
}

#[no_mangle]
pub unsafe extern "C" fn RfcGetRowCount(table: Handle, count: *mut u32, _: *mut ErrorInfo) -> Rc {
    let Data::Table(_, rows, _) = &*table else { return INVALID_HANDLE };
    *count = rows.len() as u32;
    OK
}

#[no_mangle]
pub unsafe extern "C" fn RfcMoveTo(table: Handle, i: u32, _: *mut ErrorInfo) -> Rc {
    let Data::Table(_, rows, at) = &mut *table else { return INVALID_HANDLE };
    if i as usize >= rows.len() {
        return INVALID_PARAMETER;
    }
    *at = i as usize;
    OK
}

#[no_mangle]
pub unsafe extern "C" fn RfcGetCurrentRow(table: Handle, _: *mut ErrorInfo) -> Handle {
    match &mut *table {
        Data::Table(_, rows, at) => rows.get_mut(*at).map_or(std::ptr::null_mut(), |r| &mut **r),
        _ => std::ptr::null_mut(),
    }
}

fn append(table: &mut Data) -> Option<&mut Data> {
    let Data::Table(row, rows, _) = table else { return None };
    rows.push(Box::new(Data::Record(String::new(), row.clone())));
    rows.last_mut().map(|r| &mut **r)
}

#[no_mangle]
pub unsafe extern "C" fn RfcAppendNewRow(table: Handle, _: *mut ErrorInfo) -> Handle {
    append(&mut *table).map_or(std::ptr::null_mut(), |r| r)
}

/// What the caller has set, as JSON.
fn set_values(data: &Data) -> Option<Value> {
    match data {
        Data::Scalar(_, value) => value.clone().map(Value::String),
        Data::Record(_, fields) => {
            let map: Map<String, Value> = fields.iter().filter_map(|f| Some((f.name.clone(), set_values(&f.data)?))).collect();
            (!map.is_empty()).then_some(Value::Object(map))
        }
        Data::Table(_, rows, _) => (!rows.is_empty()).then(|| rows.iter().map(|r| set_values(r).unwrap_or_else(|| json!({}))).collect()),
    }
}

// ─────────────────────────── what the functions do ───────────────────────────

fn slot<'a>(data: &'a mut Data, name: &str) -> &'a mut Data {
    let field = fields(data).and_then(|f| f.iter_mut().find(|f| f.name == name));
    &mut field.expect("a parameter of the stand-in").data
}
fn set(data: &mut Data, name: &str, value: &str) {
    if let Data::Scalar(_, v) = slot(data, name) {
        *v = Some(value.into());
    }
}
fn refusal(row: &mut Data, message: &str) {
    set(row, "TYPE", "E");
    set(row, "ID", "V1");
    set(row, "NUMBER", "384");
    set(row, "MESSAGE", message);
}

/// What the invoke or the submit that comes does to its connection: `Ok(true)`
/// when it is done and the connection then lost.
unsafe fn faults(conn: usize, what: &str, e: *mut ErrorInfo) -> Result<bool, Rc> {
    usable(conn, e)?;
    let n = noted().iter().filter(|l| l.get("op").is_some()).count() + 1;
    note(json!({"op": what}));
    if env("STANDIN_REFUSE").is_some() {
        return Err(fail(e, ABAP_EXCEPTION, "NO_AUTHORITY", "no authorization for this"));
    }
    Ok(env_n("STANDIN_LOSE_AT") == Some(n))
}
/// The work is done, and SAP takes its time to say so.
unsafe fn after(conn: usize, lose: bool, e: *mut ErrorInfo) -> Rc {
    if let Some(secs) = env_n("STANDIN_SECS") {
        std::thread::sleep(std::time::Duration::from_secs(secs as u64));
    }
    if !lose {
        return OK;
    }
    session(conn, |s| {
        s.pending.clear();
        s.lost = true;
    });
    lost(e)
}

#[no_mangle]
pub unsafe extern "C" fn RfcInvoke(conn: usize, function: Handle, e: *mut ErrorInfo) -> Rc {
    let data = &mut *function;
    let Data::Record(name, _) = data.clone() else { return INVALID_HANDLE };
    let lose = match faults(conn, &name, e) {
        Ok(lose) => lose,
        Err(rc) => return rc,
    };
    let given = set_values(data).unwrap_or_else(|| json!({}));
    note(json!({"call": name, "given": given}));
    let po = given["PO"].as_str().unwrap_or("").to_string();
    match name.as_str() {
        "BAPI_SALESORDER_CREATEFROMDAT2" => {
            session(conn, |s| s.pending.push(format!("order:{po}")));
            set(data, "SALESDOCUMENT", "0000004711");
            let ret = slot(data, "RETURN");
            if po.starts_with("BAD-") {
                refusal(ret, "Sold-to party is unknown");
            } else {
                set(ret, "TYPE", "S");
            }
        }
        "Z_BAPI_TABLE" => {
            session(conn, |s| s.pending.push(format!("z:{po}")));
            if let Some(row) = append(slot(data, "RETURN")) {
                if po.starts_with("BAD-") {
                    refusal(row, "Refused in a table");
                } else {
                    set(row, "TYPE", "S");
                }
            }
        }
        "BAPI_TRANSACTION_COMMIT" => {
            let pending = session(conn, |s| std::mem::take(&mut s.pending)).unwrap_or_default();
            if pending.iter().any(|p| p.ends_with("BADCOMMIT")) {
                refusal(slot(data, "RETURN"), "Update was terminated");
            } else {
                note(json!({"commit": pending, "wait": given["WAIT"]}));
            }
        }
        "BAPI_TRANSACTION_ROLLBACK" => {
            let pending = session(conn, |s| std::mem::take(&mut s.pending)).unwrap_or_default();
            note(json!({"rollback": pending}));
        }
        "STFC_CONNECTION" => set(data, "ECHOTEXT", given["REQUTEXT"].as_str().unwrap_or("")),
        "RFC_FUNCTION_SEARCH" => {
            let start = given["FUNCNAME"].as_str().unwrap_or("").trim_end_matches('*').to_string();
            if "STFC_CONNECTION".starts_with(&start) {
                if let Some(row) = append(slot(data, "FUNCTIONS")) {
                    set(row, "FUNCNAME", "STFC_CONNECTION");
                }
            }
        }
        _ => {}
    }
    after(conn, lose, e)
}

// ─────────────────────────── transactions ───────────────────────────

struct Transaction {
    conn: usize,
    tid: String,
    calls: Vec<Value>,
}

/// The ids SAP holds: received and not confirmed.
fn held() -> HashSet<String> {
    let mut held = HashSet::new();
    for line in noted() {
        if let Some(tid) = line["idoc"].as_str() {
            held.insert(tid.to_string());
        }
        if let Some(tid) = line["confirm"].as_str() {
            held.remove(tid);
        }
    }
    held
}

#[no_mangle]
pub unsafe extern "C" fn RfcGetTransactionID(conn: usize, tid: *mut Uc, e: *mut ErrorInfo) -> Rc {
    if let Err(rc) = usable(conn, e) {
        return rc;
    }
    static MADE: AtomicUsize = AtomicUsize::new(0);
    let new = format!("{:010}{:010}{:04}", std::process::id(), std::time::UNIX_EPOCH.elapsed().map_or(0, |d| d.subsec_nanos()), MADE.fetch_add(1, Ordering::SeqCst));
    put(std::slice::from_raw_parts_mut(tid, 25), &new);
    OK
}

#[no_mangle]
pub unsafe extern "C" fn RfcCreateTransaction(conn: usize, tid: *const Uc, _: *const Uc, e: *mut ErrorInfo) -> *mut u8 {
    if usable(conn, e).is_err() {
        return std::ptr::null_mut();
    }
    Box::into_raw(Box::new(Transaction { conn, tid: text(tid, None), calls: Vec::new() })).cast()
}

#[no_mangle]
pub unsafe extern "C" fn RfcInvokeInTransaction(transaction: *mut u8, function: Handle, _: *mut ErrorInfo) -> Rc {
    let transaction = &mut *transaction.cast::<Transaction>();
    transaction.calls.push(set_values(&*function).unwrap_or_else(|| json!({})));
    OK
}

#[no_mangle]
pub unsafe extern "C" fn RfcSubmitTransaction(transaction: *mut u8, e: *mut ErrorInfo) -> Rc {
    let transaction = &*transaction.cast::<Transaction>();
    let lose = match faults(transaction.conn, "submit", e) {
        Ok(lose) => lose,
        Err(rc) => return rc,
    };
    if transaction.calls.iter().any(|c| c.to_string().contains("REFUSE-ME")) {
        return fail(e, ABAP_EXCEPTION, "NO_AUTHORITY", "no authorization for this");
    }
    let new = !held().contains(&transaction.tid);
    note(json!({"submit": transaction.tid, "new": new}));
    if new {
        note(json!({"idoc": transaction.tid, "given": transaction.calls}));
    }
    after(transaction.conn, lose, e)
}

#[no_mangle]
pub unsafe extern "C" fn RfcConfirmTransaction(transaction: *mut u8, e: *mut ErrorInfo) -> Rc {
    let transaction = &*transaction.cast::<Transaction>();
    if let Err(rc) = usable(transaction.conn, e) {
        return rc;
    }
    note(json!({"confirm": transaction.tid}));
    OK
}

#[no_mangle]
pub unsafe extern "C" fn RfcConfirmTransactionID(conn: usize, tid: *const Uc, e: *mut ErrorInfo) -> Rc {
    if let Err(rc) = usable(conn, e) {
        return rc;
    }
    note(json!({"confirm": text(tid, None)}));
    OK
}

#[no_mangle]
pub unsafe extern "C" fn RfcDestroyTransaction(transaction: *mut u8, _: *mut ErrorInfo) -> Rc {
    drop(Box::from_raw(transaction.cast::<Transaction>()));
    OK
}

// ─────────────────────────── SAP calls us ───────────────────────────

type ServerFn = unsafe extern "C" fn(usize, Handle, *mut ErrorInfo) -> Rc;
static HANDLERS: Mutex<Vec<(String, ServerFn)>> = Mutex::new(Vec::new());
static GIVEN: Mutex<Option<HashSet<String>>> = Mutex::new(None);
/// The transaction id of the call a server function is in.
static CALL_TID: Mutex<String> = Mutex::new(String::new());
/// The server's connection handle, apart from the sessions.
const SERVER: usize = usize::MAX;

#[no_mangle]
pub unsafe extern "C" fn RfcRegisterServer(params: *const ConnParam, n: u32, _: *mut ErrorInfo) -> usize {
    let given: Map<String, Value> = (0..n as usize)
        .map(|i| (text((*params.add(i)).name, None), text((*params.add(i)).value, None).into()))
        .collect();
    note(json!({"registered": given, "pid": std::process::id()}));
    SERVER
}

#[no_mangle]
pub unsafe extern "C" fn RfcInstallServerFunction(_: *const Uc, desc: Handle, handler: ServerFn, _: *mut ErrorInfo) -> Rc {
    if let Data::Record(name, _) = &*desc {
        HANDLERS.lock().unwrap().push((name.clone(), handler));
    }
    OK
}

#[no_mangle]
pub unsafe extern "C" fn RfcDescribeFunction(function: Handle, e: *mut ErrorInfo) -> Handle {
    if env("STANDIN_NO_METADATA").is_some() {
        fail(e, INVALID_HANDLE, "RFC_INVALID_HANDLE", "no description of this function");
        return std::ptr::null_mut();
    }
    function
}

#[no_mangle]
pub unsafe extern "C" fn RfcGetFunctionName(desc: Handle, name: *mut Uc, _: *mut ErrorInfo) -> Rc {
    let Data::Record(of, _) = &*desc else { return INVALID_HANDLE };
    put(std::slice::from_raw_parts_mut(name, 31), of);
    OK
}

/// `RFC_SERVER_CONTEXT`, as far as the connector reads it.
#[repr(C)]
pub struct ServerContext {
    call_type: u32,
    tid: [Uc; 25],
}

#[no_mangle]
pub unsafe extern "C" fn RfcGetServerContext(_: usize, context: *mut ServerContext, _: *mut ErrorInfo) -> Rc {
    let tid = CALL_TID.lock().unwrap();
    (*context).call_type = u32::from(!tid.is_empty());
    put(&mut (*context).tid, &tid);
    OK
}

/// A row, a structure or a field of a call that SAP makes, from the file.
fn fill(data: &mut Data, value: &Value) {
    match (data, value) {
        (Data::Scalar(_, slot), Value::String(s)) => *slot = Some(s.clone()),
        (record @ Data::Record(..), Value::Object(map)) => {
            for (name, value) in map {
                fill(slot(record, name), value);
            }
        }
        (table @ Data::Table(..), Value::Array(rows)) => {
            for row in rows {
                fill(append(table).expect("a table"), row);
            }
        }
        _ => {}
    }
}

#[no_mangle]
pub unsafe extern "C" fn RfcListenAndDispatch(_: usize, _: i32, e: *mut ErrorInfo) -> Rc {
    // how often each call was answered, and whether one answer was 0
    let mut answered: HashMap<String, (usize, bool)> = HashMap::new();
    for l in noted() {
        if let Some(id) = l["answered"].as_str() {
            let (tries, passed) = answered.entry(id.to_string()).or_default();
            *tries += 1;
            *passed |= l["rc"] == 0;
        }
    }
    let calls = std::fs::read_to_string(dir_path("calls")).unwrap_or_default();
    let next = {
        let mut given = GIVEN.lock().unwrap();
        let given = given.get_or_insert_with(HashSet::new);
        let id = |c: &Value| c["id"].as_str().unwrap_or("").to_string();
        // one that failed comes after those that were not tried yet
        let next = calls
            .lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .filter(|c| !given.contains(&id(c)))
            .map(|c| (answered.get(&id(&c)).copied().unwrap_or_default(), c))
            .filter(|((_, passed), _)| !passed)
            .min_by_key(|((tries, _), _)| *tries)
            .map(|(_, c)| c);
        next.inspect(|c| {
            given.insert(id(c));
        })
    };
    let Some(call) = next else {
        if let Some(rc) = env_n("STANDIN_LISTEN") {
            return fail(e, rc as Rc, "STANDIN_LISTEN", "listening failed");
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
        return RETRY;
    };
    let name = call["func"].as_str().unwrap_or("IDOC_INBOUND_ASYNCHRONOUS");
    let handler = HANDLERS.lock().unwrap().iter().find(|(n, _)| n == name).map(|(_, h)| *h);
    let (Some(handler), Some(mut data)) = (handler, function(name)) else {
        return fail(e, 17, "RFC_NOT_FOUND", "no handler");
    };
    for part in ["import", "tables"] {
        if let Some(map) = call[part].as_object() {
            for (name, value) in map {
                fill(slot(&mut data, name), value);
            }
        }
    }
    *CALL_TID.lock().unwrap() = call["tid"].as_str().unwrap_or("").to_string();
    let mut said: ErrorInfo = std::mem::zeroed();
    let rc = handler(SERVER, &mut data, &mut said);
    let end = said.message.iter().position(|&c| c == 0).unwrap_or(said.message.len());
    note(json!({"answered": call["id"], "rc": rc, "message": String::from_utf16_lossy(&said.message[..end])}));
    rc
}
