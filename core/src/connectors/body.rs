//! `BODY`: a request's body sent as it is, from a JSON string, for a system
//! that does not read JSON (ADR-0054). Nothing is guessed: a value that is not
//! such a string is refused, and the manifest says the content type.

use serde_json::Value;
use vejas_connector::settings::{setting, Kind, Setting};

use super::Config;

pub(super) const BODY: Setting = setting(
    "BODY",
    Kind::OneOf { among: &["text", "base64"], default: None },
    "the body as it is, from a text or from the base64 of its bytes; HEADERS then says the Content-Type",
);

/// The bytes to send for `value`, which is `what` ("the message"), as `way`
/// says: the characters of a text in UTF-8, or the bytes a base64 holds.
pub(super) fn bytes(way: &str, what: &str, value: &Value) -> Result<Vec<u8>, String> {
    let Value::String(text) = value else {
        return Err(format!("BODY is {way:?}, and {what} is {}", kind_of(value)));
    };
    if way == "text" {
        return Ok(text.clone().into_bytes());
    }
    base64::Engine::decode(&base64::engine::general_purpose::STANDARD, text)
        .map_err(|why| format!("BODY is \"base64\", and {what} is no base64: {}", crate::vjs::charsets::no_base64(why)))
}

/// [`bytes`], of a message as the bus has it.
pub(super) fn of_message(way: &str, data: &[u8]) -> Result<Vec<u8>, String> {
    let value: Value = serde_json::from_slice(data)
        .map_err(|_| format!("BODY is {way:?}, and the message is no JSON: leave BODY out to send its bytes as they are"))?;
    bytes(way, "the message", &value)
}

fn kind_of(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "true or false",
        Value::Number(_) => "a number",
        Value::String(_) => "a text",
        Value::Array(_) => "a list",
        Value::Object(_) => "an object",
    }
}

/// What is wrong with a declaration that has `BODY = way` and these `HEADERS`:
/// each by its name, with its text, or None for one that only a run can tell.
pub(super) fn refused(way: &str, headers: &[(&str, Option<&str>)]) -> Result<(), String> {
    let types = || headers.iter().filter(|(name, _)| name.eq_ignore_ascii_case("content-type")).map(|(_, text)| *text);
    if !types().any(|text| text.is_none_or(|text| !text.trim().is_empty())) {
        return Err(format!(
            "BODY is {way:?}: say its Content-Type in HEADERS, for example \
             {{\"Content-Type\": \"text/csv; charset=utf-8\"}}"
        ));
    }
    match types().flatten().find_map(super::answer::other_than_utf8) {
        Some(named) if way == "text" => Err(format!(
            "BODY is \"text\", which is sent in UTF-8, and its Content-Type says charset={named}: \
             say utf-8, or send the bytes with BODY = \"base64\""
        )),
        _ => Ok(()),
    }
}

/// [`refused`], of the settings that a run reads.
pub(super) fn says_its_type(config: &Config) -> Result<(), String> {
    let Some(way) = config.str("BODY") else { return Ok(()) };
    let headers = config.fields("HEADERS");
    let headers: Vec<_> = headers.iter().map(|(name, text)| (name.as_str(), Some(text.as_str()))).collect();
    refused(&way, &headers)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_text_and_a_base64_are_sent_as_they_are() {
        assert_eq!(bytes("text", "the message", &json!("<a>é</a>\n")).unwrap(), "<a>é</a>\n".as_bytes());
        assert_eq!(bytes("base64", "the message", &json!("AP/+")).unwrap(), [0, 255, 254]);
        assert_eq!(of_message("text", br#""a;b\r\n""#).unwrap(), b"a;b\r\n");
        assert_eq!(bytes("text", "the message", &json!("")).unwrap(), b"");
    }

    #[test]
    fn what_cannot_be_sent_as_said_is_refused() {
        for (value, kind) in [(json!({"a": 1}), "an object"), (json!([1]), "a list"), (json!(1), "a number"), (json!(null), "null"), (json!(true), "true or false")] {
            for way in ["text", "base64"] {
                assert_eq!(bytes(way, "the message", &value).unwrap_err(), format!("BODY is \"{way}\", and the message is {kind}"));
            }
        }
        assert_eq!(
            of_message("text", b"id;name").unwrap_err(),
            "BODY is \"text\", and the message is no JSON: leave BODY out to send its bytes as they are"
        );
        for not in ["QQ", "Q Q=", "QQ==\n", "****", "é"] {
            let why = bytes("base64", "the argument body", &json!(not)).unwrap_err();
            assert!(why.starts_with("BODY is \"base64\", and the argument body is no base64: ") && !why.contains(not), "{why}");
        }
    }

    /// One request's head and body, from a system that answers 200.
    fn one_request() -> (String, std::thread::JoinHandle<(String, Vec<u8>)>) {
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/in", listener.local_addr().unwrap());
        let got = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut read = BufReader::new(stream);
            let (mut head, mut length) = (String::new(), 0);
            loop {
                let mut line = String::new();
                read.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                let lower = line.to_ascii_lowercase();
                if let Some(n) = lower.strip_prefix("content-length:") {
                    length = n.trim().parse().unwrap();
                }
                head.push_str(&lower);
            }
            let mut body = vec![0; length];
            read.read_exact(&mut body).unwrap();
            read.get_mut().write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
            (head, body)
        });
        (url, got)
    }

    fn declared(settings: Value) -> Config {
        Config(settings.as_object().cloned().unwrap())
    }

    #[test]
    fn a_service_sends_its_body_as_it_is() {
        for (way, given, sent) in [
            (Some("text"), json!("<a>é</a>"), "<a>é</a>".as_bytes().to_vec()),
            (Some("base64"), json!("aWQ7bm9tCjE76Qo="), b"id;nom\n1;\xe9\n".to_vec()),
            (None, json!("<a/>"), b"\"<a/>\"".to_vec()),
        ] {
            let (url, got) = one_request();
            let mut settings = json!({"URL": url, "METHOD": "POST", "HEADERS": {"Content-Type": "application/xml"}});
            if let Some(way) = way {
                settings["BODY"] = way.into();
            }
            let args = json!({"body": given}).as_object().cloned().unwrap();
            super::super::answer::call("send", "http-rpc", &declared(settings), &args, None).unwrap();
            let (head, body) = got.join().unwrap();
            assert_eq!(body, sent, "{way:?}");
            assert!(head.contains("content-type: application/xml"), "{head}");
        }
    }

    #[test]
    fn a_service_refuses_before_a_request_is_made() {
        let config = declared(json!({"URL": "http://127.0.0.1:9/in", "BODY": "text", "HEADERS": {"Content-Type": "text/csv"}}));
        let args = json!({"body": {"a": 1}}).as_object().cloned().unwrap();
        let failure = super::super::answer::call("send", "http-rpc", &config, &args, None).unwrap_err();
        assert_eq!(failure.error, "send: BODY is \"text\", and the argument body is an object");
        assert!(!failure.left && !failure.retry);
        let shown = super::super::answer::callable("send", "http-rpc", &config, &args).unwrap_err();
        assert_eq!(shown.error, failure.error);
    }

    #[test]
    fn a_declaration_with_a_body_says_its_type() {
        let why = refused("text", &[]).unwrap_err();
        let service = |more: &str| {
            crate::connectors::manifest::check_source(&format!("driver \"http-rpc\"\nURL = \"http://h/\"\n{more}\n"))
        };
        let sink = |more: &str| {
            crate::connectors::manifest::check_source(&format!("driver \"http-out\"\nSUBJECT = \"vx.a\"\nURL = \"http://h/\"\n{more}\n"))
        };
        for declared in [&service as &dyn Fn(&str) -> Result<(), String>, &sink] {
            assert_eq!(declared("BODY = \"text\"").unwrap_err(), why);
            assert_eq!(declared("BODY = \"text\"\nHEADERS = {Accept: \"text/csv\"}").unwrap_err(), why);
            assert_eq!(declared("BODY = \"TEXT\"\nHEADERS = {\"content-type\": \" \"}").unwrap_err(), why);
            assert_eq!(declared("BODY = \"text\"\nHEADERS = {\"content-type\": \"text/csv\"}"), Ok(()));
            assert_eq!(declared("BODY = \"text\"\nHEADERS = {\"Content-Type\": \"text/csv\", Authorization: secret(\"a/b\")}"), Ok(()));
            // what a run computes is the run's to look at
            assert_eq!(declared("h = {\"Content-Type\": \"text/csv\"}\nHEADERS = h\nBODY = \"text\""), Ok(()));
            assert_eq!(declared("HEADERS = {\"Content-Type\": secret(\"a/b\")}\nBODY = \"text\""), Ok(()));
            // a text goes in UTF-8, and its type says no other charset
            let latin = "HEADERS = {\"content-type\": \"text/csv; charset=latin1\"}";
            let other = declared(&format!("BODY = \"Text\"\n{latin}")).unwrap_err();
            assert!(other.ends_with("its Content-Type says charset=latin1: say utf-8, or send the bytes with BODY = \"base64\""), "{other}");
            assert_eq!(declared(&format!("BODY = \"base64\"\n{latin}")), Ok(()));
            assert!(declared("BODY = \"csv\"\nHEADERS = {\"Content-Type\": \"text/csv\"}").unwrap_err().contains("text or base64"));
        }
        let read = |settings: Value| says_its_type(&declared(settings));
        assert_eq!(read(json!({"BODY": "text"})).unwrap_err(), why);
        assert_eq!(read(json!({"BODY": "text", "HEADERS": {"Content-Type": ""}})).unwrap_err(), why);
        assert_eq!(read(json!({"BODY": "text", "HEADERS": {"CONTENT-TYPE": "a/b"}})), Ok(()));
        assert_eq!(read(json!({})), Ok(()));
        let latin = json!({"Content-Type": "text/csv; Charset=\"ISO-8859-1\""});
        assert_eq!(
            read(json!({"BODY": "text", "HEADERS": latin.clone()})).unwrap_err(),
            "BODY is \"text\", which is sent in UTF-8, and its Content-Type says charset=ISO-8859-1: \
             say utf-8, or send the bytes with BODY = \"base64\""
        );
        assert_eq!(read(json!({"BODY": "base64", "HEADERS": latin})), Ok(()));
        assert_eq!(read(json!({"BODY": "text", "HEADERS": {"Content-Type": "text/csv; charset=UTF-8"}})), Ok(()));
    }
}
