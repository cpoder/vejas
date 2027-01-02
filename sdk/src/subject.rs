//! The subjects of a runtime: what a unit reads and what it sends is under
//! `<root>.`, the subjects the bus stream holds, and nowhere else.

/// The longest subject, in bytes.
pub const MAX_BYTES: usize = 1024;

/// This deployment's root ([`names::here`](crate::names::here)).
pub fn root() -> &'static str {
    &crate::names::here().root
}

/// Whether `subject` can be published on: `<root>.` and one token or more,
/// none empty, `*` or `>`, no white space nor control character, 1,024 bytes
/// at most. The error says which of these, after the start of the subject.
pub fn own(root: &str, subject: &str) -> Result<(), String> {
    check(root, subject, false)
}

/// The same for a filter that is read: `*` as a whole token and `>` as the
/// last one are allowed.
pub fn reads(root: &str, filter: &str) -> Result<(), String> {
    check(root, filter, true)
}

/// Whether a subject whose first characters are `start`, the rest not known
/// yet, can be published on: what is there already is under the root and keeps
/// the rule of [`own`]. Its last token may go on.
pub fn may_begin(root: &str, start: &str) -> Result<(), String> {
    if format!("{root}.").starts_with(start) {
        return Ok(());
    }
    wrong(root, &format!("{start}x"), false).map_or(Ok(()), |why| Err(refused(start, &why)))
}

/// A subject as an error shows it: its first 80 characters.
pub fn shown(subject: &str) -> String {
    let cut = subject.char_indices().nth(80).map_or(subject.len(), |(at, _)| at);
    format!("{:?}", &subject[..cut])
}

/// Whether every subject that `other` matches is one that `filter` matches.
pub fn covers(filter: &str, other: &str) -> bool {
    let mut other = other.split('.');
    for token in filter.split('.') {
        match (token, other.next()) {
            (_, None) => return false,
            (">", _) => return true,
            ("*", Some(theirs)) if theirs != ">" => {}
            (token, Some(theirs)) if token == theirs => {}
            _ => return false,
        }
    }
    other.next().is_none()
}

/// The filter of the subjects that both filters match, when there are any.
pub fn meet(a: &str, b: &str) -> Option<String> {
    let (mut a, mut b) = (a.split('.'), b.split('.'));
    let mut both = Vec::new();
    loop {
        match (a.next(), b.next()) {
            (None, None) => break,
            (Some(">"), Some(token)) => {
                both.push(token);
                both.extend(b);
                break;
            }
            (Some(token), Some(">")) => {
                both.push(token);
                both.extend(a);
                break;
            }
            (Some(a), Some(b)) if a == b || b == "*" => both.push(a),
            (Some("*"), Some(b)) => both.push(b),
            _ => return None,
        }
    }
    Some(both.join("."))
}

fn refused(subject: &str, why: &str) -> String {
    format!("{}: {why}", shown(subject))
}

fn outside(root: &str) -> String {
    format!("a subject begins with {root}. (VEJAS_SUBJECT_ROOT)")
}

fn check(root: &str, subject: &str, wildcards: bool) -> Result<(), String> {
    wrong(root, subject, wildcards).map_or(Ok(()), |why| Err(refused(subject, &why)))
}

/// What keeps `subject` from being one, if anything does.
fn wrong(root: &str, subject: &str, wildcards: bool) -> Option<String> {
    let no = |why: &str| Some(why.to_string());
    if subject.len() > MAX_BYTES {
        return no("a subject is 1024 bytes at most");
    }
    if subject.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return no("a subject holds no white space nor control character");
    }
    let Some(rest) = subject.strip_prefix(root).and_then(|rest| rest.strip_prefix('.')) else {
        return no(&outside(root));
    };
    let mut tokens = rest.split('.').peekable();
    while let Some(token) = tokens.next() {
        match token {
            "" => return no("a subject has no empty token"),
            "*" | ">" if !wildcards => return no("`*` and `>` are for reading, not for publishing"),
            ">" if tokens.peek().is_some() => return no("`>` is the last token"),
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_two_filters_both_match() {
        let rows = [
            ("vx.in.a", "vx.in.a", Some("vx.in.a")),
            ("vx.in.a", "vx.in.*", Some("vx.in.a")),
            ("vx.*.a", "vx.b.*", Some("vx.b.a")),
            ("vx.*", "vx.*", Some("vx.*")),
            ("vx.>", "vx.in.*", Some("vx.in.*")),
            ("vx.>", "vx.a.>", Some("vx.a.>")),
            ("vx.*.b", "vx.a.>", Some("vx.a.b")),
            ("vx.in.a", "vx.in.b", None),
            ("vx.a", "vx.a.b", None),
            ("vx.a.>", "vx.a", None),
            ("vx.*", "vx.a.b", None),
        ];
        for (a, b, both) in rows {
            for (a, b) in [(a, b), (b, a)] {
                assert_eq!(meet(a, b).as_deref(), both, "{a} {b}");
                assert!(both.is_none_or(|both| covers(a, both) && covers(b, both)), "{a} {b}");
            }
        }
    }

    #[test]
    fn what_is_published_and_what_is_read() {
        let long = format!("vx.{}", "a".repeat(MAX_BYTES - 3));
        let longer = format!("{long}a");
        // the subject, whether it is published on, whether it is read
        let rows: [(&str, bool, bool); 40] = [
            ("vx.a", true, true),
            ("vx.a.b.c", true, true),
            ("vx.orders.eu-west_1", true, true),
            ("vx.commandes.reçues", true, true),
            ("vx.注文.新規", true, true),
            ("vx.a*b", true, true),
            ("vx.a>b", true, true),
            ("vx.$x", true, true),
            ("vx.{x}", true, true),
            (&long, true, true),
            (&longer, false, false),
            ("", false, false),
            ("vx", false, false),
            ("vx.", false, false),
            ("vx..a", false, false),
            ("vx.a.", false, false),
            ("vx.a..b", false, false),
            (".vx.a", false, false),
            ("vxa.b", false, false),
            ("vxdlq.x", false, false),
            ("VX.a", false, false),
            ("orders.out", false, false),
            ("$JS.API.STREAM.PURGE.VEJAS", false, false),
            ("_INBOX.a", false, false),
            (">", false, false),
            ("*.a", false, false),
            ("vx.a b", false, false),
            ("vx.a\tb", false, false),
            ("vx.a\nb", false, false),
            ("vx.a\r\nPUB b 0", false, false),
            ("vx.a\u{0}b", false, false),
            ("vx.a\u{a0}b", false, false),
            ("vx.a\u{2028}b", false, false),
            ("vx.*", false, true),
            ("vx.*.b", false, true),
            ("vx.>", false, true),
            ("vx.a.>", false, true),
            ("vx.*.>", false, true),
            ("vx.>.a", false, false),
            ("vx.a.>.>", false, false),
        ];
        for (subject, published, read) in rows {
            assert_eq!(own("vx", subject).is_ok(), published, "{subject:?}");
            assert_eq!(reads("vx", subject).is_ok(), read, "{subject:?}");
        }
    }

    #[test]
    fn an_error_names_the_rule_and_the_start_of_the_subject() {
        assert_eq!(own("vx", "orders.out").unwrap_err(), "\"orders.out\": a subject begins with vx. (VEJAS_SUBJECT_ROOT)");
        assert_eq!(own("a.b", "a.b.c"), Ok(()));
        let err = own("vx", &"é".repeat(5000)).unwrap_err();
        assert!(err.starts_with(&format!("\"{}\": ", "é".repeat(80))), "{err}");
    }

    #[test]
    fn a_start_that_can_still_be_under_the_root() {
        // the last token is not ended: what follows may make `*` a part of it
        for start in ["", "v", "vx", "vx.", "vx.region.", "vx.region", "vx.*", "vx.a*b."] {
            assert_eq!(may_begin("vx", start), Ok(()), "{start:?}");
        }
        for start in ["orders.", "vxa", "x", "vx.a b.", "vx..", "vx.a..b", "vx.*.", "vx.>.", "vx.a\t"] {
            assert!(may_begin("vx", start).is_err(), "{start:?}");
        }
        let why = "\"vx.a b.\": a subject holds no white space nor control character";
        assert_eq!(may_begin("vx", "vx.a b.").unwrap_err(), why);
    }
}
