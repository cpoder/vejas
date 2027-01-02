//! A number written by a pattern: `#,##0.00`, `000000` (ADR-0053). The digits
//! are those of the number that `round` gives of it.

use serde_json::{Number, Value};

use super::numbers;
use super::times::PATTERN_MAX;

/// A pattern of a number, read and looked at.
#[derive(Debug, PartialEq)]
pub struct Digits {
    /// The digits always written before the point.
    least: usize,
    /// The digits always written after it, and those at most.
    decimals: (usize, usize),
    grouped: bool,
}

const REFUSED: &str = "it is no pattern of a number: `#` then `0` for the digits, `,` that groups them by three as in \
                       `#,##0`, `.` before the decimals, `0` then `#`, and nothing else";

/// `first` any number of times, then `then` any number of times: how many of
/// each.
fn two_runs(text: &str, first: char, then: char) -> Option<(usize, usize)> {
    let head = text.len() - text.trim_start_matches(first).len();
    let tail = &text[head..];
    tail.chars().all(|c| c == then).then_some((head, tail.len()))
}

/// Every digit of a number as it is written, with no exponent.
pub(super) fn every_digit(n: &Number) -> String {
    match n.as_f64() {
        Some(f) if n.is_f64() => f.to_string(),
        _ => n.to_string(),
    }
}

impl Digits {
    pub fn new(pattern: &str) -> Result<Digits, String> {
        if pattern.len() > PATTERN_MAX {
            return Err(format!("a pattern has {PATTERN_MAX} characters at most"));
        }
        let (whole, fraction) = match pattern.split_once('.') {
            Some((whole, fraction)) if !fraction.is_empty() => (whole, fraction),
            Some(_) => return Err(REFUSED.into()),
            None => (pattern, ""),
        };
        let mut groups = whole.split(',');
        let first = groups.next().unwrap_or("");
        let rest: Vec<&str> = groups.collect();
        let grouped = !rest.is_empty();
        // a `,` anywhere else is a decimal comma, or a grouping that would not
        // be the one written
        if grouped && (first.is_empty() || first.len() > 3 || rest.iter().any(|g| g.len() != 3)) {
            return Err(REFUSED.into());
        }
        let digits: String = std::iter::once(first).chain(rest).collect();
        let (some, least) = two_runs(&digits, '#', '0').ok_or(REFUSED)?;
        let (zeros, more) = two_runs(fraction, '0', '#').ok_or(REFUSED)?;
        if some + least + zeros + more == 0 {
            return Err(REFUSED.into());
        }
        Ok(Digits { least, decimals: (zeros, zeros + more), grouped })
    }

    /// `n` rounded as `round` does, then written by the pattern: at most some
    /// 500 characters.
    pub fn write(&self, n: &Number) -> String {
        let text = match numbers::round(n, self.decimals.1 as i32) {
            Value::Number(rounded) => every_digit(&rounded),
            _ => every_digit(n),
        };
        let (negative, text) = match text.strip_prefix('-') {
            Some(text) => (true, text),
            None => (false, text.as_str()),
        };
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        let (least, most) = self.decimals;
        let mut digits: Vec<u8> = whole.bytes().chain(fraction.bytes().chain(std::iter::repeat(b'0')).take(most)).collect();
        // half away from zero, on the first digit left out
        if fraction.as_bytes().get(most).is_some_and(|&d| d >= b'5') {
            let mut at = digits.len();
            loop {
                if at == 0 {
                    digits.insert(0, b'1');
                    break;
                }
                at -= 1;
                if digits[at] == b'9' {
                    digits[at] = b'0';
                } else {
                    digits[at] += 1;
                    break;
                }
            }
        }
        let point = digits.len() - most;
        let (whole, fraction) = digits.split_at(point);
        let mut kept = fraction.len();
        while kept > least && fraction[kept - 1] == b'0' {
            kept -= 1;
        }
        let first = whole.iter().position(|&d| d != b'0').unwrap_or(whole.len());
        let significant = &whole[first..];
        let mut head: Vec<u8> = vec![b'0'; self.least.saturating_sub(significant.len())];
        head.extend_from_slice(significant);
        // nothing at all would be no number
        if head.is_empty() && kept == 0 {
            head.push(b'0');
        }
        let mut out = String::new();
        // no sign on what rounds to nothing
        if negative && digits.iter().any(|&d| d != b'0') {
            out.push('-');
        }
        for (i, d) in head.iter().enumerate() {
            if self.grouped && i > 0 && (head.len() - i) % 3 == 0 {
                out.push(',');
            }
            out.push(char::from(*d));
        }
        if kept > 0 {
            out.push('.');
            out.extend(fraction[..kept].iter().map(|&d| char::from(d)));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn written(n: serde_json::Value, pattern: &str) -> String {
        let serde_json::Value::Number(n) = n else { panic!("{n} is no number") };
        Digits::new(pattern).unwrap().write(&n)
    }

    #[test]
    fn a_number_is_written_as_its_pattern_says() {
        use serde_json::json;
        for (n, pattern, want) in [
            (json!(12.5), "0.00", "12.50"),
            (json!(42), "000000", "000042"),
            (json!(1234567.891), "#,##0.00", "1,234,567.89"),
            (json!(1000), "#,##0", "1,000"),
            (json!(100), "#,##0", "100"),
            (json!(7), "0,000", "0,007"),
            (json!(1234567), "##,###,###", "1,234,567"),
            (json!(1234567), "000", "1234567"),
            (json!(0.5), "0.##", "0.5"),
            (json!(2), "0.##", "2"),
            (json!(0), "#", "0"),
            (json!(0), "#.##", "0"),
            (json!(0.5), "#.##", ".5"),
            (json!(0.125), "0.00", "0.13"),
            (json!(-0.125), "0.00", "-0.13"),
            (json!(1.005), "0.00", "1.01"),
            (json!(0.015), "0.00", "0.02"),
            (json!(0.014999), "0.00", "0.01"),
            // what sums of amounts come to in binary: as `round` gives them
            (json!(375.91499999999996), "0.00", "375.92"),
            (json!(0.11499999999999999), "0.00", "0.12"),
            (json!(0.11499999999999999), "0.00##", "0.115"),
            (json!(5331299782347.975), "#,##0.00", "5,331,299,782,347.97"),
            (json!(1.0 / 3.0), "0.################", "0.3333333333333333"),
            (json!(9.999), "0.00", "10.00"),
            (json!(-9.999), "0.00", "-10.00"),
            (json!(999999.5), "#,##0", "1,000,000"),
            (json!(-0.001), "0.00", "0.00"),
            (json!(-0.005), "0.00", "-0.01"),
            (json!(-0.0), "0.0", "0.0"),
            (json!(-42), "000000", "-000042"),
            (json!(0.1 + 0.2), "0.00", "0.30"),
            (json!(u64::MAX), "#,##0", "18,446,744,073,709,551,615"),
            (json!(i64::MIN), "0", "-9223372036854775808"),
            (json!(1e21), "0", "1000000000000000000000"),
            (json!(1.5e-7), "0.00000000", "0.00000015"),
            (json!(1.5e-7), "0.00", "0.00"),
        ] {
            assert_eq!(written(n.clone(), pattern), want, "{n} by {pattern}");
        }
        assert_eq!(written(json!(1e300), "0").len(), 301);
    }

    #[test]
    fn what_is_no_pattern_of_a_number_is_refused() {
        for pattern in [
            "", ".", "0.", "0,00", "#,#0", ",000", "#,", "0000,000", "#.0,0", "0#", "0.#0", "$0.00", "0.00 EUR", "-0",
            "abc", "0.0.0",
        ] {
            assert_eq!(Digits::new(pattern).unwrap_err(), REFUSED, "{pattern:?}");
        }
        assert_eq!(Digits::new(&"0".repeat(101)).unwrap_err(), "a pattern has 100 characters at most");
        assert!(Digits::new(&"0".repeat(100)).is_ok());
    }
}
