//! Numbers compute as they are written: in decimal, so that `0.1 + 0.2` is
//! `0.3` and an integer keeps its digits.

use std::cmp::Ordering;

use serde_json::{Number, Value};

use super::BinOp;

/// Every power of ten that a float holds exactly.
const TENS: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20,
    1e21, 1e22,
];

/// Below this, a whole float is one integer and no other (2^53).
const EXACT: u128 = 1 << 53;

/// A float as the language gives it: whole and short of 16 digits, an
/// integer. Null when it is no finite number.
pub fn num(f: f64) -> Value {
    if f.fract() == 0.0 && f.abs() < 9e15 {
        Value::Number(Number::from(f as i64))
    } else {
        Number::from_f64(f).map(Value::Number).unwrap_or(Value::Null)
    }
}

fn int(n: &Number) -> Option<i128> {
    n.as_i64().map(i128::from).or_else(|| n.as_u64().map(i128::from))
}

fn float(n: &Number) -> f64 {
    n.as_f64().unwrap_or(0.0)
}

/// The integer that `n` is, written with a point or not; one past every
/// integer is the last.
pub fn whole(n: &Number) -> Option<i64> {
    n.as_i64().or_else(|| {
        let f = n.as_f64()?;
        (f.fract() == 0.0).then_some(f as i64)
    })
}

/// Whether `n` is an integer with all its digits, written with a point or not.
pub fn is_integer(n: &Number) -> bool {
    !n.is_f64() || num(float(n)).is_i64()
}

/// The integer that a text of digits writes, a sign before them or not, when a
/// number keeps them all.
pub fn integer(text: &str) -> Option<Number> {
    text.parse::<u64>().map(Number::from).or_else(|_| text.parse::<i64>().map(Number::from)).ok()
}

/// The number that a text writes, spaces cut from its ends by the caller, or
/// null: what `num()` gives of a text.
pub fn of_text(text: &str) -> Value {
    match integer(text) {
        Some(n) => Value::Number(n),
        None => text.parse::<f64>().map(num).unwrap_or(Value::Null),
    }
}

/// Why an integer written in a flow does not load.
pub fn too_long(digits: &str) -> String {
    format!("{digits} has more digits than a number keeps: write it as a text")
}

/// Why `-n` written in a flow does not load: the least integer is -2^63.
pub fn minus_refusal(n: &Number) -> Option<String> {
    int(n).filter(|&i| i > 1 << 63).map(|i| too_long(&format!("-{i}")))
}

/// `n` as `m / 10^k`: an integer, or a float of 15 digits or fewer.
fn decimal(n: &Number) -> Option<(i128, u32)> {
    if let Some(i) = int(n) {
        return Some((i, 0));
    }
    let x = n.as_f64()?;
    let mut k = 0;
    while k < TENS.len() {
        let r = (x * TENS[k]).round();
        if r.abs() >= 1e15 {
            break;
        }
        // one division, rounded once: it gives `x` back only if `r` writes it
        if r / TENS[k] == x {
            return Some((r as i128, k as u32));
        }
        k += 1;
    }
    None
}

/// The number that is `m / 10^k`: an integer when it is whole and fits one,
/// else the nearest float.
fn of_decimal(mut m: i128, mut k: u32) -> Value {
    // the usual case, without the arithmetic of `i128`: one division rounds
    // once, and a whole quotient is an integer
    if k > 0 && (k as usize) < TENS.len() && m.unsigned_abs() < EXACT {
        return num(m as i64 as f64 / TENS[k as usize]);
    }
    while k > 0 && m % 10 == 0 {
        m /= 10;
        k -= 1;
    }
    if k == 0 {
        let whole = i64::try_from(m).map(Value::from).or_else(|_| u64::try_from(m).map(Value::from));
        whole.unwrap_or_else(|_| num(m as f64))
    } else {
        format!("{m}e-{k}").parse().map(num).unwrap_or(Value::Null)
    }
}

/// `a` and `b` over one power of ten.
fn aligned(a: (i128, u32), b: (i128, u32)) -> Option<(i128, i128, u32)> {
    let k = a.1.max(b.1);
    let at = |(m, from): (i128, u32)| if from == k { Some(m) } else { m.checked_mul(10i128.checked_pow(k - from)?) };
    Some((at(a)?, at(b)?, k))
}

/// `a + b`, `-`, `*` or `/`: in decimal when both are one and the result fits, else in binary.
/// A division by zero gives null.
pub fn compute(op: &BinOp, a: &Number, b: &Number) -> Value {
    if matches!(op, BinOp::Div) && float(b) == 0.0 {
        return Value::Null;
    }
    // two integers whose result fits, the other usual case
    let whole = a.as_i64().zip(b.as_i64()).and_then(|(a, b)| match op {
        BinOp::Add => a.checked_add(b),
        BinOp::Sub => a.checked_sub(b),
        BinOp::Mul => a.checked_mul(b),
        _ => None,
    });
    if let Some(whole) = whole {
        return whole.into();
    }
    let exact = decimal(a).zip(decimal(b)).and_then(|(a, b)| match op {
        BinOp::Add => aligned(a, b).and_then(|(a, b, k)| Some(of_decimal(a.checked_add(b)?, k))),
        BinOp::Sub => aligned(a, b).and_then(|(a, b, k)| Some(of_decimal(a.checked_sub(b)?, k))),
        BinOp::Mul => a.0.checked_mul(b.0).map(|m| of_decimal(m, a.1 + b.1)),
        _ => {
            // the two whole numbers of the quotient, and their one division
            let (a, b, _) = aligned(a, b)?;
            if a.unsigned_abs() < EXACT && b.unsigned_abs() < EXACT {
                let q = a as f64 / b as f64;
                return Some(if q.fract() == 0.0 { Value::from(q as i64) } else { num(q) });
            }
            // a whole quotient keeps its digits
            (a % b == 0).then(|| of_decimal(a / b, 0))
        }
    });
    exact.unwrap_or_else(|| {
        let (a, b) = (float(a), float(b));
        num(match op {
            BinOp::Add => a + b,
            BinOp::Sub => a - b,
            BinOp::Mul => a * b,
            _ => a / b,
        })
    })
}

/// `round(x, places)`, half away from zero; `places` below 0 rounds to tens,
/// hundreds.
pub fn round(x: &Number, places: i32) -> Value {
    let Some((m, k)) = decimal(x) else {
        let ten = 10f64.powi(places);
        if ten == 0.0 {
            return Value::from(0);
        }
        let moved = (float(x) * ten).round();
        // a float has no digit past that place
        return num(if moved.abs() >= EXACT as f64 { float(x) } else { moved / ten });
    };
    let dropped = i64::from(k) - i64::from(places);
    if dropped <= 0 {
        return of_decimal(m, k);
    }
    // a power of ten past every i128 leaves nothing
    let Some(p) = u32::try_from(dropped).ok().and_then(|d| 10i128.checked_pow(d)) else {
        return of_decimal(0, 0);
    };
    let rest = (m % p).unsigned_abs();
    let q = m / p + if rest >= p.unsigned_abs() - rest { m.signum() } else { 0 };
    match u32::try_from(places) {
        Ok(places) => of_decimal(q, places),
        // no more than `dropped`, whose power fits
        Err(_) => of_decimal(q * 10i128.pow(places.unsigned_abs()), 0),
    }
}

pub fn neg(n: &Number) -> Value {
    int(n).map_or_else(|| num(-float(n)), |i| of_decimal(-i, 0))
}

pub fn abs(n: &Number) -> Value {
    int(n).map_or_else(|| num(float(n).abs()), |i| of_decimal(i.abs(), 0))
}

/// The order of two numbers, by their values: `0.0` is `0`, and an integer
/// and a float are compared exactly.
pub fn order(a: &Number, b: &Number) -> Option<Ordering> {
    let mixed = |i: i128, f: f64| {
        // `u64::MAX as f64` is 2^64 itself, which `i128` holds
        if f.fract() == 0.0 && f.abs() <= u64::MAX as f64 {
            Some(i.cmp(&(f as i128)))
        } else {
            (i as f64).partial_cmp(&f)
        }
    };
    match (int(a), int(b)) {
        (Some(a), Some(b)) => Some(a.cmp(&b)),
        (Some(a), None) => mixed(a, float(b)),
        (None, Some(b)) => mixed(b, float(a)).map(Ordering::reverse),
        _ => float(a).partial_cmp(&float(b)),
    }
}

/// The text a table is read by, and a key of `seen`: `5` for `5.0`.
pub fn key(n: &Number) -> String {
    let f = float(n);
    if int(n).is_none() && f.fract() == 0.0 && f.abs() <= u64::MAX as f64 {
        (f as i128).to_string()
    } else {
        n.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn n(v: Value) -> Number {
        match v {
            Value::Number(n) => n,
            other => panic!("{other}"),
        }
    }

    #[test]
    fn numbers_compute_as_written() {
        use BinOp::*;
        for (op, a, b, out) in [
            (Add, json!(0.1), json!(0.2), json!(0.3)),
            (Mul, json!(19.99), json!(100), json!(1999)),
            (Sub, json!(1.0), json!(0.9), json!(0.1)),
            (Add, json!(1.5), json!(1.5), json!(3)),
            (Add, json!(1234567890123456789u64), json!(1), json!(1234567890123456790u64)),
            (Add, json!(u64::MAX - 1), json!(1), json!(u64::MAX)),
            (Sub, json!(i64::MIN), json!(0), json!(i64::MIN)),
            (Sub, json!(0), json!(u64::MAX), json!(-(u64::MAX as f64))),
            (Mul, json!(u64::MAX), json!(u64::MAX), json!(u64::MAX as f64 * u64::MAX as f64)),
            (Mul, json!(1e-12), json!(1e-12), json!(1e-24)),
            (Div, json!(0.3), json!(0.1), json!(3)),
            (Div, json!(1), json!(8), json!(0.125)),
            (Div, json!(9007199254740991u64), json!(1), json!(9007199254740991u64)),
            (Div, json!(1), json!(0.0), json!(null)),
            // a whole quotient keeps its digits
            (Div, json!(1234567890123456780u64), json!(10), json!(123456789012345678u64)),
            (Div, json!(-1234567890123456780i64), json!(10), json!(-123456789012345678i64)),
            // a float of 16 or 17 digits computes in binary
            (Add, json!(1.0 / 3.0), json!(0.1), json!(1.0 / 3.0 + 0.1)),
            (Mul, json!(1e300), json!(1e300), json!(null)),
        ] {
            assert_eq!(compute(&op, &n(a.clone()), &n(b.clone())), out, "{a} {b}");
        }
        for (x, places, out) in [
            (json!(1.005), 2, json!(1.01)),
            (json!(-1.005), 2, json!(-1.01)),
            (json!(2.5), 0, json!(3)),
            (json!(-2.5), 0, json!(-3)),
            (json!(1.5), 400, json!(1.5)),
            (json!(1.5), -400, json!(0)),
            // a float of 16 digits or more, and a place past them
            (json!(375.91499999999996), 2, json!(375.92)),
            (json!(1.0 / 3.0), 2, json!(0.33)),
            (json!(1.0 / 3.0), 20, json!(1.0 / 3.0)),
            (json!(1.0 / 3.0), 309, json!(1.0 / 3.0)),
            (json!(1.0 / 3.0), -400, json!(0)),
            (json!(123456789012345.67), 2, json!(123456789012345.67)),
            (json!(1250), -2, json!(1300)),
            (json!(50), -2, json!(100)),
            (json!(1234567890123456789u64), 0, json!(1234567890123456789u64)),
            (json!(1234567890123456789u64), -3, json!(1234567890123457000u64)),
            (json!(1.0 / 3.0), 2, json!(0.33)),
        ] {
            assert_eq!(round(&n(x.clone()), places), out, "round({x}, {places})");
        }
        assert_eq!(neg(&n(json!(9223372036854775808u64))), json!(i64::MIN));
        assert_eq!(abs(&n(json!(i64::MIN))), json!(9223372036854775808u64));
        assert_eq!(abs(&n(json!(-1.5))), json!(1.5));
        for (a, b, out) in [
            (json!(0.0), json!(0), Ordering::Equal),
            (json!(1234567890123456789u64), json!(1234567890123456788u64), Ordering::Greater),
            (json!(9007199254740993u64), json!(9007199254740992.0), Ordering::Greater),
            (json!(9007199254740992.0), json!(9007199254740993u64), Ordering::Less),
            (json!(u64::MAX), json!(u64::MAX as f64), Ordering::Less),
            (json!(-1), json!(-0.5), Ordering::Less),
        ] {
            assert_eq!(order(&n(a.clone()), &n(b.clone())), Some(out), "{a} {b}");
        }
        for (x, text) in [
            (json!(404), "404"),
            (json!(404.0), "404"),
            (json!(-0.0), "0"),
            (json!(1e16), "10000000000000000"),
            (json!(1.5), "1.5"),
            (json!(1e300), "1e+300"),
        ] {
            assert_eq!(key(&n(x)), text);
        }
        assert_eq!(integer("-9223372036854775808"), Some(i64::MIN.into()));
        assert_eq!(integer("18446744073709551615"), Some(u64::MAX.into()));
        assert_eq!(integer("18446744073709551616"), None);
        assert_eq!(integer("-9223372036854775809"), None);
        assert_eq!(integer("1.0"), None);
    }

    /// Decimals and integers at random, half of them short and half wide:
    /// each result is what the text of the exact result reads as.
    #[test]
    fn a_million_pairs() {
        // four seeds side by side, for a debug build to be done in seconds
        let left_out: u32 = std::thread::scope(|threads| {
            let drawn: Vec<_> = (1..=4).map(|seed| threads.spawn(move || pairs(seed, 250_000))).collect();
            drawn.into_iter().map(|t| t.join().unwrap()).sum()
        });
        assert!(left_out < 100_000, "{left_out}");
    }

    /// The number that the exact `m / 10^k` is read as.
    fn read(m: i128, k: u32) -> Value {
        let ten = 10i128.pow(k);
        if m % ten != 0 {
            return num(format!("{m}e-{k}").parse().unwrap());
        }
        let q = m / ten;
        match (i64::try_from(q), u64::try_from(q)) {
            (Ok(i), _) => json!(i),
            (_, Ok(u)) => json!(u),
            _ => num(q.to_string().parse().unwrap()),
        }
    }

    /// Checks `count` pairs, and says how many had no exact result to check.
    fn pairs(seed: u64, count: u32) -> u32 {
        let mut state = seed.wrapping_mul(0x9e3779b97f4a7c15);
        let mut random = move |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        let mut draw = |wide: bool| {
            let (digits, places) = if wide { (15, 13) } else { (7, 7) };
            // one wide operand in four is a long integer
            let long = wide && random(4) == 0;
            let k = if long { 0 } else { random(places) as u32 };
            let size = if long { 16 + random(4) as u32 } else { 1 + random(digits) as u32 };
            let least = if long { 10u64.pow(size - 1) } else { 0 };
            let m = i128::from(least + random(10u64.pow(size) - least));
            let m = if random(2) == 0 && m <= i128::from(i64::MAX) { -m } else { m };
            let x = match (k, i64::try_from(m)) {
                (0, Ok(i)) => n(json!(i)),
                (0, Err(_)) => n(json!(m as u64)),
                _ => n(json!(m as f64 / TENS[k as usize])),
            };
            (x, m, k)
        };
        let mut left_out = 0;
        for i in 0..count {
            let ((a, am, ak), (b, bm, bk)) = (draw(i % 2 == 1), draw(i % 2 == 1));
            assert_eq!(compute(&BinOp::Sub, &a, &a), json!(0), "{a}");
            assert_eq!(order(&a, &a), Some(Ordering::Equal), "{a}");
            let k = ak.max(bk);
            let at = |m: i128, from: u32| m.checked_mul(10i128.checked_pow(k - from)?);
            let exact = || {
                let (x, y) = (at(am, ak)?, at(bm, bk)?);
                Some((x, y, x.checked_add(y)?, x.checked_sub(y)?, am.checked_mul(bm)?))
            };
            let (Some((x, y, sum, difference, product)), Some(_), Some(_)) = (exact(), decimal(&a), decimal(&b)) else {
                left_out += 1;
                continue;
            };
            assert_eq!(compute(&BinOp::Add, &a, &b), read(sum, k), "{a} + {b}");
            assert_eq!(compute(&BinOp::Sub, &a, &b), read(difference, k), "{a} - {b}");
            assert_eq!(compute(&BinOp::Mul, &a, &b), read(product, ak + bk), "{a} * {b}");
            assert_eq!(order(&a, &b), Some(x.cmp(&y)), "{a} {b}");
            if y != 0 && x.unsigned_abs() < EXACT && y.unsigned_abs() < EXACT {
                let q = x as f64 / y as f64;
                let q = if q.fract() == 0.0 { json!(q as i64) } else { num(q) };
                assert_eq!(compute(&BinOp::Div, &a, &b), q, "{a} / {b}");
            }
        }
        left_out
    }
}
