pub use self::accepting::{AddressSlot, ByAddress};
pub(crate) use self::accepting::{quiet_more, Backoff, Quiet};
pub use self::body_guard::BodyTooLarge;
pub(crate) use self::body_guard::{Abandon, BodyGuard, DRAIN_GRACE};
pub use self::custom_stream::CustomStream;
pub use self::equal_reader::EqualReader;
pub(crate) use self::equal_reader::{short_body, SHORT_BODY};
pub use self::fused_reader::FusedReader;
pub use self::messages_queue::MessagesQueue;
pub use self::refined_tcp_stream::RefinedTcpStream;
pub(crate) use self::refined_tcp_stream::Clock;
pub(crate) use self::chunked::ChunkedReader;
pub use self::sequential::{SequentialReader, SequentialReaderBuilder};
pub use self::sequential::{SequentialWriter, SequentialWriterBuilder};
pub use self::task_pool::{Slot, TaskPool};

use std::str::FromStr;

mod accepting;
mod body_guard;
mod chunked;
mod custom_stream;
mod equal_reader;
mod fused_reader;
mod messages_queue;
pub(crate) mod refined_tcp_stream;
mod sequential;
mod task_pool;

/// Parses a the value of a header.
/// Suitable for `Accept-*`, `TE`, etc.
///
/// For example with `text/plain, image/png; q=1.5` this function would
/// return `[ ("text/plain", 1.0), ("image/png", 1.5) ]`
///
/// Vejas patch: a `q` that is not a finite number (`NaN`, `inf`) is ignored,
/// as one that does not parse is: the weights it returns are finite.
pub fn parse_header_value(input: &str) -> Vec<(&str, f32)> {
    input
        .split(',')
        .filter_map(|elem| {
            let mut params = elem.split(';');

            let t = params.next()?;

            let mut value = 1.0_f32;

            for p in params {
                if p.trim_start().starts_with("q=") {
                    match f32::from_str(p.trim_start()[2..].trim()) {
                        Ok(val) if val.is_finite() => {
                            value = val;
                            break;
                        }
                        _ => {}
                    }
                }
            }

            Some((t.trim(), value))
        })
        .collect()
}

#[cfg(test)]
mod test {
    #[test]
    #[allow(clippy::float_cmp)]
    fn test_parse_header() {
        let result = super::parse_header_value("text/html, text/plain; q=1.5 , image/png ; q=2.0");

        assert_eq!(result.len(), 3);
        assert_eq!(result[0].0, "text/html");
        assert_eq!(result[0].1, 1.0);
        assert_eq!(result[1].0, "text/plain");
        assert_eq!(result[1].1, 1.5);
        assert_eq!(result[2].0, "image/png");
        assert_eq!(result[2].1, 2.0);
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn a_weight_that_is_not_a_finite_number_is_ignored() {
        let result = super::parse_header_value("a;q=NaN, b;q=nan, c;q=inf, d;q=-inf, e;q=0.5");
        let weights: Vec<f32> = result.iter().map(|(_, q)| *q).collect();
        assert_eq!(weights, [1.0, 1.0, 1.0, 1.0, 0.5]);
    }
}
