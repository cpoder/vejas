use std::io::Read;
use std::io::Result as IoResult;
use std::io::{Error as IoError, ErrorKind};
use std::sync::mpsc::channel;
use std::sync::mpsc::{Receiver, Sender};
use std::sync::Mutex;

use super::{quiet_more, Quiet};

/// Vejas patch: what is said of a body that stops short of its length.
pub(crate) const SHORT_BODY: &str = "the body ended before its Content-Length";

/// Vejas patch: the error of such a body, and its line on the log (at most
/// one every 10 s, with how many were not logged).
pub(crate) fn short_body() -> IoError {
    // the connections' threads share the count of the lines held back
    static QUIET: Mutex<Quiet> = Mutex::new(Quiet::new());
    if let Some(more) = QUIET.lock().unwrap_or_else(|e| e.into_inner()).due() {
        log::warn!("a request was cut short: {}{}", SHORT_BODY, quiet_more(more));
    }
    IoError::new(ErrorKind::UnexpectedEof, SHORT_BODY)
}

/// A `Reader` that reads exactly the number of bytes from a sub-reader.
///
/// If the limit is reached, it returns EOF. (Vejas patch: the destructor no
/// longer reads the remaining bytes; see `BodyGuard`.)
pub struct EqualReader<R>
where
    R: Read,
{
    reader: R,
    size: usize,
    /// Vejas patch: the body was found short, and that was said.
    short: bool,
    #[allow(dead_code)] // Vejas patch: was sent to by the drain on drop
    last_read_signal: Sender<IoResult<()>>,
}

impl<R> EqualReader<R>
where
    R: Read,
{
    pub fn new(reader: R, size: usize) -> (EqualReader<R>, Receiver<IoResult<()>>) {
        let (tx, rx) = channel();

        let r = EqualReader {
            reader,
            size,
            short: false,
            last_read_signal: tx,
        };

        (r, rx)
    }
}

impl<R> Read for EqualReader<R>
where
    R: Read,
{
    fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
        if self.size == 0 {
            return Ok(0);
        }

        let buf = if buf.len() < self.size {
            buf
        } else {
            &mut buf[..self.size]
        };

        match self.reader.read(buf) {
            // Vejas patch: an end of the stream before the declared length is
            // not the end of the body
            Ok(0) if !buf.is_empty() => Err(if std::mem::replace(&mut self.short, true) {
                IoError::new(ErrorKind::UnexpectedEof, SHORT_BODY)
            } else {
                short_body()
            }),
            Ok(len) => {
                self.size -= len;
                Ok(len)
            }
            err @ Err(_) => err,
        }
    }
}

// Vejas patch: no `Drop` here. Upstream drained the unread rest of the body
// on drop with one allocation of the whole declared length, and with no bound
// in time. The drain is in `BodyGuard` (body_guard.rs), which wraps every
// `EqualReader` a request reads from, and is bounded in size and time.

#[cfg(test)]
mod tests {
    use super::EqualReader;
    use std::io::Read;

    #[test]
    fn test_limit() {
        use std::io::Cursor;

        let mut org_reader = Cursor::new("hello world".to_string().into_bytes());

        {
            let (mut equal_reader, _) = EqualReader::new(org_reader.by_ref(), 5);

            let mut string = String::new();
            equal_reader.read_to_string(&mut string).unwrap();
            assert_eq!(string, "hello");
        }

        let mut string = String::new();
        org_reader.read_to_string(&mut string).unwrap();
        assert_eq!(string, " world");
    }

    #[test]
    fn a_stream_that_ends_before_the_length_is_an_error() {
        use std::io::{Cursor, ErrorKind};

        let (mut reader, _) = EqualReader::new(Cursor::new(b"half".to_vec()), 8);
        let mut body = Vec::new();
        for _ in 0..2 {
            let e = reader.read_to_end(&mut body).unwrap_err();
            assert_eq!(e.kind(), ErrorKind::UnexpectedEof);
            assert_eq!(e.to_string(), super::SHORT_BODY);
        }
        assert_eq!(body, b"half");
    }

    #[test]
    fn test_not_enough() {
        use std::io::Cursor;

        let mut org_reader = Cursor::new("hello world".to_string().into_bytes());

        {
            let (mut equal_reader, _) = EqualReader::new(org_reader.by_ref(), 5);

            let mut vec = [0];
            equal_reader.read_exact(&mut vec).unwrap();
            assert_eq!(vec[0], b'h');
        }

        // Vejas patch: dropping it no longer drains (BodyGuard does).
        let mut string = String::new();
        org_reader.read_to_string(&mut string).unwrap();
        assert_eq!(string, "ello world");
    }
}
