//! The lines a command prints, read as bytes and with a bound: a line is
//! whatever ends at a `\n`, text or not, and one over the bound is read and
//! let go as it comes, never held whole.

use std::io::{self, BufRead, BufReader, Read};
use std::sync::mpsc::{sync_channel, Receiver};
use std::thread;

/// What is kept of a line over the bound, to name it by.
const START: usize = 4096;
/// How many lines are read ahead of the source. Past them the reader waits,
/// the pipe fills and the command waits with it.
const AHEAD: usize = 16;

#[derive(Debug, PartialEq)]
pub(super) enum Line {
    /// The line, without its `\n`.
    Whole(Vec<u8>),
    /// A line over the bound: its size and its first bytes.
    Long { size: usize, start: Vec<u8> },
}

/// The next line of `from`, None at its end. A last line with no `\n` is a
/// line.
pub(super) fn next(from: &mut impl BufRead, most: usize) -> io::Result<Option<Line>> {
    let (mut line, mut size) = (Vec::new(), 0usize);
    loop {
        let read = match from.fill_buf() {
            Ok(read) => read,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if read.is_empty() {
            if size == 0 {
                return Ok(None);
            }
            break;
        }
        let end = read.iter().position(|&b| b == b'\n');
        let part = &read[..end.unwrap_or(read.len())];
        size = size.saturating_add(part.len());
        // one byte past the bound at most, which says that the line is over it
        let keep = part.len().min(most.saturating_add(1).saturating_sub(line.len()));
        line.extend_from_slice(&part[..keep]);
        let used = part.len() + usize::from(end.is_some());
        from.consume(used);
        if end.is_some() {
            break;
        }
    }
    if size <= most {
        return Ok(Some(Line::Whole(line)));
    }
    line.truncate(START);
    line.shrink_to_fit();
    Ok(Some(Line::Long { size, start: line }))
}

/// The lines of `from`, read by a thread of its own so that the source can
/// look at its stop flag while the command says nothing. The thread ends with
/// the output, or at the first line after the receiver is dropped.
pub(super) fn read_ahead(from: impl Read + Send + 'static, who: String, most: usize) -> Receiver<Line> {
    let (send, lines) = sync_channel(AHEAD);
    thread::spawn(move || {
        let mut from = BufReader::new(from);
        loop {
            match next(&mut from, most) {
                Ok(Some(line)) => {
                    if send.send(line).is_err() {
                        return;
                    }
                }
                Ok(None) => return,
                Err(e) => return eprintln!("[{who}] the command's output cannot be read: {e}"),
            }
        }
    });
    lines
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::time::Duration;

    use super::*;

    fn all(from: impl Read, most: usize) -> Vec<Line> {
        // a small buffer, so that a line comes in several parts
        let mut from = BufReader::with_capacity(3, from);
        std::iter::from_fn(|| next(&mut from, most).unwrap()).collect()
    }

    fn whole(line: &[u8]) -> Line {
        Line::Whole(line.to_vec())
    }

    #[test]
    fn a_line_is_what_ends_at_a_newline_whatever_its_bytes() {
        let (mut read, mut write) = std::io::pipe().unwrap();
        let writer = thread::spawn(move || write.write_all(b"one\n\nM\xfcller\r\nlast").unwrap());
        assert_eq!(all(&mut read, 64), [whole(b"one"), whole(b""), whole(b"M\xfcller\r"), whole(b"last")]);
        writer.join().unwrap();
    }

    #[test]
    fn a_line_over_the_bound_is_measured_and_let_go_and_the_next_one_is_read() {
        let (mut read, mut write) = std::io::pipe().unwrap();
        let writer = thread::spawn(move || {
            write.write_all(b"12345678\n123456789\n").unwrap();
            write.write_all(&[b'x'; 100_000]).unwrap();
            write.write_all(b"\nafter\n").unwrap();
        });
        let lines = all(&mut read, 8);
        writer.join().unwrap();
        assert_eq!(lines[0], whole(b"12345678"));
        assert_eq!(lines[1], Line::Long { size: 9, start: b"123456789".to_vec() });
        assert!(matches!(&lines[2], Line::Long { size: 100_000, start } if start.len() == 9), "{:?}", lines[2]);
        assert_eq!(lines[3], whole(b"after"));
    }

    /// The reader takes no more than its lines ahead, so the writer waits.
    #[test]
    fn a_command_waits_while_its_lines_are_not_taken() {
        let (read, mut write) = std::io::pipe().unwrap();
        let writer = thread::spawn(move || {
            for n in 0..100_000 {
                writeln!(write, "{n}").unwrap();
            }
        });
        let lines = read_ahead(read, "test".into(), 64);
        thread::sleep(Duration::from_millis(200));
        assert!(!writer.is_finished(), "all of it was read with no line taken");
        assert_eq!(lines.iter().count(), 100_000);
        writer.join().unwrap();
    }
}
