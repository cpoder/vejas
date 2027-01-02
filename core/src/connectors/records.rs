//! Where a file that is larger than a message is cut: after a record, each part
//! one message, with the header before it where the file has one. It knows no
//! file, no folder and no bus: it is given the bytes, in windows of any length
//! and in order, and says where each part begins and ends and what its message
//! takes. The records are those of `read_csv`: a line end inside quotes is a
//! character of a field, and an empty line is no record.
//!
//! No record is held: only the header, and that no longer than a message.

use crate::vjs::charsets::{decode, encode, Charset};

const BOM: [u8; 3] = [0xEF, 0xBB, 0xBF];

/// What the file is cut by.
#[derive(Clone, Copy)]
pub(super) struct Rules {
    /// The most records in one part.
    pub most: u64,
    /// Whether the first record names the columns, and stands before each part.
    pub header: bool,
    /// Whether a field can be between quotes. Else each line is a record.
    pub quotes: bool,
    /// What stands between two fields, asked only where a field can be between
    /// quotes.
    pub separator: char,
    pub charset: Charset,
    /// The bytes of a part's message beside the digits of its number and of
    /// the number of its first record, and beside what its text takes between
    /// the quotes.
    pub frame: usize,
    /// The most bytes that a message can have.
    pub room: usize,
}

/// One part of the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Part {
    /// From 1.
    pub number: u64,
    /// Its first byte in the file, and the one after its last. The header is
    /// not among them, nor is a byte order mark at the file's start.
    pub begin: u64,
    pub end: u64,
    pub records: u64,
    /// The number of its first record, from 1, the header not counted.
    pub first_record: u64,
    /// The bytes of its message, as `Rules::frame` counts them.
    pub length: usize,
}

/// Where the scan is in the line that it reads.
#[derive(Clone, Copy, PartialEq)]
enum State {
    /// Nothing of a line was read.
    LineStart,
    /// A carriage return, and nothing before it in its line.
    LineStartCr,
    /// A separator was the last thing read.
    FieldStart,
    /// In a field that no quote opened.
    Plain,
    /// A carriage return outside quotes.
    Cr,
    Quoted,
    /// A quote in a quoted field: it closes the field, or is the first of two.
    QuoteSeen,
    /// So many bytes of the separator after a closing quote.
    Closing(usize),
}

pub(super) struct Cut {
    rules: Rules,
    separator: Vec<u8>,
    /// For each byte, what it takes in a JSON text; 0: the encoding does not
    /// have it.
    escaped: [u8; 256],

    /// The bytes of the file behind the scan.
    pos: u64,
    /// The line that the scan is in, from 1.
    line: u64,
    state: State,
    /// The bytes of the separator that end what was read.
    matched: usize,
    /// How many of the first bytes of the file are those of a byte order mark,
    /// while it is still asked.
    bom: Option<usize>,
    /// For utf-8: the bytes that the character still takes, the bounds of the
    /// next one, and where it began.
    need: u8,
    bounds: (u8, u8),
    character: u64,

    /// Where the line being read begins, its number, that of the last quote
    /// that opened a field, and what its bytes take in JSON.
    from: u64,
    from_line: u64,
    quote_line: u64,
    takes: usize,

    /// The header's record, what stands before it included, as it is in the
    /// file; what it takes in JSON; whether it is still being read.
    head: Vec<u8>,
    head_takes: usize,
    in_head: bool,

    /// The part being filled, and what its records and empty lines take.
    number: u64,
    begin: u64,
    records: u64,
    first_record: u64,
    part_takes: usize,
}

impl Cut {
    /// A cut of a file from its first byte.
    pub(super) fn new(rules: Rules) -> Result<Cut, String> {
        let charset = rules.charset;
        if matches!(charset, Charset::Utf16 | Charset::Utf16Le | Charset::Utf16Be) {
            return Err(format!("a file in {} cannot be cut", charset.name()));
        }
        let separator = rules.separator;
        if matches!(separator, '"' | '\r' | '\n' | '\u{feff}') {
            return Err("the separator is one character, no quote and no line break".into());
        }
        let separator = encode(&separator.to_string(), charset, &mut |_| Ok(()))?
            .map_err(|(c, _)| format!("{} has no character U+{:04X}, the separator", charset.name(), u32::from(c)))?;
        let mut escaped = [0; 256];
        for byte in 0..=u8::MAX {
            escaped[usize::from(byte)] = match byte {
                b'"' | b'\\' | 0x08 | b'\t' | b'\n' | 0x0C | b'\r' => 2,
                0..=0x1F => 6,
                0x20..=0x7F => 1,
                // each byte of a character of several is one of its text
                _ if charset == Charset::Utf8 => 1,
                _ => match decode(&[byte], charset, &mut |_| Ok(()))? {
                    Ok(text) => text.len() as u8,
                    Err(_) => 0,
                },
            };
        }
        Ok(Cut {
            rules,
            separator,
            escaped,
            pos: 0,
            line: 1,
            state: State::LineStart,
            matched: 0,
            bom: (charset == Charset::Utf8).then_some(0),
            need: 0,
            bounds: (0x80, 0xBF),
            character: 0,
            from: 0,
            from_line: 1,
            quote_line: 1,
            takes: 0,
            head: Vec::new(),
            head_takes: 0,
            in_head: rules.header,
            number: 1,
            begin: 0,
            records: 0,
            first_record: 1,
            part_takes: 0,
        })
    }

    /// The cut of the same file from the end of one of its parts on: `head` as
    /// [`Cut::head`] gave it, `at` the part's `end`, `part` its number, and
    /// `records` those of the file up to there. It is fed from byte `at`. The
    /// lines that it names count from 1 there, not from the file's start.
    pub(super) fn resume(rules: Rules, head: &[u8], at: u64, part: u64, records: u64) -> Result<Cut, String> {
        let mut cut = Cut::new(rules)?;
        cut.head_takes = head.iter().map(|byte| usize::from(cut.escaped[usize::from(*byte)])).sum();
        cut.head = head.to_vec();
        cut.in_head = false;
        cut.bom = None;
        (cut.pos, cut.from, cut.begin) = (at, at, at);
        cut.number = part + 1;
        cut.first_record = records + 1;
        Ok(cut)
    }

    /// The header as it stands in the file, once it was read.
    pub(super) fn head(&self) -> &[u8] {
        if self.in_head {
            &[]
        } else {
            &self.head
        }
    }

    /// The first byte of the file that a part still to come can hold: what is
    /// before it is not asked for again.
    pub(super) fn held_from(&self) -> u64 {
        self.begin
    }

    /// Reads `window`, the next bytes of the file, up to the end of the first
    /// line that closes a part, and says how many it read. A part that is given
    /// here is not the file's last. An error: the file cannot be cut.
    pub(super) fn feed(&mut self, window: &[u8]) -> Result<(usize, Option<Part>), String> {
        for (read, &byte) in window.iter().enumerate() {
            if let Some(matched) = self.bom {
                if byte == BOM[matched] {
                    self.bom = Some(matched + 1);
                    if matched + 1 == BOM.len() {
                        self.bom = None;
                        (self.pos, self.from, self.begin) = (3, 3, 3);
                    }
                    continue;
                }
                self.no_mark()?;
            }
            if let Some(part) = self.byte(byte)? {
                return Ok((read + 1, Some(part)));
            }
        }
        Ok((window.len(), None))
    }

    /// The file has no more, and the cut is over. Gives the part that the last
    /// record closed, if it did, and then the last part.
    pub(super) fn end(&mut self) -> Result<(Option<Part>, Part), String> {
        if self.bom.is_some() {
            self.no_mark()?;
        }
        if self.need > 0 {
            return Err(self.no_utf8());
        }
        let quotes = self.rules.quotes;
        let closed = match self.state {
            State::LineStart => None,
            State::Quoted => {
                return Err(format!("line {}: a quote is opened and never closed", self.quote_line));
            }
            State::Cr | State::LineStartCr if quotes => return Err(self.lone_return()),
            State::Closing(_) => return Err(self.text_follows()),
            _ => self.line_ends(true)?,
        };
        if self.in_head {
            // no record names the columns: what there is, is the only part
            self.in_head = false;
            self.part_takes = std::mem::take(&mut self.head_takes);
            self.head.clear();
        }
        let last = self.part();
        if last.length > self.rules.room {
            return Err(self.no_room(1, last.length));
        }
        Ok((closed, last))
    }

    /// The first bytes were those of no mark: they are read as any others.
    fn no_mark(&mut self) -> Result<(), String> {
        let matched = self.bom.take().unwrap_or(0);
        // no line ends among them, so no part does
        BOM[..matched].iter().try_for_each(|&byte| self.byte(byte).map(drop))
    }

    /// The part being filled, as it is.
    fn part(&self) -> Part {
        Part {
            number: self.number,
            begin: self.begin,
            end: self.from,
            records: self.records,
            first_record: self.first_record,
            length: self.length(self.number, self.first_record, self.part_takes),
        }
    }

    /// The bytes of the message of a part whose records take `takes`.
    fn length(&self, number: u64, first_record: u64, takes: usize) -> usize {
        let digits = |n: u64| n.checked_ilog10().map_or(1, |log| log as usize + 1);
        self.rules.frame + digits(number) + digits(first_record) + self.head_takes + takes
    }

    fn byte(&mut self, byte: u8) -> Result<Option<Part>, String> {
        if self.rules.charset == Charset::Utf8 {
            self.utf8(byte)?;
        }
        let takes = self.escaped[usize::from(byte)];
        if takes == 0 {
            let (line, name) = (self.line, self.rules.charset.name());
            return Err(format!("line {line}: {name} has no byte 0x{byte:02X}, here byte {} of the file", self.pos + 1));
        }
        self.takes += usize::from(takes);
        if self.in_head && self.head_takes + self.takes <= self.rules.room {
            self.head.push(byte);
        }
        self.pos += 1;

        let quotes = self.rules.quotes;
        self.state = match (self.state, byte) {
            (State::Quoted, b'"') => State::QuoteSeen,
            (State::Quoted, _) => {
                self.line += u64::from(byte == b'\n');
                State::Quoted
            }
            (State::QuoteSeen, b'"') => State::Quoted,
            (State::LineStartCr, b'\n') => return self.empty_line(),
            (_, b'\n') if !matches!(self.state, State::Closing(_)) => {
                if self.state == State::LineStart {
                    return self.empty_line();
                }
                return self.line_ends(false);
            }
            (State::LineStart, b'\r') => State::LineStartCr,
            (State::QuoteSeen, b'\r') => State::Cr,
            (State::QuoteSeen, _) => self.after_quote(byte, 0)?,
            (State::Closing(matched), _) => self.after_quote(byte, matched)?,
            (State::Cr | State::LineStartCr, _) if quotes => return Err(self.lone_return()),
            (State::LineStart | State::FieldStart, b'"') if quotes => {
                self.quote_line = self.line;
                State::Quoted
            }
            (_, b'\r') => {
                self.matched = 0;
                State::Cr
            }
            _ => {
                // a separator of several bytes is utf-8's, whose first one
                // stands nowhere inside a character
                if self.separator.get(self.matched) != Some(&byte) {
                    self.matched = 0;
                }
                if self.separator[self.matched] == byte {
                    self.matched += 1;
                }
                if self.matched == self.separator.len() {
                    self.matched = 0;
                    State::FieldStart
                } else {
                    State::Plain
                }
            }
        };
        Ok(None)
    }

    /// What follows a closing quote, `matched` bytes of a separator after it.
    fn after_quote(&self, byte: u8, matched: usize) -> Result<State, String> {
        if self.separator[matched] != byte {
            return Err(self.text_follows());
        }
        Ok(match matched + 1 == self.separator.len() {
            true => State::FieldStart,
            false => State::Closing(matched + 1),
        })
    }

    fn utf8(&mut self, byte: u8) -> Result<(), String> {
        if self.need > 0 {
            if byte < self.bounds.0 || byte > self.bounds.1 {
                return Err(self.no_utf8());
            }
            self.need -= 1;
            self.bounds = (0x80, 0xBF);
        } else if byte >= 0x80 {
            self.character = self.pos;
            (self.need, self.bounds) = match byte {
                0xC2..=0xDF => (1, (0x80, 0xBF)),
                0xE0 => (2, (0xA0, 0xBF)),
                0xED => (2, (0x80, 0x9F)),
                0xE1..=0xEF => (2, (0x80, 0xBF)),
                0xF0 => (3, (0x90, 0xBF)),
                0xF1..=0xF3 => (3, (0x80, 0xBF)),
                0xF4 => (3, (0x80, 0x8F)),
                _ => return Err(self.no_utf8()),
            };
        }
        Ok(())
    }

    fn no_utf8(&self) -> String {
        let at = if self.need > 0 { self.character } else { self.pos };
        format!("line {}: these bytes are no utf-8 from byte {} of the file", self.line, at + 1)
    }

    fn lone_return(&self) -> String {
        format!(
            "line {}: a carriage return stands alone: a line ends with \\n or \\r\\n (replace(text, \"\\r\", \"\\n\") makes it so)",
            self.line
        )
    }

    fn text_follows(&self) -> String {
        format!("line {}: a text follows a closing quote (a quote in a field is written twice)", self.from_line)
    }

    fn no_room(&self, line: u64, length: usize) -> String {
        format!(
            "line {line}: the header leaves no room: with it alone a message has {length} bytes, and {} at most",
            self.rules.room
        )
    }

    /// The part is closed before the line that was read last.
    fn close(&mut self) -> Part {
        let part = self.part();
        self.number += 1;
        self.begin = self.from;
        self.first_record += self.records;
        self.records = 0;
        self.part_takes = 0;
        part
    }

    /// The next line begins after what was read.
    fn next_line(&mut self) {
        self.state = State::LineStart;
        self.matched = 0;
        self.line += 1;
        (self.from, self.from_line, self.takes) = (self.pos, self.line, 0);
    }

    /// An empty line stays with what is before it, unless the message would
    /// pass the bus's: then a part ends here.
    fn empty_line(&mut self) -> Result<Option<Part>, String> {
        let mut closed = None;
        if !self.in_head {
            if self.length(self.number, self.first_record, self.part_takes + self.takes) > self.rules.room {
                if self.from > self.begin {
                    closed = Some(self.close());
                }
                let length = self.length(self.number, self.first_record, self.takes);
                if length > self.rules.room {
                    return Err(self.no_room(self.from_line, length));
                }
            }
            self.part_takes += self.takes;
            self.next_line();
        } else {
            // it goes with the header
            self.head_takes += self.takes;
            self.next_line();
        }
        Ok(closed)
    }

    /// A line that holds a record ended, with a line end or `at_the_end` of
    /// the file.
    fn line_ends(&mut self, at_the_end: bool) -> Result<Option<Part>, String> {
        if self.in_head {
            self.head_takes += self.takes;
            let length = self.length(1, 1, 0);
            if length > self.rules.room {
                return Err(self.no_room(self.from_line, length));
            }
            self.in_head = false;
            self.next_line();
            self.begin = self.pos;
            return Ok(None);
        }
        let full = self.records == self.rules.most
            || self.length(self.number, self.first_record, self.part_takes + self.takes) > self.rules.room;
        let closed = (full && self.from > self.begin).then(|| self.close());
        let length = self.length(self.number, self.first_record, self.part_takes + self.takes);
        if length > self.rules.room {
            let (line, number, room) = (self.from_line, self.first_record + self.records, self.rules.room);
            return Err(format!(
                "line {line}: no message of the bus takes record {number}: alone it makes one of {length} bytes, and {room} at most"
            ));
        }
        self.part_takes += self.takes;
        self.records += 1;
        if at_the_end {
            self.from = self.pos;
        } else {
            self.next_line();
        }
        Ok(closed)
    }
}

/// The text of a part: the header, then the part's bytes. A byte order mark
/// that a part begins with is a character of it, as in the file. None: these
/// are not bytes that a cut has read.
pub(super) fn text(head: &[u8], part: &[u8], charset: Charset) -> Option<String> {
    let bytes = [head, part].concat();
    match charset {
        Charset::Utf8 => String::from_utf8(bytes).ok(),
        Charset::Utf16 | Charset::Utf16Le | Charset::Utf16Be => None,
        _ => decode(&bytes, charset, &mut |_| Ok(())).ok()?.ok(),
    }
}
