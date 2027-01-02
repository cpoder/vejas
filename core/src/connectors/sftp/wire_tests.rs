use std::io::ErrorKind;

use super::wire::{answer, greeting, limits, room, shown, Answer, Ask, Attributes, Status, LONGEST};

/// A packet of hex digits, spaces left out.
fn hex(digits: &str) -> Vec<u8> {
    let digits: Vec<u32> = digits.chars().filter_map(|c| c.to_digit(16)).collect();
    digits.chunks(2).map(|pair| (pair[0] * 16 + pair[1]) as u8).collect()
}

/// An answer as a server writes it, its length left out.
pub(super) struct Said(pub Vec<u8>);

impl Said {
    pub(super) fn new(kind: u8, id: u32) -> Said {
        Said(vec![kind]).u32(id)
    }
    pub(super) fn u32(mut self, n: u32) -> Said {
        self.0.extend(n.to_be_bytes());
        self
    }
    pub(super) fn u64(mut self, n: u64) -> Said {
        self.0.extend(n.to_be_bytes());
        self
    }
    pub(super) fn string(self, text: impl AsRef<[u8]>) -> Said {
        let mut said = self.u32(text.as_ref().len() as u32);
        said.0.extend(text.as_ref());
        said
    }
    pub(super) fn status(id: u32, code: u32, text: &str) -> Said {
        Said::new(101, id).u32(code).string(text).string("")
    }
    pub(super) fn handle(id: u32, handle: &str) -> Said {
        Said::new(102, id).string(handle)
    }
    pub(super) fn data(id: u32, bytes: impl AsRef<[u8]>) -> Said {
        Said::new(103, id).string(bytes)
    }
    /// A regular file's attributes, as OpenSSH says them.
    pub(super) fn file(self, mode: u32, size: u64, modified: u32) -> Said {
        self.u32(0x0f).u64(size).u32(1000).u32(1000).u32(mode).u32(9).u32(modified)
    }
    pub(super) fn names(id: u32, names: &[&str]) -> Said {
        names.iter().fold(Said::new(104, id).u32(names.len() as u32), |said, name| {
            said.string(name).string(format!("-rw-r--r-- 1 u g 3 Jan 1 {name}")).file(0o100644, 3, 7)
        })
    }
    /// With its length before it.
    pub(super) fn packet(self) -> Vec<u8> {
        [&(self.0.len() as u32).to_be_bytes()[..], &self.0].concat()
    }
}

#[test]
fn a_request_is_written_as_the_protocol_says() {
    for (ask, packet) in [
        (Ask::Open(b"/a", super::wire::WRITE_NEW), "00000013 03 00000007 00000002 2f61 0000002a 00000000"),
        (Ask::Close(b"h"), "0000000a 04 00000007 00000001 68"),
        (Ask::Read { handle: b"h", at: 1 << 32, most: 32768 }, "00000016 05 00000007 00000001 68 0000000100000000 00008000"),
        (Ask::Write { handle: b"h", at: 2, bytes: b"xyz" }, "00000019 06 00000007 00000001 68 0000000000000002 00000003 78797a"),
        (Ask::Lstat(b"/a"), "0000000b 07 00000007 00000002 2f61"),
        (Ask::Mkdir(b"/a"), "0000000f 0e 00000007 00000002 2f61 00000000"),
        (Ask::Rename(b"/a", b"/b"), "00000011 12 00000007 00000002 2f61 00000002 2f62"),
        (Ask::Limits, "0000001b c8 00000007 00000012 6c696d697473406f70656e7373682e636f6d"),
        (Ask::Room(b"/a"), "00000022 c8 00000007 00000013 73746174766673406f70656e7373682e636f6d 00000002 2f61"),
        (Ask::PosixRename(b"/a", b"/b"), "0000002d c8 00000007 00000018 706f7369782d72656e616d65406f70656e7373682e636f6d 00000002 2f61 00000002 2f62"),
    ] {
        assert_eq!(ask.packet(7), hex(packet), "{packet}");
    }
}

#[test]
fn an_answer_is_read_with_what_it_says_and_nothing_else() {
    let read = |said: Said| answer(&said.0);
    let all = Attributes { size: Some(5), mode: Some(0o100644), modified: Some(7) };
    assert_eq!(read(Said::new(105, 3).file(0o100644, 5, 7)), Some((3, Answer::Attributes(all))));
    // a server may say a part of it, and things of its own
    let some = Said::new(105, 3).u32(0x8000_0004).u32(0o40755).u32(1).string("x").string("y");
    assert_eq!(read(some), Some((3, Answer::Attributes(Attributes { mode: Some(0o40755), ..Attributes::default() }))));
    assert_eq!(read(Said::new(105, 3).u32(0)), Some((3, Answer::Attributes(Attributes::default()))));
    let Some((4, Answer::Names(names))) = read(Said::names(4, &["a", "b c"])) else { panic!() };
    assert_eq!(names.iter().map(|(name, _)| name.to_str().unwrap()).collect::<Vec<_>>(), ["a", "b c"]);
    assert_eq!(read(Said::data(5, "")), Some((5, Answer::Data(vec![]))));
    assert_eq!(read(Said::new(101, 6).u32(4)), Some((6, Answer::Status(Status { code: 4, said: String::new() }))));
    for refused in [
        Said::new(42, 1),
        Said(vec![]),
        Said(vec![101, 0, 0, 0]),
        Said::handle(1, &"h".repeat(257)),
        // a text, and a number of names, that the packet does not hold
        Said::new(103, 1).u32(u32::MAX),
        Said::new(104, 1).u32(u32::MAX),
        Said::new(105, 1).u32(0x8000_0000).u32(u32::MAX),
    ] {
        assert_eq!(answer(&refused.0), None, "{:?}", refused.0);
    }
}

#[test]
fn a_server_says_its_version_and_its_extensions() {
    let said = Said(vec![2]).u32(3).string("a@b").string("1").string("c").string("");
    let pairs = vec![("a@b".to_string(), "1".to_string()), ("c".into(), String::new())];
    assert_eq!(greeting(&said.0), Some((3, pairs)));
    assert_eq!(greeting(&said.0[..said.0.len() - 1]), None);
    assert_eq!(greeting(&Said::status(0, 0, "").0), None);
    assert_eq!(limits(&Said(vec![]).u64(1).u64(2).u64(3).u64(4).0), Some((2, 3)));
    assert_eq!(limits(&[0; 23]), None);
}

/// As `statvfs` of the C library names the eleven numbers.
#[test]
fn a_disk_says_how_much_it_takes_yet() {
    let said = |bavail: u64, files: u64, favail: u64| {
        let (bsize, frsize, blocks, bfree) = (1 << 20, 4096, 1000, 900);
        [bsize, frsize, blocks, bfree, bavail, files, 77, favail, 5, 0, 255].into_iter().fold(Said(vec![]), Said::u64).0
    };
    for (bavail, files, favail, room_) in [
        (3, 100, 70, 3 * 4096),
        (0, 100, 70, 0),
        // no new file, and a file system that counts none
        (3, 100, 0, 0),
        (3, 0, 0, 3 * 4096),
        (u64::MAX, 100, 70, u64::MAX),
    ] {
        assert_eq!(room(&said(bavail, files, favail)), Some(room_), "{bavail} {files} {favail}");
    }
    assert_eq!(room(&said(3, 100, 70)[..87]), None);
}

#[test]
fn a_refusal_is_of_its_kind_and_in_the_servers_words() {
    for (code, said, kind, why) in [
        (2, "No such file", ErrorKind::NotFound, "No such file"),
        (2, "", ErrorKind::NotFound, "No such file"),
        (3, "Permission denied", ErrorKind::PermissionDenied, "Permission denied"),
        (4, "Failure", ErrorKind::Other, "the server answers \"Failure\" and does not say why"),
        (4, "", ErrorKind::Other, "the server answers \"Failure\" and does not say why"),
        (4, "Disk quota exceeded", ErrorKind::QuotaExceeded, "Disk quota exceeded"),
        (4, "write: No space left on device", ErrorKind::StorageFull, "write: No space left on device"),
        (3, "No space left for guests", ErrorKind::PermissionDenied, "No space left for guests"),
        (5, "Bad message", ErrorKind::InvalidInput, "Bad message"),
        (8, "", ErrorKind::Unsupported, "Operation unsupported"),
        (1, "End of file", ErrorKind::Other, "End of file"),
        (77, "", ErrorKind::Other, "the server answers the error 77 and does not say why"),
    ] {
        let error = Status { code, said: said.into() }.error();
        assert_eq!((error.kind(), error.to_string().as_str()), (kind, why));
    }
    assert_eq!(shown(b"  one\r\ntwo\x1b[31m \xff\n"), "one  two [31m \u{fffd}");
    assert_eq!(shown("é".repeat(1000).as_bytes()).chars().count(), 300);
    assert_eq!(shown(&[b'x'; 2000]).len(), 300);
}

/// A number of each step, the same at each run.
pub(super) struct Drawn(pub u64);

impl Drawn {
    pub(super) fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) as usize) % n
    }
}

/// Packets cut anywhere, and packets with some bytes changed: none panics, a
/// cut one is refused, and what is read takes no more room than the packet
/// gives reason for.
#[test]
fn cut_and_changed_answers_are_read_within_their_own_size() {
    let whole = [
        Said::status(1, 4, "Failure"),
        Said::handle(2, "0000"),
        Said::data(3, "some bytes of a file"),
        Said::names(4, &["a", "a longer name", "c"]),
        Said::new(105, 5).file(0o100644, 1 << 40, 7),
        Said::new(105, 6).u32(0x8000_0001).u64(1).u32(2).string("x").string("y").string("z").string(""),
    ];
    let mut drawn = Drawn(1);
    let (mut refused, mut read) = (0, 0);
    for round in 0..20_000 {
        let mut packet = whole[round % whole.len()].0.clone();
        for _ in 0..drawn.below(4) {
            let at = drawn.below(packet.len());
            packet[at] = [0, 1, 0x7f, 0x80, 0xff, drawn.below(256) as u8][drawn.below(6)];
        }
        if drawn.below(2) == 0 {
            packet.truncate(drawn.below(packet.len() + 1));
        }
        let (answer, _, peak) = crate::budget::held_while(|| answer(&packet));
        assert!(peak <= 64 * packet.len() + 1024, "{peak} bytes for {packet:?}");
        *(if answer.is_some() { &mut read } else { &mut refused }) += 1;
    }
    assert!(refused > 5_000 && read > 2_000, "{refused} {read}");
    // and each one that ends before its last field
    for (at, said) in whole.iter().enumerate() {
        // the text of a status may be missing
        let needed = if at == 0 { 9 } else { said.0.len() };
        assert!((0..needed).all(|length| answer(&said.0[..length]).is_none()), "{at}");
        assert!(answer(&said.0).is_some());
    }
    assert!(answer(&Said::data(1, vec![0; LONGEST]).0).is_some());
}
