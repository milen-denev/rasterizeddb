//! What the server and a JavaScript worker process say to each other: frames
//! over the worker's standard input and output, and the values in them.
//!
//! A frame is a `u32` length, a kind byte and a payload; every integer is
//! little-endian. The two ends are always the same build ([`PROTOCOL`] is
//! compared as the worker starts), so nothing here is a stored format.
//!
//! | To the worker | |
//! |---|---|
//! | [`HELLO`] | protocol, the runtime's limit and the process's, in bytes |
//! | [`RESET`] | drops the runtime and every definition; no answer |
//! | [`DEFINE`] | a number, then the function ([`Definition`]); no answer |
//! | [`CALL`] | one call ([`Call`]) |
//! | [`CHECK`] | a function to compile and not to run |
//!
//! | To the server | |
//! |---|---|
//! | [`READY`] | after [`MAGIC`]: protocol, then why the worker cannot run, or nothing |
//! | [`ANSWER`] | flags ([`SPENT`], [`STALE`]), then an [`Answer`] |
//!
//! The server reads an answer as if an attacker wrote it, as one may have:
//! nothing is allocated for a length before the bytes arrive, and a value
//! that the result asked for cannot be ([`fits`]) is no answer.

use std::io::{self, Read};

/// Raised with every change of a frame.
pub(super) const PROTOCOL: u32 = 1;

/// What a worker writes first. A test binary that is a worker prints a line
/// of its own before it.
pub(super) const MAGIC: &[u8; 8] = b"RDBJSWK1";

pub(super) const HELLO: u8 = b'H';
pub(super) const RESET: u8 = b'Z';
pub(super) const DEFINE: u8 = b'F';
pub(super) const CALL: u8 = b'C';
pub(super) const CHECK: u8 = b'K';
pub(super) const READY: u8 = b'R';
pub(super) const ANSWER: u8 = b'A';

/// The worker ends after this answer: its runtime was interrupted or ran out
/// of memory, and is not trusted to be whole.
pub(super) const SPENT: u8 = 1;

/// The runtime is whole but has promise jobs left, which the next function
/// that awaits would run: it is to be dropped ([`RESET`]) before the next
/// call.
pub(super) const STALE: u8 = 2;

/// The longest error text a worker sends, and the server passes on.
pub(super) const LONGEST_ERROR: usize = 8 * 1024;

/// A value on its way in or out.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Arg {
    Null,
    Bool(bool),
    /// An integer a JavaScript number holds exactly, on the way in; any
    /// `i64` on the way out.
    Int(i64),
    /// An integer to bind as a BigInt.
    BigInt(i64),
    Float(f64),
    Text(String),
    /// A JSON document's text: parsed on the way in.
    Json(String),
}

pub(super) type Answer = Result<Arg, String>;

/// A function as a worker compiles it.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Definition {
    /// A trigger's body, which answers `NEW` when it returns nothing.
    pub(super) trigger: bool,
    pub(super) name: String,
    /// The parameter list, comma-separated.
    pub(super) params: String,
    pub(super) body: String,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Call {
    /// The number it was defined under.
    pub(super) function: u32,
    /// How long it may run, in milliseconds; 0 is no limit of its own.
    pub(super) timeout_ms: u32,
    /// How its result is read (`super::shape`).
    pub(super) letter: u8,
    /// How a set's rows are read (`super::row_columns`); empty otherwise.
    pub(super) rows: String,
    pub(super) args: Vec<Arg>,
}

/// Appends a frame of `kind` to `out`, its payload written by `payload`.
pub(super) fn frame(out: &mut Vec<u8>, kind: u8, payload: impl FnOnce(&mut Vec<u8>)) -> Result<(), String> {
    let at = out.len();
    out.extend_from_slice(&[0; 4]);
    out.push(kind);
    payload(out);
    match u32::try_from(out.len() - at - 4) {
        Ok(length) => {
            out[at..at + 4].copy_from_slice(&length.to_le_bytes());
            Ok(())
        }
        Err(_) => {
            out.truncate(at);
            Err("a JavaScript call's arguments are too large".to_string())
        }
    }
}

/// Reads one frame into `into`: its kind, then its payload. A frame longer
/// than `longest` is refused before any of it is read, and the buffer grows
/// with what arrives and not with the length announced.
pub(super) fn read_frame(from: &mut impl Read, longest: usize, into: &mut Vec<u8>) -> io::Result<()> {
    let mut length = [0u8; 4];
    from.read_exact(&mut length)?;
    let length = u32::from_le_bytes(length) as usize;
    if length == 0 || length > longest {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "a frame of a length that cannot be"));
    }
    into.clear();
    from.by_ref().take(length as u64).read_to_end(into)?;
    if into.len() != length {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

pub(super) fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

pub(super) fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

/// A text longer than a `u32` counts makes its frame too long as well, which
/// [`frame`] refuses; the length written here is then never read.
pub(super) fn put_text(out: &mut Vec<u8>, text: &str) {
    put_u32(out, text.len() as u32);
    out.extend_from_slice(text.as_bytes());
}

pub(super) fn put_arg(out: &mut Vec<u8>, arg: &Arg) {
    match arg {
        Arg::Null => out.push(0),
        Arg::Bool(false) => out.push(1),
        Arg::Bool(true) => out.push(2),
        Arg::Int(v) => {
            out.push(3);
            put_u64(out, *v as u64);
        }
        Arg::Float(v) => {
            out.push(4);
            put_u64(out, v.to_bits());
        }
        Arg::Text(text) => {
            out.push(5);
            put_text(out, text);
        }
        Arg::Json(text) => {
            out.push(6);
            put_text(out, text);
        }
        Arg::BigInt(v) => {
            out.push(7);
            put_u64(out, *v as u64);
        }
    }
}

/// `said` as far as [`LONGEST_ERROR`], whole characters only.
pub(super) fn cut(said: &str) -> &str {
    let mut end = said.len().min(LONGEST_ERROR);
    while !said.is_char_boundary(end) {
        end -= 1;
    }
    &said[..end]
}

pub(super) fn put_answer(out: &mut Vec<u8>, answer: &Answer) {
    match answer {
        Ok(value) => put_arg(out, value),
        Err(said) => {
            out.push(8);
            put_text(out, cut(said));
        }
    }
}

pub(super) fn put_definition(out: &mut Vec<u8>, d: &Definition) {
    out.push(u8::from(d.trigger));
    put_text(out, &d.name);
    put_text(out, &d.params);
    put_text(out, &d.body);
}

pub(super) fn put_call(out: &mut Vec<u8>, call: &Call) {
    put_u32(out, call.function);
    put_u32(out, call.timeout_ms);
    out.push(call.letter);
    put_text(out, &call.rows);
    put_u32(out, call.args.len() as u32);
    for arg in &call.args {
        put_arg(out, arg);
    }
}

/// Reads a frame's payload from its front. `None` where it ends early or
/// holds what no writer here writes.
pub(super) struct Cursor<'a> {
    bytes: &'a [u8],
}

impl<'a> Cursor<'a> {
    pub(super) fn new(bytes: &'a [u8]) -> Self {
        Cursor { bytes }
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, rest) = self.bytes.split_at_checked(n)?;
        self.bytes = rest;
        Some(head)
    }

    pub(super) fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }

    pub(super) fn u32(&mut self) -> Option<u32> {
        self.take(4).map(|b| u32::from_le_bytes(b.try_into().expect("four bytes")))
    }

    pub(super) fn u64(&mut self) -> Option<u64> {
        self.take(8).map(|b| u64::from_le_bytes(b.try_into().expect("eight bytes")))
    }

    pub(super) fn text(&mut self) -> Option<String> {
        let length = self.u32()? as usize;
        std::str::from_utf8(self.take(length)?).ok().map(str::to_string)
    }

    fn arg_of(&mut self, tag: u8) -> Option<Arg> {
        Some(match tag {
            0 => Arg::Null,
            1 => Arg::Bool(false),
            2 => Arg::Bool(true),
            3 => Arg::Int(self.u64()? as i64),
            4 => Arg::Float(f64::from_bits(self.u64()?)),
            5 => Arg::Text(self.text()?),
            6 => Arg::Json(self.text()?),
            7 => Arg::BigInt(self.u64()? as i64),
            _ => return None,
        })
    }

    pub(super) fn arg(&mut self) -> Option<Arg> {
        let tag = self.u8()?;
        self.arg_of(tag)
    }

    pub(super) fn answer(&mut self) -> Option<Answer> {
        match self.u8()? {
            8 => self.text().map(Err),
            tag => self.arg_of(tag).map(Ok),
        }
    }

    pub(super) fn definition(&mut self) -> Option<Definition> {
        Some(Definition { trigger: self.u8()? != 0, name: self.text()?, params: self.text()?, body: self.text()? })
    }

    pub(super) fn call(&mut self) -> Option<Call> {
        let (function, timeout_ms, letter, rows) = (self.u32()?, self.u32()?, self.u8()?, self.text()?);
        let count = self.u32()? as usize;
        // An argument is a byte at least: a count past what is left is not
        // allocated for.
        let mut args = Vec::with_capacity(count.min(self.bytes.len()));
        for _ in 0..count {
            args.push(self.arg()?);
        }
        Some(Call { function, timeout_ms, letter, rows, args })
    }

    /// Everything was read.
    pub(super) fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

/// Whether `value` can be the result of a function read as `letter`
/// (`super::shape`). A worker that says otherwise is not running the engine
/// this server started.
pub(super) fn fits(letter: u8, value: &Arg) -> bool {
    match (letter, value) {
        (b'n', _) => matches!(value, Arg::Null),
        (_, Arg::Null) => letter != b'a',
        (b'b', Arg::Bool(_)) => true,
        // `false`: what a trigger returned is no row.
        (b'r', Arg::Bool(false)) => true,
        (b'i', Arg::Int(v)) => i32::try_from(*v).is_ok(),
        (b'l', Arg::Int(_)) => true,
        (b'd', Arg::Float(_)) => true,
        // JSON writes a NUL as an escape: a raw one is no JSON.
        (b'j' | b'a' | b'r', Arg::Json(text)) => !text.contains('\0'),
        (b'b' | b'i' | b'l' | b'd' | b'j' | b'a' | b'r', _) => false,
        (_, Arg::Text(text)) => !text.contains('\0'),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn values() -> Vec<Arg> {
        vec![
            Arg::Null,
            Arg::Bool(true),
            Arg::Bool(false),
            Arg::Int(-5),
            Arg::Int(i64::MAX),
            Arg::BigInt(i64::MIN),
            Arg::Float(-0.0),
            Arg::Float(f64::INFINITY),
            Arg::Text(String::new()),
            Arg::Text("ünï\n".to_string()),
            Arg::Json("{\"a\":[1]}".to_string()),
        ]
    }

    #[test]
    fn values_cross_and_every_cut_is_noticed() {
        for value in values() {
            let mut out = Vec::new();
            put_answer(&mut out, &Ok(value.clone()));
            let mut c = Cursor::new(&out);
            assert_eq!(c.answer(), Some(Ok(value)));
            assert!(c.is_empty());
        }
        let call = Call { function: 7, timeout_ms: 5000, letter: b'a', rows: "=i".to_string(), args: values() };
        let mut out = Vec::new();
        put_call(&mut out, &call);
        assert_eq!(Cursor::new(&out).call(), Some(call));
        for cut in 0..out.len() {
            assert_eq!(Cursor::new(&out[..cut]).call(), None, "cut at {cut}");
        }
        let d = Definition { trigger: true, name: "f".into(), params: "a,b".into(), body: "return a".into() };
        let mut out = Vec::new();
        put_definition(&mut out, &d);
        assert_eq!(Cursor::new(&out).definition(), Some(d));
        for cut in 0..out.len() {
            assert_eq!(Cursor::new(&out[..cut]).definition(), None, "cut at {cut}");
        }
    }

    #[test]
    fn a_length_that_cannot_be_allocates_nothing() {
        let mut into = Vec::new();
        let announced = u32::MAX.to_le_bytes();
        assert!(read_frame(&mut &announced[..], 1 << 20, &mut into).is_err());
        assert_eq!(into.capacity(), 0);
        // Allowed by length, but the bytes never come.
        assert!(read_frame(&mut &announced[..], u32::MAX as usize, &mut into).is_err());
        assert!(into.capacity() < 1 << 20, "{}", into.capacity());
        let mut whole = Vec::new();
        frame(&mut whole, CALL, |out| out.extend_from_slice(b"xyz")).unwrap();
        read_frame(&mut &whole[..], 64, &mut into).unwrap();
        assert_eq!(into, b"Cxyz");
        for cut in 0..whole.len() {
            assert!(read_frame(&mut &whole[..cut], 64, &mut into).is_err(), "cut at {cut}");
        }
    }

    #[test]
    fn a_value_the_result_cannot_be_is_no_answer() {
        assert!(fits(b'b', &Arg::Bool(true)) && !fits(b'b', &Arg::Text(String::new())));
        assert!(fits(b'i', &Arg::Int(5)) && !fits(b'i', &Arg::Int(1 << 40)));
        assert!(fits(b'l', &Arg::Int(1 << 40)) && !fits(b'l', &Arg::Float(1.0)));
        assert!(fits(b't', &Arg::Text("x".into())) && !fits(b't', &Arg::Text("a\0b".into())));
        assert!(!fits(b't', &Arg::Int(1)) && !fits(b'a', &Arg::Null) && fits(b'j', &Arg::Null));
        assert!(fits(b'r', &Arg::Bool(false)) && !fits(b'r', &Arg::Bool(true)));
        assert!(fits(b'n', &Arg::Null) && !fits(b'n', &Arg::Int(1)));
        for letter in [b'j', b'a', b'r'] {
            assert!(fits(letter, &Arg::Json("[1]".into())) && !fits(letter, &Arg::Json("[\"a\0b\"]".into())));
        }
    }

    #[test]
    fn a_long_error_is_cut_between_characters() {
        let mut out = Vec::new();
        put_answer(&mut out, &Err("é".repeat(LONGEST_ERROR)));
        let said = Cursor::new(&out).answer().unwrap().unwrap_err();
        assert_eq!(said.len(), LONGEST_ERROR);
    }
}
