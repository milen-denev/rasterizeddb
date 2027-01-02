//! The envelope a customer-controlled database's bytes leave the process in:
//! its log bundles and snapshot entries on their way to object storage.
//!
//! AES-256-GCM in 64 KiB chunks (the STREAM construction of Hoang, Reyhanitabar,
//! Rogaway and Vizár), so an object of any size is sealed and opened in
//! constant memory and is never whole in memory:
//!
//! ```text
//! "RDBE" | version u8 | kind u8 | 0u16 | salt [32] | chunk u32
//! chunk 0 .. chunk n-1: ciphertext || tag16     (each CHUNK plaintext bytes)
//! chunk n:              ciphertext || tag16     (0 .. CHUNK-1 bytes, the last)
//! ```
//!
//! **Nonces.** Every object gets its own key: HKDF-SHA256 of the database's
//! backup key with a fresh random 256-bit salt (in the header). Under it the
//! nonce is the chunk's index and a last-chunk flag, so within one object no
//! nonce repeats by construction, and across objects the keys differ (two
//! objects share one with probability 2^-256). Nothing has to be counted or
//! persisted, and a crash mid-upload cannot make a nonce repeat.
//!
//! **What the tag covers.** The header, the context the caller names (the
//! database, the kind, the object's name) and the chunk's position: a chunk
//! moved, dropped, repeated or swapped from another object, a truncated
//! object, an object renamed onto another, all fail to open. The last chunk
//! is always shorter than a full one, so a cut at a chunk boundary is caught
//! too.

use std::io::{self, Read, Write};

use aws_lc_rs::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM};
use zeroize::Zeroizing;

pub const MAGIC: &[u8; 4] = b"RDBE";
pub const VERSION: u8 = 1;
/// Plaintext bytes per chunk.
pub const CHUNK: usize = 64 * 1024;
const TAG: usize = 16;
pub const HEADER_LEN: usize = 4 + 1 + 1 + 2 + 32 + 4;

/// What an envelope holds, bound into its key so one kind is never opened as
/// another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    /// A shipped log bundle (`wal/<db>/….wseg.zst`), compressed first.
    LogBundle = 1,
    /// One file of a snapshot archive: its name and its bytes.
    SnapshotEntry = 2,
    /// Any object of an encrypted backup (`backup::crypt`).
    BackupObject = 3,
    /// An encrypted backup's catalogue.
    BackupCatalogue = 4,
}

/// Whether `bytes` start like an envelope.
pub fn is_sealed(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && &bytes[..4] == MAGIC
}

/// The envelope's length for `plain` bytes of plaintext.
pub fn sealed_len(plain: u64) -> u64 {
    let chunks = plain / CHUNK as u64 + 1;
    HEADER_LEN as u64 + plain + chunks * TAG as u64
}

struct Key {
    aead: LessSafeKey,
    aad_prefix: Vec<u8>,
}

impl Key {
    fn derive(backup_key: &[u8; 32], header: &[u8; HEADER_LEN], context: &str) -> io::Result<Self> {
        let salt = &header[8..40];
        let mut okm = Zeroizing::new([0u8; 32]);
        super::hkdf_sha256(backup_key, salt, &[b"rasterizeddb backup envelope v1", &[header[5]]], &mut okm[..])?;
        let unbound = UnboundKey::new(&AES_256_GCM, &okm[..]).map_err(|_| io::Error::other("AES-256-GCM key"))?;
        let mut aad_prefix = Vec::with_capacity(HEADER_LEN + 4 + context.len());
        aad_prefix.extend_from_slice(header);
        aad_prefix.extend_from_slice(&(context.len() as u32).to_le_bytes());
        aad_prefix.extend_from_slice(context.as_bytes());
        Ok(Self { aead: LessSafeKey::new(unbound), aad_prefix })
    }

    fn nonce(index: u64, last: bool) -> Nonce {
        let mut n = [0u8; 12];
        n[..8].copy_from_slice(&index.to_be_bytes());
        n[11] = last as u8;
        Nonce::assume_unique_for_key(n)
    }

    fn seal(&self, index: u64, last: bool, buf: &mut Vec<u8>) -> io::Result<()> {
        let tag = self
            .aead
            .seal_in_place_separate_tag(Self::nonce(index, last), Aad::from(&self.aad_prefix[..]), &mut buf[..])
            .map_err(|_| io::Error::other("sealing a backup chunk failed"))?;
        buf.extend_from_slice(tag.as_ref());
        Ok(())
    }

    fn open<'a>(&self, index: u64, last: bool, buf: &'a mut [u8]) -> io::Result<&'a mut [u8]> {
        self.aead
            .open_in_place(Self::nonce(index, last), Aad::from(&self.aad_prefix[..]), buf)
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "a backup object of a customer-controlled database does not open under its key: \
                     it was altered, truncated, renamed or sealed under another key",
                )
            })
    }
}

fn new_header(kind: Kind) -> io::Result<[u8; HEADER_LEN]> {
    let mut header = [0u8; HEADER_LEN];
    header[..4].copy_from_slice(MAGIC);
    header[4] = VERSION;
    header[5] = kind as u8;
    super::fill_random(&mut header[8..40])?;
    header[40..44].copy_from_slice(&(CHUNK as u32).to_le_bytes());
    Ok(header)
}

fn check_header(header: &[u8], kind: Kind) -> io::Result<[u8; HEADER_LEN]> {
    if header.len() < HEADER_LEN || &header[..4] != MAGIC {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "not a sealed backup object"));
    }
    if header[4] != VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("a sealed backup object of version {} (this build reads {VERSION})", header[4]),
        ));
    }
    if header[5] != kind as u8 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "a sealed backup object of another kind"));
    }
    if u32::from_le_bytes(header[40..44].try_into().unwrap()) as usize != CHUNK {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "a sealed backup object with another chunk size"));
    }
    Ok(header[..HEADER_LEN].try_into().unwrap())
}

/// Seals `plain` whole.
pub fn seal(backup_key: &[u8; 32], kind: Kind, context: &str, plain: &[u8]) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(sealed_len(plain.len() as u64) as usize);
    let mut writer = SealWriter::new(&mut out, backup_key, kind, context)?;
    writer.write_all(plain)?;
    writer.finish()?;
    Ok(out)
}

/// Opens an envelope [`seal`] made.
pub fn open(backup_key: &[u8; 32], kind: Kind, context: &str, sealed: &[u8]) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(sealed.len());
    OpenReader::new(sealed, backup_key, kind, context)?.read_to_end(&mut out)?;
    Ok(out)
}

/// Seals what is written through it into `sink`. [`SealWriter::finish`] must
/// be called: an envelope without its last chunk does not open.
pub struct SealWriter<W: Write> {
    sink: W,
    key: Key,
    buf: Vec<u8>,
    index: u64,
}

impl<W: Write> SealWriter<W> {
    pub fn new(mut sink: W, backup_key: &[u8; 32], kind: Kind, context: &str) -> io::Result<Self> {
        let header = new_header(kind)?;
        sink.write_all(&header)?;
        let key = Key::derive(backup_key, &header, context)?;
        Ok(Self { sink, key, buf: Vec::with_capacity(CHUNK + TAG), index: 0 })
    }

    fn emit(&mut self, last: bool) -> io::Result<()> {
        self.key.seal(self.index, last, &mut self.buf)?;
        self.sink.write_all(&self.buf)?;
        self.buf.clear();
        self.index += 1;
        Ok(())
    }

    /// Seals the last chunk and hands the sink back.
    pub fn finish(mut self) -> io::Result<W> {
        self.emit(true)?;
        self.sink.flush()?;
        Ok(self.sink)
    }
}

impl<W: Write> Write for SealWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let take = (CHUNK - self.buf.len()).min(data.len());
        self.buf.extend_from_slice(&data[..take]);
        if self.buf.len() == CHUNK {
            self.emit(false)?;
        }
        Ok(take)
    }

    fn flush(&mut self) -> io::Result<()> {
        // A partial chunk stays buffered: sealing it now would make it the
        // last.
        self.sink.flush()
    }
}

/// Opens an envelope as it is read from `source`, yielding only plaintext
/// that authenticated. An error, never a short read, for anything that does
/// not.
pub struct OpenReader<R: Read> {
    source: R,
    key: Key,
    chunk: Vec<u8>,
    /// Plaintext of the current chunk not yet handed out: `chunk[pos..end]`.
    pos: usize,
    end: usize,
    index: u64,
    done: bool,
}

impl<R: Read> OpenReader<R> {
    pub fn new(mut source: R, backup_key: &[u8; 32], kind: Kind, context: &str) -> io::Result<Self> {
        let mut header = [0u8; HEADER_LEN];
        source.read_exact(&mut header).map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                io::Error::new(io::ErrorKind::InvalidData, "a sealed backup object shorter than its header")
            } else {
                e
            }
        })?;
        let header = check_header(&header, kind)?;
        let key = Key::derive(backup_key, &header, context)?;
        Ok(Self { source, key, chunk: vec![0u8; CHUNK + TAG + 1], pos: 0, end: 0, index: 0, done: false })
    }

    /// Reads and opens the next chunk. A full chunk is never the last; the
    /// one after a full chunk is read with one byte to spare to tell.
    fn next_chunk(&mut self) -> io::Result<()> {
        let want = CHUNK + TAG;
        let mut got = 0;
        while got < want {
            let n = self.source.read(&mut self.chunk[got..want])?;
            if n == 0 {
                break;
            }
            got += n;
        }
        let last = got < want;
        if got < TAG {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "a sealed backup object was cut short"));
        }
        let plain = self.key.open(self.index, last, &mut self.chunk[..got])?.len();
        self.index += 1;
        self.pos = 0;
        self.end = plain;
        if last {
            self.done = true;
        }
        Ok(())
    }
}

impl<R: Read> Read for OpenReader<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        while self.pos == self.end {
            if self.done {
                return Ok(0);
            }
            self.next_chunk()?;
        }
        let n = (self.end - self.pos).min(out.len());
        out[..n].copy_from_slice(&self.chunk[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

/// Seals `len` plaintext bytes read from `source` as they are pulled: what a
/// snapshot archive entry reads from, since the archive is written by
/// pulling a known length out of a reader. `len` must be exactly what
/// `source` yields (an error, not a short envelope, otherwise).
pub struct SealReader<R: Read> {
    source: R,
    key: Key,
    remaining: u64,
    index: u64,
    last_index: u64,
    out: Vec<u8>,
    pos: usize,
    done: bool,
}

impl<R: Read> SealReader<R> {
    pub fn new(source: R, len: u64, backup_key: &[u8; 32], kind: Kind, context: &str) -> io::Result<Self> {
        let header = new_header(kind)?;
        let key = Key::derive(backup_key, &header, context)?;
        let mut out = Vec::with_capacity(CHUNK + TAG);
        out.extend_from_slice(&header);
        Ok(Self { source, key, remaining: len, index: 0, last_index: len / CHUNK as u64, out, pos: 0, done: false })
    }

    fn refill(&mut self) -> io::Result<()> {
        let last = self.index == self.last_index;
        let take = if last { self.remaining as usize } else { CHUNK };
        self.out.clear();
        self.out.resize(take, 0);
        self.source.read_exact(&mut self.out).map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                io::Error::new(io::ErrorKind::UnexpectedEof, "a file shrank while it was sealed for a backup")
            } else {
                e
            }
        })?;
        self.remaining -= take as u64;
        self.key.seal(self.index, last, &mut self.out)?;
        self.index += 1;
        self.pos = 0;
        if last {
            self.done = true;
        }
        Ok(())
    }
}

impl<R: Read> Read for SealReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.pos == self.out.len() {
            if self.done {
                return Ok(0);
            }
            self.refill()?;
        }
        let n = (self.out.len() - self.pos).min(buf.len());
        buf[..n].copy_from_slice(&self.out[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

/// Opens an envelope pushed into it piece by piece, handing each
/// authenticated piece of plaintext to `sink`: what unpacking an archive
/// entry does, since the archive pushes an entry's bytes. Nothing reaches
/// `sink` that did not authenticate; [`OpenWriter::finish`] is what checks
/// the envelope was whole.
pub struct OpenWriter<F: FnMut(&[u8]) -> io::Result<()>> {
    sink: F,
    backup_key: Zeroizing<[u8; 32]>,
    kind: Kind,
    context: String,
    key: Option<Key>,
    buf: Vec<u8>,
    index: u64,
}

impl<F: FnMut(&[u8]) -> io::Result<()>> OpenWriter<F> {
    pub fn new(sink: F, backup_key: &[u8; 32], kind: Kind, context: &str) -> Self {
        Self {
            sink,
            backup_key: Zeroizing::new(*backup_key),
            kind,
            context: context.to_string(),
            key: None,
            buf: Vec::with_capacity(2 * (CHUNK + TAG)),
            index: 0,
        }
    }

    pub fn push(&mut self, mut data: &[u8]) -> io::Result<()> {
        if self.key.is_none() {
            let need = HEADER_LEN - self.buf.len();
            let take = need.min(data.len());
            self.buf.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.buf.len() < HEADER_LEN {
                return Ok(());
            }
            let header = check_header(&self.buf, self.kind)?;
            self.key = Some(Key::derive(&self.backup_key, &header, &self.context)?);
            self.buf.clear();
        }
        self.buf.extend_from_slice(data);
        // A full chunk is opened only once something follows it: only then
        // is it known not to be the last.
        while self.buf.len() > CHUNK + TAG {
            let key = self.key.as_ref().expect("derived above");
            let plain = key.open(self.index, false, &mut self.buf[..CHUNK + TAG])?.len();
            (self.sink)(&self.buf[..plain])?;
            self.buf.drain(..CHUNK + TAG);
            self.index += 1;
        }
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<()> {
        let key = self
            .key
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "a sealed backup object shorter than its header"))?;
        if self.buf.len() < TAG || self.buf.len() >= CHUNK + TAG {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "a sealed backup object was cut short"));
        }
        let plain = key.open(self.index, true, &mut self.buf[..])?.len();
        (self.sink)(&self.buf[..plain])
    }
}
