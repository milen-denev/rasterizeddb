//! `.crdb` files: a table's rows written to a file, and a file taken into a
//! table.
//!
//! A `.crdb` file holds rows column by column, encoded and compressed as the
//! server's columnar tables hold them, with a header of its own and a
//! SHA-256 over all of it. It is what carries rows from one database to
//! another, or out of one for good:
//!
//! ```no_run
//! # async fn demo(client: &rasterizeddb_client::Client) -> rasterizeddb_client::Result<()> {
//! use rasterizeddb_client::crdb::{Export, Import};
//!
//! // Every row of `events` into a file; `drain` deletes them once the file
//! // is safely on disk.
//! let written = client.export_crdb("events", "events-2026-01.crdb", &Export::new().drain(true)).await?;
//! println!("{} rows, {} bytes", written.rows, written.bytes);
//!
//! // And into a table of another database. `once` refuses nothing and
//! // takes nothing when the same file was imported there before.
//! let taken = client.import_crdb("events", "events-2026-01.crdb", &Import::new().once(true)).await?;
//! println!("{} rows", taken.rows);
//! # Ok(()) }
//! ```
//!
//! Both run in one transaction on a connection of their own. An export with
//! `drain` commits only after the file has been written, checked against
//! its hash, synced and renamed into place: a failure before that leaves the
//! table as it was and no file. Should the commit's own answer be lost
//! ([`Error::is_commit_outcome_unknown`](crate::Error::is_commit_outcome_unknown)),
//! the file exists and the rows may too: import such a file with `once`,
//! which takes a file id one time only.
//!
//! An import matches the file's columns to the table's by name. A column
//! the table does not have refuses the file; one the file does not have
//! takes the column's default, or NULL. [`Import::set`] gives a column one
//! value in every row.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use crate::params::{quote_bytes, quote_ident, render_dyn};
use crate::simple::SimpleResult;
use crate::{Client, Error, Result, SimpleSession, ToSql};

/// The bytes of a file one statement carries to the server.
const PIECE: usize = 256 << 10;
/// The pieces of a file read from the server at a time.
const PIECES_AT_ONCE: u64 = 4;
/// What every `.crdb` file begins with.
pub const MAGIC: &[u8; 8] = b"CRDB\x01\r\n\0";

/// How far a transfer has come: the file's bytes written or sent so far.
///
/// Clones share one count, so a caller keeps one and gives the other to
/// [`Export::progress`] or [`Import::progress`], and reads it while the call
/// runs.
#[derive(Debug, Clone, Default)]
pub struct Progress(std::sync::Arc<std::sync::atomic::AtomicU64>);

impl Progress {
    /// A count at nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// The bytes so far.
    pub fn bytes(&self) -> u64 {
        self.0.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn set(&self, bytes: u64) {
        self.0.store(bytes, std::sync::atomic::Ordering::Relaxed);
    }
}

impl PartialEq for Progress {
    /// The same count, not merely one that stands at the same number.
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Progress {}

/// How [`Client::export_crdb`] writes a file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Export {
    drain: bool,
    replace: bool,
    meta: Vec<u8>,
    file_id: Option<[u8; 16]>,
    progress: Option<Progress>,
}

impl Export {
    /// Every row, and the table left as it is.
    pub fn new() -> Self {
        Self::default()
    }

    /// Deletes the rows the file holds, in the transaction that wrote it,
    /// which commits once the file is durable.
    ///
    /// The file may then be the only copy of its rows, so a drain does not
    /// replace a file already at the path: it fails and deletes nothing.
    /// [`Export::replace`] allows it.
    pub fn drain(mut self, drain: bool) -> Self {
        self.drain = drain;
        self
    }

    /// Lets a [`drain`](Self::drain) replace a file already at the path. An
    /// export that drains nothing always does.
    pub fn replace(mut self, replace: bool) -> Self {
        self.replace = replace;
        self
    }

    /// A block of the caller's own in the file's header, kept byte for byte
    /// and never read by the server: at most 1 MiB.
    pub fn meta(mut self, meta: impl Into<Vec<u8>>) -> Self {
        self.meta = meta.into();
        self
    }

    /// The file's id, which [`Import::once`] knows it by. A random one
    /// otherwise.
    pub fn file_id(mut self, id: [u8; 16]) -> Self {
        self.file_id = Some(id);
        self
    }

    /// Counts the bytes written to the file here as they are written.
    pub fn progress(mut self, progress: Progress) -> Self {
        self.progress = Some(progress);
        self
    }
}

/// What [`Client::export_crdb`] wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exported {
    /// The rows in the file.
    pub rows: u64,
    /// The file's length.
    pub bytes: u64,
    /// The file's id.
    pub file_id: [u8; 16],
    /// The SHA-256 the file ends with, of every byte before it.
    pub sha256: [u8; 32],
}

/// How [`Client::import_crdb`] takes a file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Import {
    once: bool,
    set: Vec<(String, String)>,
    publish_to: Option<String>,
    progress: Option<Progress>,
}

impl Import {
    /// Every row, whether or not the file was imported before.
    pub fn new() -> Self {
        Self::default()
    }

    /// Takes a file id once per table: a file imported there before is
    /// answered with no rows ([`Imported::repeat`]).
    pub fn once(mut self, once: bool) -> Self {
        self.once = once;
        self
    }

    /// Gives `column` this value in every imported row, whatever the file
    /// holds for it.
    pub fn set(mut self, column: &str, value: &dyn ToSql) -> Result<Self> {
        let literal = render_dyn("$1", &[value])?;
        self.set.push((quote_ident(column)?, literal));
        Ok(self)
    }

    /// Gives `column` the server's `now()` in every imported row.
    pub fn set_now(mut self, column: &str) -> Result<Self> {
        self.set.push((quote_ident(column)?, "now()".to_string()));
        Ok(self)
    }

    /// Publishes one message to this broker topic when the import commits:
    /// a JSON object with the table, the file's id and hash, and its rows.
    pub fn publish_to(mut self, topic: &str) -> Self {
        self.publish_to = Some(topic.to_string());
        self
    }

    /// Counts the file's bytes sent to the server here as they are sent. The
    /// server still has the import itself to do once they all are.
    pub fn progress(mut self, progress: Progress) -> Self {
        self.progress = Some(progress);
        self
    }
}

/// What [`Client::import_crdb`] took.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Imported {
    /// The rows stored.
    pub rows: u64,
    /// The file was imported before and [`Import::once`] was asked: nothing
    /// was taken from it.
    pub repeat: bool,
}

/// A `.crdb` file's header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileInfo {
    /// The file's id.
    pub file_id: [u8; 16],
    /// When it was written, in microseconds since 1970-01-01 UTC.
    pub made_at: i64,
    /// The rows it holds.
    pub rows: u64,
    /// The row groups they are in.
    pub groups: u32,
    /// The caller's block ([`Export::meta`]).
    pub meta: Vec<u8>,
    /// The table it was written from.
    pub table: String,
    /// Its columns: each one's name and its type as SQL writes it.
    pub columns: Vec<(String, String)>,
}

fn file_error(path: &Path, what: &str, e: impl std::fmt::Display) -> Error {
    Error::File(format!("{}: {what}: {e}", path.display()))
}

/// Refuses a path something is at: what a drain wrote may be nowhere else.
fn nothing_at(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(file_error(path, "could not be looked at", e)),
        Ok(_) => Err(Error::File(format!(
            "{}: there is a file already, and a drain does not replace one: it may be the only copy of its rows (nothing was deleted; allow it with `replace`)",
            path.display()
        ))),
    }
}

/// Reads a file's header, checked by the header's own checksum. The rest of
/// the file is not read: [`verify`] does that.
pub fn info(path: impl AsRef<Path>) -> Result<FileInfo> {
    let path = path.as_ref();
    let mut file = std::fs::File::open(path).map_err(|e| file_error(path, "could not be opened", e))?;
    let mut head = [0u8; 12];
    file.read_exact(&mut head).map_err(|e| file_error(path, "is not a .crdb file", e))?;
    if &head[..8] != MAGIC {
        return Err(file_error(path, "is not a .crdb file", "it does not begin as one"));
    }
    let len = u32::from_le_bytes(head[8..12].try_into().unwrap()) as usize;
    if len > 16 << 20 {
        return Err(file_error(path, "is not a .crdb file", format!("a header of {len} bytes")));
    }
    let mut header = vec![0u8; len + 4];
    file.read_exact(&mut header).map_err(|e| file_error(path, "ends early", e))?;
    let crc = u32::from_le_bytes(header[len..].try_into().unwrap());
    header.truncate(len);
    if crc32(&header) != crc {
        return Err(file_error(path, "is damaged", "its header's checksum does not match"));
    }
    parse_header(&header).ok_or_else(|| file_error(path, "is damaged", "its header cannot be read"))
}

struct Cursor<'a> {
    buf: &'a [u8],
    at: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let out = self.buf.get(self.at..self.at.checked_add(n)?)?;
        self.at += n;
        Some(out)
    }
    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_le_bytes(self.take(2)?.try_into().ok()?))
    }
    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }
    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }
    fn text(&mut self) -> Option<String> {
        let n = self.u16()? as usize;
        String::from_utf8(self.take(n)?.to_vec()).ok()
    }
}

fn parse_header(h: &[u8]) -> Option<FileInfo> {
    let mut c = Cursor { buf: h, at: 0 };
    let version = c.u16()?;
    let _flags = c.u16()?;
    if version != 1 {
        return None;
    }
    let file_id: [u8; 16] = c.take(16)?.try_into().ok()?;
    let made_at = c.u64()? as i64;
    let rows = c.u64()?;
    let groups = c.u32()?;
    let n = c.u32()? as usize;
    let meta = c.take(n)?.to_vec();
    let table = c.text()?;
    let n = c.u16()? as usize;
    let mut columns = Vec::with_capacity(n);
    for _ in 0..n {
        let name = c.text()?;
        let sql_type = c.text()?;
        c.take(3)?;
        columns.push((name, sql_type));
    }
    Some(FileInfo { file_id, made_at, rows, groups, meta, table, columns })
}

/// CRC-32 (IEEE), as the header is checked by.
fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for b in bytes {
        crc ^= *b as u32;
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xEDB8_8320 & (!(crc & 1)).wrapping_add(1));
        }
    }
    !crc
}

/// Reads the whole file and checks it against the SHA-256 it ends with: the
/// hash, when the file is what it says.
pub fn verify(path: impl AsRef<Path>) -> Result<[u8; 32]> {
    let path = path.as_ref();
    let mut file = std::fs::File::open(path).map_err(|e| file_error(path, "could not be opened", e))?;
    let len = file.metadata().map_err(|e| file_error(path, "could not be read", e))?.len();
    if len < 8 + 4 + 4 + 1 + 32 {
        return Err(file_error(path, "is not a .crdb file", "it is too short"));
    }
    let mut hash = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
    let mut left = len - 32;
    let mut buf = vec![0u8; 1 << 20];
    while left > 0 {
        let n = (left as usize).min(buf.len());
        file.read_exact(&mut buf[..n]).map_err(|e| file_error(path, "could not be read", e))?;
        hash.update(&buf[..n]);
        left -= n as u64;
    }
    let mut said = [0u8; 32];
    file.read_exact(&mut said).map_err(|e| file_error(path, "could not be read", e))?;
    if hash.finish().as_ref() != said {
        return Err(file_error(path, "is damaged", "its SHA-256 does not match its content"));
    }
    Ok(said)
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    let digits = text.strip_prefix("\\x")?.as_bytes();
    if digits.len() % 2 != 0 {
        return None;
    }
    digits.chunks(2).map(|p| Some(((p[0] as char).to_digit(16)? * 16 + (p[1] as char).to_digit(16)?) as u8)).collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn pieces_name() -> Result<String> {
    let mut id = [0u8; 8];
    crate::types::random_bytes(&mut id).map_err(|e| Error::Param(format!("no random bytes for a table's name: {e}")))?;
    Ok(format!("rdb_crdb_pieces_{}", hex(&id)))
}

/// The count an `EXPORT n` or `IMPORT n` tag carries.
fn counted(tag: &str) -> u64 {
    tag.rsplit(' ').next().and_then(|n| n.parse().ok()).unwrap_or(0)
}

/// The one result of a statement sent alone.
async fn one(session: &SimpleSession, sql: &str) -> Result<SimpleResult> {
    let answer = session.query(sql).await?;
    answer.results.into_iter().next().ok_or_else(|| Error::Protocol(format!("no answer to {}", sql.split(' ').next().unwrap_or_default())))
}

/// Ends the block a failed call left open, whatever its state.
async fn give_up(session: &SimpleSession) {
    let _ = session.query("ROLLBACK").await;
}

fn tmp_of(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".part");
    path.with_file_name(name)
}

impl Client {
    /// Writes every row of `table` to a `.crdb` file at `path`, replacing a
    /// file already there unless it drains the table ([`Export::replace`]).
    /// See the [module](crate::crdb).
    ///
    /// The file is written beside `path` under another name, checked
    /// against the hash it ends with, synced, and renamed into place; only
    /// then does the transaction commit, which is when [`Export::drain`]'s
    /// delete takes effect.
    ///
    /// Needs a server that knows `.crdb` files (1.2.9, with the `columnar`
    /// feature) and the right to create a table: the file comes through one,
    /// made for the call and dropped by it.
    pub async fn export_crdb(&self, table: &str, path: impl AsRef<Path>, options: &Export) -> Result<Exported> {
        let path = path.as_ref();
        let keep = options.drain && !options.replace;
        if keep {
            nothing_at(path)?;
        }
        let pieces = pieces_name()?;
        let mut sql = format!("EXPORT CRDB FROM {} INTO {pieces}", quote_ident(table)?);
        if options.drain {
            sql.push_str(" DRAIN");
        }
        if !options.meta.is_empty() {
            sql.push_str(&format!(" META '{}'", hex(&options.meta)));
        }
        if let Some(id) = options.file_id {
            sql.push_str(&format!(" FILE ID '{}'", hex(&id)));
        }
        let session = self.simple_session().await?;
        session.query("BEGIN").await?;
        let tmp = tmp_of(path);
        let written = self.export_in(&session, &sql, &pieces, path, &tmp, keep, options.progress.as_ref()).await;
        if written.is_err() {
            give_up(&session).await;
            let _ = std::fs::remove_file(&tmp);
        }
        written
    }

    #[allow(clippy::too_many_arguments)]
    async fn export_in(
        &self,
        session: &SimpleSession,
        sql: &str,
        pieces: &str,
        path: &Path,
        tmp: &Path,
        keep: bool,
        progress: Option<&Progress>,
    ) -> Result<Exported> {
        let rows = counted(one(session, sql).await?.tag());
        let mut file = std::fs::File::create(tmp).map_err(|e| file_error(tmp, "could not be created", e))?;
        let mut hash = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
        // The last 32 bytes are the hash itself: held back from it.
        let mut tail: Vec<u8> = Vec::new();
        let mut bytes = 0u64;
        let mut at = 0u64;
        loop {
            let select = format!("SELECT piece FROM {pieces} WHERE seq >= {at} AND seq < {} ORDER BY seq", at + PIECES_AT_ONCE);
            let SimpleResult::Rows { rows: got, .. } = one(session, &select).await? else {
                return Err(Error::Protocol("the file's pieces were not answered as rows".to_string()));
            };
            let n = got.len() as u64;
            for row in got {
                let piece = row.into_iter().next().flatten().and_then(|text| unhex(&text));
                let Some(piece) = piece else {
                    return Err(Error::Protocol("a piece of the file was not answered as bytes".to_string()));
                };
                file.write_all(&piece).map_err(|e| file_error(tmp, "could not be written", e))?;
                bytes += piece.len() as u64;
                if let Some(progress) = progress {
                    progress.set(bytes);
                }
                tail.extend_from_slice(&piece);
                if tail.len() > 32 {
                    let keep = tail.len() - 32;
                    hash.update(&tail[..keep]);
                    tail.drain(..keep);
                }
            }
            if n < PIECES_AT_ONCE {
                break;
            }
            at += PIECES_AT_ONCE;
        }
        let sha256: [u8; 32] = match <[u8; 32]>::try_from(tail.as_slice()) {
            Ok(said) if hash.finish().as_ref() == said => said,
            _ => return Err(file_error(tmp, "is not the file the server wrote", "its SHA-256 does not match its content")),
        };
        file.sync_all().map_err(|e| file_error(tmp, "could not be synced", e))?;
        drop(file);
        let file_id = info(tmp)?.file_id;
        if keep {
            // Again: another export may have put one there meanwhile.
            nothing_at(path)?;
        }
        std::fs::rename(tmp, path).map_err(|e| file_error(path, "could not be put in place", e))?;
        // The rename itself, where a directory can be synced.
        if let Some(dir) = path.parent().map(|d| if d.as_os_str().is_empty() { Path::new(".") } else { d })
            && let Ok(dir) = std::fs::File::open(dir)
        {
            let _ = dir.sync_all();
        }
        session.query(&format!("DROP TABLE {pieces}")).await?;
        session.query("COMMIT").await?;
        Ok(Exported { rows, bytes, file_id, sha256 })
    }

    /// Takes the `.crdb` file at `path` into `table`: all of it or none of
    /// it. See the [module](crate::crdb).
    ///
    /// The file is checked by the server, chunk by chunk and against the
    /// hash it ends with, before the import commits.
    pub async fn import_crdb(&self, table: &str, path: impl AsRef<Path>, options: &Import) -> Result<Imported> {
        let path = path.as_ref();
        let pieces = pieces_name()?;
        let mut sql = format!("IMPORT CRDB INTO {} FROM {pieces}", quote_ident(table)?);
        if options.once {
            sql.push_str(" ONCE");
        }
        if !options.set.is_empty() {
            let pairs: Vec<String> = options.set.iter().map(|(c, v)| format!("{c} = {v}")).collect();
            sql.push_str(&format!(" SET ({})", pairs.join(", ")));
        }
        if let Some(topic) = &options.publish_to {
            sql.push_str(&format!(" PUBLISH TO {}", quote_ident(topic)?));
        }
        let mut file = std::fs::File::open(path).map_err(|e| file_error(path, "could not be opened", e))?;
        let session = self.simple_session().await?;
        session.query("BEGIN").await?;
        let taken = async {
            session.query(&format!("CREATE TABLE {pieces} (seq INTEGER PRIMARY KEY, piece BYTEA NOT NULL)")).await?;
            let mut buf = vec![0u8; PIECE];
            let mut seq = 0u64;
            let mut sent = 0u64;
            loop {
                let mut n = 0;
                while n < buf.len() {
                    match file.read(&mut buf[n..]).map_err(|e| file_error(path, "could not be read", e))? {
                        0 => break,
                        k => n += k,
                    }
                }
                if n == 0 {
                    break;
                }
                session.query(&format!("INSERT INTO {pieces} (seq, piece) VALUES ({seq}, {})", quote_bytes(&buf[..n]))).await?;
                seq += 1;
                sent += n as u64;
                if let Some(progress) = &options.progress {
                    progress.set(sent);
                }
                if n < buf.len() {
                    break;
                }
            }
            let answer = session.query(&sql).await?;
            let repeat = answer.notices.iter().any(|n| n.contains("was imported into"));
            let rows = answer.results.first().map_or(0, |r| counted(r.tag()));
            session.query(&format!("DROP TABLE {pieces}")).await?;
            session.query("COMMIT").await?;
            Ok(Imported { rows, repeat: repeat && rows == 0 })
        }
        .await;
        if taken.is_err() {
            give_up(&session).await;
        }
        taken
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a drain wrote may be nowhere else: only a path with nothing at
    /// it is taken.
    #[test]
    fn a_drain_takes_a_free_path_only() {
        let dir = std::env::temp_dir().join(format!("rdb_crdb_free_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("a.crdb");
        nothing_at(&path).unwrap();
        std::fs::write(&path, b"kept").unwrap();
        let refused = nothing_at(&path).unwrap_err().to_string();
        assert!(refused.contains("there is a file already"), "{refused}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_checksum_is_the_usual_one() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0);
    }

    #[test]
    fn bytes_come_back_from_their_text() {
        assert_eq!(unhex("\\x00ff10").unwrap(), vec![0, 255, 16]);
        assert_eq!(unhex("\\x").unwrap(), Vec::<u8>::new());
        assert!(unhex("00ff").is_none());
        assert!(unhex("\\x0").is_none());
        assert_eq!(hex(&[0, 255, 16]), "00ff10");
    }

    #[test]
    fn a_header_is_read() {
        let mut h = Vec::new();
        h.extend_from_slice(&1u16.to_le_bytes());
        h.extend_from_slice(&1u16.to_le_bytes());
        h.extend_from_slice(&[7u8; 16]);
        h.extend_from_slice(&5i64.to_le_bytes());
        h.extend_from_slice(&9u64.to_le_bytes());
        h.extend_from_slice(&2u32.to_le_bytes());
        h.extend_from_slice(&3u32.to_le_bytes());
        h.extend_from_slice(b"abc");
        h.extend_from_slice(&2u16.to_le_bytes());
        h.extend_from_slice(b"ev");
        h.extend_from_slice(&1u16.to_le_bytes());
        h.extend_from_slice(&2u16.to_le_bytes());
        h.extend_from_slice(b"id");
        h.extend_from_slice(&6u16.to_le_bytes());
        h.extend_from_slice(b"BIGINT");
        h.extend_from_slice(&[1, 8, 0]);
        let info = parse_header(&h).unwrap();
        assert_eq!((info.file_id, info.made_at, info.rows, info.groups), ([7u8; 16], 5, 9, 2));
        assert_eq!((info.meta.as_slice(), info.table.as_str()), (b"abc".as_slice(), "ev"));
        assert_eq!(info.columns, vec![("id".to_string(), "BIGINT".to_string())]);
        assert!(parse_header(&h[..h.len() - 1]).is_none());
    }
}
