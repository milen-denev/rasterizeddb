//! `COPY t FROM STDIN` into a sharded table, split by the shard each row
//! goes to (sharding-plan.md §8.5).
//!
//! The gateway answers the client's COPY itself (CopyInResponse), reads its
//! rows as they come, takes each row's key field, hashes it as every router
//! does (`route::param_block`, the key's text) and appends the row, as
//! written, to that shard's buffer. A shard's own `COPY` opens on its first
//! row and gets its rows in CopyData of up to [`FLUSH_BYTES`]. At CopyDone
//! each shard's COPY ends and the counts are summed.
//!
//! Under `two_phase` the whole load is one transaction (the client's, or one
//! of the gateway's own, committed in two phases): a bad row anywhere loads
//! nothing. Without it, `SET rdb.split_bulk_writes = on` allows a split that
//! is not atomic: each shard's COPY commits alone, and a failure names the
//! shards that loaded.
//!
//! Text and CSV formats (`DELIMITER`, `NULL`, `HEADER`, `QUOTE`, `ESCAPE`);
//! not binary. A header line goes to every shard as its first line, so each
//! skips it, or compares it (`HEADER MATCH`), as the client asked.

use std::collections::BTreeMap;

use rasterizeddb_router::KeyFamily;

use crate::pg::Held;

/// A shard's buffered rows are sent once they pass this.
pub const FLUSH_BYTES: usize = 256 << 10;

/// The longest line of a COPY, as on a shard (and in PostgreSQL).
const LONGEST_LINE: usize = 1 << 30;

/// A `COPY … FROM STDIN` statement, as far as splitting it needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CopyIn {
    pub table: String,
    /// The column list as written, when there is one.
    pub columns: Option<Vec<String>>,
    pub csv: bool,
    pub delimiter: u8,
    pub quote: u8,
    pub escape: u8,
    pub header: bool,
    /// `HEADER MATCH`: a shard compares the first line with the columns.
    pub header_match: bool,
    pub null: Vec<u8>,
    /// Why its rows cannot be split: a format or an option that is not read
    /// here. A shard may take it all the same, for a table that is whole there.
    pub refused: Option<String>,
}

fn unquote_ident(s: &str) -> String {
    let s = s.trim();
    match s.strip_prefix('"').and_then(|r| r.strip_suffix('"')) {
        Some(q) => q.replace("\"\"", "\""),
        None => s.to_ascii_lowercase(),
    }
}

fn single_char(v: &str, what: &str) -> Result<u8, String> {
    let t = v.trim();
    let t = t.strip_prefix(['E', 'e']).unwrap_or(t);
    let inner = t.strip_prefix('\'').and_then(|r| r.strip_suffix('\'')).ok_or_else(|| format!("0A000: COPY {what} takes a quoted character"))?;
    let inner = inner.replace("''", "'");
    let inner = match inner.as_str() {
        "\\t" => "\t".to_string(),
        other => other.to_string(),
    };
    match inner.as_bytes() {
        [c] => Ok(*c),
        _ => Err(format!("0A000: COPY {what} must be a single one-byte character")),
    }
}

fn quoted_text(v: &str, what: &str) -> Result<Vec<u8>, String> {
    let t = v.trim();
    let inner = t.strip_prefix('\'').and_then(|r| r.strip_suffix('\'')).ok_or_else(|| format!("0A000: COPY {what} takes a quoted string"))?;
    Ok(inner.replace("''", "'").into_bytes())
}

/// Splits `s` at top-level commas (outside quotes).
fn split_options(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let (mut cur, mut quoted) = (String::new(), false);
    for c in s.chars() {
        match c {
            '\'' => {
                quoted = !quoted;
                cur.push(c);
            }
            ',' if !quoted => {
                out.push(std::mem::take(&mut cur));
            }
            _ => cur.push(c),
        }
    }
    if !cur.trim().is_empty() {
        out.push(cur);
    }
    out
}

/// The names of a column list: a quoted one may have a comma in it.
fn names(list: &str) -> impl Iterator<Item = &str> {
    let mut rest = Some(list);
    std::iter::from_fn(move || {
        let list = rest?;
        let comma = crate::split::find(list, b',');
        rest = comma.map(|at| &list[at + 1..]);
        Some(&list[..comma.unwrap_or(list.len())])
    })
}

/// The longest options and the most columns that are taken apart: a statement
/// can be as large as a message, and its words cost many times its text.
const MAX_OPTIONS: usize = 64 << 10;
const MAX_COLUMNS: usize = i16::MAX as usize;

/// `COPY t [(cols)] FROM STDIN [[WITH] (options) | legacy options]`; `None`
/// for any other statement (a COPY TO, a COPY from a file or program),
/// `Some(Err)` for one that is not taken apart. One whose options do not let it
/// be split says so in [`CopyIn::refused`].
pub fn parse(sql: &str) -> Option<Result<CopyIn, String>> {
    let one = crate::split::one(sql);
    let t = one.as_deref().unwrap_or_else(|| crate::split::past(sql).trim_end());
    if !t.get(..4)?.eq_ignore_ascii_case("copy") || !t.as_bytes().get(4)?.is_ascii_whitespace() {
        return None;
    }
    let rest = t[4..].trim_start();
    // The table, up to its column list or FROM.
    let from_at = crate::split::words(rest).find(|(_, w)| w.eq_ignore_ascii_case("from"))?.0;
    let target = rest[..from_at].trim();
    let (table, columns) = match crate::split::find(target, b'(') {
        Some(open) => {
            let close = target.rfind(')')?;
            let list = target.get(open + 1..close)?;
            if names(list).nth(MAX_COLUMNS).is_some() {
                return Some(Err(format!("54011: a COPY names at most {MAX_COLUMNS} columns")));
            }
            let cols = names(list).map(unquote_ident).collect();
            (unquote_ident(&target[..open]), Some(cols))
        }
        None => (unquote_ident(target), None),
    };
    let after = rest[from_at + 4..].trim_start();
    if !after.get(..5)?.eq_ignore_ascii_case("stdin") {
        return None;
    }
    let mut c = CopyIn { table, columns, csv: false, delimiter: b'\t', quote: b'"', escape: b'"', header: false, header_match: false, null: b"\\N".to_vec(), refused: None };
    c.refused = c.read_options(after[5..].trim()).err();
    Some(Ok(c))
}

impl CopyIn {
    /// Takes what is behind `STDIN`.
    fn read_options(&mut self, mut opts: &str) -> Result<(), String> {
        let c = self;
        if opts.len() > MAX_OPTIONS {
            return Err(format!("54000: the options of a COPY are longer than {MAX_OPTIONS} bytes"));
        }
        if opts.get(..4).is_some_and(|w| w.eq_ignore_ascii_case("with")) {
            opts = opts[4..].trim_start();
        }
        let mut explicit_null = None;
        let mut explicit_delim = None;
        let mut explicit_escape = None;
        if let Some(inner) = opts.strip_prefix('(') {
            let inner = inner.strip_suffix(')').unwrap_or(inner);
            for opt in split_options(inner) {
                let opt = opt.trim();
                let (name, value) = opt.split_once(char::is_whitespace).map(|(n, v)| (n, v.trim())).unwrap_or((opt, ""));
                match name.to_ascii_uppercase().as_str() {
                    "FORMAT" => match value.trim_matches('\'').to_ascii_lowercase().as_str() {
                        "text" => c.csv = false,
                        "csv" => c.csv = true,
                        "binary" => return Err("0A000: a binary COPY into a sharded table is not split across shards; use text or csv".into()),
                        other => return Err(format!("22023: COPY format \"{other}\" not recognized")),
                    },
                    "DELIMITER" => explicit_delim = Some(single_char(value, "DELIMITER")?),
                    "NULL" => explicit_null = Some(quoted_text(value, "NULL")?),
                    "HEADER" => {
                        let asked = value.trim_matches('\'').to_ascii_lowercase();
                        c.header = !matches!(asked.as_str(), "false" | "off" | "0");
                        c.header_match = asked == "match";
                    }
                    "QUOTE" => c.quote = single_char(value, "QUOTE")?,
                    "ESCAPE" => explicit_escape = Some(single_char(value, "ESCAPE")?),
                    "ENCODING" if value.trim_matches('\'').eq_ignore_ascii_case("utf8") || value.trim_matches('\'').eq_ignore_ascii_case("utf-8") => {}
                    "FREEZE" => {}
                    other => return Err(format!("0A000: COPY option {other} is not split across shards")),
                }
            }
        } else {
            // The legacy spelling: CSV, HEADER, DELIMITER [AS] 'x', NULL [AS] 'x'.
            let words: Vec<&str> = opts.split_whitespace().collect();
            let mut i = 0;
            while i < words.len() {
                let w = words[i].to_ascii_uppercase();
                let value = |i: usize| {
                    let j = if words.get(i + 1).is_some_and(|w| w.eq_ignore_ascii_case("as")) { i + 2 } else { i + 1 };
                    (words.get(j).copied().unwrap_or(""), j)
                };
                match w.as_str() {
                    "CSV" => c.csv = true,
                    "HEADER" => c.header = true,
                    "BINARY" => return Err("0A000: a binary COPY into a sharded table is not split across shards; use text or csv".into()),
                    "DELIMITER" | "NULL" | "QUOTE" | "ESCAPE" => {
                        let (v, j) = value(i);
                        match w.as_str() {
                            "DELIMITER" => explicit_delim = Some(single_char(v, "DELIMITER")?),
                            "NULL" => explicit_null = Some(quoted_text(v, "NULL")?),
                            "QUOTE" => c.quote = single_char(v, "QUOTE")?,
                            _ => explicit_escape = Some(single_char(v, "ESCAPE")?),
                        }
                        i = j;
                    }
                    other => return Err(format!("0A000: COPY option {other} is not split across shards")),
                }
                i += 1;
            }
        }
        if c.csv {
            c.delimiter = explicit_delim.unwrap_or(b',');
            c.null = explicit_null.unwrap_or_default();
            c.escape = explicit_escape.unwrap_or(c.quote);
        } else {
            c.delimiter = explicit_delim.unwrap_or(b'\t');
            c.null = explicit_null.unwrap_or_else(|| b"\\N".to_vec());
        }
        Ok(())
    }
}

/// Whether the byte at `at` stands behind a backslash that is not itself
/// escaped.
fn escaped(line: &[u8], at: usize) -> bool {
    line[..at].iter().rev().take_while(|b| **b == b'\\').count() % 2 == 1
}

/// `line` without its line end. In the text format a carriage return behind
/// a backslash is one of the value.
fn without_end<'a>(c: &CopyIn, line: &'a [u8]) -> &'a [u8] {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    match line.strip_suffix(b"\r") {
        Some(cut) if c.csv || !escaped(line, cut.len()) => cut,
        _ => line,
    }
}

/// One row cut out of the stream: its bytes (with its line end) and its
/// fields' raw extents.
pub struct Rows {
    pending: Vec<u8>,
    /// How far `pending` was looked through, and whether that was inside a
    /// CSV quote: a long line is not read again with each message.
    scanned: usize,
    quoted: bool,
    /// What `pending` takes of its database's part of the memory.
    held: Option<Held>,
    /// The end-of-data line (`\.`) was read: the rest is ignored.
    pub ended: bool,
}

impl Rows {
    pub fn new() -> Rows {
        Rows { pending: Vec::new(), scanned: 0, quoted: false, held: None, ended: false }
    }

    /// Counts a line that has not ended yet in `held`.
    pub fn counted_in(mut self, held: Held) -> Rows {
        self.held = Some(held);
        self
    }

    /// Feeds `data`; calls `row` with each complete row (its line end
    /// included). A row split across CopyData messages waits for the rest.
    /// The lines are the ones a shard reads (`pgwire::copy` in the core):
    /// one that ends elsewhere here would go to another row's shard.
    pub fn feed(&mut self, c: &CopyIn, data: &[u8], mut row: impl FnMut(&[u8]) -> Result<(), String>) -> Result<(), String> {
        if self.ended {
            return Ok(());
        }
        self.pending.extend_from_slice(data);
        let mut start = 0;
        let mut i = self.scanned;
        let mut quoted = self.quoted;
        let mut b = std::mem::take(&mut self.pending);
        while i < b.len() {
            let ch = b[i];
            if c.csv {
                if quoted {
                    if ch == c.escape && c.escape != c.quote && i + 1 == b.len() {
                        // What it escapes, if anything, comes next.
                        break;
                    }
                    if ch == c.escape && c.escape != c.quote && b.get(i + 1).is_some_and(|n| *n == c.quote || *n == c.escape) {
                        i += 2;
                        continue;
                    }
                    if ch == c.quote {
                        quoted = false;
                    }
                    i += 1;
                    continue;
                }
                if ch == c.quote {
                    quoted = true;
                    i += 1;
                    continue;
                }
            } else if ch == b'\\' {
                i += 2;
                continue;
            }
            // A carriage return alone ends a line of CSV.
            if c.csv && ch == b'\r' {
                match b.get(i + 1) {
                    // Whether its line feed follows is not known yet.
                    None => break,
                    Some(b'\n') => {
                        i += 1;
                        continue;
                    }
                    Some(_) => {}
                }
            }
            if ch == b'\n' || c.csv && ch == b'\r' {
                let line = &b[start..=i];
                if without_end(c, line) != b"\\." {
                    match line.strip_suffix(b"\r") {
                        // With an empty line sent after it, its carriage
                        // return would begin that one's end.
                        Some(cut) => row(&[cut, b"\n"].concat())?,
                        None => row(line)?,
                    }
                } else if !c.csv {
                    self.ended = true;
                    self.held = None;
                    return Ok(());
                } else if i + 1 == b.len() {
                    // The end of the data when nothing follows, else a value.
                    i = start;
                    break;
                } else {
                    // In quotes: the shard it goes to may be sent no other
                    // row after it, and would take it for the end.
                    row(&[c.quote, b'\\', b'.', c.quote, b'\n'])?;
                }
                start = i + 1;
            }
            i += 1;
        }
        b.drain(..start);
        if b.capacity() > FLUSH_BYTES && b.len() < b.capacity() / 4 {
            b.shrink_to(b.len());
        }
        if b.len() > LONGEST_LINE {
            return Err(format!("54000: a line of the COPY is longer than {LONGEST_LINE} bytes"));
        }
        if self.held.as_mut().is_some_and(|h| !h.hold(b.capacity())) {
            return Err("53200: a line of the COPY takes more memory than this database has left at the gateway".to_string());
        }
        // A text line's last backslash leaves this one past the end.
        self.scanned = i - start;
        self.quoted = quoted;
        self.pending = b;
        Ok(())
    }

    /// At CopyDone: a last row without a line end.
    pub fn finish(&mut self, c: &CopyIn, mut row: impl FnMut(&[u8]) -> Result<(), String>) -> Result<(), String> {
        if self.ended || self.pending.is_empty() {
            return Ok(());
        }
        let mut last = std::mem::take(&mut self.pending);
        if without_end(c, &last) == b"\\." {
            return Ok(());
        }
        // Data that ends within an escape: the backslash is no character,
        // and must not make the line end one.
        if !c.csv && last.ends_with(b"\\") && !escaped(&last, last.len() - 1) {
            last.pop();
        }
        last.push(b'\n');
        row(&last)
    }
}

impl Default for Rows {
    fn default() -> Self {
        Rows::new()
    }
}

/// Field `k` of `line` as text (`None`: NULL).
pub fn field(c: &CopyIn, line: &[u8], k: usize) -> Result<Option<Vec<u8>>, String> {
    let line = without_end(c, line);
    let mut idx = 0;
    let mut i = 0;
    loop {
        // One field from `i`.
        let mut raw = Vec::new();
        let mut was_quoted = false;
        if c.csv {
            let mut quoted = false;
            while i < line.len() {
                let ch = line[i];
                if quoted {
                    if ch == c.escape && line.get(i + 1).is_some_and(|n| *n == c.quote || (*n == c.escape && c.escape != c.quote)) {
                        raw.push(line[i + 1]);
                        i += 2;
                        continue;
                    }
                    if ch == c.quote {
                        quoted = false;
                        i += 1;
                        continue;
                    }
                    raw.push(ch);
                } else if ch == c.quote {
                    quoted = true;
                    was_quoted = true;
                } else if ch == c.delimiter {
                    break;
                } else {
                    raw.push(ch);
                }
                i += 1;
            }
        } else {
            while i < line.len() && line[i] != c.delimiter {
                if line[i] == b'\\' && i + 1 < line.len() {
                    raw.push(b'\\');
                    raw.push(line[i + 1]);
                    i += 2;
                    continue;
                }
                raw.push(line[i]);
                i += 1;
            }
        }
        if idx == k {
            if !was_quoted && raw == c.null {
                return Ok(None);
            }
            return Ok(Some(if c.csv { raw } else { unescape_text(&raw) }));
        }
        if i >= line.len() {
            return Err(format!("22P04: missing data for column {} of the shard key", k + 1));
        }
        i += 1;
        idx += 1;
    }
}

/// A text-format field's backslash escapes resolved.
fn unescape_text(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0;
    while i < raw.len() {
        if raw[i] != b'\\' || i + 1 >= raw.len() {
            out.push(raw[i]);
            i += 1;
            continue;
        }
        let n = raw[i + 1];
        i += 2;
        match n {
            b'b' => out.push(8),
            b'f' => out.push(12),
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'v' => out.push(11),
            b'0'..=b'7' => {
                let mut v = (n - b'0') as u32;
                let mut k = 0;
                while k < 2 && i < raw.len() && (b'0'..=b'7').contains(&raw[i]) {
                    v = v * 8 + (raw[i] - b'0') as u32;
                    i += 1;
                    k += 1;
                }
                out.push(v as u8);
            }
            b'x' if raw.get(i).is_some_and(u8::is_ascii_hexdigit) => {
                let mut v = 0u32;
                let mut k = 0;
                while k < 2 && i < raw.len() && raw[i].is_ascii_hexdigit() {
                    v = v * 16 + (raw[i] as char).to_digit(16).unwrap();
                    i += 1;
                    k += 1;
                }
                out.push(v as u8);
            }
            other => out.push(other),
        }
    }
    out
}

/// What a split COPY in progress holds.
pub struct Split {
    pub copy: CopyIn,
    /// The statement each shard's COPY runs (the client's own).
    pub statement: String,
    pub key: usize,
    pub family: KeyFamily,
    pub rows: Rows,
    /// The CSV header line, sent to each shard first.
    pub header_line: Option<Vec<u8>>,
    pub header_pending: bool,
    /// Each shard's unsent rows, and the shards whose COPY is open.
    pub buffers: BTreeMap<u32, Vec<u8>>,
    pub opened: Vec<u32>,
    /// One transaction over every shard (`two_phase`), and whether it is the
    /// gateway's own.
    pub atomic: bool,
    pub implicit: bool,
    /// The first failure, answered at CopyDone (the client keeps sending
    /// until then).
    pub failure: Option<(String, String)>,
    pub columns: usize,
    /// A reference table: every row to every shard, whose copies must stay
    /// the same (so only under `two_phase`).
    pub broadcast: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copy_statements_are_read() {
        let c = parse("COPY orders (id, \"Store\", v) FROM STDIN WITH (FORMAT csv, HEADER true, DELIMITER ';', NULL 'NA')").unwrap().unwrap();
        assert_eq!(c.table, "orders");
        assert_eq!(c.columns, Some(vec!["id".into(), "Store".into(), "v".into()]));
        assert!(c.csv && c.header);
        assert_eq!((c.delimiter, c.null.as_slice()), (b';', &b"NA"[..]));
        let c = parse("copy t from stdin").unwrap().unwrap();
        assert_eq!((c.csv, c.delimiter, c.null.as_slice()), (false, b'\t', &b"\\N"[..]));
        let c = parse("COPY t FROM STDIN CSV HEADER DELIMITER AS '|'").unwrap().unwrap();
        assert!(c.csv && c.header && c.delimiter == b'|');
        let c = parse("-- a\rCOPY/* b */\"a FROM (b\"\n(\"x,y)\", z)\nFROM\tSTDIN -- c").unwrap().unwrap();
        assert_eq!((c.table.as_str(), c.columns), ("a FROM (b", Some(vec!["x,y)".to_string(), "z".to_string()])));
        // The table is read for the caller to ask what it is.
        for (sql, code) in [
            ("COPY t FROM STDIN; SELECT 1", "0A000: "),
            ("COPY t\nFROM STDIN (FORMAT binary)", "0A000: "),
            ("COPY t FROM STDIN BINARY", "0A000: "),
            ("COPY t FROM\tSTDIN (FORMAT csv, FORCE_NULL (a))", "0A000: "),
            ("COPY t FROM STDIN (FORMAT x)", "22023: "),
            ("COPY t FROM STDIN (DELIMITER 'ab')", "0A000: "),
        ] {
            let c = parse(sql).unwrap().unwrap();
            assert!(c.table == "t" && c.refused.is_some_and(|e| e.starts_with(code)), "{sql}");
        }
        assert_eq!(parse("COPY t FROM STDIN (FORMAT csv)").unwrap().unwrap().refused, None);
        assert!(parse("COPY t FROM STDIN (DELIMITER ';') ;").unwrap().unwrap().delimiter == b';');
        assert!(parse("COPY t TO STDOUT").is_none());
        assert!(parse("COPY t FROM '/etc/passwd'").is_none());
        assert!(parse("COPY t FROM STDIN (HEADER)").unwrap().unwrap().header, "in the text format too, as a shard takes it");
    }

    #[test]
    fn a_very_long_copy_statement_is_not_taken_apart() {
        for sql in [
            format!("COPY t FROM STDIN {}", "csv ".repeat(100_000)),
            format!("COPY t FROM STDIN ({}freeze)", "freeze,".repeat(100_000)),
            format!("COPY t ({}a) FROM STDIN", "a,".repeat(100_000)),
        ] {
            let refused = parse(&sql).unwrap().map_or_else(Some, |c| c.refused);
            assert!(refused.unwrap().starts_with("540"), "{}", &sql[..30]);
        }
    }

    #[test]
    fn rows_are_cut_across_messages_and_quotes() {
        let c = parse("COPY t FROM STDIN (FORMAT csv)").unwrap().unwrap();
        let mut rows = Rows::new();
        let mut got = Vec::new();
        rows.feed(&c, b"1,\"a\nb\",x\n2,", |r| {
            got.push(r.to_vec());
            Ok(())
        })
        .unwrap();
        rows.feed(&c, b"\"c,d\"\n3,e", |r| {
            got.push(r.to_vec());
            Ok(())
        })
        .unwrap();
        rows.finish(&c, |r| {
            got.push(r.to_vec());
            Ok(())
        })
        .unwrap();
        assert_eq!(got, vec![b"1,\"a\nb\",x\n".to_vec(), b"2,\"c,d\"\n".to_vec(), b"3,e\n".to_vec()]);
        assert_eq!(field(&c, &got[1], 1).unwrap(), Some(b"c,d".to_vec()));
        assert_eq!(field(&c, b",x\n", 0).unwrap(), None);
        assert_eq!(field(&c, b"\"\",x\n", 0).unwrap(), Some(Vec::new()));
    }

    /// Wherever the messages are cut, the rows are the same.
    #[test]
    fn rows_do_not_depend_on_where_the_messages_are_cut() {
        for (sql, text) in [
            ("COPY t FROM STDIN (FORMAT csv, ESCAPE '\\')", &b"1,\"a\\\"\nb\",x\n2,\"c\\\\\"\n3,\"\"\n"[..]),
            ("COPY t FROM STDIN (FORMAT csv)", &b"1,\"a\"\"\nb\",x\n2,\"\"\n"[..]),
            ("COPY t FROM STDIN", &b"a\\\nb\tc\nd\\\\\ne\\\\\\\nf\n"[..]),
            ("COPY t FROM STDIN (FORMAT csv)", &b"1\r2\r\n\"3\r\"\n\\.\n4\n"[..]),
        ] {
            let c = parse(sql).unwrap().unwrap();
            let cut = |at: usize| {
                let mut rows = Rows::new();
                let mut got: Vec<Vec<u8>> = Vec::new();
                for part in text.chunks(at) {
                    rows.feed(&c, part, |r| {
                        got.push(r.to_vec());
                        Ok(())
                    })
                    .unwrap();
                }
                got
            };
            let whole = cut(text.len());
            assert!(whole.len() >= 2, "{sql}");
            for at in 1..text.len() {
                assert_eq!(cut(at), whole, "{sql} in parts of {at}");
            }
        }
    }

    /// The rows of `data`, each as `field 0|field 1`, sent in one message.
    fn read(sql: &str, data: &[u8]) -> Vec<String> {
        let c = parse(sql).unwrap().unwrap();
        let (mut rows, mut got) = (Rows::new(), Vec::new());
        let mut row = |r: &[u8]| {
            let text = |k| field(&c, r, k).ok().map(|f| f.map_or("NULL".to_string(), |f| String::from_utf8(f).unwrap()));
            got.push([text(0), text(1)].into_iter().flatten().collect::<Vec<_>>().join("|"));
            Ok(())
        };
        rows.feed(&c, data, &mut row).unwrap();
        rows.finish(&c, &mut row).unwrap();
        got
    }

    /// The answers of PostgreSQL 18, as `pgwire::copy`'s tests have them.
    #[test]
    fn lines_end_where_a_shard_ends_them() {
        let text = |data| read("COPY t FROM STDIN", data);
        assert_eq!(text(b"1\ta\\\nb\n2\tc\n"), ["1|a\nb", "2|c"]);
        assert_eq!(text(b"a\\\r\n"), ["a\r"]);
        assert_eq!(text(b"a\\\\\r\n"), ["a\\"]);
        assert_eq!(text(b"a\\"), ["a"]);
        assert_eq!(text(b"a\\\\"), ["a\\"]);
        assert_eq!(text(b"\\xg\n"), ["xg"]);
        assert_eq!(text(b"a\n\\.\nb\n"), ["a"]);
        let csv = |data| read("COPY t FROM STDIN (FORMAT csv)", data);
        assert_eq!(csv(b"a\r\nb\rc,d\r"), ["a", "b", "c|d"]);
        assert_eq!(csv(b"a\n\\.\nb\n"), ["a", "\\.", "b"]);
        for end in [&b"a\n\\."[..], b"a\n\\.\n", b"a\n\\.\r", b"a\n\\.\r\n"] {
            assert_eq!(csv(end), ["a"], "{end:?}");
        }
        // What a shard is sent for the value is not the end of its data.
        let c = parse("COPY t FROM STDIN (FORMAT csv, QUOTE '~')").unwrap().unwrap();
        let mut sent = Vec::new();
        Rows::new()
            .feed(&c, b"\\.\nb\n", |r| {
                sent.extend_from_slice(r);
                Ok(())
            })
            .unwrap();
        assert_eq!(sent, b"~\\.~\nb\n");
    }

    #[test]
    fn a_header_may_be_matched_in_either_format() {
        let of = |sql: &str| parse(sql).unwrap().map(|c| (c.header, c.header_match)).unwrap();
        assert_eq!(of("COPY t FROM STDIN (HEADER MATCH)"), (true, true));
        assert_eq!(of("COPY t FROM STDIN (FORMAT csv, HEADER)"), (true, false));
        assert_eq!(of("COPY t FROM STDIN (HEADER off)"), (false, false));
    }

    #[test]
    fn a_line_without_an_end_is_refused_at_its_databases_part() {
        let memory = crate::pg::LargeMemory::new(64 << 20, std::time::Duration::ZERO);
        let share = std::sync::Arc::new(crate::pg::Share::new(8 << 20));
        let c = parse("COPY t FROM STDIN").unwrap().unwrap();
        let mut rows = Rows::new().counted_in(Held::new(&memory).sharing(&share).lasting());
        let part = vec![b'x'; 64 << 10];
        let mut fed = 0;
        let refused = loop {
            match rows.feed(&c, &part, |_| Ok(())) {
                Ok(()) => fed += part.len(),
                Err(e) => break e,
            }
            assert!(fed <= 8 << 20, "never refused");
        };
        assert!(refused.starts_with("53200: "), "{refused}");
        assert!(fed >= 2 << 20, "refused after {fed} bytes");
        drop(rows);
        assert_eq!((memory.used(), share.used()), (0, 0));
        // A line that ends gives its room back.
        let mut rows = Rows::new().counted_in(Held::new(&memory).sharing(&share).lasting());
        for _ in 0..16 {
            rows.feed(&c, &part, |_| Ok(())).unwrap();
        }
        assert!(share.used() >= 1 << 20);
        rows.feed(&c, b"\n", |_| Ok(())).unwrap();
        assert_eq!(share.used(), 0);
    }

    #[test]
    fn text_fields_unescape_and_the_end_marker_stops() {
        let c = parse("COPY t FROM STDIN").unwrap().unwrap();
        let mut rows = Rows::new();
        let mut got = Vec::new();
        rows.feed(&c, b"a\\tb\t\\N\t12\n\\.\nignored\n", |r| {
            got.push(r.to_vec());
            Ok(())
        })
        .unwrap();
        assert_eq!(got.len(), 1);
        assert!(rows.ended);
        assert_eq!(field(&c, &got[0], 0).unwrap(), Some(b"a\tb".to_vec()));
        assert_eq!(field(&c, &got[0], 1).unwrap(), None);
        assert_eq!(field(&c, &got[0], 2).unwrap(), Some(b"12".to_vec()));
        assert!(field(&c, &got[0], 3).is_err());
    }
}
