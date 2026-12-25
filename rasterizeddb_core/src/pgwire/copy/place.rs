//! Where in a COPY's data its error is, PostgreSQL's CONTEXT line:
//! `COPY t, line 2, column a: "x"`.
//!
//! The rows are written many at a time, so each row waits here with its
//! line's number and the beginning of its text, as much as is ever told, and
//! the engine says which row of a statement failed (`failing_row::at_tuple`).
//! Where neither that nor the value refused tells the row, nothing is said: a
//! wrong line is worse than none.

use rclite::Arc;

use super::{Copy, Format, Refusal};
use crate::core::database::Database;
use crate::core::rql::{failing_row, lexer_ir};

/// The most bytes of a line or a value told, as in PostgreSQL.
const SHOWN: usize = 100;

/// The data's line, counted as PostgreSQL counts it.
#[derive(Default)]
pub(super) struct Lines {
    /// That of the row read last; of a binary COPY its number.
    read: u64,
    /// How the first CSV line ended: a line end inside quotes counts from
    /// the second record on, when that is known.
    eol: Option<u8>,
}

/// `record` without its line end.
fn line_of(record: &[u8]) -> &[u8] {
    let line = record.strip_suffix(b"\n").unwrap_or(record);
    line.strip_suffix(b"\r").unwrap_or(line)
}

impl Lines {
    /// The line of the next row, `record` with its line end (`None` in the
    /// binary format).
    pub(super) fn next(&mut self, record: Option<&[u8]>, format: Format) -> u64 {
        self.read += 1;
        if format == Format::Csv
            && let Some(record) = record
        {
            let line = line_of(record);
            match self.eol {
                Some(eol) => self.read += memchr::memchr_iter(eol, line).count() as u64,
                None => self.eol = Some(if record[line.len()..].first() == Some(&b'\r') { b'\r' } else { b'\n' }),
            }
        }
        self.read
    }

    /// Past `rows` rows that were written without being read here.
    #[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
    pub(super) fn skip(&mut self, bytes: &[u8], rows: u64, format: Format) {
        self.read += match format {
            Format::Csv => {
                let eol = self.eol.unwrap_or(b'\n');
                memchr::memchr_iter(eol, bytes).count() as u64 + u64::from(!bytes.is_empty() && !bytes.ends_with(b"\n") && !bytes.ends_with(b"\r"))
            }
            _ => rows,
        };
    }
}

/// The rows of the statement that is to be.
#[derive(Default)]
pub(super) struct Kept {
    /// Each one's line, the end of its text in `text`, and whether there is
    /// more of it (`None`: a binary row, which has none).
    rows: Vec<(u64, Option<(usize, bool)>)>,
    text: Vec<u8>,
}

impl Kept {
    pub(super) fn push(&mut self, line: u64, record: Option<&[u8]>) {
        let end = record.map(line_of).map(|text| {
            self.text.extend_from_slice(&text[..text.len().min(SHOWN)]);
            (self.text.len(), text.len() > SHOWN)
        });
        self.rows.push((line, end));
    }

    pub(super) fn clear(&mut self) {
        self.rows.clear();
        self.text.clear();
    }

    /// The line of the row `at`, and its text where it has one.
    fn row(&self, at: usize) -> Option<(u64, Option<String>)> {
        let (line, end) = *self.rows.get(at)?;
        let text = end.and_then(|(end, more)| {
            let from = self.rows[..at].last().and_then(|(_, end)| *end).map_or(0, |(end, _)| end);
            cut(self.text.get(from..end)?, more)
        });
        Some((line, text))
    }
}

/// `text`, whole or the beginning of a longer one (`more`), as much of it as
/// is told; `None` of bytes that are no text.
fn cut(text: &[u8], more: bool) -> Option<String> {
    let kept = &text[..text.len().min(SHOWN)];
    let more = more || kept.len() < text.len();
    let shown = match std::str::from_utf8(kept) {
        Ok(shown) => shown,
        // A character the cut went through.
        Err(e) if more && e.error_len().is_none() => std::str::from_utf8(&kept[..e.valid_up_to()]).ok()?,
        Err(_) => return None,
    };
    Some(format!("{shown}{}", if more { "..." } else { "" }))
}

/// `COPY t, line 1: "1	x"`; without the text where that cannot be told.
pub(super) fn of_line(table: &str, line: u64, text: Option<String>) -> String {
    match text {
        Some(text) => format!("COPY {table}, line {line}: \"{text}\""),
        None => format!("COPY {table}, line {line}"),
    }
}

/// [`of_line`] of a row as it was sent.
pub(super) fn of_record(table: &str, line: u64, record: Option<&[u8]>) -> String {
    of_line(table, line, record.and_then(|r| cut(line_of(r), false)))
}

/// Where the reader stopped with `code` in `buf`, whose rows before that end
/// at `ends`.
pub(super) fn of_unread(table: &str, lines: &mut Lines, buf: &[u8], ends: &[usize], copy: &Copy, code: &str) -> String {
    let mut from = 0;
    for to in ends {
        lines.next(Some(&buf[from..*to]), copy.format);
        from = *to;
    }
    let rest = &buf[from..];
    match copy.format {
        Format::Binary => of_line(table, lines.read + 1, None),
        Format::Text => {
            let end = super::text_line_end(rest).map_or(rest.len(), |at| at + 1);
            of_record(table, lines.next(Some(&rest[..end]), copy.format), Some(&rest[..end]))
        }
        Format::Csv if code == "22P04" => {
            // More fields than columns, told before the row was made.
            if let Some(end) = csv_record_end(rest, copy) {
                return of_record(table, lines.next(Some(&rest[..end]), copy.format), Some(&rest[..end]));
            }
            // A quote that nothing closes: all that is left is its line.
            let within = lines.eol.map_or(0, |eol| memchr::memchr_iter(eol, rest).count() as u64);
            of_line(table, lines.read + 1 + within, cut(rest, false))
        }
        Format::Csv => of_line(table, lines.read + 1, None),
    }
}

/// Where the CSV record that `rest` begins with ends, with its line end;
/// `None` where a quote in it is not closed.
fn csv_record_end(rest: &[u8], copy: &Copy) -> Option<usize> {
    let (mut at, mut quoted) = (0, false);
    while let Some(&b) = rest.get(at) {
        at += 1;
        if quoted
            && b == copy.escape
            && copy.escape != copy.quote
            && rest.get(at).is_some_and(|n| *n == copy.quote || *n == copy.escape)
        {
            at += 1;
        } else if b == copy.quote {
            quoted = !quoted;
        } else if !quoted && (b == b'\n' || b == b'\r') {
            return Some(at + usize::from(b == b'\r' && rest.get(at) == Some(&b'\n')));
        }
    }
    (!quoted).then_some(at)
}

/// The values of `text`, a tuple's or a list of tuples: split at its commas
/// outside quotes and parentheses.
fn split(text: &str) -> Vec<&str> {
    let (mut parts, mut from, mut depth, mut quoted) = (Vec::new(), 0, 0usize, false);
    for (at, b) in text.bytes().enumerate() {
        match b {
            b'\'' => quoted = !quoted,
            _ if quoted => {}
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                parts.push(text[from..at].trim());
                from = at + 1;
            }
            _ => {}
        }
    }
    parts.push(text[from..].trim());
    parts
}

/// `message` without the code the engine may put in front.
fn plain(message: &str) -> &str {
    match message.split_once(": ") {
        Some((code, rest)) if code.len() == 5 && code.bytes().all(|b| b.is_ascii_digit() || b.is_ascii_uppercase()) => rest,
        _ => message,
    }
}

fn told_to_a_client(message: &str) -> &str {
    crate::pgwire::error_position::plain_words(plain(message))
}

/// A statement of a COPY that failed: its rows as they waited, its tuples as
/// they were written, and the one that failed, where the engine told it.
pub(super) struct Failed<'a> {
    pub kept: &'a Kept,
    pub tuples: &'a str,
    pub at: Option<usize>,
    pub columns: &'a [(String, i64)],
    pub format: Format,
}

impl Failed<'_> {
    /// Where the error of the statement, which wrote into `table` (`shown` to
    /// the client), is. The column told here is taken out of the message, as
    /// PostgreSQL's does not name it.
    pub(super) fn place(&self, database: &Arc<Database>, table: &str, shown: &str, refusal: &mut Refusal) -> Option<String> {
        // Foreign keys are asked behind the last row.
        if matches!(refusal.0, "23503" | "23001") {
            return None;
        }
        let tuples = split(self.tuples);
        if tuples.len() != self.kept.rows.len() {
            return None;
        }
        let at = if tuples.len() == 1 { Some(0) } else { self.at };
        // A value its column does not take is asked for once more.
        let refused = match refusal.0.starts_with("22") {
            true => at.map_or(0..tuples.len(), |at| at..at + 1).find_map(|at| {
                let (column, value) = self.refused(database, table, tuples.get(at)?, plain(&refusal.1))?;
                Some((at, column, value))
            }),
            false => None,
        };
        if let Some((at, column, value)) = refused {
            let (line, _) = self.kept.row(at)?;
            let name = &self.columns[column].0;
            if let Some(message) = refusal.1.strip_suffix(&format!(" for column \"{name}\"")) {
                refusal.1 = message.to_string();
            }
            let place = format!("COPY {shown}, line {line}, column {name}");
            return Some(match value {
                _ if self.format == Format::Binary => place,
                None => format!("{place}: null input"),
                Some(value) => format!("{place}: \"{}\"", cut(value.as_bytes(), false)?),
            });
        }
        let (line, text) = self.kept.row(at?)?;
        // A key is asked with the row stored, when its line is gone.
        Some(of_line(shown, line, text.filter(|_| !matches!(&*refusal.0, "23505" | "23P01"))))
    }

    /// The column of `tuple` whose value is refused with `message`, and that
    /// value (`None`: NULL).
    fn refused(&self, database: &Arc<Database>, table: &str, tuple: &str, message: &str) -> Option<(usize, Option<String>)> {
        let view = database.schema_view(table)?;
        let schema = view.schema();
        let values = split(tuple.strip_prefix('(')?.strip_suffix(')')?);
        if values.len() != self.columns.len() {
            return None;
        }
        let found = values.iter().zip(self.columns).position(|(value, (name, _))| {
            let Some(field) = schema.fields.iter().find(|f| !f.is_deleted && f.name == *name) else { return false };
            let _ = lexer_ir::take_refusal();
            if lexer_ir::encode_column_value(value, field, &schema.type_modifiers).is_some() {
                return false;
            }
            let reason = lexer_ir::take_refusal().unwrap_or_else(|| crate::core::value_codec::refusal_for_column(field, value));
            // (Without the column: the client's message has none.)
            told_to_a_client(&reason) == told_to_a_client(message)
        })?;
        let value = values[found];
        let quoted = value.strip_prefix('\'').and_then(|v| v.strip_suffix('\''));
        Some((found, match quoted {
            Some(text) => Some(text.replace("''", "'")),
            None => (!value.eq_ignore_ascii_case("NULL")).then(|| value.to_string()),
        }))
    }
}

/// The place in its statement of the row that failed, if it was one of
/// `table`'s own.
pub(super) fn told(failed: Option<(String, usize)>, table: &str) -> Option<usize> {
    failed.filter(|(of, _)| of.eq_ignore_ascii_case(table)).map(|(_, at)| at)
}

/// Runs a statement and hears which of its rows failed.
pub(super) async fn hearing<T>(run: impl Future<Output = T>) -> (T, Option<(String, usize)>) {
    failing_row::telling_tuples(run).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_are_counted_as_postgresql_counts_them() {
        let mut lines = Lines::default();
        let mut next = |r: &str| lines.next(Some(r.as_bytes()), Format::Csv);
        // (The first record's own line end is not known while it is read.)
        assert_eq!([next("1,\"x\ny\"\n"), next("2,\"x\ny\"\n"), next("z,\"x\ny\"\n")], [1, 3, 5]);
        let mut lines = Lines::default();
        assert_eq!([lines.next(Some(b"1\ta\n"), Format::Text), lines.next(Some(b"\n"), Format::Text)], [1, 2]);
        assert_eq!([lines.next(None, Format::Binary), lines.next(None, Format::Binary)], [3, 4]);
    }

    #[test]
    fn a_long_line_is_cut_at_a_character() {
        assert_eq!(cut(b"1\tx", false).as_deref(), Some("1\tx"));
        let long = format!("x\t{}", "é".repeat(80));
        let shown = cut(long.as_bytes(), false).unwrap();
        assert_eq!(shown, format!("x\t{}...", "é".repeat(49)));
        let odd = format!("x{}", "é".repeat(80));
        assert_eq!(cut(odd.as_bytes(), false).unwrap(), format!("x{}...", "é".repeat(49)));
        assert_eq!(cut(b"a\xffb", false), None);
        let mut kept = Kept::default();
        kept.push(1, Some(b"1\ta\r\n"));
        kept.push(2, Some(odd.as_bytes()));
        kept.push(3, Some(b"\n"));
        assert_eq!(kept.row(0), Some((1, Some("1\ta".into()))));
        assert_eq!(kept.row(1), Some((2, Some(format!("x{}...", "é".repeat(49))))));
        assert_eq!(kept.row(2), Some((3, Some(String::new()))));
        assert_eq!(kept.row(3), None);
    }

    #[test]
    fn tuples_are_split_outside_quotes() {
        assert_eq!(split("('a, (b', NULL), ('it''s', f(1, 2))"), ["('a, (b', NULL)", "('it''s', f(1, 2))"]);
        assert_eq!(split("'a, (b', NULL"), ["'a, (b'", "NULL"]);
        assert_eq!(plain("22P02: x: y"), "x: y");
        assert_eq!(plain("numeric field overflow: a"), "numeric field overflow: a");
    }

    #[test]
    fn a_reader_s_error_is_told_by_its_line() {
        let copy = |sql: &str| super::super::parse_copy(sql).unwrap().unwrap();
        let mut lines = Lines::default();
        let csv = copy("COPY t FROM STDIN (FORMAT csv)");
        assert_eq!(of_unread("t", &mut lines, b"1,\"x\n", &[], &csv, "22P04"), "COPY t, line 1: \"1,\"x\n\"");
        let mut lines = Lines::default();
        assert_eq!(of_unread("t", &mut lines, b"1,a\n2,\"x\nyy\n", &[4], &csv, "22P04"), "COPY t, line 4: \"2,\"x\nyy\n\"");
        // More fields than columns.
        let mut lines = Lines::default();
        assert_eq!(of_unread("t", &mut lines, b"1,a\n2,\"b\nc\",3\n4,d\n", &[4], &csv, "22P04"), "COPY t, line 3: \"2,\"b\nc\",3\"");
        let mut lines = Lines::default();
        let text = copy("COPY t FROM STDIN");
        assert_eq!(of_unread("t", &mut lines, b"1\ta\n2\tb\xffc\n3\td\n", &[4], &text, "22021"), "COPY t, line 2");
    }
}
