//! `COPY … FROM STDIN` and `COPY … TO STDOUT`, in the text, CSV and binary
//! formats, over the copy sub-protocol.
//!
//! Every driver's bulk path is COPY (Npgsql's `BeginBinaryImport`, pgx's
//! `CopyFrom`, psycopg's `copy`, JDBC's `CopyManager`); each was "syntax
//! error or unsupported query". Rows read from the client are written as
//! multi-row INSERTs through the session's own path (privileges, triggers,
//! defaults and checks as an INSERT has them), in one transaction: the
//! statement's own outside a block, so a row that fails leaves none of the
//! others behind, as PostgreSQL's COPY is one statement. Rows written to the
//! client are the statement's or the table's, as a SELECT reads them.
//!
//! A file or a program (`FROM '/path'`, `PROGRAM`) is the server's
//! filesystem, which a client of this one does not reach: refused (0A000).

use std::io;

use rclite::Arc;
use tokio::io::{AsyncRead, AsyncWrite};

// (A COPY names its tables by their own names by now: `temp_tables::rewrite`.)
use super::policy_paths::Unheld;
use super::trigger_exec::wire_onward_as_caller;
use super::view_statements::run_resolved as run_internal;
use super::{
    SessionState, fail_statement, read_frame_len, read_message_body, send_command_complete,
    send_message, sqlstate_for,
};
use crate::core::cancel;
use crate::core::database::Database;
use crate::core::large_memory::{Growth, LARGE};

#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
mod bulk;
mod place;
mod sent;

/// A COPY's data format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Format {
    Text,
    Csv,
    Binary,
}

/// What `COPY` was asked.
#[derive(Debug, Clone)]
pub(crate) struct Copy {
    /// The table, or `None` for `COPY (query) TO`.
    pub table: Option<String>,
    pub query: Option<String>,
    pub columns: Vec<String>,
    pub from: bool,
    pub format: Format,
    pub delimiter: u8,
    pub null: String,
    pub header: bool,
    /// `HEADER MATCH`: the first line names the columns, in their order.
    pub header_match: bool,
    pub quote: u8,
    pub escape: u8,
    /// Columns `FORCE_QUOTE` names (`*` is every column).
    pub force_quote: Vec<String>,
    pub force_quote_all: bool,
    /// Columns `FORCE_NULL` and `FORCE_NOT_NULL` name (`*` is every column).
    pub force_null: Vec<String>,
    pub force_not_null: Vec<String>,
    /// Both for each column the copy fills: [`Copy::placed`].
    pub forced: Vec<(bool, bool)>,
    /// `(FORMAT crdb)`: the table as one column file (docs/crdb-files.md),
    /// not as rows, and what else was asked of it.
    pub crdb: Option<CrdbOptions>,
}

impl Copy {
    /// This copy with its `FORCE_NULL` and `FORCE_NOT_NULL` by the positions
    /// of `columns`, those it fills in `table`.
    fn placed(&self, database: &Arc<Database>, table: &str, columns: &[(String, i64)]) -> Result<Copy, Refusal> {
        for (option, names) in [("FORCE_QUOTE", &self.force_quote), ("FORCE_NOT_NULL", &self.force_not_null), ("FORCE_NULL", &self.force_null)] {
            if let Some(twice) = named_twice(names) {
                return Err(refuse("42701", format!("column \"{twice}\" specified more than once")));
            }
            for name in names.iter().filter(|n| *n != "*") {
                if !columns.iter().any(|(c, _)| c.eq_ignore_ascii_case(name)) {
                    if database.has_table(table) {
                        target_columns(database, table, std::slice::from_ref(name))?;
                    }
                    return Err(refuse("42P10", format!("{option} column \"{name}\" not referenced by COPY")));
                }
            }
        }
        let holds = |names: &[String], column: &str| names.iter().any(|n| n == "*" || n.eq_ignore_ascii_case(column));
        let forced = columns.iter().map(|(c, _)| (holds(&self.force_null, c), holds(&self.force_not_null, c))).collect();
        Ok(Copy { forced, ..self.clone() })
    }

    fn forces_nulls(&self) -> bool {
        !(self.force_null.is_empty() && self.force_not_null.is_empty())
    }
}

/// The options of `COPY … (FORMAT crdb)`: those of `EXPORT CRDB` for `TO`,
/// of `IMPORT CRDB` for `FROM`.
#[derive(Debug, Clone, Default, PartialEq)]
#[cfg_attr(not(feature = "columnar"), allow(dead_code))]
pub(crate) struct CrdbOptions {
    /// `DRAIN`: the rows of the file go from the table.
    pub drain: bool,
    /// `META '<hex>'`: the caller's block of the file's header.
    pub meta: Vec<u8>,
    /// `FILE_ID '<hex>'`: what the file is named by.
    pub file_id: Option<[u8; 16]>,
    /// `ONCE`: a file taken before is not taken again.
    pub once: bool,
    /// `SET (column = value, …)`: columns given one value.
    pub set: Vec<(String, String)>,
    /// `PUBLISH_TO topic`: the broker topic told of the import.
    pub publish: Option<String>,
}

/// `(sqlstate, message)`.
type Refusal = (&'static str, String);

fn refuse(code: &'static str, message: impl Into<String>) -> Refusal {
    (code, message.into())
}

/// The words and punctuation of a COPY statement, quotes kept: where each is.
fn token_spans(sql: &str) -> Vec<std::ops::Range<usize>> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'\'' {
            let end = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len());
            out.push(i..end);
            i = end.max(i + 1);
            continue;
        }
        if matches!(b, b'(' | b')' | b',' | b';') {
            out.push(i..i + 1);
            i += 1;
            continue;
        }
        // A word, or a name of dotted parts each bare or quoted, as one
        // token: `public."case"` (what pg_dump writes for a reserved word),
        // `"S"."T"`, `s.t`.
        let start = i;
        loop {
            if i < bytes.len() && bytes[i] == b'"' {
                let end = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len());
                i = end.max(i + 1);
            }
            while i < bytes.len()
                && !bytes[i].is_ascii_whitespace()
                && !matches!(bytes[i], b'(' | b')' | b',' | b';' | b'\'' | b'"')
            {
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b'"' && i > start && bytes[i - 1] == b'.' {
                continue;
            }
            break;
        }
        out.push(start..i);
    }
    out
}

fn is(token: Option<&String>, word: &str) -> bool {
    token.is_some_and(|t| t.eq_ignore_ascii_case(word))
}

/// A string option's value: `'x'` as `x`.
fn string_value(token: Option<&String>) -> Result<String, Refusal> {
    let t = token.ok_or_else(|| refuse("42601", "a COPY option is missing its value"))?;
    if t.starts_with('\'') && t.ends_with('\'') && t.len() >= 2 {
        return Ok(t[1..t.len() - 1].replace("''", "'"));
    }
    if t.starts_with("E'") || t.starts_with("e'") {
        return Ok(t[2..t.len() - 1].to_string());
    }
    Ok(t.clone())
}

fn single_byte(value: &str, what: &str) -> Result<u8, Refusal> {
    let bytes = value.as_bytes();
    match bytes {
        [b] => Ok(*b),
        _ => Err(refuse(
            "0A000",
            format!("COPY {what} must be a single one-byte character"),
        )),
    }
}

fn name_of(token: &str) -> String {
    // The last dotted part, a dot inside quotes being no separator.
    let bytes = token.as_bytes();
    let mut last = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1),
            b'.' => {
                last = i + 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    let name = &token[last.min(token.len())..];
    if name.starts_with('"') {
        name.trim_matches('"').replace("\"\"", "\"")
    } else {
        name.to_ascii_lowercase()
    }
}

/// `COPY …`, or `None` for a statement that is not one.
pub(crate) fn parse_copy(sql: &str) -> Option<Result<Copy, Refusal>> {
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    if !trimmed
        .get(..4)
        .is_some_and(|w| w.eq_ignore_ascii_case("COPY"))
        || trimmed
            .as_bytes()
            .get(4)
            .is_some_and(|b| !b.is_ascii_whitespace() && *b != b'(')
    {
        return None;
    }
    Some(parse(trimmed))
}

/// PostgreSQL's refusal of a `COPY (…)` of a statement that gives no rows,
/// told before it is run: `COPY (DELETE FROM t) TO STDOUT` said so when the
/// rows were gone. `SHOW`, `EXPLAIN` and the engine's own statements, which
/// PostgreSQL refuses, are answered here.
fn gives_rows(query: &str) -> Result<(), Refusal> {
    use crate::core::rql::lock_set::{Tok, is_kw, tokens_spanned};
    let (toks, spans) = tokens_spanned(query);
    // The statement's own verb, past its parentheses and its `WITH`.
    let (mut at, mut bare) = (0usize, true);
    loop {
        match toks.get(at) {
            Some(Tok::Punct('(')) => (at, bare) = (at + 1, false),
            Some(t) if is_kw(t, "WITH") => match crate::core::rql::cte::bodies_of(&toks, at) {
                Some((_, rest)) => at = rest,
                None => break,
            },
            _ => break,
        }
    }
    let Some(word) = toks.get(at) else {
        return Err(refuse("42601", "syntax error at or near \")\""));
    };
    let is = |words: &[&str]| words.iter().any(|w| is_kw(word, w));
    // By tokens: `RETURNING*` and `RETURNING"id"` are the word too.
    let has = |clause: &str| {
        let mut depth = 0usize;
        bare && toks[at..].iter().any(|t| {
            match t {
                Tok::Punct('(') => depth += 1,
                Tok::Punct(')') => depth = depth.saturating_sub(1),
                _ => {}
            }
            depth == 0 && is_kw(t, clause)
        })
    };
    if is(&["INSERT", "UPDATE", "DELETE", "MERGE"]) {
        return match has("RETURNING") {
            true => Ok(()),
            false => Err(refuse("0A000", "COPY query must have a RETURNING clause")),
        };
    }
    if is(&["SELECT"]) && has("INTO") {
        return Err(refuse("0A000", "COPY (SELECT INTO) is not supported"));
    }
    // (A `WITH` left here is one that is refused as it is run.)
    if is(&["SELECT", "VALUES", "TABLE", "WITH", "SHOW", "EXPLAIN", "KV", "BROKER", "DESCRIBE", "DESC", "VERIFY", "EXECUTE"]) {
        return Ok(());
    }
    Err(refuse("42601", format!("syntax error at or near \"{}\"", &query[spans[at].clone()])))
}

/// [`gives_rows`] of the statement a `COPY (EXECUTE p)` runs.
pub(super) fn executed_refusal(state: &SessionState, copy: &Copy) -> Option<Refusal> {
    let name = super::sql_prepare::executed(copy.query.as_deref()?)?;
    gives_rows(&state.sql_prepared.get(&name)?.body).err()
}

fn parse(sql: &str) -> Result<Copy, Refusal> {
    let mut copy = Copy {
        table: None,
        query: None,
        columns: Vec::new(),
        from: true,
        format: Format::Text,
        delimiter: b'\t',
        null: "\\N".to_string(),
        header: false,
        header_match: false,
        quote: b'"',
        escape: b'"',
        force_quote: Vec::new(),
        force_quote_all: false,
        force_null: Vec::new(),
        force_not_null: Vec::new(),
        forced: Vec::new(),
        crdb: None,
    };
    let mut escape = None;
    let rest = sql[4..].trim_start();
    // `COPY (query) TO …`.
    let after_target = if rest.starts_with('(') {
        let close = matching_paren(rest)
            .ok_or_else(|| refuse("42601", "COPY's query has no closing parenthesis"))?;
        copy.query = Some(rest[1..close].trim().to_string());
        &rest[close + 1..]
    } else {
        rest
    };
    let spans = token_spans(after_target);
    let toks: Vec<String> = spans.iter().map(|s| after_target[s.clone()].to_string()).collect();
    let mut i = 0usize;
    if copy.query.is_none() {
        let name = toks
            .first()
            .ok_or_else(|| refuse("42601", "COPY names no table"))?;
        copy.table = Some(name_of(name));
        i = 1;
        if toks.get(i).map(String::as_str) == Some("(") {
            i += 1;
            // `(id s)` is no list of two.
            loop {
                match toks.get(i).map(String::as_str) {
                    Some(word @ ("," | ")")) => return Err(refuse("42601", format!("syntax error at or near \"{word}\""))),
                    Some(column) => copy.columns.push(name_of(column)),
                    None => return Err(refuse("42601", "syntax error at end of input")),
                }
                i += 1;
                match toks.get(i).map(String::as_str) {
                    Some(",") => i += 1,
                    Some(")") => break,
                    Some(word) => return Err(refuse("42601", format!("syntax error at or near \"{word}\""))),
                    None => return Err(refuse("42601", "syntax error at end of input")),
                }
            }
            i += 1;
        }
    }
    copy.from = if is(toks.get(i), "FROM") {
        true
    } else if is(toks.get(i), "TO") {
        false
    } else {
        return Err(refuse("42601", "COPY needs FROM STDIN or TO STDOUT"));
    };
    if copy.from && copy.query.is_some() {
        return Err(refuse("42601", "COPY FROM takes a table, not a query"));
    }
    if let Some(query) = &copy.query {
        gives_rows(query)?;
    }
    i += 1;
    let endpoint = toks.get(i).cloned().unwrap_or_default();
    let expected = if copy.from { "STDIN" } else { "STDOUT" };
    if !endpoint.eq_ignore_ascii_case(expected) {
        return Err(refuse(
            "0A000",
            format!(
                "COPY {} a file or a program is not supported here: it reads the server's filesystem; use {}",
                if copy.from { "from" } else { "to" },
                expected
            ),
        ));
    }
    i += 1;
    if is(toks.get(i), "WITH") {
        i += 1;
    }
    // The options given so far: each is taken once.
    let mut given: Vec<String> = Vec::new();
    let mut null_set = false;
    let mut delimiter_set = false;
    // The options that only `FORMAT crdb` has, each with its value as it is
    // written, and the first of those that it has not. The format may come
    // after them.
    let mut of_crdb: Vec<(String, String)> = Vec::new();
    let mut not_crdb: Option<String> = None;
    if toks.get(i).map(String::as_str) == Some("(") {
        // `(FORMAT csv, HEADER, DELIMITER ',' …)`.
        i += 1;
        while i < toks.len() && toks[i] != ")" {
            let option = toks[i].to_ascii_uppercase();
            i += 1;
            let value_at = i;
            // The value runs to the next `,` or `)` at this level.
            let mut value: Vec<String> = Vec::new();
            let mut depth = 0;
            while i < toks.len() && !(depth == 0 && (toks[i] == "," || toks[i] == ")")) {
                if toks[i] == "(" {
                    depth += 1;
                } else if toks[i] == ")" {
                    depth -= 1;
                }
                value.push(toks[i].clone());
                i += 1;
            }
            let written = if i > value_at { &after_target[spans[value_at].start..spans[i - 1].end] } else { "" };
            if toks.get(i).map(String::as_str) == Some(",") {
                i += 1;
            }
            if matches!(option.as_str(), "DRAIN" | "META" | "FILE_ID" | "ONCE" | "SET" | "PUBLISH_TO") {
                if of_crdb.iter().any(|(had, _)| *had == option) {
                    return Err(refuse("42601", "conflicting or redundant options"));
                }
                of_crdb.push((option, written.to_string()));
                continue;
            }
            if option != "FORMAT" && not_crdb.is_none() {
                not_crdb = Some(option.to_ascii_lowercase());
            }
            once(&mut given, &option)?;
            let first = value.first();
            if first.is_none() && matches!(option.as_str(), "FORMAT" | "DELIMITER" | "NULL" | "QUOTE" | "ESCAPE" | "ENCODING" | "DEFAULT" | "ON_ERROR" | "REJECT_LIMIT") {
                return Err(refuse("42601", format!("{} requires a parameter", option.to_ascii_lowercase())));
            }
            match option.as_str() {
                "FORMAT" => {
                    copy.format = match string_value(first)?.to_ascii_lowercase().as_str() {
                        "text" => Format::Text,
                        "csv" => Format::Csv,
                        "binary" => Format::Binary,
                        "crdb" => {
                            copy.crdb = Some(CrdbOptions::default());
                            Format::Binary
                        }
                        other => {
                            return Err(refuse(
                                "22023",
                                format!("COPY format \"{other}\" not recognized"),
                            ));
                        }
                    };
                }
                "HEADER" => {
                    let asked = first.map(|v| v.trim_matches('\'').to_ascii_lowercase());
                    copy.header_match = asked.as_deref() == Some("match");
                    if copy.header_match && !copy.from {
                        return Err(refuse("0A000", "cannot use \"match\" with HEADER in COPY TO"));
                    }
                    copy.header = copy.header_match || match first.map(|v| v.trim_matches('\'').to_ascii_lowercase()) {
                        None => true,
                        Some(v) => match v.as_str() {
                            "true" | "on" | "1" => true,
                            "false" | "off" | "0" => false,
                            "match" => true,
                            _ => return Err(refuse("42601", "header requires a Boolean value or \"match\"")),
                        },
                    };
                }
                "DELIMITER" => {
                    delimiter_set = true;
                    copy.delimiter = single_byte(&string_value(first)?, "delimiter")?;
                }
                "NULL" => {
                    null_set = true;
                    copy.null = string_value(first)?;
                }
                "QUOTE" => copy.quote = single_byte(&string_value(first)?, "quote")?,
                "ESCAPE" => escape = Some(single_byte(&string_value(first)?, "escape")?),
                "ENCODING" => {
                    let encoding = string_value(first)?
                        .to_ascii_uppercase()
                        .replace(['-', '_'], "");
                    if !ENCODINGS.contains(&encoding.as_str()) {
                        return Err(refuse("22023", "argument to option \"encoding\" must be a valid encoding name"));
                    }
                    if !matches!(encoding.as_str(), "UTF8" | "UNICODE") {
                        return Err(refuse(
                            "0A000",
                            "COPY ENCODING other than UTF8 is not supported here",
                        ));
                    }
                }
                "FORCE_QUOTE" => {
                    if !matches!(first.map(String::as_str), Some("(" | "*")) {
                        return Err(refuse("22023", "argument to option \"force_quote\" must be a list of column names"));
                    }
                    if value.iter().any(|v| v == "*") {
                        copy.force_quote_all = true;
                    } else {
                        copy.force_quote = value
                            .iter()
                            .filter(|v| !matches!(v.as_str(), "(" | ")" | ","))
                            .map(|v| name_of(v))
                            .collect();
                    }
                }
                "FORCE_NOT_NULL" | "FORCE_NULL" => {
                    if !matches!(first.map(String::as_str), Some("(" | "*")) {
                        return Err(refuse("22023", format!("argument to option \"{}\" must be a list of column names", option.to_ascii_lowercase())));
                    }
                    let names = value.iter().filter(|v| !matches!(v.as_str(), "(" | ")" | ",")).map(|v| name_of(v)).collect();
                    match option == "FORCE_NULL" {
                        true => copy.force_null = names,
                        false => copy.force_not_null = names,
                    }
                }
                "FREEZE" => copy_freeze(copy.from, first)?,
                // One row that does not read stops the copy, as asked.
                "ON_ERROR" | "REJECT_LIMIT" | "LOG_VERBOSITY" | "DEFAULT" => unheld_option(copy.from, &option, &string_value(first).unwrap_or_default())?,
                other => {
                    return Err(refuse(
                        "42601",
                        format!("option \"{}\" not recognized", other.to_ascii_lowercase()),
                    ));
                }
            }
        }
        i += 1;
    } else {
        // The pre-9.0 spellings: `BINARY`, `CSV HEADER`, `DELIMITER 'x'`, `NULL 'x'`.
        while i < toks.len() {
            let word = toks[i].to_ascii_uppercase();
            i += 1;
            match word.as_str() {
                "BINARY" | "CSV" => once(&mut given, "FORMAT")?,
                "HEADER" | "DELIMITER" | "NULL" | "QUOTE" | "ESCAPE" | "FREEZE" => once(&mut given, &word)?,
                _ => {}
            }
            match word.as_str() {
                "FREEZE" => copy_freeze(copy.from, None)?,
                "BINARY" => {
                    copy.format = Format::Binary;
                }
                "CSV" => {
                    copy.format = Format::Csv;
                }
                "HEADER" => copy.header = true,
                "DELIMITER" | "NULL" | "QUOTE" | "ESCAPE" => {
                    if is(toks.get(i), "AS") {
                        i += 1;
                    }
                    let value = string_value(toks.get(i))?;
                    i += 1;
                    match word.as_str() {
                        "DELIMITER" => {
                            delimiter_set = true;
                            copy.delimiter = single_byte(&value, "delimiter")?;
                        }
                        "NULL" => {
                            null_set = true;
                            copy.null = value;
                        }
                        "QUOTE" => copy.quote = single_byte(&value, "quote")?,
                        _ => escape = Some(single_byte(&value, "escape")?),
                    }
                }
                "FORCE" => {
                    // `FORCE QUOTE cols`, `FORCE NOT NULL cols`, `FORCE NULL cols`.
                    let not = is(toks.get(i), "NOT");
                    i += usize::from(not);
                    let quote = !not && is(toks.get(i), "QUOTE");
                    if !quote && !is(toks.get(i), "NULL") {
                        return Err(refuse("42601", format!("syntax error at or near \"{}\"", toks.get(i).map_or("FORCE", String::as_str))));
                    }
                    i += 1;
                    let mut names = Vec::new();
                    while let Some(name) = toks.get(i) {
                        names.push(name_of(name));
                        i += 1;
                        if toks.get(i).map(String::as_str) != Some(",") {
                            break;
                        }
                        i += 1;
                    }
                    once(&mut given, if quote { "FORCE_QUOTE" } else if not { "FORCE_NOT_NULL" } else { "FORCE_NULL" })?;
                    match (quote, not) {
                        (true, _) => {
                            copy.force_quote_all = names.iter().any(|n| n == "*");
                            copy.force_quote = if copy.force_quote_all { Vec::new() } else { names };
                        }
                        (_, true) => copy.force_not_null = names,
                        _ => copy.force_null = names,
                    }
                }
                "WHERE" => return Err(where_refused(copy.from)),
                _ => {
                    return Err(refuse(
                        "42601",
                        format!("syntax error at or near \"{}\"", toks[i - 1]),
                    ));
                }
            }
        }
    }
    if i < toks.len() && toks[i] != ";" {
        if is(toks.get(i), "WHERE") {
            return Err(where_refused(copy.from));
        }
        return Err(refuse(
            "42601",
            format!("syntax error at or near \"{}\"", toks[i]),
        ));
    }
    // As PostgreSQL: the quote itself, whichever it is, where none is given.
    copy.escape = escape.unwrap_or(copy.quote);
    if let Some(options) = &mut copy.crdb {
        if copy.query.is_some() {
            return Err(refuse(
                "0A000",
                "COPY (FORMAT crdb) takes a table and no query: store the query's rows in a table made USING column_only, and copy that",
            ));
        }
        if let Some(option) = not_crdb {
            return Err(refuse("0A000", format!("COPY (FORMAT crdb) takes no option \"{option}\"")));
        }
        for (option, written) in &of_crdb {
            crdb_option(options, copy.from, option, written)?;
        }
        if options.drain && !copy.columns.is_empty() {
            return Err(refuse("0A000", "COPY (FORMAT crdb, DRAIN) takes no column list: the other columns of the rows that go would be in no file"));
        }
    } else if let Some((option, _)) = of_crdb.first() {
        return Err(refuse("42601", format!("option \"{}\" not recognized", option.to_ascii_lowercase())));
    }
    if copy.format == Format::Csv {
        if !delimiter_set {
            copy.delimiter = b',';
        }
        if !null_set {
            copy.null = String::new();
        }
    }
    if copy.format == Format::Binary {
        if let Some(option) = ["DELIMITER", "NULL", "HEADER"].into_iter().find(|o| given.iter().any(|g| g == o) && (*o != "HEADER" || copy.header)) {
            let code = if option == "HEADER" { "0A000" } else { "42601" };
            return Err(refuse(code, format!("cannot specify {option} in BINARY mode")));
        }
    } else {
        separators_apart(&copy)?;
    }
    if copy.format != Format::Csv
        && let Some(option) = ["QUOTE", "ESCAPE"].into_iter().find(|o| given.iter().any(|g| g == o))
    {
        return Err(refuse("0A000", format!("COPY {option} requires CSV mode")));
    }
    if copy.force_quote_all || !copy.force_quote.is_empty() {
        if copy.format != Format::Csv {
            return Err(refuse("0A000", "COPY FORCE_QUOTE requires CSV mode"));
        }
        if copy.from {
            return Err(refuse("0A000", "COPY FORCE_QUOTE cannot be used with COPY FROM"));
        }
    }
    for (option, names) in [("FORCE_NOT_NULL", &copy.force_not_null), ("FORCE_NULL", &copy.force_null)] {
        if names.is_empty() {
            continue;
        }
        if copy.format != Format::Csv {
            return Err(refuse("0A000", format!("COPY {option} requires CSV mode")));
        }
        if !copy.from {
            return Err(refuse("22023", format!("COPY {option} cannot be used with COPY TO")));
        }
    }
    Ok(copy)
}

/// The encodings PostgreSQL knows, as [`parse`] folds a name.
const ENCODINGS: &[&str] = &[
    "UTF8", "UNICODE", "SQLASCII", "LATIN1", "LATIN2", "LATIN3", "LATIN4", "LATIN5", "LATIN6", "LATIN7", "LATIN8", "LATIN9", "LATIN10",
    "ISO88591", "ISO88592", "ISO88593", "ISO88594", "ISO88595", "ISO88596", "ISO88597", "ISO88598", "ISO88599", "ISO885910", "ISO885913",
    "ISO885914", "ISO885915", "ISO885916", "WIN866", "WIN874", "WIN1250", "WIN1251", "WIN1252", "WIN1253", "WIN1254", "WIN1255", "WIN1256",
    "WIN1257", "WIN1258", "WIN", "ALT", "ABC", "TCVN", "TCVN5712", "VSCII", "KOI8", "KOI8R", "KOI8U", "EUCJP", "EUCCN", "EUCKR", "EUCTW",
    "EUCJIS2004", "SJIS", "SHIFTJIS", "MSKANJI", "WIN932", "WINDOWS932", "SHIFTJIS2004", "BIG5", "WIN950", "WINDOWS950", "GBK", "WIN936",
    "WINDOWS936", "UHC", "WIN949", "WINDOWS949", "GB18030", "JOHAB", "MULEINTERNAL", "WINDOWS866", "WINDOWS874", "WINDOWS1250", "WINDOWS1251",
    "WINDOWS1252", "WINDOWS1253", "WINDOWS1254", "WINDOWS1255", "WINDOWS1256", "WINDOWS1257", "WINDOWS1258",
];

/// Notes that `option` is given; a second one is refused, as neither is said
/// to be the one meant.
fn once(given: &mut Vec<String>, option: &str) -> Result<(), Refusal> {
    if given.iter().any(|g| g == option) {
        return Err(refuse("42601", "conflicting or redundant options"));
    }
    given.push(option.to_string());
    Ok(())
}

fn where_refused(from: bool) -> Refusal {
    match from {
        true => refuse("0A000", "COPY FROM … WHERE is not supported here"),
        false => refuse("42601", "WHERE clause not allowed with COPY TO"),
    }
}

/// `FREEZE` changes nothing that is read here; one of a COPY TO is none.
fn copy_freeze(from: bool, value: Option<&String>) -> Result<(), Refusal> {
    let on = match value.map(|v| v.trim_matches('\'').to_ascii_lowercase()).as_deref() {
        None | Some("true" | "on" | "1") => true,
        Some("false" | "off" | "0") => false,
        _ => return Err(refuse("42601", "freeze requires a Boolean value")),
    };
    if on && !from {
        return Err(refuse("22023", "COPY FREEZE cannot be used with COPY TO"));
    }
    Ok(())
}

/// The options of PostgreSQL that no copy here follows: taken where they ask
/// for what is done anyway.
fn unheld_option(from: bool, option: &str, value: &str) -> Result<(), Refusal> {
    let value = value.to_ascii_lowercase();
    match (option, value.as_str()) {
        ("LOG_VERBOSITY", "default" | "verbose" | "silent") => Ok(()),
        ("LOG_VERBOSITY", _) => Err(refuse("22023", format!("COPY LOG_VERBOSITY \"{value}\" not recognized"))),
        ("DEFAULT", _) if !from => Err(refuse("0A000", "COPY DEFAULT cannot be used with COPY TO")),
        ("ON_ERROR", _) if !from => Err(refuse("22023", "COPY ON_ERROR cannot be used with COPY TO")),
        ("ON_ERROR", "stop") => Ok(()),
        ("ON_ERROR", "ignore") | ("DEFAULT", _) => Err(refuse("0A000", format!("COPY FROM with {option} is not supported here"))),
        ("ON_ERROR", _) => Err(refuse("22023", format!("COPY ON_ERROR \"{value}\" not recognized"))),
        _ => Err(refuse("22023", format!("COPY {option} requires ON_ERROR to be set to IGNORE"))),
    }
}

/// A delimiter, a quote and a NULL that could be taken for each other, or for
/// the data, are refused: what was written so could not be read back.
fn separators_apart(copy: &Copy) -> Result<(), Refusal> {
    let delimiter = copy.delimiter as char;
    if matches!(copy.delimiter, b'\n' | b'\r') {
        return Err(refuse("22023", "COPY delimiter cannot be newline or carriage return"));
    }
    if copy.null.contains(['\n', '\r']) {
        return Err(refuse("22023", "COPY null representation cannot use newline or carriage return"));
    }
    if copy.format == Format::Text && "\\.abcdefghijklmnopqrstuvwxyz0123456789".contains(delimiter) {
        return Err(refuse("22023", format!("COPY delimiter cannot be \"{delimiter}\"")));
    }
    if copy.format == Format::Csv && copy.delimiter == copy.quote {
        return Err(refuse("22023", "COPY delimiter and quote must be different"));
    }
    if copy.null.contains(delimiter) {
        return Err(refuse("22023", "COPY delimiter character must not appear in the NULL specification"));
    }
    if copy.format == Format::Csv && copy.null.contains(copy.quote as char) {
        return Err(refuse("22023", "CSV quote character must not appear in the NULL specification"));
    }
    Ok(())
}

/// Reads one option that `FORMAT crdb` has into `options`: one of `COPY … TO`
/// is refused for `FROM`, and the other way round. `written` is its value.
fn crdb_option(options: &mut CrdbOptions, from: bool, option: &str, written: &str) -> Result<(), Refusal> {
    let name = option.to_ascii_lowercase();
    if from != matches!(option, "ONCE" | "SET" | "PUBLISH_TO") {
        let (this, other) = if from { ("COPY FROM", "COPY TO") } else { ("COPY TO", "COPY FROM") };
        return Err(refuse("42601", format!("{this} (FORMAT crdb) takes no option \"{name}\", which is one of {other}")));
    }
    let words: Vec<String> = token_spans(written).into_iter().map(|s| written[s].to_string()).collect();
    match option {
        "DRAIN" | "ONCE" => {
            let on = match words.iter().map(|w| w.trim_matches('\'').to_ascii_lowercase()).collect::<Vec<_>>().join(" ").as_str() {
                "" | "true" | "on" | "1" => true,
                "false" | "off" | "0" => false,
                _ => return Err(refuse("42601", format!("{name} requires a Boolean value"))),
            };
            if option == "ONCE" {
                options.once = on;
            } else {
                options.drain = on;
            }
        }
        "PUBLISH_TO" => {
            let [topic] = words.as_slice() else {
                return Err(refuse("42601", "PUBLISH_TO takes a broker topic's name"));
            };
            options.publish = Some(if topic.starts_with('\'') { string_value(Some(topic))? } else { name_of(topic) });
        }
        _ => {
            #[cfg(feature = "columnar")]
            {
                let text = match words.as_slice() {
                    [text] => Some(string_value(Some(text))?),
                    _ => None,
                };
                super::declared_partition_statements::crdb::copy_option(options, option, written, text)
                    .map_err(|(code, message)| (kept_code(&code), message))?;
            }
        }
    }
    Ok(())
}

fn matching_paren(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut depth = 0i32;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

// ------------------------------------------------------------------ input

/// One field as SQL: a quoted literal, or NULL.
fn literal(field: Option<&str>) -> String {
    match field {
        None => "NULL".to_string(),
        Some(text) => crate::auth::quote(text),
    }
}

/// Whether the byte at `at` stands behind a backslash that is not itself
/// escaped.
fn escaped(buf: &[u8], at: usize) -> bool {
    buf[..at].iter().rev().take_while(|b| **b == b'\\').count() % 2 == 1
}

/// Where the text-format line that `buf` begins with ends: at its first line
/// feed that no backslash makes part of a value.
fn text_line_end(buf: &[u8]) -> Option<usize> {
    memchr::memchr_iter(b'\n', buf).find(|p| !escaped(buf, *p))
}

/// A text-format line, given without its line feed, without the carriage
/// return in front of that one; a backslash makes this too part of a value.
fn without_cr(line: &[u8]) -> &[u8] {
    match line.strip_suffix(b"\r") {
        Some(cut) if !escaped(line, cut.len()) => cut,
        _ => line,
    }
}

/// How many rows one look at the data makes at most, and of how many
/// fields: a line end and a delimiter are one byte each, and what is made of
/// them is many times that.
#[derive(Clone, Copy)]
struct Most {
    rows: usize,
    fields: usize,
    /// The first row is the header, which is not held to the columns.
    header: bool,
}

impl Most {
    /// For a caller whose data is a block already.
    #[cfg_attr(not(all(feature = "columnar", not(feature = "enable_long_row"))), allow(dead_code))]
    const ALL: Most = Most { rows: usize::MAX, fields: usize::MAX, header: false };
    /// The fields a header may have.
    const HEADER_FIELDS: usize = 16 << 10;

    /// Asked when the row after `rows` others has `fields` of them.
    #[inline]
    fn takes(&self, rows: usize, fields: usize) -> Result<(), Refusal> {
        if fields <= self.fields || (self.header && rows == 0 && fields <= Self::HEADER_FIELDS) {
            return Ok(());
        }
        Err(refuse("22P04", "extra data after last expected column"))
    }
}

/// The complete text-format rows at the start of `buf` (each its fields,
/// NULL as `None`), and the bytes they took; `\.` ends the data. `ends` is
/// given where each row ends in `buf`.
fn text_rows(
    buf: &[u8],
    copy: &Copy,
    at_end: bool,
    most: Most,
    ends: &mut Vec<usize>,
) -> Result<(Vec<Vec<Option<String>>>, usize, bool), Refusal> {
    let mut rows = Vec::new();
    let mut at = 0usize;
    while rows.len() < most.rows {
        let line_end = match text_line_end(&buf[at..]) {
            Some(p) => at + p,
            None if at_end && at < buf.len() => buf.len(),
            None => break,
        };
        let line = without_cr(&buf[at..line_end]);
        let next = (line_end + 1).min(buf.len());
        if line == b"\\." {
            return Ok((rows, buf.len(), true));
        }
        rows.push(text_row(line, copy, most, rows.len())?);
        at = next;
        ends.push(at);
        if at >= buf.len() {
            break;
        }
    }
    Ok((rows, at, false))
}

/// The fields of one text-format line, given without its line end; `row`
/// others were read before it ([`Most::takes`]).
fn text_row(line: &[u8], copy: &Copy, most: Most, row: usize) -> Result<Vec<Option<String>>, Refusal> {
    let mut fields = Vec::new();
    let mut raw: Vec<u8> = Vec::new();
    let mut i = 0usize;
    let push = |raw: &mut Vec<u8>, fields: &mut Vec<Option<String>>| -> Result<(), Refusal> {
        let text = String::from_utf8(std::mem::take(raw))
            .map_err(|_| refuse("22021", "invalid byte sequence for encoding \"UTF8\""))?;
        fields.push(Some(text));
        Ok(())
    };
    // Whether the field as written was the NULL marker.
    let mut written: Vec<u8> = Vec::new();
    while i <= line.len() {
        if i == line.len() || line[i] == copy.delimiter {
            if written == copy.null.as_bytes() {
                fields.push(None);
                raw.clear();
            } else {
                push(&mut raw, &mut fields)?;
            }
            most.takes(row, fields.len())?;
            written.clear();
            i += 1;
            continue;
        }
        let b = line[i];
        if b == b'\\' && i + 1 == line.len() {
            // The data ends within an escape: PostgreSQL reads no character.
            i += 1;
            continue;
        }
        written.push(b);
        if b == b'\\' && i + 1 < line.len() {
            let c = line[i + 1];
            written.push(c);
            i += 2;
            match c {
                b'.' => return Err(refuse("22P04", "end-of-copy marker is not alone on its line")),
                b'b' => raw.push(8),
                b'f' => raw.push(12),
                b'n' => raw.push(b'\n'),
                b'r' => raw.push(b'\r'),
                b't' => raw.push(b'\t'),
                b'v' => raw.push(11),
                b'x' if i < line.len() && line[i].is_ascii_hexdigit() => {
                    let mut v = 0u8;
                    let mut n = 0;
                    while n < 2 && i < line.len() && line[i].is_ascii_hexdigit() {
                        v = v * 16 + (line[i] as char).to_digit(16).unwrap_or(0) as u8;
                        written.push(line[i]);
                        i += 1;
                        n += 1;
                    }
                    raw.push(v);
                }
                b'0'..=b'7' => {
                    let mut v = u32::from(c - b'0');
                    let mut n = 1;
                    while n < 3 && i < line.len() && (b'0'..=b'7').contains(&line[i]) {
                        v = v * 8 + u32::from(line[i] - b'0');
                        written.push(line[i]);
                        i += 1;
                        n += 1;
                    }
                    raw.push(v as u8);
                }
                other => raw.push(other),
            }
            continue;
        }
        raw.push(b);
        i += 1;
    }
    Ok(fields)
}

/// The complete CSV records at the start of `buf`, and the bytes they took,
/// as [`text_rows`]. A line `\.` ends the data where it is the last one (a
/// psql before 18 sends it); before others it is a value, as in PostgreSQL 18.
fn csv_rows(
    buf: &[u8],
    copy: &Copy,
    at_end: bool,
    most: Most,
    ends: &mut Vec<usize>,
) -> Result<(Vec<Vec<Option<String>>>, usize, bool), Refusal> {
    let mut rows = Vec::new();
    let mut at = 0usize;
    'records: while at < buf.len() && rows.len() < most.rows {
        let mut fields: Vec<Option<String>> = Vec::new();
        let mut i = at;
        let mut field: Vec<u8> = Vec::new();
        let mut quoted = false;
        loop {
            if i >= buf.len() {
                if !at_end {
                    break 'records;
                }
                if quoted && field.is_empty() && fields.is_empty() {
                    break 'records;
                }
                // The last record, with no line end.
                fields.push(csv_field(field, quoted, copy, fields.len())?);
                rows.push(fields);
                at = buf.len();
                ends.push(at);
                break 'records;
            }
            let b = buf[i];
            if b == copy.quote {
                // A quoted run, to its closing quote.
                quoted = true;
                i += 1;
                loop {
                    if i >= buf.len() {
                        if at_end {
                            return Err(refuse("22P04", "unterminated CSV quoted field"));
                        }
                        break 'records;
                    }
                    let c = buf[i];
                    if c == copy.escape
                        && copy.escape != copy.quote
                        && let Some(next) = buf.get(i + 1).filter(|n| **n == copy.quote || **n == copy.escape)
                    {
                        field.push(*next);
                        i += 2;
                        continue;
                    }
                    if c == copy.quote {
                        if copy.escape == copy.quote && buf.get(i + 1) == Some(&copy.quote) {
                            field.push(copy.quote);
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    field.push(c);
                    i += 1;
                }
                continue;
            }
            if b == copy.delimiter {
                fields.push(csv_field(std::mem::take(&mut field), quoted, copy, fields.len())?);
                // One more follows.
                most.takes(rows.len(), fields.len() + 1)?;
                quoted = false;
                i += 1;
                continue;
            }
            if b == b'\n' || b == b'\r' {
                let mut next = i + 1;
                // The line feed of this carriage return may be still to come.
                if b == b'\r' && next == buf.len() && !at_end {
                    break 'records;
                }
                if b == b'\r' && buf.get(next) == Some(&b'\n') {
                    next += 1;
                }
                if next == buf.len() && fields.is_empty() && !quoted && field == b"\\." {
                    match at_end {
                        true => return Ok((rows, buf.len(), true)),
                        // Whether more follows is not known yet.
                        false => break 'records,
                    }
                }
                fields.push(csv_field(std::mem::take(&mut field), quoted, copy, fields.len())?);
                rows.push(fields);
                at = next;
                ends.push(at);
                continue 'records;
            }
            field.push(b);
            i += 1;
        }
    }
    Ok((rows, at, false))
}

/// The field at position `at` of its record.
fn csv_field(bytes: Vec<u8>, quoted: bool, copy: &Copy, at: usize) -> Result<Option<String>, Refusal> {
    let text = String::from_utf8(bytes)
        .map_err(|_| refuse("22021", "invalid byte sequence for encoding \"UTF8\""))?;
    // An unquoted field equal to the NULL string is NULL and a quoted one is
    // not, unless the column is forced the other way.
    if text == copy.null {
        let (null, not_null) = copy.forced.get(at).copied().unwrap_or_default();
        let is_null = if quoted { null } else { !not_null };
        if is_null {
            return Ok(None);
        }
    }
    Ok(Some(text))
}

const BINARY_SIGNATURE: &[u8] = b"PGCOPY\n\xff\r\n\0";

/// The complete binary tuples at the start of `buf` (after its header),
/// each field's bytes; `true` at the trailer.
fn binary_rows(
    buf: &[u8],
    header_read: &mut bool,
    most: Most,
) -> Result<(Vec<Vec<Option<Vec<u8>>>>, usize, bool), Refusal> {
    let mut at = 0usize;
    if !*header_read {
        if buf.len() < 19 {
            return Ok((Vec::new(), 0, false));
        }
        if &buf[..11] != BINARY_SIGNATURE {
            return Err(refuse("22P04", "COPY file signature not recognized"));
        }
        let ext = u32::from_be_bytes([buf[15], buf[16], buf[17], buf[18]]) as usize;
        // A length nothing real has: waiting for it would buffer the whole
        // stream.
        if ext > 1 << 20 {
            return Err(refuse("22P04", "COPY file header extension is too long"));
        }
        if buf.len() < 19 + ext {
            return Ok((Vec::new(), 0, false));
        }
        at = 19 + ext;
        *header_read = true;
    }
    let mut rows = Vec::new();
    loop {
        if buf.len() < at + 2 || rows.len() >= most.rows {
            return Ok((rows, at, false));
        }
        let count = i16::from_be_bytes([buf[at], buf[at + 1]]);
        if count == -1 {
            return Ok((rows, buf.len(), true));
        }
        let mut i = at + 2;
        let mut fields = Vec::with_capacity(count.max(0) as usize);
        for _ in 0..count {
            if buf.len() < i + 4 {
                return Ok((rows, at, false));
            }
            let len = i32::from_be_bytes([buf[i], buf[i + 1], buf[i + 2], buf[i + 3]]);
            i += 4;
            if len < 0 {
                fields.push(None);
                continue;
            }
            let len = len as usize;
            // PostgreSQL's own limit for one field.
            if len > 1 << 30 {
                return Err(refuse("22P04", "COPY field is longer than 1 GB"));
            }
            if buf.len() < i + len {
                return Ok((rows, at, false));
            }
            fields.push(Some(buf[i..i + len].to_vec()));
            i += len;
        }
        rows.push(fields);
        at = i;
    }
}

/// The first name of `names` that stands before it already.
fn named_twice(names: &[String]) -> Option<&String> {
    names.iter().enumerate().find_map(|(at, name)| names[..at].iter().any(|n| n.eq_ignore_ascii_case(name)).then_some(name))
}

/// The table's columns COPY names, or all of them, with each one's type oid.
fn target_columns(
    database: &Arc<Database>,
    table: &str,
    named: &[String],
) -> Result<Vec<(String, i64)>, Refusal> {
    let relation = database
        .relation(table)
        .ok_or_else(|| refuse("42P01", format!("relation \"{table}\" does not exist")))?;
    let schema = relation.schema();
    let mut fields: Vec<&crate::core::row::schema::SchemaField> = schema
        .fields
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .collect();
    fields.sort_by_key(|f| f.write_order);
    let typed = |f: &crate::core::row::schema::SchemaField| {
        (
            f.name.clone(),
            crate::core::rql::catalog_model::column_type_oid(f, &schema),
        )
    };
    if named.is_empty() {
        return Ok(fields.iter().map(|f| typed(f)).collect());
    }
    if let Some(twice) = named_twice(named) {
        return Err(refuse("42701", format!("column \"{twice}\" specified more than once")));
    }
    named
        .iter()
        .map(|n| {
            fields
                .iter()
                .find(|f| f.name.eq_ignore_ascii_case(n))
                .map(|f| typed(f))
                .ok_or_else(|| {
                    refuse(
                        "42703",
                        format!("column \"{n}\" of relation \"{table}\" does not exist"),
                    )
                })
        })
        .collect()
}

/// The refusal of a COPY into `table` by the rights of the session's role: it
/// needs INSERT on the table, or on each column `named`, on every column when
/// none is. One the role has no right to is refused whether it is there or
/// not.
async fn insert_refusal(database: &Arc<Database>, state: &SessionState, table: &str, named: &[String]) -> Option<Refusal> {
    use crate::core::rql::views::quote_ident;
    if state.principal.may_administer() {
        return None;
    }
    // By the names they are kept by, where they are there.
    let table = database.resolve_key(table).unwrap_or_else(|| table.to_string());
    let kept: Vec<String> = target_columns(database, &table, &[]).unwrap_or_default().into_iter().map(|(name, _)| name).collect();
    let columns: Vec<String> = match named {
        [] => kept.iter().map(|c| quote_ident(c)).collect(),
        named => named.iter().map(|n| quote_ident(kept.iter().find(|c| c.eq_ignore_ascii_case(n)).unwrap_or(n))).collect(),
    };
    let list = if columns.is_empty() { String::new() } else { format!(" ({})", columns.join(", ")) };
    let insert = format!("INSERT INTO {}{list} VALUES (NULL)", quote_ident(&table));
    Box::pin(super::privilege_statements::check(database, state, &insert)).await
}

/// Rows written per INSERT.
const BATCH: usize = 500;
/// Rows read out of the data at once.
const ROWS_AT_ONCE: usize = 8 * BATCH;
/// PostgreSQL's longest line of a COPY, and what it says of a longer one.
const LONGEST_LINE: usize = (1 << 30) - 1;
const LINE_TOO_LONG: &str = "a line of the COPY's data is longer than 1 GB";
/// How often a COPY looks whether it must stop, while it waits for data and
/// while data goes on arriving.
const LOOK: std::time::Duration = std::time::Duration::from_millis(100);

/// The data of a COPY that was sent and is not written yet.
#[derive(Default)]
struct Incoming {
    buf: Vec<u8>,
    /// The memory it takes, asked for ahead of it as it grows.
    held: Growth,
    /// What the last look for whole rows left.
    rest: usize,
    looked: Option<std::time::Instant>,
}

impl Incoming {
    /// A buffer up to this size is not asked for.
    fn uncounted() -> usize {
        if crate::core::policy_hooks::installed() { LARGE } else { 32 << 20 }
    }

    /// Notes in `failure` that the statement must stop, if it must.
    fn look(&mut self, failure: &mut Option<Refusal>) {
        let now = std::time::Instant::now();
        if failure.is_some() || self.looked.is_some_and(|at| now.duration_since(at) < LOOK) {
            return;
        }
        self.looked = Some(now);
        if let Err(e) = cancel::go_on() {
            *failure = Some((sqlstate_for(&e), e));
        }
    }

    /// The tag of the client's next message.
    async fn tag<S>(&mut self, stream: &mut S, failure: &mut Option<Refusal>) -> io::Result<u8>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let mut tag = [0u8; 1];
        // One byte is read or it is not: a wait given up loses nothing.
        loop {
            let read = tokio::time::timeout(LOOK, tokio::io::AsyncReadExt::read_exact(stream, &mut tag)).await;
            self.look(failure);
            if let Ok(read) = read {
                read?;
                return Ok(tag[0]);
            }
            if failure.is_some() {
                self.let_go();
            }
        }
    }

    /// Reads the `len` bytes of a CopyData message behind what is here; away,
    /// when they are not to be kept or the COPY has failed.
    async fn data<S>(&mut self, stream: &mut S, len: usize, keep: bool, failure: &mut Option<Refusal>) -> io::Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        const PIECE: usize = 64 << 10;
        let mut left = len;
        while left > 0 {
            let piece = left.min(PIECE);
            if keep
                && failure.is_none()
                && let Err(e) = self.make_place(piece)
            {
                *failure = Some(e);
            }
            if !keep || failure.is_some() {
                self.buf.clear();
                self.buf.reserve(piece);
            }
            let mut limited = tokio::io::AsyncReadExt::take(&mut *stream, piece as u64);
            match tokio::time::timeout(LOOK, tokio::io::AsyncReadExt::read_buf(&mut limited, &mut self.buf)).await {
                Ok(Ok(0)) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(Ok(n)) => left -= n.min(left),
                Ok(Err(e)) => return Err(e),
                Err(_) => {}
            }
            self.look(failure);
        }
        if !keep || failure.is_some() {
            self.buf.clear();
        }
        Ok(())
    }

    fn make_place(&mut self, more: usize) -> Result<(), Refusal> {
        let need = self.buf.len() + more;
        if need <= self.buf.capacity() {
            return Ok(());
        }
        if need <= Self::uncounted() {
            self.buf.reserve(more);
            return Ok(());
        }
        let to = need.max(self.buf.capacity() + self.buf.capacity() / 4);
        // The bytes, and the fields read out of them.
        let takes = 2 * to as u64;
        self.held.reach(takes).map_err(|e| (sqlstate_for(&e), e))?;
        self.buf.reserve_exact(to - self.buf.len());
        Ok(())
    }

    /// Whether to look for whole rows now. A long line is not looked over
    /// again for every piece of it that arrives.
    fn due(&self, done: bool) -> bool {
        done || self.rest < (64 << 10) || self.buf.len() >= self.rest + self.rest / 2
    }

    /// What a look for whole rows left is noted; the error when it is a line
    /// longer than any may be.
    fn left(&mut self) -> Result<(), Refusal> {
        self.rest = self.buf.len();
        if self.rest > LONGEST_LINE { Err(refuse("54000", LINE_TOO_LONG)) } else { Ok(()) }
    }

    /// The COPY has failed: nothing is kept.
    fn let_go(&mut self) {
        self.buf = Vec::new();
        self.held = Growth::default();
        self.rest = 0;
    }
}

/// `COPY … FROM STDIN`.
async fn copy_from<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    copy: &Copy,
) -> io::Result<Result<u64, Refusal>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let table = copy.table.clone().unwrap_or_default();
    if copy.crdb.is_some() {
        return crdb_from(database, state, stream, copy).await;
    }
    let real = table.clone();
    // INSERT is asked for before anything is told of the table: the rows'
    // own statements ask again, and there may be none.
    if let Some(refusal) = insert_refusal(database, state, &real, &copy.columns).await {
        return Ok(Err(refusal));
    }
    // A view's, which its triggers take.
    let of_view = if database.has_table(&real) {
        None
    } else {
        match Box::pin(super::trigger_exec::view_instead::copied(database, state, &real, &copy.columns)).await {
            Ok(columns) => columns,
            Err(e) => return Ok(Err(e)),
        }
    };
    let into_view = of_view.is_some();
    let columns = match of_view.map_or_else(|| target_columns(database, &real, &copy.columns), Ok) {
        Ok(c) => c,
        Err(e) => return Ok(Err(e)),
    };
    let placed;
    let copy = if copy.forces_nulls() {
        placed = match copy.placed(database, &real, &columns) {
            Ok(placed) => placed,
            Err(e) => return Ok(Err(e)),
        };
        &placed
    } else {
        copy
    };
    // INSERT on them, before a row is asked of the client, and with none sent
    // too: each batch asks it for the rows it has.
    let list: Vec<String> = columns.iter().map(|(n, _)| crate::core::rql::views::quote_ident(n)).collect();
    let insert = match list.is_empty() {
        true => format!("INSERT INTO {} DEFAULT VALUES", crate::core::rql::views::quote_ident(&table)),
        false => format!(
            "INSERT INTO {} ({}) VALUES ({})",
            crate::core::rql::views::quote_ident(&table),
            list.join(", "),
            vec!["NULL"; list.len()].join(", ")
        ),
    };
    if let Some(refusal) = Box::pin(super::privilege_statements::check(database, state, &insert)).await {
        return Ok(Err(refusal));
    }
    // The rows go to the table in batches of the engine's own, which no
    // policy's WITH CHECK is asked of: refused, as PostgreSQL refuses it.
    let unheld = match into_view {
        true => None,
        false => match Box::pin(Unheld::begin(database, state, &real, "COPY FROM not supported with row-level security")).await {
            Ok(unheld) => unheld,
            Err(refusal) => return Ok(Err(refusal)),
        },
    };
    let binary = copy.format == Format::Binary;
    // CopyInResponse: the overall format and each column's.
    let mut response = vec![u8::from(binary)];
    response.extend_from_slice(&(columns.len() as i16).to_be_bytes());
    for _ in &columns {
        response.extend_from_slice(&i16::from(binary).to_be_bytes());
    }
    send_message(stream, b'G', &response).await?;
    state.copy_in_ran = true;

    // COPY writes a `GENERATED ALWAYS` identity column's values as given,
    // as PostgreSQL's does: a dump's data is restored with its keys. As a
    // plain INSERT every row was refused (428C9) and the table restored
    // empty. Only for such a table: the clause costs a pass per tuple.
    let always_identity = database.schema_view(&real).is_some_and(|v| {
        v.schema().defaults.iter().any(|d| {
            !d.is_deleted && d.identity == Some(crate::core::rql::column_default::IdentityKind::Always)
        })
    });
    let insert_head = format!(
        "INSERT INTO {} ({}) {}VALUES ",
        crate::core::rql::views::quote_ident(&table),
        columns
            .iter()
            .map(|(n, _)| crate::core::rql::views::quote_ident(n))
            .collect::<Vec<_>>()
            .join(", "),
        if always_identity { "OVERRIDING SYSTEM VALUE " } else { "" }
    );
    // What its triggers raise is said with the COPY's answer (`notice::hold`).
    let _notices = crate::core::notice::hold();
    let own_block = state.transaction.is_none();
    let mut failure: Option<Refusal> = None;
    if own_block && let Err(e) = super::view_statements::open_own_block(database, state).await? {
        failure = Some((sqlstate_for(&e), e));
    }
    // Locked before its triggers are looked up: one made after this waits.
    if failure.is_none()
        && !into_view
        && let Err(e) =
            Box::pin(database.lock_table(&real, crate::core::mvcc::owner::ensure(), crate::core::mvcc::table_locks::TableMode::RowExclusive)).await
    {
        failure = Some((sqlstate_for(&e), e));
    }
    // Those of a table whose triggers fire for them are one statement's.
    let copied = match failure.is_none() && !into_view {
        true => Box::pin(super::trigger_exec::Copied::into(database, state, &real, columns.iter().map(|(n, _)| n.clone()).collect())).await,
        false => None,
    };
    // The rows, every batch one statement of the block, under one scope of
    // foreign-key checks: a row referencing its own table may name a row of
    // a later batch, and PostgreSQL checks the whole COPY at its end.
    // Read to the client's end even after a failure, as the protocol asks.
    // Only in a database with a key onto itself (`may_reference_itself`).
    // Those of a partitioned table or a view go on by batches, one statement
    // to the triggers all the same.
    let mut over = None;
    if failure.is_none()
        && (into_view || database.declared_partitions.contains(&real))
        && database.has_table(crate::core::rql::triggers::TRIGGER_TABLE)
    {
        let insert = vec![(crate::core::rql::triggers::Event::Insert, Vec::new())];
        match Box::pin(super::trigger_exec::OverWrites::begin(database, state, real.clone(), insert)).await? {
            Ok(begun) => over = Some(begun),
            Err((code, message)) => failure = Some((known_code(&code), message)),
        }
    }
    let over = over.as_ref();
    let rows = Box::pin(async {
        let rows = Box::pin(copy_rows(database, &mut *state, stream, copy, &columns, &insert_head, &real, copied, unheld.as_ref(), own_block, failure));
        let Some(over) = over else { return rows.await };
        let (written, mut failure) = over.within(rows).await?;
        if failure.is_none() && let Err((code, message)) = over.end(database, &mut *state).await? {
            failure = Some((known_code(&code), message));
        }
        Ok((written, failure))
    });
    let (rows, deferred) = if database.may_reference_itself() {
        match crate::core::rql::executor::statement_foreign_keys_scope(rows).await {
            Ok((rows, deferred)) => (rows, Some(deferred)),
            Err(rows) => (rows, None),
        }
    } else {
        (rows.await, None)
    };
    let (written, mut failure) = rows?;
    if failure.is_none()
        && let Some(deferred) = deferred.filter(|d| !d.is_empty())
        && let Some(tx) = state.current_tx()
        && let Err(e) = crate::core::rql::executor::check_deferred_self_references_in_txn(database, deferred, tx).await
    {
        failure = Some((sqlstate_for(&e), e));
    }
    if failure.is_none()
        && let Some(unheld) = &unheld
        && let Err(e) = Box::pin(unheld.still(database)).await
    {
        failure = Some(e);
    }
    if own_block && state.transaction.is_some() {
        if let Err(e) = Box::pin(super::end_own_block(database, state, failure.is_none())).await
            && failure.is_none()
        {
            failure = Some(e);
        }
    }
    // A columnar table's committed rows frozen into row groups now, so the
    // load is read column by column at once (`core::columnar::store`).
    // In an implicit block, once that has committed (`close_implicit_block`).
    if failure.is_none() && !into_view {
        if state.transaction.is_none() {
            settle(database, &real).await;
        } else if state.transaction.as_ref().is_some_and(|t| t.implicit) && !state.copied.contains(&real) {
            state.copied.push(real);
        }
    }
    Ok(match failure {
        None => Ok(written),
        Some(e) => Err(e),
    })
}

/// What was loaded into `table`, if it is columnar, written into row groups.
pub(super) async fn settle(database: &Arc<Database>, table: &str) {
    #[cfg(feature = "columnar")]
    {
        let mut names = vec![table.to_string()];
        // A partitioned table's rows are in its partitions.
        if database.declared_partitions.contains(table) {
            names.extend(crate::core::rql::declared_partitions::partition_names(database, table, None).await.unwrap_or_default());
        }
        for name in names {
            let column_only = matches!(
                database.relation(&name),
                Some(crate::core::database::relation::Relation::Plain(t)) if t.schema.special.is_column_only()
            );
            if column_only {
                // Rows a load left in the row files (one that went statement
                // by statement) are moved now, not by the next query.
                if let Err((_, e)) = super::declared_partition_statements::analytics::move_waiting(database, &name).await {
                    log::debug!("columnar: the rows loaded into {name} wait in its row files: {e}");
                }
            } else {
                crate::core::columnar::freeze_after_load(database, &name).await;
            }
        }
    }
    #[cfg(not(feature = "columnar"))]
    let _ = (database, table);
}

/// Whether a value of the type `from`, written out, is read by a column of
/// the type `to` as the assignment of the value itself would store it.
#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
fn reads_as(from: i64, to: i64) -> bool {
    let whole = |t| matches!(t, 20 | 21 | 23);
    // (A `character(n)` value is written out padded, and held to the
    // column's length as an assignment holds it: `bulk::Shape::encode`.)
    from == to
        || whole(from) && (whole(to) || matches!(to, 700 | 701 | 1700))
        || from == 1700 && matches!(to, 700 | 701)
        || matches!(from, 25 | 1043) && matches!(to, 25 | 1042 | 1043)
        || from == 1082 && matches!(to, 1114 | 1184)
        || matches!((from, to), (1114, 1184) | (1184, 1114))
}

/// `INSERT INTO t [(…)] SELECT …` of a columnar table by the lane of a COPY:
/// the query's rows are written as a COPY's are. `None` when the statement
/// is not one, or says something a COPY cannot.
#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
pub(super) fn insert_select<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
) -> super::OnTheHeap<impl std::future::Future<Output = io::Result<Option<()>>>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    Box::pin(run_insert_select(database, state, stream, stmt))
}

/// [`insert_select`]'s work.
#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
async fn run_insert_select<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
) -> io::Result<Option<()>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use crate::core::rql::lock_set::{self, Tok};
    if !stmt.trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("INSERT")) || !bulk::enabled() {
        return Ok(None);
    }
    // Below the write floor the statement path refuses it.
    if crate::core::write_floor::is_low() {
        return Ok(None);
    }
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !(kw(0, "INSERT") && kw(1, "INTO")) {
        return Ok(None);
    }
    let Some((table, _, mut at)) = lock_set::relation_span_at(&toks, 2) else { return Ok(None) };
    let mut named = Vec::new();
    if toks.get(at) == Some(&Tok::Punct('(')) && !kw(at + 1, "SELECT") && !kw(at + 1, "WITH") {
        let past = lock_set::past_parens(&toks, at);
        for t in &toks[at + 1..past - 1] {
            match t {
                Tok::Word { text, quoted } => named.push(if *quoted { lock_set::word_text(text, true) } else { text.to_ascii_lowercase() }),
                Tok::Punct(',') => {}
                _ => return Ok(None),
            }
        }
        at = past;
    }
    if !(kw(at, "SELECT") || kw(at, "WITH")) {
        return Ok(None);
    }
    let mut depth = 0usize;
    for (i, t) in toks.iter().enumerate().skip(at) {
        match t {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            _ if depth == 0 && (kw(i, "RETURNING") || kw(i, "CONFLICT")) => return Ok(None),
            _ => {}
        }
    }
    let real = table.clone();
    let parent = database.declared_partitions.contains(&real);
    let Some(view) = database.schema_view(&real) else { return Ok(None) };
    let fits = (parent || view.schema().special.is_columnar())
        && view.schema().foreign_keys.is_empty()
        && !view.schema().defaults.iter().any(|d| !d.is_deleted && d.identity.is_some());
    drop(view);
    if !fits || parent && !bulk::columnar_parent(database, &real).await || crate::core::rql::triggers::may_have_triggers(database, &real).await {
        return Ok(None);
    }
    // Rows the role's policies must check go by the statement path.
    let Ok(unheld) = Box::pin(Unheld::begin(database, state, &real, "")).await else { return Ok(None) };
    let query = stmt[spans[at].start..].trim_end().trim_end_matches(';');
    let Ok(mut columns) = target_columns(database, &real, &named) else { return Ok(None) };
    let Ok(Some((given, _))) = Box::pin(super::describe_query(database, query)).await else { return Ok(None) };
    // Fewer values than columns: the first ones are given.
    if named.is_empty() && given.len() < columns.len() {
        columns.truncate(given.len());
    }
    if given.is_empty() || given.len() != columns.len() {
        return Ok(None);
    }
    if !given.iter().zip(&columns).all(|((_, from), (_, to))| reads_as(i64::from(from.pg_oid()), *to)) {
        return Ok(None);
    }
    let Some(Ok(copy)) = parse_copy("COPY t FROM STDIN") else { return Ok(None) };
    let head = format!(
        "INSERT INTO {} ({}) VALUES ",
        crate::core::rql::views::quote_ident(&table),
        columns.iter().map(|(n, _)| crate::core::rql::views::quote_ident(n)).collect::<Vec<_>>().join(", ")
    );
    let own_block = state.transaction.is_none();
    let mut result: Result<u64, Refusal> = Ok(0);
    if own_block && let Err(e) = super::view_statements::open_own_block(database, state).await? {
        result = Err((sqlstate_for(&e), e));
    }
    // A LOCK TABLE of the target holds it off before its query runs.
    if result.is_ok()
        && let Err(e) = database
            .lock_table(&real, crate::core::mvcc::owner::ensure(), crate::core::mvcc::table_locks::TableMode::RowExclusive)
            .await
    {
        result = Err((sqlstate_for(&e), e));
    }
    if result.is_ok() {
        result = Box::pin(select_into(database, state, query, &copy, &columns, &head, &real, unheld.as_ref())).await?;
    }
    if result.is_ok()
        && let Some(unheld) = &unheld
        && let Err(e) = Box::pin(unheld.still(database)).await
    {
        result = Err(e);
    }
    if own_block && state.transaction.is_some() {
        if let Err(e) = Box::pin(super::end_own_block(database, state, result.is_ok())).await
            && result.is_ok()
        {
            result = Err(e);
        }
    }
    match result {
        Ok(n) => {
            if state.transaction.is_none() {
                settle(database, &real).await;
            }
            send_command_complete(stream, &format!("INSERT 0 {n}")).await?;
        }
        Err((code, message)) => fail_statement(state, stream, code, &message).await?,
    }
    Ok(Some(()))
}

/// The rows of `query` written into `table`, in the session's transaction.
#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
#[allow(clippy::too_many_arguments)]
async fn select_into(
    database: &Arc<Database>,
    state: &mut SessionState,
    query: &str,
    copy: &Copy,
    columns: &[(String, i64)],
    head: &str,
    table: &str,
    unheld: Option<&Unheld>,
) -> io::Result<Result<u64, Refusal>> {
    // The rows as the wire has them, every value as text. All are read before
    // the first is written: the query may read this table.
    // (Asked for with the statement it is of, when that was asked ahead.)
    let client_text = state.role_rights();
    state.asked_rights = state.rights.as_ref().filter(|rights| client_text && rights.is_asked()).map(|rights| rights.asked());
    let read = super::held_wire::HeldWire::of_query(database, state, query, true).await;
    state.asked_rights = None;
    let mut wire = match read? {
        Ok(wire) => wire,
        Err(e) => return Ok(Err((failed_with(state, &e), e))),
    };
    let mut writer = Writer {
        copy,
        columns,
        head,
        pending: Vec::new(),
        pending_bytes: 0,
        written: 0,
        header_skipped: true,
        binary_header: false,
        ended: false,
        noting: None,
        copied: None,
        unheld,
        told: None,
        lines: place::Lines::default(),
        kept: place::Kept::default(),
        place: None,
    };
    let mut lane: Option<bulk::Lane> = None;
    let mut asked = false;
    let mut buf: Vec<u8> = Vec::new();
    loop {
        // The first rows by statement; then as much as a COPY gathers.
        let wanted = lane.as_ref().map_or(64 << 10, bulk::Lane::gather);
        while buf.len() < wanted {
            let message = match wire.next() {
                Ok(Some(message)) => message,
                Ok(None) => break,
                Err(e) => return Ok(Err((sqlstate_for(&e), e))),
            };
            for (i, value) in data_row_fields(message).into_iter().enumerate() {
                if i > 0 {
                    buf.push(b'\t');
                }
                match value {
                    Some(plain) if !plain.iter().any(|b| *b < 32 || *b == b'\\') => buf.extend_from_slice(plain),
                    value => text_field(value.map(|v| std::str::from_utf8(v).unwrap_or_default()), copy, &mut buf),
                }
            }
            buf.push(b'\n');
        }
        // No statement asks between two blocks of the lane.
        if let Err(e) = cancel::step().await {
            return Ok(Err((sqlstate_for(e.as_str()), e.as_str().to_string())));
        }
        let done = wire.left() == 0;
        let ran = match &mut lane {
            Some(lane) => lane_blocks(database, state, lane, &mut writer, &mut buf, done).await?,
            None => writer.rows(database, state, &buf, done).await?.map(|taken| {
                buf.drain(..taken.min(buf.len()));
            }),
        };
        if let Err(e) = ran {
            return Ok(Err(e));
        }
        if done {
            break;
        }
        if !asked && writer.written > 0 {
            asked = true;
            lane = bulk::Lane::open(database, state, table, columns, copy).await;
            if lane.is_some()
                && let Err(e) = writer.flush(database, state).await?
            {
                return Ok(Err(e));
            }
        }
    }
    if let Some(lane) = &mut lane
        && let Err(e) = lane.finish(database, state).await
    {
        return Ok(Err((sqlstate_for(&e), e)));
    }
    Ok(writer.flush(database, state).await?.map(|()| writer.written))
}

/// The rows of a `COPY … FROM STDIN`, read off the client to its CopyDone
/// or CopyFail and inserted in batches: how many were written, and why the
/// copy failed when it did.
#[allow(clippy::too_many_arguments)]
async fn copy_rows<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    copy: &Copy,
    columns: &[(String, i64)],
    insert_head: &str,
    table: &str,
    copied: Option<super::trigger_exec::Copied>,
    unheld: Option<&Unheld>,
    own_block: bool,
    mut failure: Option<Refusal>,
) -> io::Result<(u64, Option<Refusal>)>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut incoming = Incoming::default();
    let mut undone = false;
    // As the client wrote it.
    let shown = state.temp_tables.iter().find(|t| t.real == table).map_or_else(|| table.to_string(), |t| t.name.clone());
    let mut writer = Writer {
        copy,
        columns,
        head: insert_head,
        pending: Vec::new(),
        pending_bytes: 0,
        written: 0,
        header_skipped: !copy.header,
        binary_header: false,
        ended: false,
        noting: None,
        copied,
        unheld,
        told: Some((table, shown.as_str())),
        lines: place::Lines::default(),
        kept: place::Kept::default(),
        place: None,
    };
    // The lane of a large load, asked for once, when the first rows are in.
    #[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
    let mut lane: Option<bulk::Lane> = None;
    #[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
    let mut lane_asked = false;
    loop {
        // Failed: the client may go on sending for as long as it likes, and
        // neither memory nor locks are kept for it meanwhile.
        if failure.is_some() && !undone {
            undone = true;
            incoming.let_go();
            writer.pending = Vec::new();
            writer.copied = None;
            #[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
            {
                lane = None;
            }
            if own_block && state.transaction.is_some() {
                let _ = Box::pin(super::end_own_block(database, state, false)).await;
            }
            super::abort_implicit_block(state).await;
        }
        // The client's messages, to its CopyDone or CopyFail.
        let tag = incoming.tag(stream, &mut failure).await?;
        let len = read_frame_len(stream, tag).await?;
        let payload = if tag == b'd' {
            incoming.data(stream, len, !writer.ended, &mut failure).await?;
            Vec::new()
        } else {
            read_message_body(stream, len).await?
        };
        let done = match tag {
            b'd' => false,
            b'c' => true,
            b'f' => {
                let message = String::from_utf8_lossy(&payload)
                    .trim_end_matches('\0')
                    .to_string();
                if failure.is_none() {
                    failure = Some(("57014", format!("COPY from stdin failed: {message}")));
                }
                true
            }
            // Flush and Sync are allowed, and ignored, mid-copy.
            b'H' | b'S' => false,
            other => {
                if failure.is_none() {
                    failure = Some((
                        "08P01",
                        format!("unexpected message type 0x{other:02X} during COPY from stdin"),
                    ));
                }
                true
            }
        };
        // Asked as the rows come, as each INSERT asks: a load may be longer
        // than what is left of the disk, or of the database's limit.
        if failure.is_none() && crate::core::write_floor::is_low() {
            failure = Some(("53100", crate::core::write_floor::refusal()));
        }
        #[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
        if let Some(lane) = &mut lane
            && failure.is_none()
            && !writer.ended
        {
            if (incoming.buf.len() >= lane.gather() && incoming.due(done)) || (done && !incoming.buf.is_empty()) {
                match lane_blocks(database, state, lane, &mut writer, &mut incoming.buf, done).await? {
                    Ok(()) => failure = incoming.left().err(),
                    Err(e) => failure = Some(e),
                }
            }
            if done {
                break;
            }
            continue;
        }
        if failure.is_none() && !writer.ended && incoming.due(done) {
            match writer.rows(database, state, &incoming.buf, done).await? {
                Ok(consumed) => {
                    let consumed = consumed.min(incoming.buf.len());
                    incoming.buf.drain(..consumed);
                    failure = incoming.left().err();
                }
                Err(e) => failure = Some(e),
            }
        }
        #[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
        if !lane_asked && failure.is_none() && !done && writer.written > 0 {
            lane_asked = true;
            lane = bulk::Lane::open(database, state, table, columns, copy).await;
            if lane.is_some()
                && let Err(e) = writer.flush(database, state).await?
            {
                failure = Some(e);
            }
        }
        if done {
            break;
        }
    }
    if failure.is_none() && let Err(e) = writer.flush(database, state).await? {
        failure = Some(e);
    }
    #[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
    if failure.is_none()
        && let Some(lane) = &mut lane
        && let Err(e) = lane.finish(database, state).await
    {
        failure = Some((sqlstate_for(&e), e));
    }
    if failure.is_none() && copy.format == Format::Binary && !writer.ended {
        failure = Some((
            "22P04",
            "COPY binary data ended without its trailer".to_string(),
        ));
    }
    // All rows are there: the one statement they are.
    if failure.is_none()
        && let Some(copied) = writer.copied.take()
    {
        match Box::pin(copied.write(database, state, insert_head)).await? {
            Ok(n) => writer.written = n,
            Err((code, message)) => failure = Some((known_code(&code), message)),
        }
    }
    if failure.is_some() {
        state.copy_place = writer.place.take();
    }
    Ok((writer.written, failure))
}

/// The whole rows of `buf` by the lane, those it hands back as statements.
#[cfg(all(feature = "columnar", not(feature = "enable_long_row")))]
async fn lane_blocks(
    database: &Arc<Database>,
    state: &mut SessionState,
    lane: &mut bulk::Lane,
    writer: &mut Writer<'_>,
    buf: &mut Vec<u8>,
    done: bool,
) -> io::Result<Result<(), Refusal>> {
    // The statements ask this themselves; a load of row groups runs none.
    if let Err(e) = crate::core::cancel::go_on() {
        return Ok(Err((sqlstate_for(&e), e)));
    }
    let ends = bulk::cuts(buf, writer.copy, done);
    let Some(end) = ends.last().copied() else {
        // A row longer than what is gathered: more of it is read, unless
        // there is no more.
        return match done {
            true => Ok(writer.rows(database, state, buf, true).await?.map(|_| ())),
            false => Ok(Ok(())),
        };
    };
    // The other batches are INSERT statements, checked as such.
    if crate::core::tenant_quota::is_over(database) {
        return Ok(Err(("53100", crate::core::tenant_quota::refusal(database))));
    }
    if let Some(unheld) = writer.unheld
        && let Err(e) = Box::pin(unheld.still(database)).await
    {
        return Ok(Err(e));
    }
    crate::core::tenant_limits::adding();
    let (loaded, ended) = Box::pin(lane.load(database, state, buf, &ends, done)).await?;
    for block in loaded {
        match block {
            bulk::Loaded::Rows(n, span) => {
                writer.written += n;
                if lane.sent_on().is_none() {
                    writer.lines.skip(&buf[span.clone()], n, writer.copy.format);
                }
                // To the peers of a replicating node as statements: read
                // again as tuples, and kept for them instead of run.
                if let Some(table) = lane.sent_on() {
                    writer.noting = Some(table.to_string());
                    let last = done && span.end == end;
                    let read = writer.rows(database, state, &buf[span], last).await?;
                    let kept = match read {
                        Ok(_) => writer.flush(database, state).await?,
                        Err(e) => Err(e),
                    };
                    writer.noting = None;
                    if let Err(e) = kept {
                        return Ok(Err(e));
                    }
                }
            }
            bulk::Loaded::Failed(e) => return Ok(Err((sqlstate_for(&e), e))),
            bulk::Loaded::Statements(span) => {
                if writer.ended {
                    break;
                }
                // Read as the copy's end only where it is: whole rows else.
                let last = done && span.end == end;
                if let Err(e) = writer.rows(database, state, &buf[span], last).await? {
                    return Ok(Err(e));
                }
                if let Err(e) = writer.flush(database, state).await? {
                    return Ok(Err(e));
                }
            }
        }
    }
    writer.ended |= ended;
    buf.drain(..end);
    Ok(Ok(()))
}

/// A COPY's rows written as INSERTs.
struct Writer<'a> {
    copy: &'a Copy,
    columns: &'a [(String, i64)],
    /// `INSERT INTO … VALUES `.
    head: &'a str,
    /// Tuples read and not written yet.
    pending: Vec<String>,
    pending_bytes: usize,
    written: u64,
    header_skipped: bool,
    binary_header: bool,
    /// The data's end marker was read.
    ended: bool,
    /// The table whose tuples are kept for the peers as statements, their
    /// rows being written already (`bulk::Lane::sent_on`).
    noting: Option<String>,
    /// Where the rows of a table with triggers for them wait for the last.
    copied: Option<super::trigger_exec::Copied>,
    /// Asked as the rows are written, whose client may be slow.
    unheld: Option<&'a Unheld>,
    /// The table and its name to the client, whom an error is told by the
    /// data's line (`place`); `None` for rows no client sent.
    told: Option<(&'a str, &'a str)>,
    lines: place::Lines,
    /// Of the pending tuples.
    kept: place::Kept,
    /// Where the error is that the rows ended with.
    place: Option<String>,
}

impl Writer<'_> {
    /// The complete rows at the start of `buf`, written [`BATCH`] at a time;
    /// the bytes they took. `done`: nothing follows `buf`.
    async fn rows(&mut self, database: &Arc<Database>, state: &mut SessionState, buf: &[u8], done: bool) -> io::Result<Result<usize, Refusal>> {
        let mut taken = 0;
        loop {
            let (consumed, more) = match self.some_rows(database, state, &buf[taken..], done).await? {
                Ok(some) => some,
                Err(e) => return Ok(Err(e)),
            };
            taken += consumed;
            if !more || taken >= buf.len() {
                return Ok(Ok(taken));
            }
            if let Err(e) = cancel::step().await {
                return Ok(Err((sqlstate_for(e.as_str()), e.as_str().to_string())));
            }
        }
    }

    /// [`Self::rows`] for the first [`ROWS_AT_ONCE`] of them; whether there
    /// may be more.
    async fn some_rows(
        &mut self,
        database: &Arc<Database>,
        state: &mut SessionState,
        buf: &[u8],
        done: bool,
    ) -> io::Result<Result<(usize, bool), Refusal>> {
        let (copy, columns) = (self.copy, self.columns);
        let binary = copy.format == Format::Binary;
        let most = Most { rows: ROWS_AT_ONCE, fields: columns.len(), header: !self.header_skipped };
        let bytes = |rows: Vec<Vec<Option<String>>>| -> Vec<Vec<Option<Vec<u8>>>> {
            rows.into_iter().map(|row| row.into_iter().map(|f| f.map(String::into_bytes)).collect()).collect()
        };
        let mut ends = Vec::new();
        let parsed = match copy.format {
            Format::Text => text_rows(buf, copy, done, most, &mut ends).map(|(r, n, e)| (bytes(r), n, e)),
            Format::Csv => csv_rows(buf, copy, done, most, &mut ends).map(|(r, n, e)| (bytes(r), n, e)),
            Format::Binary => binary_rows(buf, &mut self.binary_header, most),
        };
        let (rows, consumed, end) = match parsed {
            Ok(parsed) => parsed,
            Err(e) => {
                self.place = self.told.map(|(_, shown)| place::of_unread(shown, &mut self.lines, buf, &ends, copy, e.0));
                return Ok(Err(e));
            }
        };
        self.ended |= end;
        let more = !end && rows.len() >= ROWS_AT_ONCE;
        let mut from = 0;
        for (n, row) in rows.into_iter().enumerate() {
            let record = ends.get(n).map(|to| &buf[std::mem::replace(&mut from, *to)..*to]);
            let line = self.lines.next(record, copy.format);
            if !self.header_skipped {
                self.header_skipped = true;
                if copy.header_match
                    && let Some(message) = header_mismatch(&row, columns, &copy.null)
                {
                    self.place = self.told.map(|(_, shown)| place::of_record(shown, line, record));
                    return Ok(Err(("22P04", message)));
                }
                continue;
            }
            if row.len() != columns.len() {
                self.place = self.told.map(|(_, shown)| place::of_record(shown, line, record));
                return Ok(Err((
                    "22P04",
                    if row.len() < columns.len() {
                        format!("missing data for column \"{}\"", columns[row.len()].0)
                    } else {
                        "extra data after last expected column".to_string()
                    },
                )));
            }
            let mut values = Vec::with_capacity(row.len());
            for (field, (_, oid)) in row.into_iter().zip(columns.iter()) {
                values.push(if binary {
                    let param = crate::pg_params::BoundParam {
                        value: field,
                        format: 1,
                        oid: *oid as i32,
                    };
                    match crate::pg_params::param_to_literal(&param) {
                        Ok(v) => v,
                        Err(e) => {
                            self.place = self.told.map(|(_, shown)| place::of_line(shown, line, None));
                            return Ok(Err(("22P03", e)));
                        }
                    }
                } else {
                    // `\000` in the text format, or the byte itself: no text
                    // holds it.
                    if field.as_ref().is_some_and(|b| memchr::memchr(0, b).is_some()) {
                        self.place = self.told.map(|(_, shown)| place::of_record(shown, line, record));
                        return Ok(Err(refuse("22021", "invalid byte sequence for encoding \"UTF8\": 0x00")));
                    }
                    literal(field.as_deref().map(|b| std::str::from_utf8(b).unwrap_or_default()))
                });
            }
            let tuple = format!("({})", values.join(", "));
            self.pending_bytes += tuple.len();
            self.pending.push(tuple);
            if self.told.is_some() {
                self.kept.push(line, record);
            }
            if (self.pending.len() >= BATCH || self.pending_bytes >= LARGE)
                && let Err(e) = self.flush(database, state).await?
            {
                return Ok(Err(e));
            }
        }
        Ok(Ok((consumed, more)))
    }

    /// Writes the tuples read so far.
    async fn flush(&mut self, database: &Arc<Database>, state: &mut SessionState) -> io::Result<Result<(), Refusal>> {
        self.pending_bytes = 0;
        if self.pending.is_empty() {
            return Ok(Ok(()));
        }
        if let Some(table) = &self.noting {
            let sql = format!("{}{}", self.head, self.pending.join(", "));
            self.pending.clear();
            self.kept.clear();
            if let Some(tx) = state.current_tx() {
                crate::core::rql::executor::note_fill(database, tx, &sql, table);
            }
            return Ok(Ok(()));
        }
        if let Some(unheld) = self.unheld
            && let Err(e) = Box::pin(unheld.still(database)).await
        {
            return Ok(Err(e));
        }
        if let Some(copied) = &mut self.copied {
            let sql = format!("{}{}", self.head, self.pending.join(", "));
            self.pending.clear();
            let (kept, at) = place::hearing(Box::pin(copied.keep(database, state, &sql))).await;
            return Ok(match kept? {
                Ok(kept) => {
                    self.kept.clear();
                    Ok(kept)
                }
                Err((code, message)) => Err(self.placed(database, (known_code(&code), message), &sql, at)),
            });
        }
        let (ran, sql, at) = insert(database, state, self.head, &mut self.pending).await?;
        Ok(match ran {
            Ok(n) => {
                self.written += n;
                self.kept.clear();
                Ok(())
            }
            Err(e) => Err(self.placed(database, e, &sql, at)),
        })
    }

    /// `refusal` of `sql`, the pending tuples' statement, whose place in the
    /// data is kept.
    #[cold]
    fn placed(&mut self, database: &Arc<Database>, mut refusal: Refusal, sql: &str, failed: Option<(String, usize)>) -> Refusal {
        if let Some((table, shown)) = self.told {
            let failed = place::Failed {
                kept: &self.kept,
                tuples: sql.get(self.head.len()..).unwrap_or_default(),
                at: place::told(failed, table),
                columns: self.columns,
                format: self.copy.format,
            };
            self.place = failed.place(database, table, shown, &mut refusal);
        }
        self.kept.clear();
        refusal
    }
}

/// Why `row`, the first line of a `HEADER MATCH`, does not name `columns`.
fn header_mismatch(row: &[Option<Vec<u8>>], columns: &[(String, i64)], null: &str) -> Option<String> {
    if row.len() != columns.len() {
        return Some(format!("wrong number of fields in header line: got {}, expected {}", row.len(), columns.len()));
    }
    row.iter().zip(columns).enumerate().find_map(|(at, (found, (expected, _)))| {
        let got = match found {
            Some(found) if found == expected.as_bytes() => return None,
            Some(found) => format!("\"{}\"", String::from_utf8_lossy(found)),
            None => format!("null value (\"{null}\")"),
        };
        Some(format!("column name mismatch in header line field {}: got {got}, expected \"{expected}\"", at + 1))
    })
}

/// Runs the statement of `pending`: how many rows it wrote, its text and,
/// where it failed, which row did.
#[allow(clippy::type_complexity)]
async fn insert(
    database: &Arc<Database>,
    state: &mut SessionState,
    head: &str,
    pending: &mut Vec<String>,
) -> io::Result<(Result<u64, Refusal>, String, Option<(String, usize)>)> {
    // Rows of large values: read as the text of a statement they take many
    // times their size.
    let bytes: usize = pending.iter().map(String::len).sum();
    let mut held = Growth::default();
    if bytes >= 2 * LARGE
        && let Err(e) = held.reach(8 * bytes as u64)
    {
        pending.clear();
        return Ok((Err((sqlstate_for(&e), e)), String::new(), None));
    }
    let sql = format!("{head}{}", pending.join(", "));
    let count = pending.len() as u64;
    pending.clear();
    let (ran, at) = place::hearing(run_internal(database, state, &sql)).await;
    let ran = match ran? {
        // (A row a trigger left out is not counted.)
        Ok(tag) => Ok(tag.strip_prefix("INSERT 0 ").and_then(|n| n.trim().parse().ok()).unwrap_or(count)),
        // Stopped: whatever step of the INSERT heard of it first, and called
        // it an error of its own.
        Err(e) => match cancel::go_on() {
            Err(why) => return Ok((Err((sqlstate_for(&why), why)), String::new(), None)),
            Ok(()) => Err((failed_with(state, &e), e)),
        },
    };
    Ok((ran, sql, at))
}

/// The code the statement that failed with `message` was refused with; that
/// of its message when it left none.
fn failed_with(state: &SessionState, message: &str) -> &'static str {
    match state.statement_sqlstate.as_deref().filter(|c| c.len() == 5 && *c != "XX000") {
        Some(code) => known_code(code),
        None => sqlstate_for(message),
    }
}

/// `code` as this file carries one.
fn known_code(code: &str) -> &'static str {
    // A few dozen codes at most, each kept once.
    static CODES: std::sync::Mutex<Vec<&'static str>> = std::sync::Mutex::new(Vec::new());
    let mut codes = CODES.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(known) = codes.iter().find(|c| **c == code) {
        return known;
    }
    let kept: &'static str = Box::leak(code.to_string().into_boxed_str());
    codes.push(kept);
    kept
}

// ------------------------------------------------------------------ output

fn text_field(value: Option<&str>, copy: &Copy, out: &mut Vec<u8>) {
    let Some(value) = value else {
        out.extend_from_slice(copy.null.as_bytes());
        return;
    };
    for &b in value.as_bytes() {
        match b {
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' if copy.delimiter == b'\t' => out.extend_from_slice(b"\\t"),
            8 => out.extend_from_slice(b"\\b"),
            12 => out.extend_from_slice(b"\\f"),
            11 => out.extend_from_slice(b"\\v"),
            b if b == copy.delimiter => {
                out.push(b'\\');
                out.push(b);
            }
            b => out.push(b),
        }
    }
}

fn csv_value(value: Option<&str>, force: bool, copy: &Copy, out: &mut Vec<u8>) {
    let Some(value) = value else {
        out.extend_from_slice(copy.null.as_bytes());
        return;
    };
    let needs = force
        || value.is_empty() && copy.null.is_empty()
        || value == copy.null
        || value
            .bytes()
            .any(|b| b == copy.delimiter || b == copy.quote || b == b'\n' || b == b'\r')
        || value == "\\.";
    if !needs {
        out.extend_from_slice(value.as_bytes());
        return;
    }
    out.push(copy.quote);
    for &b in value.as_bytes() {
        if b == copy.quote || b == copy.escape {
            out.push(copy.escape);
        }
        out.push(b);
    }
    out.push(copy.quote);
}

/// A DataRow's fields, as their bytes.
pub(super) fn data_row_fields(message: &[u8]) -> Vec<Option<&[u8]>> {
    let count = u16::from_be_bytes([message[5], message[6]]) as usize;
    let mut out = Vec::with_capacity(count);
    let mut i = 7;
    for _ in 0..count {
        let len = i32::from_be_bytes([message[i], message[i + 1], message[i + 2], message[i + 3]]);
        i += 4;
        if len < 0 {
            out.push(None);
        } else {
            out.push(Some(&message[i..i + len as usize]));
            i += len as usize;
        }
    }
    out
}

/// The list of a table's columns that are written, where one is a `regclass`
/// or of its kin: its name in a text, four bytes in the binary form.
fn reg_list(database: &Arc<Database>, table: &str, copy: &Copy) -> Option<String> {
    let columns = target_columns(database, table, &copy.columns).ok()?;
    let reg = |oid: i64| u32::try_from(oid).ok().and_then(crate::core::rql::type_modifier::reg_name);
    if !columns.iter().any(|(_, oid)| reg(*oid).is_some()) {
        return None;
    }
    let binary = copy.format == Format::Binary;
    let item = |(name, oid): &(String, i64)| {
        let name = crate::core::rql::views::quote_ident(name);
        match reg(*oid) {
            Some(_) if binary => format!("{name}::oid AS {name}"),
            Some(ty) => format!("__{ty}_name({name}) AS {name}"),
            None => name,
        }
    };
    Some(columns.iter().map(item).collect::<Vec<_>>().join(", "))
}

/// The refusal of a `COPY name TO` for a view or a sequence, whose rows a
/// query reads.
async fn not_copied(database: &Arc<Database>, state: &SessionState, name: &str) -> Option<Refusal> {
    use crate::core::rql::{sequence_catalog, views};
    let shown = crate::core::sql_scan::shown_spaces(name);
    let tx = state.current_tx();
    match views::lookup(database, name, tx).await {
        Ok(Some(view)) if view.kind == views::ViewKind::View => {
            Some(refuse("42809", format!("cannot copy from view \"{shown}\" (HINT: Try the COPY (SELECT ...) TO variant.)")))
        }
        Ok(None) if !database.has_table(name) && sequence_catalog::exists(database, name, tx).await => {
            Some(refuse("42809", format!("cannot copy from sequence \"{shown}\"")))
        }
        _ => None,
    }
}

/// `COPY … TO STDOUT`.
async fn copy_to<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    copy: &Copy,
) -> io::Result<Result<u64, Refusal>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if copy.crdb.is_some() {
        return crdb_to(database, state, stream, copy).await;
    }
    let sql = match (&copy.query, &copy.table) {
        // (Its names are resolved.)
        // (The names of a `regclass` are written before it is run for this.)
        (Some(q), _) => {
            let blanks = crate::core::rql::char_blanks::of_query(database, q, &|_| None).unwrap_or_else(|| q.clone());
            match crate::core::rql::reg_columns::shown(database, &blanks) {
                Ok(named) => named.unwrap_or(blanks),
                Err(refusal) => return Ok(Err(refusal)),
            }
        }
        (None, Some(t)) => {
            if let Some(refusal) = Box::pin(not_copied(database, state, t)).await {
                return Ok(Err(refusal));
            }
            if !copy.force_quote.is_empty() && database.relation(t).is_some() {
                let placed = target_columns(database, t, &copy.columns).and_then(|columns| copy.placed(database, t, &columns));
                if let Err(refusal) = placed {
                    return Ok(Err(refusal));
                }
            }
            let shown = match crate::core::rql::type_modifier::has_reg_columns() && database.relation(t).is_some() {
                true => reg_list(database, t, copy),
                false => None,
            };
            let list = if let Some(shown) = shown {
                shown
            } else if copy.columns.is_empty() {
                "*".to_string()
            } else {
                // In PostgreSQL's words: the query below names no relation
                // in its own.
                if database.relation(t).is_some()
                    && let Err(refusal) = target_columns(database, t, &copy.columns)
                {
                    return Ok(Err(refusal));
                }
                copy.columns
                    .iter()
                    .map(|c| crate::core::rql::views::quote_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            format!(
                "SELECT {list} FROM {}",
                crate::core::rql::views::quote_ident(t)
            )
        }
        (None, None) => return Ok(Err(refuse("42601", "COPY names no table"))),
    };
    let binary = copy.format == Format::Binary;
    // The list of imported files a dump carries, which is no table to read.
    #[cfg(feature = "columnar")]
    let listed = match &copy.table {
        Some(table) if !binary => match super::pg_dump::imported_files(database, state, table, &copy.columns).await {
            Ok(rows) => rows,
            Err(e) => return Ok(Err((sqlstate_for(&e), e))),
        },
        _ => None,
    };
    #[cfg(not(feature = "columnar"))]
    let listed: Option<Vec<Vec<Option<String>>>> = None;
    let mut out = sent::Sent::new(copy);
    if let Some(rows) = listed {
        let names = if copy.columns.is_empty() { vec![String::new(); rows.first().map_or(0, Vec::len)] } else { copy.columns.clone() };
        out.describe(names);
        for row in &rows {
            out.texts(stream, row).await?;
        }
    } else {
        // The query and its rows' way to the client, by turns.
        let (to, from) = tokio::io::duplex(sent::PIPE);
        let formats: &[i16] = if binary { &[1] } else { &[] };
        let ran = Box::pin(wire_onward_as_caller(database, state, &sql, formats, to));
        let reads = crate::core::rql::statement_snapshot::is_read_only(&sql);
        let (ran, went) = tokio::join!(ran, out.forward(stream, from, reads));
        // (A client that is gone fails the query too.)
        let stopped = went?;
        if let Err(e) = ran? {
            return Ok(Err((failed_with(state, &e), e)));
        }
        if let Some(why) = stopped {
            return Ok(Err(why));
        }
    }
    if !out.described() {
        return Ok(Err(refuse(
            "0A000",
            "COPY query must have a RETURNING clause or return rows",
        )));
    }
    out.end(stream).await?;
    Ok(Ok(out.rows))
}

/// A refusal's SQLSTATE as this file carries one. (They are few: each is
/// kept once.)
#[cfg(feature = "columnar")]
fn kept_code(code: &str) -> &'static str {
    static CODES: std::sync::Mutex<Vec<&'static str>> = std::sync::Mutex::new(Vec::new());
    let mut codes = CODES.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(known) = codes.iter().find(|c| **c == code) {
        return known;
    }
    if codes.len() >= 256 {
        return "XX000";
    }
    let kept: &'static str = Box::leak(code.to_string().into_boxed_str());
    codes.push(kept);
    kept
}

#[cfg(not(feature = "columnar"))]
async fn crdb_to<S>(_: &Arc<Database>, _: &mut SessionState, _: &mut S, _: &Copy) -> io::Result<Result<u64, Refusal>> {
    Ok(Err(refuse("0A000", "COPY (FORMAT crdb): this build has no columnar tables")))
}

#[cfg(not(feature = "columnar"))]
async fn crdb_from<S>(_: &Arc<Database>, _: &mut SessionState, _: &mut S, _: &Copy) -> io::Result<Result<u64, Refusal>> {
    Ok(Err(refuse("0A000", "COPY (FORMAT crdb): this build has no columnar tables")))
}

/// `COPY table TO STDOUT (FORMAT crdb)`: the table as one column file, sent
/// as it is made.
#[cfg(feature = "columnar")]
async fn crdb_to<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S, copy: &Copy) -> io::Result<Result<u64, Refusal>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use super::declared_partition_statements::crdb;
    let (Some(table), Some(options)) = (&copy.table, &copy.crdb) else {
        return Ok(Err(refuse("42601", "COPY names no table")));
    };
    // In a transaction of the statement's own the rows would be gone before
    // the client has the file's last bytes, let alone on its disk.
    if options.drain && state.transaction.as_ref().is_none_or(|t| t.implicit) {
        return Ok(Err(refuse(
            "25P01",
            "COPY (FORMAT crdb, DRAIN) runs inside BEGIN … COMMIT: commit when the file is on your disk",
        )));
    }
    // Said with the COPY's answer, and not lost with a statement it runs.
    let _notices = crate::core::notice::hold();
    // The file is made and sent at once, a piece or two ahead: a slow client
    // holds up the reading, and nothing is gathered.
    let (to, mut pieces) = tokio::sync::mpsc::channel::<Vec<u8>>(1);
    let made = crdb::copy_out(database, state, table, &copy.columns, options, to);
    let out = &mut *stream;
    // (Ends, and lets go of `pieces`, when the client is gone: the next piece
    // is refused then, and what was made is undone.)
    let sent = async move {
        let mut began = false;
        while let Some(piece) = pieces.recv().await {
            if !began {
                // CopyOutResponse: binary, and no columns of its own.
                send_message(out, b'H', &[1, 0, 0]).await?;
                began = true;
            }
            send_message(out, b'd', &piece).await?;
        }
        Ok::<(), io::Error>(())
    };
    let (made, sent) = tokio::join!(made, sent);
    sent?;
    let rows = match made? {
        Ok(rows) => rows,
        Err((code, message)) => return Ok(Err((kept_code(&code), message))),
    };
    send_message(stream, b'c', &[]).await?;
    Ok(Ok(rows))
}

/// `COPY table FROM STDIN (FORMAT crdb)`: a column file's rows into the
/// table, as they arrive.
#[cfg(feature = "columnar")]
async fn crdb_from<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S, copy: &Copy) -> io::Result<Result<u64, Refusal>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use super::declared_partition_statements::crdb;
    let (Some(table), Some(options)) = (&copy.table, &copy.crdb) else {
        return Ok(Err(refuse("42601", "COPY names no table")));
    };
    // Said with the COPY's answer, and not lost with a statement it runs.
    let _notices = crate::core::notice::hold();
    let refusal = |(code, message): (String, String)| (kept_code(&code), message);
    let own = match crdb::copy_begin(database, state).await? {
        Ok(own) => own,
        Err(failure) => return Ok(Err(refusal(failure))),
    };
    // (A role a policy holds already is refused by `copy_in`.)
    let unheld = Box::pin(Unheld::begin(database, state, table, "COPY FROM not supported with row-level security")).await;
    let file = match crdb::copy_in(database, state, table, &copy.columns, options).await? {
        Ok(file) => file,
        Err(failure) => {
            let _ = crdb::copy_end(database, state, own, false).await?;
            return Ok(Err(refusal(failure)));
        }
    };
    send_message(stream, b'G', &[1, 0, 0]).await?;
    state.copy_in_ran = true;
    // Read to the client's end even after a failure, as the protocol asks,
    // but neither the table's locks nor what was taken are kept meanwhile.
    let mut failure: Option<Refusal> = None;
    let mut file = Some(file);
    let mut incoming = Incoming::default();
    loop {
        if failure.is_some()
            && let Some(file) = file.take()
        {
            incoming.let_go();
            crdb::copy_abandon(state, file);
            let _ = crdb::copy_end(database, state, own, false).await?;
            super::abort_implicit_block(state).await;
        }
        let tag = incoming.tag(stream, &mut failure).await?;
        let len = read_frame_len(stream, tag).await?;
        let payload = if tag == b'd' {
            incoming.data(stream, len, true, &mut failure).await?;
            std::mem::take(&mut incoming.buf)
        } else {
            read_message_body(stream, len).await?
        };
        match tag {
            b'd' => {
                if failure.is_none()
                    && let Some(file) = file.as_mut()
                    && let Err(e) = crdb::copy_push(database, state, file, payload).await?
                {
                    failure = Some(refusal(e));
                }
            }
            b'c' => break,
            b'f' => {
                let message = String::from_utf8_lossy(&payload).trim_end_matches('\0').to_string();
                failure.get_or_insert(("57014", format!("COPY from stdin failed: {message}")));
                break;
            }
            b'H' | b'S' => {}
            other => {
                failure.get_or_insert(("08P01", format!("unexpected message type 0x{other:02X} during COPY from stdin")));
                break;
            }
        }
    }
    if let Some(failure) = failure {
        if let Some(file) = file {
            crdb::copy_abandon(state, file);
            let _ = crdb::copy_end(database, state, own, false).await?;
        }
        return Ok(Err(failure));
    }
    let Some(file) = file else {
        return Ok(Err(refuse("XX000", "COPY (FORMAT crdb) ended without its file")));
    };
    let mut done = crdb::copy_done(database, state, file).await?.map_err(refusal);
    if done.is_ok() {
        let still = match unheld {
            Ok(Some(unheld)) => Box::pin(unheld.still(database)).await,
            Ok(None) => Ok(()),
            Err(e) => Err(e),
        };
        if let Err(e) = still {
            done = Err(e);
        }
    }
    match crdb::copy_end(database, state, own, done.is_ok()).await? {
        Err(failure) if done.is_ok() => Ok(Err(refusal(failure))),
        _ => Ok(done),
    }
}

/// Runs a `COPY`, replying `COPY n` or the error.
pub(super) async fn run_copy<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    copy: Copy,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    state.copy_place = None;
    if copy.from {
        let read_only = state
            .transaction
            .as_ref()
            .map(|t| t.read_only)
            .unwrap_or(state.default_read_only);
        if read_only {
            return fail_statement(
                state,
                stream,
                "25006",
                "cannot execute COPY FROM in a read-only transaction",
            )
            .await;
        }
    }
    let result = if copy.from {
        Box::pin(copy_from(database, state, stream, &copy)).await?
    } else {
        // What fails in its query is told by the text of that query.
        let query = copy.query.as_ref().filter(|query| state.error_text.contains(query.as_str())).cloned();
        let whole = query.map(|query| std::mem::replace(&mut state.error_text, query));
        let ran = Box::pin(copy_to(database, state, stream, &copy)).await;
        if let Some(whole) = whole {
            state.error_text = whole;
        }
        ran?
    };
    // An `Execute`'s: what follows the data is read before the answer goes,
    // so that no client reads of a success not committed yet. Alone before
    // its Sync, the copy is committed here, and a commit that fails is its
    // error; otherwise it is one transaction with the statements that follow.
    if result.is_ok()
        && let Some(mut ahead) = state.copy_ahead.take()
    {
        let next = Box::pin(super::read_ahead(stream, &mut ahead.0, &mut ahead.1)).await?;
        state.copy_ahead = Some(ahead);
        let alone = !matches!(next, Some(b'E' | b'H') | None)
            && state.transaction.as_ref().is_some_and(|t| t.implicit && t.ran == 0);
        if alone
            && let Err((code, message)) = Box::pin(super::end_own_block(database, state, true)).await
        {
            state.copied.clear();
            return fail_statement(state, stream, code, &message).await;
        }
    }
    match result {
        Ok(n) => send_command_complete(stream, &format!("COPY {n}")).await,
        Err((code, message)) => {
            // A name the query of a copy does not have is looked for in that
            // query, and its position counted from the statement's start.
            let query_at = copy.query.as_deref().and_then(|query| state.error_text.find(query));
            let Some(at) = query_at else { return fail_statement(state, stream, code, &message).await };
            let query = copy.query.unwrap_or_default();
            let whole = std::mem::replace(&mut state.error_text, query);
            let base = state.error_base;
            state.error_base = base.map(|base| base + whole[..at].chars().count());
            let told = fail_statement(state, stream, code, &message).await;
            state.error_text = whole;
            state.error_base = base;
            told
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(sql: &str) -> Copy {
        parse_copy(sql).unwrap().unwrap()
    }

    #[test]
    fn a_column_list_has_a_comma_between_its_names() {
        assert_eq!(p("COPY t (id, \"S x\" ,v) FROM STDIN").columns, ["id", "S x", "v"]);
        assert!(p("COPY t TO STDOUT").columns.is_empty());
        for (list, word) in [("(id s)", "s"), ("(id,,s)", ","), ("(id,)", ")"), ("(,id)", ","), ("()", ")")] {
            let refused = parse_copy(&format!("COPY t {list} FROM STDIN")).unwrap().err();
            assert_eq!(refused, Some(("42601", format!("syntax error at or near \"{word}\""))), "{list}");
        }
    }

    /// Taken and not followed: the fields were read as without them.
    #[test]
    fn forced_nulls_are_read() {
        let old = p("COPY t FROM STDIN CSV NULL 'N' FORCE NOT NULL a, b FORCE NULL c HEADER");
        assert_eq!((old.force_not_null.join(","), old.force_null.join(","), old.header), ("a,b".to_string(), "c".to_string(), true));
        let quoted = p("COPY t TO STDOUT CSV FORCE QUOTE a, b HEADER");
        assert_eq!((quoted.force_quote.join(","), quoted.header), ("a,b".to_string(), true));
        assert!(p("COPY t TO STDOUT CSV FORCE QUOTE *").force_quote_all);
        let mut c = p("COPY t FROM STDIN (FORMAT csv, FORCE_NULL (b), FORCE_NOT_NULL (a), NULL 'N')");
        assert_eq!((c.force_not_null.join(","), c.force_null.join(",")), ("a".to_string(), "b".to_string()));
        // `a`, `b`, and one of neither.
        c.forced = vec![(false, true), (true, false), (false, false)];
        let (rows, _, _) = csv_rows(b"N,N,N\n\"N\",\"N\",\"N\"\n", &c, true, Most::ALL, &mut Vec::new()).unwrap();
        let n = || Some("N".to_string());
        assert_eq!(rows, [vec![n(), None, None], vec![n(), None, n()]]);
        for (sql, code) in [
            ("COPY t FROM STDIN (FORCE_NULL (a))", "0A000"),
            ("COPY t TO STDOUT (FORMAT csv, FORCE_NOT_NULL (a))", "22023"),
            ("COPY t FROM STDIN (FORMAT csv, FORCE_NULL a)", "22023"),
        ] {
            assert_eq!(parse_copy(sql).unwrap().unwrap_err().0, code, "{sql}");
        }
    }

    /// Each was taken, and one of the two, or none, followed.
    #[test]
    fn options_that_do_not_go_together_are_refused() {
        for (sql, code, message) in [
            ("COPY t TO STDOUT (FORMAT csv, FORMAT text)", "42601", "conflicting or redundant options"),
            ("COPY t TO STDOUT (DELIMITER ',', DELIMITER ';')", "42601", "conflicting or redundant options"),
            ("COPY t TO STDOUT CSV HEADER CSV", "42601", "conflicting or redundant options"),
            ("COPY t FROM STDIN (FORMAT csv, FORCE_NULL (b), FORCE_NULL (a))", "42601", "conflicting or redundant options"),
            ("COPY t TO STDOUT (FORCE_QUOTE (b))", "0A000", "COPY FORCE_QUOTE requires CSV mode"),
            ("COPY t FROM STDIN (FORMAT csv, FORCE_QUOTE (b))", "0A000", "COPY FORCE_QUOTE cannot be used with COPY FROM"),
            ("COPY t TO STDOUT (FORMAT csv, FORCE_QUOTE b)", "22023", "argument to option \"force_quote\" must be a list of column names"),
            ("COPY t TO STDOUT (QUOTE 'a')", "0A000", "COPY QUOTE requires CSV mode"),
            ("COPY t TO STDOUT (FORMAT binary, NULL 'a')", "42601", "cannot specify NULL in BINARY mode"),
            ("COPY t TO STDOUT (FORMAT binary, HEADER)", "0A000", "cannot specify HEADER in BINARY mode"),
            ("COPY t TO STDOUT (FORMAT csv, DELIMITER '\"')", "22023", "COPY delimiter and quote must be different"),
            ("COPY t TO STDOUT (FORMAT csv, NULL 'a,b')", "22023", "COPY delimiter character must not appear in the NULL specification"),
            ("COPY t TO STDOUT (FORMAT csv, NULL 'a\"b')", "22023", "CSV quote character must not appear in the NULL specification"),
            ("COPY t TO STDOUT (DELIMITER 'a')", "22023", "COPY delimiter cannot be \"a\""),
            ("COPY t TO STDOUT (DELIMITER)", "42601", "delimiter requires a parameter"),
            ("COPY t TO STDOUT (FREEZE)", "22023", "COPY FREEZE cannot be used with COPY TO"),
            ("COPY t TO STDOUT (FREEZE maybe)", "42601", "freeze requires a Boolean value"),
            ("COPY t TO STDOUT (ENCODING 'nosuch')", "22023", "argument to option \"encoding\" must be a valid encoding name"),
            ("COPY t TO STDOUT (ON_ERROR stop)", "22023", "COPY ON_ERROR cannot be used with COPY TO"),
            ("COPY t FROM STDIN (REJECT_LIMIT 3)", "22023", "COPY REJECT_LIMIT requires ON_ERROR to be set to IGNORE"),
            ("COPY t TO STDOUT WHERE a > 5", "42601", "WHERE clause not allowed with COPY TO"),
        ] {
            assert_eq!(parse_copy(sql).unwrap().unwrap_err(), (code, message.to_string()), "{sql}");
        }
        assert_eq!(p("COPY t TO STDOUT CSV FORCE QUOTE \"C d\", b").force_quote, ["C d", "b"]);
        assert!(!p("COPY t TO STDOUT (FORMAT csv, FREEZE false, HEADER false)").header);
        assert_eq!(p("COPY t FROM STDIN (ON_ERROR stop, LOG_VERBOSITY default)").format, Format::Text);
    }

    /// A schema-qualified quoted name, as `pg_dump` writes a table named by
    /// a reserved word (`public."case"`), is one name: it was read as the
    /// table `public.`, with `"case"` where `TO` belongs (42601).
    #[test]
    fn a_qualified_quoted_name_is_one_name() {
        let c = p("COPY public.\"case\" (domain_id, id) TO stdout;");
        assert_eq!((c.table.as_deref(), c.columns.as_slice(), c.from), (Some("case"), &["domain_id".to_string(), "id".to_string()][..], false));
        let c = p("COPY \"S\".\"a.b\" FROM STDIN");
        assert_eq!((c.table.as_deref(), c.from), (Some("a.b"), true));
        let c = p("COPY public.\"T\"(\"x\", y) FROM STDIN");
        assert_eq!((c.table.as_deref(), c.columns.as_slice()), (Some("T"), &["x".to_string(), "y".to_string()][..]));
        let c = p("COPY s.t FROM STDIN");
        assert_eq!(c.table.as_deref(), Some("t"));
    }

    #[test]
    fn statements_parse_in_both_spellings() {
        let c = p("COPY np (id, s, n) FROM STDIN (FORMAT BINARY)");
        assert_eq!(
            (c.table.as_deref(), c.columns.len(), c.from, c.format),
            (Some("np"), 3, true, Format::Binary)
        );
        let c = p("COPY (SELECT id, s FROM np ORDER BY id) TO STDOUT");
        assert_eq!(
            (c.query.as_deref(), c.from, c.format),
            (
                Some("SELECT id, s FROM np ORDER BY id"),
                false,
                Format::Text
            )
        );
        let c = p("COPY t FROM STDIN WITH (FORMAT csv, HEADER true, DELIMITER ';', NULL 'NA')");
        assert_eq!(
            (c.format, c.header, c.delimiter, c.null.as_str()),
            (Format::Csv, true, b';', "NA")
        );
        let c = p("COPY t TO STDOUT WITH CSV HEADER");
        assert_eq!(
            (c.format, c.header, c.delimiter, c.null.as_str()),
            (Format::Csv, true, b',', "")
        );
        let c = p("copy \"T\" from stdin delimiter as '|' null as ''");
        assert_eq!(
            (c.table.as_deref(), c.delimiter, c.null.as_str()),
            (Some("T"), b'|', "")
        );
        assert_eq!(
            parse_copy("COPY t FROM '/etc/passwd'")
                .unwrap()
                .unwrap_err()
                .0,
            "0A000"
        );
        assert!(parse_copy("COPYRIGHT").is_none());
    }

    /// Each option of a column file, and none that is not one of the
    /// direction's.
    #[cfg(feature = "columnar")]
    #[test]
    fn a_column_files_options_are_read_or_refused() {
        let to = p("COPY t (b, a) TO STDOUT (DRAIN false, META '00ff', FILE_ID '00112233-4455-6677-8899-aabbccddeeff', FORMAT crdb)");
        assert_eq!(to.columns, ["b", "a"]);
        let options = to.crdb.unwrap();
        assert_eq!((options.drain, options.meta, options.file_id.map(|i| i[15])), (false, vec![0, 255], Some(0xff)));
        let from = p("COPY t FROM STDIN WITH (FORMAT crdb, ONCE, SET (a = 'x, )', b = now(), \"C\" = -1.5::numeric), PUBLISH_TO Done)");
        let options = from.crdb.unwrap();
        assert!(options.once);
        assert_eq!(options.publish.as_deref(), Some("done"));
        let set: Vec<(&str, &str)> = options.set.iter().map(|(c, v)| (c.as_str(), v.as_str())).collect();
        assert_eq!(set, [("a", "'x, )'"), ("b", "now()"), ("C", "-1.5::numeric")]);
        for (sql, code) in [
            ("COPY t FROM STDIN (FORMAT crdb, DRAIN)", "42601"),
            ("COPY t FROM STDIN (FORMAT crdb, META '00')", "42601"),
            ("COPY t TO STDOUT (FORMAT crdb, ONCE)", "42601"),
            ("COPY t TO STDOUT (FORMAT crdb, SET (a = 1))", "42601"),
            ("COPY t TO STDOUT (FORMAT crdb, DRAIN, DRAIN)", "42601"),
            ("COPY t TO STDOUT (FORMAT crdb, DRAIN maybe)", "42601"),
            ("COPY t TO STDOUT (FORMAT crdb, META '0')", "42601"),
            ("COPY t TO STDOUT (FORMAT crdb, FILE_ID '00')", "42601"),
            ("COPY t FROM STDIN (FORMAT crdb, SET (a = (SELECT 1)))", "42601"),
            ("COPY t FROM STDIN (FORMAT crdb, SET (a = 1, a = 2))", "42701"),
            ("COPY t FROM STDIN (FORMAT crdb, SET)", "42601"),
            ("COPY t FROM STDIN (FORMAT crdb, DELIMITER ',')", "0A000"),
            ("COPY t TO STDOUT (HEADER, FORMAT crdb)", "0A000"),
            ("COPY t (a) TO STDOUT (FORMAT crdb, DRAIN)", "0A000"),
            ("COPY (SELECT 1) TO STDOUT (FORMAT crdb)", "0A000"),
            ("COPY t TO STDOUT (FORMAT csv, DRAIN)", "42601"),
            ("COPY t FROM STDIN (ONCE)", "42601"),
        ] {
            assert_eq!(parse_copy(sql).unwrap().unwrap_err().0, code, "{sql}");
        }
    }

    #[test]
    fn a_line_feed_behind_a_backslash_is_one_of_the_value() {
        let c = parse("COPY t FROM STDIN").unwrap();
        // (What each gives was asked of PostgreSQL 18.)
        let read = |data: &[u8]| {
            let whole = text_rows(data, &c, true, Most::ALL, &mut Vec::new()).map(|(rows, _, _)| {
                rows.into_iter().map(|r| r.into_iter().map(|f| f.unwrap_or("NULL".into())).collect::<Vec<_>>().join("|")).collect::<Vec<_>>()
            });
            whole.map_err(|e| e.0)
        };
        assert_eq!(read(b"1\ta\\\nb\n2\tc\n").unwrap(), ["1|a\nb", "2|c"]);
        assert_eq!(read(b"a\\\\\nb\n").unwrap(), ["a\\", "b"]);
        assert_eq!(read(b"a\\\r\n").unwrap(), ["a\r"]);
        assert_eq!(read(b"a\\\\\r\n").unwrap(), ["a\\"]);
        assert_eq!(read(b"a\\\n").unwrap(), ["a\n"]);
        assert_eq!(read(b"a\\").unwrap(), ["a"]);
        assert_eq!(read(b"a\n\\\n\\.\n"), Err("22P04"));
        assert_eq!(read(b"a\n\\.\nb\n").unwrap(), ["a"]);
        // The rest of the value may come with the next message.
        let (rows, used, _) = text_rows(b"a\nb\\\n", &c, false, Most::ALL, &mut Vec::new()).unwrap();
        assert_eq!((rows.len(), used), (1, 2));
    }

    #[test]
    fn a_csv_file_is_read_to_its_end() {
        let c = parse("COPY t FROM STDIN (FORMAT csv, ESCAPE '\\')").unwrap();
        let read = |data: &[u8], at_end| {
            let (rows, used, ended) = csv_rows(data, &c, at_end, Most::ALL, &mut Vec::new()).unwrap();
            (rows.into_iter().map(|mut r| r.remove(0).unwrap_or("NULL".into())).collect::<Vec<_>>(), used, ended)
        };
        // An escaped escape, also before the closing quote.
        assert_eq!(read(b"\"a\\\\\"\n\"b\\\\c\\\"\"\n", true).0, ["a\\", "b\\c\""]);
        // `\.` before other lines is a value.
        assert_eq!(read(b"a\n\\.\nb\n", true), (vec!["a".to_string(), "\\.".into(), "b".into()], 7, false));
        assert_eq!(read(b"a\n\\.\n", true), (vec!["a".to_string()], 5, true));
        assert_eq!(read(b"a\n\\.\n", false), (vec!["a".to_string()], 2, false));
        // A line end cut in two by the messages is one.
        assert_eq!(read(b"a\r", false), (vec![], 0, false));
        assert_eq!(read(b"a\r\nb\r", true).0, ["a", "b"]);
    }

    #[test]
    fn text_rows_read_escapes_and_nulls() {
        let c = p("COPY t FROM STDIN");
        let mut ends = Vec::new();
        let (rows, used, end) = text_rows(b"1\ta\\tb\n2\t\\N\n3\tpartial", &c, false, Most::ALL, &mut ends).unwrap();
        assert_eq!(
            rows,
            vec![
                vec![Some("1".into()), Some("a\tb".into())],
                vec![Some("2".into()), None]
            ]
        );
        assert_eq!((used, end, ends), (12, false, vec![7, 12]));
        let (rows, _, end) = text_rows(b"4\tx\\\\y\n\\.\n", &c, true, Most::ALL, &mut Vec::new()).unwrap();
        assert_eq!(rows, vec![vec![Some("4".into()), Some("x\\y".into())]]);
        assert!(end);
    }

    #[test]
    fn a_header_is_matched_by_name_and_place() {
        assert!(p("COPY t FROM STDIN (HEADER MATCH)").header_match);
        assert!(!p("COPY t FROM STDIN (HEADER)").header_match);
        for (sql, code) in [("COPY t TO STDOUT (HEADER match)", "0A000"), ("COPY t FROM STDIN (HEADER 3)", "42601")] {
            assert_eq!(parse_copy(sql).unwrap().unwrap_err().0, code, "{sql}");
        }
        let columns = [("a".to_string(), 23), ("b".to_string(), 25)];
        let of = |row: &[Option<&str>]| {
            header_mismatch(&row.iter().map(|f| f.map(|f| f.as_bytes().to_vec())).collect::<Vec<_>>(), &columns, "\\N")
        };
        assert_eq!(of(&[Some("a"), Some("b")]), None);
        assert_eq!(of(&[Some("a")]).as_deref(), Some("wrong number of fields in header line: got 1, expected 2"));
        assert_eq!(of(&[Some("a"), Some("B")]).as_deref(), Some("column name mismatch in header line field 2: got \"B\", expected \"b\""));
        assert_eq!(of(&[None, Some("b")]).as_deref(), Some("column name mismatch in header line field 1: got null value (\"\\N\"), expected \"a\""));
    }

    #[test]
    fn csv_rows_keep_quoted_delimiters_and_lines() {
        let c = p("COPY t FROM STDIN (FORMAT csv)");
        let (rows, _, _) = csv_rows(b"1,\"a,b\",\n2,\"x\"\"y\nz\",\"\"\n", &c, true, Most::ALL, &mut Vec::new()).unwrap();
        assert_eq!(
            rows,
            vec![
                vec![Some("1".into()), Some("a,b".into()), None],
                vec![
                    Some("2".into()),
                    Some("x\"y\nz".into()),
                    Some(String::new())
                ],
            ]
        );
        // An incomplete quoted record waits for more data.
        let (rows, used, _) = csv_rows(b"1,\"open\n", &c, false, Most::ALL, &mut Vec::new()).unwrap();
        assert!(rows.is_empty());
        assert_eq!(used, 0);
    }

    /// A row of more fields than columns ends at the first one too many, and
    /// a look makes no more rows than asked for.
    #[test]
    fn a_look_makes_only_so_much() {
        let c = p("COPY t FROM STDIN");
        let csv = p("COPY t FROM STDIN (FORMAT csv)");
        let two = Most { rows: 3, fields: 2, header: false };
        let tabs = vec![b'\t'; 1000];
        assert_eq!(text_rows(&tabs, &c, true, two, &mut Vec::new()).unwrap_err().0, "22P04");
        assert_eq!(csv_rows(&[b','; 1000], &csv, false, two, &mut Vec::new()).unwrap_err().1, "extra data after last expected column");
        let headed = Most { header: true, ..two };
        assert!(csv_rows(b"a,b,c\n1,2\n", &csv, true, headed, &mut Vec::new()).is_ok(), "a header may have more");
        assert!(csv_rows(b"a,b,c\n1,2,3\n", &csv, true, headed, &mut Vec::new()).is_err());
        let (rows, used, end) = text_rows(b"1\t2\n3\t4\n5\t6\n7\t8\n", &c, true, two, &mut Vec::new()).unwrap();
        assert_eq!((rows.len(), used, end), (3, 12, false));
        assert_eq!(csv_rows(b"1,2\n3,4\n5,6\n7,8\n", &csv, true, two, &mut Vec::new()).map(|(r, n, _)| (r.len(), n)).unwrap(), (3, 12));
    }

    /// A line without an end is looked over a few times, not once for each
    /// piece of it.
    #[test]
    fn a_long_line_is_looked_over_seldom() {
        let mut incoming = Incoming::default();
        let mut looks = 0;
        for _ in 0..4096 {
            incoming.buf.extend_from_slice(&[b'x'; 4096]);
            if incoming.due(false) {
                looks += 1;
                incoming.left().unwrap();
            }
        }
        assert!(looks < 60, "{looks}");
        assert!(incoming.due(true));
    }

    #[test]
    fn output_escapes_round_trip() {
        let c = p("COPY t TO STDOUT");
        let mut out = Vec::new();
        text_field(Some("a\tb\\c\nd"), &c, &mut out);
        assert_eq!(out, b"a\\tb\\\\c\\nd");
        let c = p("COPY t TO STDOUT (FORMAT csv)");
        let mut out = Vec::new();
        csv_value(Some("x,\"y\""), false, &c, &mut out);
        assert_eq!(out, b"\"x,\"\"y\"\"\"");
        out.clear();
        csv_value(Some(""), false, &c, &mut out);
        assert_eq!(out, b"\"\"");
    }
}
