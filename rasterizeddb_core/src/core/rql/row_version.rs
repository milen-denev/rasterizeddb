//! `xmin`, as a client reads it to tell whether a row changed: n8n's
//! scheduler claims a job only while `guard.xmin = j.xmin` (the row it read
//! is the row that is there) and bumps the job's row with a no-op `UPDATE …
//! SET c = c` so a concurrent claimer backs off. It was "column xmin does not
//! exist", and no scheduled workflow ever ran.
//!
//! The engine keeps no system column of that name. A table a statement reads
//! `xmin` of is given a hidden one, [`COLUMN`] (`bigint NOT NULL DEFAULT 0`,
//! so every row it already has reads 0), the first time one does; every
//! `UPDATE` of such a table (an `ON CONFLICT … DO UPDATE` too) then writes a
//! value no earlier write of it held ([`next_value`]), so a row's `xmin`
//! changes with each update of it, a no-op one included, and two reads of an
//! unchanged row agree. A table no statement reads `xmin` of has no such
//! column and pays nothing.
//!
//! PostgreSQL's `xmin` is an `xid`, of 32 bits, and a client keeps it in as
//! many. So one that is shown goes out as the lower half of the value
//! (`wire_types`), and one that is compared with something else than another
//! `xmin`, or cast, is that half too ([`read_as`]).
//!
//! What it is not: the id of the transaction that wrote the row. Nothing
//! compares it with `txid_current()` here (the engine has none), and a client
//! that does would need the real one.

use std::collections::BTreeMap;

use parking_lot::Mutex;
use rclite::Arc;

use crate::core::database::Database;

/// The hidden column a table's `xmin` is read from.
pub const COLUMN: &str = "__row_version";

/// How many of [`rewrite_updates`]'s assignments a session remembers.
pub(crate) const KEPT: usize = 64;

/// A value no earlier `UPDATE` of the database whose id is `database`
/// (`Database::id`) wrote: a counter that starts at the clock's microseconds,
/// so it keeps rising across a restart. One a database: from a counter they
/// share, a customer reads how much the others write between two updates of
/// its own.
pub fn next_value(database: u64) -> u64 {
    // An id is never used again, so a database that is gone leaves its two
    // words.
    static NEXT: Mutex<BTreeMap<u64, u64>> = Mutex::new(BTreeMap::new());
    let mut all = NEXT.lock();
    let next = all.entry(database).or_insert_with(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as u64)
            .unwrap_or(1)
    });
    *next += 1;
    *next
}

/// Whether `sql` reads `xmin` (`t.xmin`, `"xmin"`, a bare `xmin`) outside a
/// string literal.
pub fn mentions_xmin(sql: &str) -> bool {
    !word_spans(sql, "xmin").is_empty()
}

/// The byte spans of `word` in `sql` as a whole identifier (quoted or not),
/// outside string literals; a quoted one's span includes its quotes.
pub(crate) fn word_spans(sql: &str, word: &str) -> Vec<(usize, usize)> {
    let bytes = sql.as_bytes();
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, word.as_bytes()) {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
                continue;
            }
            b'"' => {
                let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                if sql.get(i + 1..end.saturating_sub(1)).is_some_and(|w| w == word) {
                    out.push((i, end));
                }
                i = end.max(i + 1);
                continue;
            }
            _ => {}
        }
        let boundary_before = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_' || bytes[i - 1] == b'$');
        if boundary_before
            && sql.get(i..i + word.len()).is_some_and(|w| w.eq_ignore_ascii_case(word))
            && !bytes.get(i + word.len()).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'$')
        {
            out.push((i, i + word.len()));
            i += word.len();
            continue;
        }
        i += 1;
    }
    out
}

/// The relations `sql` names after `FROM`, `JOIN`, `UPDATE` and `INTO` (and
/// after a comma in a `FROM` list), as written, unquoted.
pub(crate) fn relations_named(sql: &str) -> Vec<String> {
    let bytes = sql.as_bytes();
    let mut out: Vec<String> = Vec::new();
    let name_at = |mut at: usize| -> Option<(String, usize)> {
        while at < bytes.len() && bytes[at].is_ascii_whitespace() {
            at += 1;
        }
        let start = at;
        while at < bytes.len() {
            if bytes[at] == b'"' {
                at = crate::core::sql_scan::quoted_end(bytes, at, b'"');
            } else if bytes[at].is_ascii_alphanumeric() || bytes[at] == b'_' || bytes[at] == b'.' || bytes[at] == b'$' {
                at += 1;
            } else {
                break;
            }
        }
        (at > start).then(|| (crate::core::sql_scan::bare_name(&sql[start..at]), at))
    };
    let mut i = 0usize;
    let mut in_from = false;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
            continue;
        }
        let boundary = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
        let kw = ["FROM", "JOIN", "UPDATE", "INTO"].into_iter().find(|k| {
            boundary
                && sql.get(i..i + k.len()).is_some_and(|w| w.eq_ignore_ascii_case(k))
                && bytes.get(i + k.len()).is_some_and(|b| b.is_ascii_whitespace())
        });
        if let Some(k) = kw {
            in_from = k == "FROM";
            if let Some((name, end)) = name_at(i + k.len()) {
                if !out.iter().any(|o| o.eq_ignore_ascii_case(&name)) {
                    out.push(name);
                }
                i = end;
                continue;
            }
        } else if in_from && bytes[i] == b',' {
            if let Some((name, end)) = name_at(i + 1) {
                if !out.iter().any(|o| o.eq_ignore_ascii_case(&name)) {
                    out.push(name);
                }
                i = end;
                continue;
            }
        } else if matches!(bytes[i], b'(' | b')' | b';') {
            in_from = false;
        } else if boundary
            && ["WHERE", "GROUP", "ORDER", "LIMIT", "ON", "SET", "RETURNING"]
                .iter()
                .any(|k| sql.get(i..i + k.len()).is_some_and(|w| w.eq_ignore_ascii_case(k)))
        {
            in_from = false;
        }
        i += 1;
    }
    out
}

/// The stored name of a table `name` spells, when it has [`COLUMN`].
fn versioned(database: &Database, name: &str) -> Option<bool> {
    let view = database.schema_view(name)?;
    Some(view.schema().fields.iter().any(|f| !f.is_deleted && f.name == COLUMN))
}

/// The tables `sql` names, when it reads `xmin`, that have no [`COLUMN`] yet.
/// A table with a column of its own named `xmin` is none: `xmin` names that
/// there.
pub(crate) fn unversioned(database: &Database, sql: &str) -> Vec<String> {
    if !mentions_xmin(sql) {
        return Vec::new();
    }
    let mut out: Vec<String> = Vec::new();
    for name in relations_named(sql) {
        let Some(view) = database.schema_view(&name) else { continue };
        let schema = view.schema();
        if schema.fields.iter().any(|f| !f.is_deleted && (f.name == COLUMN || f.name.eq_ignore_ascii_case("xmin"))) {
            continue;
        }
        if !out.contains(&schema.name) {
            out.push(schema.name.clone());
        }
    }
    out
}

/// Whether a table `sql` names has an `xmin` to read: [`COLUMN`], or a column
/// of its own of that name.
pub(crate) fn readable(database: &Database, sql: &str) -> bool {
    relations_named(sql).iter().filter_map(|name| database.schema_view(name)).any(|view| {
        view.schema().fields.iter().any(|f| !f.is_deleted && (f.name == COLUMN || f.name.eq_ignore_ascii_case("xmin")))
    })
}

/// Gives each table `sql` names, when `sql` reads `xmin`, its [`COLUMN`]
/// (every row it has reads 0), but those in `except`, which the role that
/// runs `sql` may not read, and a partitioned parent (`declared_partitions`):
/// its rows are its partitions', which would not have the column its
/// `UPDATE` then set.
pub async fn ensure(database: &Arc<Database>, sql: &str, except: &[String]) -> Result<(), String> {
    use crate::core::rql::declared_partitions::{PART_TABLE, parent_names};
    let mut missing = unversioned(database, sql);
    missing.retain(|table| !except.contains(table));
    if !missing.is_empty() && database.has_table(PART_TABLE) {
        let parents = Box::pin(parent_names(database, None)).await?;
        missing.retain(|table| !parents.contains(table));
    }
    for table in missing {
        // Its rows are deleted, never updated: there is no version to keep.
        if database.schema_view(&table).is_some_and(|view| view.schema().special.is_column_only()) {
            return Err(format!("0A000: xmin is not supported on column-only table \"{table}\""));
        }
        let ddl = format!(
            "ALTER TABLE {} ADD COLUMN {COLUMN} bigint NOT NULL DEFAULT 0",
            crate::core::rql::ctas::quote_ident(&table)
        );
        let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(&ddl).ok_or_else(|| format!("could not parse: {ddl}"))?;
        let response =
            crate::core::rql::executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database.clone()).await;
        if response.first() == Some(&3) {
            let message = String::from_utf8_lossy(&response[1..]).to_string();
            // Another session added it first.
            if versioned(database, &table) != Some(true) {
                return Err(format!("could not give \"{table}\" its xmin: {message}"));
            }
        }
    }
    Ok(())
}

/// `sql` with each `xmin` read as [`COLUMN`], when a table it names has one;
/// `None` when nothing changed.
pub fn rewrite_reads(database: &Database, sql: &str) -> Option<String> {
    let spans = word_spans(sql, "xmin");
    if spans.is_empty() {
        return None;
    }
    let tables = relations_named(sql);
    if !tables.iter().any(|t| versioned(database, t) == Some(true)) {
        return None;
    }
    // A table whose own column is named `xmin` keeps it.
    if tables.iter().any(|t| {
        database
            .schema_view(t)
            .is_some_and(|v| v.schema().fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case("xmin")))
    }) {
        return None;
    }
    Some(read_as(sql, &spans))
}

/// `sql` with the `xmin` at each of `spans` read as [`COLUMN`]: the lower half
/// of it where a client's value, or a cast, meets it.
fn read_as(sql: &str, spans: &[(usize, usize)]) -> String {
    use crate::core::sql_scan::starts_with_keyword;
    // The name before a `.`, back from `at`.
    let qualified = |at: usize| -> usize {
        let Some(before) = sql[..at].strip_suffix('.') else { return at };
        match before.strip_suffix('"') {
            Some(quoted) => quoted.rfind('"').unwrap_or(at),
            None => before.bytes().rposition(|b| !crate::core::sql_scan::is_identifier_byte(b)).map_or(0, |p| p + 1),
        }
    };
    let operator = |text: &str| ["<>", "!=", "="].iter().find(|op| text.starts_with(**op)).map(|op| op.len());
    let mut out = String::with_capacity(sql.len() + 32);
    let mut copied = 0;
    for (k, (a, b)) in spans.iter().copied().enumerate() {
        let start = qualified(a);
        let (before, after) = (sql[..start].trim_end(), sql[b..].trim_start());
        let compared = if let Some(length) = operator(after) {
            // With the next one, `g.xmin = j.xmin`?
            let other = after[length..].trim_start();
            let other = sql.len() - other.len();
            !spans.get(k + 1).is_some_and(|(next, _)| qualified(*next) == other)
        } else if before.ends_with('=') || before.ends_with("<>") {
            let left = before.trim_end_matches(['=', '<', '>', '!']).trim_end().len();
            !(k > 0 && spans[k - 1].1 == left)
        } else {
            let mut words = before.rsplit(|c: char| !(c.is_alphanumeric() || c == '_'));
            let call = before.ends_with('(') && words.nth(1).is_some_and(|w| !w.is_empty() && !["IN", "SELECT", "BY", "AND", "OR", "WHERE", "ON", "NOT"].iter().any(|k| w.eq_ignore_ascii_case(k)));
            call || after.starts_with("::") || ["AS", "IN", "NOT", "IS"].iter().any(|word| starts_with_keyword(after, word))
        };
        out.push_str(&sql[copied..if compared { start } else { a }]);
        if compared {
            out.push_str(&format!("({}{COLUMN} % 4294967296)", &sql[start..a]));
        } else {
            out.push_str(COLUMN);
        }
        copied = b;
    }
    out.push_str(&sql[copied..]);
    out
}

/// `sql` with each `UPDATE` of a table that has [`COLUMN`] (and each `ON
/// CONFLICT … DO UPDATE` of one) also setting it to [`next_value`]; `None`
/// when there is none. With it, each text put in: no role is asked for a
/// right to what the engine sets ([`without_added`]). Not one of `parents`,
/// the partitioned parents: one has the column when an earlier release gave
/// it one, its partitions do not. `earlier`: what was put into this session's
/// statements lately, which one that is run in parts still has.
pub fn rewrite_updates(database: &Database, sql: &str, parents: &[String], earlier: &std::collections::VecDeque<String>) -> Option<(String, Vec<String>)> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"UPDATE") {
        return None;
    }
    let bytes = sql.as_bytes();
    let word_at = |at: usize, w: &str| {
        sql.get(at..at + w.len()).is_some_and(|x| x.eq_ignore_ascii_case(w))
            && (at == 0 || !(bytes[at - 1].is_ascii_alphanumeric() || bytes[at - 1] == b'_'))
            && !bytes.get(at + w.len()).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
    };
    let mut inserts: Vec<(usize, String)> = Vec::new();
    // What an earlier pass over this text put in: a statement whose parts are
    // run one by one comes here again. One the client wrote is its own.
    let mut there: Vec<String> = Vec::new();
    let mut i = 0usize;
    let mut last_insert_target: Option<String> = None;
    while i < bytes.len() {
        if bytes[i] == b'\'' || bytes[i] == b'"' {
            i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
            continue;
        }
        if word_at(i, "INTO") {
            let rest = &sql[i + 4..];
            let lead = rest.len() - rest.trim_start().len();
            let tail = &rest[lead..];
            let len = tail
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '"' || c == '$'))
                .unwrap_or(tail.len());
            last_insert_target = Some(crate::core::sql_scan::bare_name(&tail[..len]));
        }
        if word_at(i, "UPDATE") {
            let before = sql[..i].trim_end();
            let conflict = before.len() >= 2 && before[before.len() - 2..].eq_ignore_ascii_case("DO");
            let after_for = before.len() >= 3 && before[before.len() - 3..].eq_ignore_ascii_case("FOR");
            let table = if conflict {
                last_insert_target.clone()
            } else if after_for {
                None
            } else {
                let rest = &sql[i + 6..];
                let lead = rest.len() - rest.trim_start().len();
                let tail = &rest[lead..];
                let len = tail
                    .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '"' || c == '$'))
                    .unwrap_or(tail.len());
                Some(crate::core::sql_scan::bare_name(&tail[..len]))
            };
            if let Some(table) = table
                && versioned(database, &table) == Some(true)
                && !database.schema_view(&table).is_some_and(|v| parents.contains(&v.schema().name))
            {
                // The `SET` that follows.
                let mut j = i + 6;
                while j < bytes.len() && !word_at(j, "SET") {
                    if bytes[j] == b'\'' || bytes[j] == b'"' {
                        j = crate::core::sql_scan::skip_quoted(bytes, j).unwrap_or(bytes.len()).max(j + 1);
                        continue;
                    }
                    j += 1;
                }
                if j < bytes.len() {
                    match set_already(&sql[j + 3..]).filter(|set| earlier.iter().any(|e| e == set)) {
                        Some(set) => there.push(set.to_string()),
                        None => inserts.push((j + 3, table)),
                    }
                }
            }
            i += 6;
            continue;
        }
        i += 1;
    }
    if inserts.is_empty() && there.is_empty() {
        return None;
    }
    let mut out = String::with_capacity(sql.len() + 48 * inserts.len());
    let mut copied = 0;
    let mut added = there;
    for (at, _) in inserts {
        out.push_str(&sql[copied..at]);
        let set = format!(" {COLUMN} = {},", next_value(database.id));
        out.push_str(&set);
        added.push(set);
        copied = at;
    }
    out.push_str(&sql[copied..]);
    Some((out, added))
}

/// The assignment [`rewrite_updates`] puts first in a `SET`, if `list`, what
/// follows the word, begins with one.
fn set_already(list: &str) -> Option<&str> {
    let rest = list.strip_prefix(' ')?.strip_prefix(COLUMN)?.strip_prefix(" = ")?;
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    (digits > 0 && rest[digits..].starts_with(',')).then(|| &list[..list.len() - rest.len() + digits + 1])
}

/// `sql` as it was before [`rewrite_updates`] put `added` in, each once: one
/// the client wrote itself stays.
pub fn without_added<'a>(sql: &'a str, added: &[String]) -> std::borrow::Cow<'a, str> {
    let mut plain = std::borrow::Cow::Borrowed(sql);
    for set in added {
        if plain.contains(set.as_str()) {
            plain = std::borrow::Cow::Owned(plain.replacen(set.as_str(), "", 1));
        }
    }
    plain
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_and_relations() {
        assert!(mentions_xmin("SELECT 1 FROM t g WHERE g.xmin = j.xmin"));
        assert!(mentions_xmin("SELECT \"xmin\" FROM t"));
        assert!(!mentions_xmin("SELECT 'xmin', xmin_total FROM t"));
        assert_eq!(
            relations_named("SELECT 1 FROM \"scheduled_task\" t JOIN \"scheduled_job\" j ON j.id = t.\"jobId\" WHERE EXISTS (SELECT 1 FROM scheduled_job guard WHERE guard.xmin = j.xmin)"),
            ["scheduled_task", "scheduled_job"]
        );
        assert_eq!(relations_named("SELECT 1 FROM a x, b y WHERE x.id = y.id"), ["a", "b"]);
    }

    #[test]
    fn what_was_put_in_is_known_again() {
        assert_eq!(set_already(" __row_version = 12, v = 1"), Some(" __row_version = 12,"));
        for other in [" v = 1", " __row_version = v, v = 1", " __row_version = 12", ""] {
            assert_eq!(set_already(other), None, "{other}");
        }
    }

    #[test]
    fn what_was_added_is_taken_out_once() {
        let added = [format!(" {COLUMN} = 7,"), format!(" {COLUMN} = 8,")];
        let sql = format!("UPDATE t SET {COLUMN} = 7, v = 1; UPDATE u SET {COLUMN} = 8, {COLUMN} = 8, v = 1");
        assert_eq!(without_added(&sql, &added), format!("UPDATE t SET v = 1; UPDATE u SET {COLUMN} = 8, v = 1"));
        assert_eq!(without_added("UPDATE t SET v = 1", &added), "UPDATE t SET v = 1");
    }

    #[test]
    fn a_version_a_client_s_value_meets_is_its_lower_half() {
        let read = |sql: &str| read_as(sql, &word_spans(sql, "xmin"));
        for (sql, expected) in [
            ("SELECT t.xmin, id FROM t WHERE g.xmin = j.\"xmin\"", "SELECT t.__row_version, id FROM t WHERE g.__row_version = j.__row_version"),
            ("UPDATE t SET v = 1 WHERE id = 1 AND t.xmin = 5 RETURNING xmin", "UPDATE t SET v = 1 WHERE id = 1 AND (t.__row_version % 4294967296) = 5 RETURNING __row_version"),
            ("SELECT xmin::text, \"T a\".xmin AS v FROM t", "SELECT (__row_version % 4294967296)::text, (\"T a\".__row_version % 4294967296) AS v FROM t"),
            ("SELECT 1 FROM t WHERE '7' = xmin OR xmin IN (1, 2)", "SELECT 1 FROM t WHERE '7' = (__row_version % 4294967296) OR (__row_version % 4294967296) IN (1, 2)"),
            ("SELECT CAST(xmin AS text), id FROM t WHERE (xmin = 5)", "SELECT CAST((__row_version % 4294967296) AS text), id FROM t WHERE ((__row_version % 4294967296) = 5)"),
        ] {
            assert_eq!(read(sql), expected, "{sql}");
        }
    }

    #[test]
    fn values_rise() {
        // Ids no database of this process has.
        let (mine, theirs) = (u64::MAX, u64::MAX - 1);
        let a = next_value(mine);
        assert_eq!(next_value(mine), a + 1);
        // Another database's updates leave no gap in this one's.
        for _ in 0..5 {
            next_value(theirs);
        }
        assert_eq!(next_value(mine), a + 2);
    }
}
