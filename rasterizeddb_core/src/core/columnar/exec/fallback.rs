//! A statement the columnar engine does not run, over a column-only table:
//! run by the row executor, which scans the table some rows of a row group at
//! a time (`store::scan`).
//!
//! A scan takes the named columns of each group out of their encoding again.
//! A small table ([`most_rows`]) is copied first instead, for a statement
//! that may scan it once for each row of another: the statement is given a
//! WITH item named like it, `WITH t AS (SELECT <columns it names> FROM t)
//! <statement>`, whose body is one the engine answers.
//!
//! `RDB_COLUMN_ONLY_FALLBACK_ROWS=0` turns both off, and such a statement is
//! refused.

use crate::core::database::Database;
use std::collections::HashSet;
use rclite::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The marker a refusal of the engine starts with on a column-only table.
pub const REFUSAL: &str = "0A000: this statement is not supported on a column-only table";

/// Why the engine gave up when a NUMERIC passed its 38 digits while running:
/// a term it plans may be the one that overflows, so the copy is not narrowed.
pub const PAST_38: &str = "a NUMERIC value past 38 digits";

static MOST: AtomicU64 = AtomicU64::new(u64::MAX);

/// Copies narrowed by their statement's conditions ([`narrowing`]), for
/// tests to see.
pub static NARROWED: AtomicU64 = AtomicU64::new(0);

/// The most rows a table is copied with (`RDB_COLUMN_ONLY_FALLBACK_ROWS`,
/// default two hundred thousand); 0 when the row executor is to read no
/// column-only table.
pub fn most_rows() -> u64 {
    match MOST.load(Ordering::Relaxed) {
        u64::MAX => {
            let n = std::env::var("RDB_COLUMN_ONLY_FALLBACK_ROWS").ok().and_then(|v| v.trim().parse().ok()).unwrap_or(200_000);
            MOST.store(n, Ordering::Relaxed);
            n
        }
        n => n,
    }
}

/// Whether the row executor may scan column-only `table`.
pub fn scans(table: &str) -> bool {
    #[cfg(test)]
    if refused_for_tests().lock().unwrap().contains(table) {
        return false;
    }
    let _ = table;
    most_rows() != 0
}

/// Tables a test wants scanned however few rows they have.
#[cfg(test)]
pub fn scanned_for_tests() -> &'static std::sync::Mutex<HashSet<String>> {
    static T: std::sync::OnceLock<std::sync::Mutex<HashSet<String>>> = std::sync::OnceLock::new();
    T.get_or_init(Default::default)
}

/// Tables whose statements a test wants the engine itself to answer: the row
/// executor does not read them (a per-table [`set_most_rows`]`(0)`, so tests
/// that run beside it keep theirs).
#[cfg(test)]
pub fn refused_for_tests() -> &'static std::sync::Mutex<HashSet<String>> {
    static T: std::sync::OnceLock<std::sync::Mutex<HashSet<String>>> = std::sync::OnceLock::new();
    T.get_or_init(Default::default)
}

pub fn set_most_rows(n: u64) {
    MOST.store(n.min(u64::MAX - 1), Ordering::Relaxed);
}

/// The words of `sql` outside quotes, folded to lower case, and whether a
/// `*` other than `count(*)`'s is among its tokens.
fn words(sql: &str) -> (HashSet<String>, bool) {
    let b = sql.as_bytes();
    let mut out = HashSet::new();
    let mut star = false;
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c == b'\'' || c == b'"' {
            let q = c;
            let start = i + 1;
            i += 1;
            while i < b.len() && b[i] != q {
                i += 1;
            }
            // A quoted identifier is a word too.
            if q == b'"' {
                out.insert(sql[start..i.min(b.len())].to_string());
            }
            i += 1;
            continue;
        }
        if c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80 {
            let start = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_' || b[i] >= 0x80) {
                i += 1;
            }
            out.insert(sql[start..i].to_lowercase());
            continue;
        }
        // Every column: `SELECT *`, `DISTINCT *`, `, *` or `t.*`. A `*`
        // after an operand (`3 * x`, `a.b * c`, `f(x) * 2`) multiplies.
        if c == b'*' {
            let before = sql[..i].trim_end();
            let last_word = before.rsplit(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_')).next().unwrap_or("");
            let all = before.ends_with(',')
                || before.ends_with('.')
                || (before.len() == last_word.len() || !before[..before.len() - last_word.len()].ends_with('.'))
                    && ["select", "distinct", "all"].iter().any(|w| last_word.eq_ignore_ascii_case(w));
            if all {
                star = true;
            }
        }
        i += 1;
    }
    (out, star)
}

/// `sql` with `quoted` outside string constants written `bare`.
fn unquoted(sql: &str, quoted: &str, bare: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut in_text = false;
    let mut i = 0;
    while i < sql.len() {
        let rest = &sql[i..];
        if !in_text && rest.starts_with(quoted) {
            out.push_str(bare);
            i += quoted.len();
            continue;
        }
        let c = rest.chars().next().expect("not past the end");
        if c == '\'' {
            in_text = !in_text;
        }
        out.push(c);
        i += c.len_utf8();
    }
    out
}

/// The partitions of parent `name`; `None` when it is no parent.
async fn partitions(database: &Arc<Database>, name: &str) -> Option<Vec<String>> {
    use crate::core::rql::declared_partitions as dp;
    if !database.declared_partitions.contains(name) {
        return None;
    }
    let fields = database.schema_view(name)?.schema().fields.clone();
    let kind = |key: &str| fields.iter().find(|f| f.name.eq_ignore_ascii_case(key)).and_then(dp::Kind::of);
    Some(dp::load(database, name, kind, None).await.ok()??.partitions.into_iter().map(|p| p.name).collect())
}

/// Whether `name` is column-only, or a parent with a column-only partition
/// (an analytics table's).
pub(crate) async fn column_only(database: &Arc<Database>, name: &str) -> bool {
    let only = |n: &str| database.schema_view(n).is_some_and(|v| v.schema().special.is_column_only());
    only(name) || partitions(database, name).await.is_some_and(|p| p.iter().any(|p| only(p)))
}

/// The rows of table `name`, or of each partition of it.
async fn rows_of(database: &Arc<Database>, name: &str) -> Option<u64> {
    let mut names = vec![name.to_string()];
    names.extend(partitions(database, name).await.unwrap_or_default());
    let mut rows = 0;
    for n in names {
        let Some(relation) = database.relation(&n) else { continue };
        let crate::core::database::Relation::Plain(table) = relation else { continue };
        if !table.schema.special.is_columnar() {
            continue;
        }
        rows += crate::core::columnar::store::figures(&table).await.ok()?.rows
            + crate::core::columnar::store::waiting(&table).await.unwrap_or(0);
    }
    Some(rows)
}

/// The top-level `AND` terms of the outer `WHERE` of `sql` that read only
/// table `t` (its `labels`), each with `t`'s alias taken off: what the
/// copy of `t` may be narrowed by. The statement's own `WHERE` stays, so the
/// copy only drops rows it would drop.
///
/// Only for a statement that reads `t` once and has no outer join (a row
/// missing from the nullable side would be joined as NULLs), and only terms
/// with no subquery and nothing volatile.
fn narrowing(database: &Arc<Database>, sql: &str, t: &str, labels: &[String]) -> Option<Vec<String>> {
    use crate::core::rql::join::{find_keyword, split_conjuncts};
    let head = sql.trim_start();
    if !head.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("SELECT")) {
        return None;
    }
    // Read once: the copy is every reference's.
    let once = crate::core::rql::cte::replace_relation_references(sql, t, "\u{1}");
    if once.matches('\u{1}').count() != 1 {
        return None;
    }
    // The name the table goes by: its alias, or its own.
    let at = once.find('\u{1}')?;
    // The one replacement leaves everything before it where it was.
    let (start, end) = select_around(sql, at)?;
    let part = &sql[start..end];
    let (part_words, _) = words(part);
    if ["left", "right", "full", "outer", "lateral"].iter().any(|w| part_words.contains(*w)) {
        return None;
    }
    let after: Vec<&str> = once[at + 1..].split(|c: char| c.is_whitespace() || c == ',' || c == ')').filter(|w| !w.is_empty()).take(2).collect();
    let keyword = |w: &str| {
        ["join", "inner", "cross", "on", "where", "group", "order", "limit", "offset", "having", "window", "fetch", "for", "natural", "using", "qualify"]
            .contains(&w.to_ascii_lowercase().as_str())
    };
    let alias = match after.as_slice() {
        [a, b, ..] if a.eq_ignore_ascii_case("AS") => b.trim_matches('"').to_string(),
        [a, ..] if !keyword(a) => a.trim_matches('"').to_string(),
        _ => t.to_string(),
    };
    if !alias.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return None;
    }
    // The other relations' columns: a bare name of one of them is not `t`'s.
    let mut others: HashSet<String> = HashSet::new();
    // (Only those this `SELECT` reads: a bare name means one of them.)
    // (The table's own alias may be another table's name: a partition goes
    // by its parent's.)
    for w in &part_words {
        if w != t && !w.eq_ignore_ascii_case(&alias) && database.schema_view(w).is_some() {
            for l in crate::core::rql::cte::relation_labels(w, database)? {
                others.insert(l.to_lowercase());
            }
        }
    }
    let own: HashSet<String> = labels.iter().map(|l| l.to_lowercase()).collect();
    let from = find_keyword(part, "WHERE", at - start)?;
    let rest = &part[from + 5..];
    let end = ["GROUP", "ORDER", "LIMIT", "OFFSET", "HAVING", "WINDOW", "FETCH", "QUALIFY", "FOR"]
        .iter()
        .filter_map(|k| find_keyword(rest, k, 0))
        .min()
        .unwrap_or(rest.len());
    let prefix = format!("{}.", alias.to_lowercase());
    let mut kept = Vec::new();
    for term in split_conjuncts(&rest[..end]) {
        let term = term.trim();
        let (ws, star) = words(term);
        if star || ["select", "random", "clock_timestamp", "timeofday", "nextval", "currval", "setval", "gen_random_uuid", "uuid_generate_v4"].iter().any(|w| ws.contains(*w)) {
            continue;
        }
        // Every column it names is `t`'s: written `alias.c`, or a bare name
        // of `t`'s and of no other relation's.
        let stripped = strip_prefix_refs(term, &prefix);
        let qualified_elsewhere = stripped.contains('.') && {
            // A dot left over is another relation's reference (or a number).
            let b = stripped.as_bytes();
            (1..b.len()).any(|i| b[i] == b'.' && (b[i - 1].is_ascii_alphabetic() || b[i - 1] == b'_' || b[i - 1] == b'"'))
        };
        if qualified_elsewhere {
            continue;
        }
        let (bare, _) = words(&stripped);
        if bare.iter().any(|w| others.contains(w) && !own.contains(w)) || bare.iter().any(|w| others.contains(w) && own.contains(w) && !term.to_lowercase().contains(&format!("{prefix}{w}"))) {
            continue;
        }
        if !bare.iter().any(|w| own.contains(w)) {
            continue;
        }
        kept.push(format!("({stripped})"));
    }
    Some(kept)
}

/// The bounds of the `SELECT` that holds byte `at` of `sql`: inside the
/// brackets around it, between the `UNION`, `INTERSECT` or `EXCEPT` beside
/// it. A parent's read is written out as one branch per partition, each with
/// its own `WHERE`.
fn select_around(sql: &str, at: usize) -> Option<(usize, usize)> {
    use crate::core::rql::join::find_keyword;
    // Brackets in quotes are text.
    let mut b = sql.as_bytes().to_vec();
    let mut quote = None;
    for c in b.iter_mut() {
        match quote {
            Some(q) if *c == q => quote = None,
            Some(_) => *c = b' ',
            None if *c == b'\'' || *c == b'"' => quote = Some(*c),
            None => {}
        }
    }
    let (mut start, mut depth) = (0, 0usize);
    for i in (0..at.min(b.len())).rev() {
        match b[i] {
            b')' => depth += 1,
            b'(' if depth == 0 => {
                start = i + 1;
                break;
            }
            b'(' => depth -= 1,
            _ => {}
        }
    }
    let (mut end, mut depth) = (b.len(), 0usize);
    for (i, c) in b.iter().enumerate().skip(at) {
        match c {
            b'(' => depth += 1,
            b')' if depth == 0 => {
                end = i;
                break;
            }
            b')' => depth -= 1,
            _ => {}
        }
    }
    // Branches of a set operation at this level.
    let inner = sql.get(start..end)?;
    let mut cuts = vec![0, inner.len()];
    for k in ["UNION", "INTERSECT", "EXCEPT"] {
        let mut from = 0;
        while let Some(p) = find_keyword(inner, k, from) {
            cuts.push(p);
            from = p + k.len();
        }
    }
    cuts.sort_unstable();
    let rel = at - start;
    let i = cuts.iter().rposition(|c| *c <= rel)?;
    let (a, z) = (cuts[i], *cuts.get(i + 1)?);
    Some((start + a, start + z))
}

/// `text` with every `prefix` (`alias.`, lower case) that starts a name,
/// outside quotes, taken off.
fn strip_prefix_refs(text: &str, prefix: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let b = text.as_bytes();
    let mut i = 0;
    let mut in_text = false;
    while i < b.len() {
        let c = b[i];
        if c == b'\'' {
            in_text = !in_text;
        }
        let starts_name = i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_' || b[i - 1] == b'.' || b[i - 1] == b'"');
        if !in_text && starts_name && text[i..].get(..prefix.len()).is_some_and(|p| p.eq_ignore_ascii_case(prefix)) {
            i += prefix.len();
            continue;
        }
        let ch = text[i..].chars().next().expect("not past the end");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// `sql` with a copy of each column-only table it reads, for the row
/// executor; `None` when it reads none, or the row executor is to scan the
/// tables themselves ([`scans`]): one has too many rows to copy, or the
/// statement is not one a copy can stand in. (`Some(Err)`: a table that could
/// not be opened, with that error, or a test's.)
pub async fn rewritten(database: &Arc<Database>, sql: &str, why: &str) -> Option<Result<String, String>> {
    // A query only: a statement that writes would write the copy.
    if !super::may_answer(sql) {
        return None;
    }
    // A table named in quotes (a partition, as a parent's read is written
    // out) without them, where the name needs none: a WITH item takes its
    // place by its plain name.
    let mut plain = String::new();
    let sql: &str = {
        let mut out = sql.to_string();
        for w in words(sql).0 {
            let simple = w.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
                && w.chars().next().is_some_and(|c| !c.is_ascii_digit());
            let quoted = format!("\"{w}\"");
            if simple && out.contains(&quoted) && database.schema_view(&w).is_some_and(|v| v.schema().special.is_column_only()) {
                out = unquoted(&out, &quoted, &w);
            }
        }
        plain.push_str(&out);
        &plain
    };
    let (words, star) = words(sql);
    if ["insert", "update", "delete", "merge", "truncate", "into"].iter().any(|w| words.contains(*w)) {
        return None;
    }
    let mut tables: Vec<String> = Vec::new();
    for w in &words {
        if database.schema_view(w).is_none() || crate::core::rql::cte::replace_relation_references(sql, w, "\u{1}") == sql {
            continue;
        }
        if column_only(database, w).await {
            tables.push(w.clone());
        }
    }
    if tables.is_empty() {
        return None;
    }
    tables.sort();
    let most = most_rows();
    if most == 0 {
        return None;
    }
    let upper = sql.to_ascii_uppercase();
    let mut defined: HashSet<String> = HashSet::new();
    if crate::core::rql::cte::has_with_clause(sql) {
        if upper.split_whitespace().any(|w| w == "RECURSIVE") {
            return None;
        }
        let (defs, _) = crate::core::rql::cte::split_with(sql).ok()??;
        defined = defs.iter().map(|d| d.name.to_lowercase()).collect();
    }
    let mut items = Vec::new();
    for t in &tables {
        // A WITH item of the statement's own named like the table: its
        // body may read the table, and two items of one name are refused.
        if defined.contains(t) {
            return None;
        }
        if !scans(t) {
            return Some(Err(format!("{REFUSAL}: the columnar engine does not run it ({why})")));
        }
        // Opened before its rows are counted: how many there are is no one's
        // to learn who may not read it.
        let mode = crate::core::mvcc::table_locks::TableMode::AccessShare;
        if let Err(e) = database.relation_for(t, crate::core::mvcc::owner::ensure(), mode).await {
            return Some(Err(e));
        }
        if rows_of(database, t).await? > most {
            return None;
        }
        #[cfg(test)]
        if scanned_for_tests().lock().unwrap().contains(t) {
            return None;
        }
        let labels = crate::core::rql::cte::relation_labels(t, database)?;
        let mut cols: Vec<&String> = if star { labels.iter().collect() } else { labels.iter().filter(|l| words.contains(&l.to_lowercase()) || words.contains(l.as_str())).collect() };
        if cols.is_empty() {
            cols.push(labels.first()?);
        }
        let list: Vec<String> = cols.iter().map(|c| format!("\"{}\"", c.replace('"', "\"\""))).collect();
        let body = format!("SELECT {} FROM {t}", list.join(", "));
        // Narrowed by the statement's own conditions on the table, when the
        // engine plans the narrowed read: a copy of the rows it can use.
        let mut planned = Vec::new();
        let conds = if why == PAST_38 || why == super::expr::INFINITE_TIME { Vec::new() } else { narrowing(database, sql, t, &labels).unwrap_or_default() };
        for cond in conds {
            // Read in parts, the rows before one that fails are wanted, and
            // the copy is another read, which would fail whole
            // (`row::late_error`).
            if crate::core::row::late_error::watched() && crate::core::rql::executor::may_fail(&cond) {
                continue;
            }
            if super::describe(database, &format!("{body} WHERE {cond}")).await.is_some() {
                planned.push(cond);
            }
        }
        let body = match planned.is_empty() {
            true => body,
            false => {
                NARROWED.fetch_add(1, Ordering::Relaxed);
                format!("{body} WHERE {}", planned.join(" AND "))
            }
        };
        items.push(format!("{t} AS ({body})"));
    }
    let items = items.join(", ");
    // The calls the engine kept for itself (`corr`, `arg_max`, …), as the
    // row executor reads them.
    let sql = crate::core::rql::more_syntax::rewrite(sql).unwrap_or_else(|| sql.to_string());
    let trimmed = sql.trim_start();
    Some(Ok(if crate::core::rql::cte::has_with_clause(&sql) {
        // After the keyword: the copies come first, for every item to read.
        format!("WITH {items}, {}", trimmed[4..].trim_start())
    } else {
        format!("WITH {items} {trimmed}")
    }))
}

#[cfg(test)]
mod tests {
    use super::{select_around, strip_prefix_refs, words};

    #[test]
    fn a_branch_is_its_own_select() {
        let sql = "SELECT a FROM (SELECT a FROM p1 AS \"ev\" WHERE a > ')(' UNION ALL SELECT a FROM p2 AS \"ev\" WHERE a = 2) s GROUP BY a";
        let at = sql.find("p2").unwrap();
        let (x, y) = select_around(sql, at).unwrap();
        assert_eq!(&sql[x..y], "UNION ALL SELECT a FROM p2 AS \"ev\" WHERE a = 2");
        let at = sql.find("p1").unwrap();
        let (x, y) = select_around(sql, at).unwrap();
        assert_eq!(&sql[x..y], "SELECT a FROM p1 AS \"ev\" WHERE a > ')(' ");
    }

    #[test]
    fn a_product_is_not_every_column() {
        for (sql, star) in [
            ("SELECT * FROM t", true),
            ("SELECT DISTINCT * FROM t", true),
            ("SELECT a, * FROM t", true),
            ("SELECT t.* FROM t", true),
            ("SELECT count(*) FROM t", false),
            ("SELECT sum(3 * exp(0.5)) FROM t", false),
            ("SELECT a*b, (x) * 2, f(y)*3, t.c * 4 FROM t", false),
            ("SELECT count(*), 2 * a FROM t", false),
        ] {
            assert_eq!(words(sql).1, star, "{sql}");
        }
    }

    #[test]
    fn an_alias_comes_off_names_only() {
        assert_eq!(strip_prefix_refs("e.ts > now() - interval '2 days'", "e."), "ts > now() - interval '2 days'");
        assert_eq!(strip_prefix_refs("E.ts = 'e.x' AND ee.y = 1 AND e.\"Z\" > 0", "e."), "ts = 'e.x' AND ee.y = 1 AND \"Z\" > 0");
    }
}
