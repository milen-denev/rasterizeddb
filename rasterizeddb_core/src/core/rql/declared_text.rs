//! What a client writes in an expression a table keeps, or converts its rows
//! with, and PostgreSQL lets stand in a query only: a subquery, an aggregate,
//! a window function, a set-returning function; in an index, also a call that
//! is not immutable.
//!
//! Asked of the client's own text, before a function's body is put in for its
//! call: a function may read a table where a subquery may not be written, and
//! once both stand there as a query nothing tells them apart. A subquery was
//! run where the statement was read, and its value of that moment kept.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::rql::functions::{self, Refusal};
use crate::core::sql_scan::{
    after_leading_comments, is_identifier_byte, matching_close, skip_comment, skip_quoted, starts_with_keyword,
};

/// Where an expression stands, as PostgreSQL's messages name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    Default,
    Check,
    Generated,
    Transform,
    IndexKey,
    IndexPredicate,
}

impl Place {
    fn noun(self) -> &'static str {
        match self {
            Place::Default => "DEFAULT expression",
            Place::Check => "check constraint",
            Place::Generated => "column generation expression",
            Place::Transform => "transform expression",
            Place::IndexKey => "index expression",
            Place::IndexPredicate => "index predicate",
        }
    }
}

/// The functions that answer over a window alone. (An aggregate does where
/// `OVER` follows it.)
pub(crate) const WINDOW: &[&str] = &[
    "row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile", "lag", "lead", "first_value", "last_value", "nth_value",
];

/// Whether a client made a function by this name.
type Own<'a> = &'a dyn Fn(&str) -> bool;

/// The refusal of the client's statement `sql`, where it declares or converts
/// a column, a constraint or an index with such an expression.
pub(crate) fn refusal(database: &Database, sql: &str) -> Option<Refusal> {
    let sql = after_leading_comments(sql).trim_start();
    // Asked of every statement: most are read no further.
    if !starts_with_keyword(sql, "CREATE") && !starts_with_keyword(sql, "ALTER") {
        return None;
    }
    refusal_among(sql, &|name: &str| database.functions.may_hold(name))
}

/// Whether `sql` makes an index: asked of every statement, before
/// [`changing_function`] is.
pub(crate) fn is_index(sql: &str) -> bool {
    let sql = after_leading_comments(sql).trim_start();
    starts_with_keyword(sql, "CREATE")
        && matches!(expressions(sql).first(), Some((Place::IndexKey, _)))
}

/// The refusal of the client's index `sql` whose keys or predicate call a
/// function of its own that is not `IMMUTABLE` and asks the clock, the
/// session, chance or a table: the answer of the moment was kept for every
/// row after.
pub(crate) async fn changing_function(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Option<Refusal> {
    for (place, text) in expressions(after_leading_comments(sql).trim_start()) {
        let mut called = functions::called_routines(database, text);
        let mut at = 0;
        while at < called.len() {
            // (One that cannot be read fails the statement where it is put in.)
            let routines = Box::pin(functions::load(database, Some(&called[at]), tx)).await.unwrap_or_default();
            for routine in routines.iter().filter(|r| r.volatility != 'i') {
                let reads = routine.language != crate::core::js::LANGUAGE && !super::lock_set::relation_references(&routine.body).is_empty();
                if reads || super::generated::is_volatile(&routine.body) {
                    return Some(("42P17", format!("functions in {} must be marked IMMUTABLE", place.noun())));
                }
                for name in functions::called_routines(database, &routine.body) {
                    if !called.contains(&name) {
                        called.push(name);
                    }
                }
            }
            at += 1;
        }
    }
    None
}

fn refusal_among(sql: &str, own: Own<'_>) -> Option<Refusal> {
    expressions(sql).into_iter().find_map(|(place, text)| refused(place, text, own))
}

/// The expressions of the declaration `sql`, in its order.
fn expressions(sql: &str) -> Vec<(Place, &str)> {
    let words: Vec<String> = sql.split_whitespace().take(3).map(str::to_ascii_uppercase).collect();
    let word = |i: usize| words.get(i).map(String::as_str).unwrap_or_default();
    match (word(0), word(1), word(2)) {
        ("CREATE", "INDEX", _) | ("CREATE", "UNIQUE", "INDEX") => of_an_index(sql),
        ("CREATE" | "ALTER", "DOMAIN", _) | ("ALTER", "TABLE", _) => of_columns(sql),
        ("CREATE", ..) if super::stored_calls::is_declaration(sql) => of_columns(sql),
        _ => Vec::new(),
    }
}

/// The keys of an index and its predicate.
fn of_an_index(sql: &str) -> Vec<(Place, &str)> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut at = 0;
    while at < bytes.len() && bytes[at] != b'(' {
        at = skip_comment(bytes, at).or_else(|| skip_quoted(bytes, at)).unwrap_or(at + 1).max(at + 1);
    }
    let Some(close) = (at < bytes.len()).then(|| matching_close(sql, at)).flatten() else { return out };
    out.push((Place::IndexKey, &sql[at + 1..close]));
    if let Some(at) = super::join::find_keyword(sql, "WHERE", close + 1) {
        out.push((Place::IndexPredicate, &sql[at + "WHERE".len()..]));
    }
    out
}

/// Every `DEFAULT`, `CHECK`, generation expression and `USING` of a
/// conversion in a declaration of columns.
fn of_columns(sql: &str) -> Vec<(Place, &str)> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    // Whether a `TYPE` stands before, in the same action of an ALTER.
    let mut converts = false;
    let mut before: &[u8] = b"";
    let mut at = 0;
    while at < bytes.len() {
        if let Some(past) = skip_comment(bytes, at).or_else(|| skip_quoted(bytes, at)) {
            at = past.max(at + 1);
            continue;
        }
        let word = bytes[at..].iter().take_while(|b| is_identifier_byte(**b)).count();
        if word == 0 {
            if !bytes[at].is_ascii_whitespace() {
                before = b"";
            }
            converts &= bytes[at] != b',';
            at += 1;
            continue;
        }
        let this = &bytes[at..at + word];
        let earlier = std::mem::replace(&mut before, this);
        let is = |keyword: &str| this.eq_ignore_ascii_case(keyword.as_bytes());
        at += word;
        let in_parentheses = if is("CHECK") {
            Some(Place::Check)
        } else if is("AS") && (earlier.eq_ignore_ascii_case(b"ALWAYS") || earlier.eq_ignore_ascii_case(b"EXPRESSION")) {
            Some(Place::Generated)
        } else {
            None
        };
        if let Some(place) = in_parentheses {
            let open = bytes.len() - after_leading_comments(&sql[at..]).len();
            if bytes.get(open) == Some(&b'(')
                && let Some(close) = matching_close(sql, open)
            {
                out.push((place, &sql[open + 1..close]));
                at = close + 1;
            }
            continue;
        }
        // (`numeric(10, 2)` holds a comma: a type is stepped over whole.)
        if is("TYPE") {
            converts = true;
            continue;
        }
        let place = if is("DEFAULT") {
            Place::Default
        } else if converts && is("USING") {
            Place::Transform
        } else {
            let open = bytes.len() - after_leading_comments(&sql[at..]).len();
            if converts
                && bytes.get(open) == Some(&b'(')
                && let Some(close) = matching_close(sql, open)
            {
                at = close + 1;
            }
            continue;
        };
        let end = end_of(sql, at, place == Place::Default);
        out.push((place, &sql[at..end]));
        // (Its constraints are read on: a CHECK among them.)
        at = end;
    }
    out
}

/// Where the expression at `from` ends: at the comma or the parenthesis that
/// ends the column, or at the constraint that follows a `DEFAULT`.
fn end_of(sql: &str, from: usize, constraints: bool) -> usize {
    const NEXT: &[&str] = &["CONSTRAINT", "NOT", "NULL", "PRIMARY", "UNIQUE", "REFERENCES", "CHECK", "GENERATED", "COMPRESSION", "COLLATE"];
    let bytes = sql.as_bytes();
    let mut at = from;
    let mut started = false;
    while at < bytes.len() {
        if let Some(past) = skip_quoted(bytes, at) {
            (at, started) = (past.max(at + 1), true);
            continue;
        }
        if let Some(past) = skip_comment(bytes, at) {
            at = past.max(at + 1);
            continue;
        }
        match bytes[at] {
            b'(' | b'[' => match matching_close(sql, at) {
                Some(close) => (at, started) = (close + 1, true),
                None => return bytes.len(),
            },
            b')' | b',' | b';' => return at,
            b if is_identifier_byte(b) => {
                let word = bytes[at..].iter().take_while(|b| is_identifier_byte(**b)).count();
                let this = &sql.as_bytes()[at..at + word];
                // (`DEFAULT NULL`, `DEFAULT NOT true`: its first word is its own.)
                if constraints && started && NEXT.iter().any(|w| this.eq_ignore_ascii_case(w.as_bytes())) {
                    return at;
                }
                (at, started) = (at + word, true);
            }
            b => {
                started |= !b.is_ascii_whitespace();
                at += 1;
            }
        }
    }
    bytes.len()
}

/// The first of what may not stand in `text`. As PostgreSQL reads it: a
/// subquery where it opens, a call once its arguments are read.
fn refused(place: Place, text: &str, own: Own<'_>) -> Option<Refusal> {
    let bytes = text.as_bytes();
    let noun = place.noun();
    let mut first: Option<(usize, Refusal)> = None;
    let mut keep = |at: usize, refusal: Refusal| {
        if first.as_ref().is_none_or(|(earlier, _)| at < *earlier) {
            first = Some((at, refusal));
        }
    };
    let mut at = 0;
    // Whether a name qualified by a schema of the client's own goes on here.
    let mut qualified = false;
    while at < bytes.len() {
        if let Some(past) = skip_comment(bytes, at).or_else(|| skip_quoted(bytes, at)) {
            qualified = bytes.get(past) == Some(&b'.');
            at = past.max(at + 1);
            continue;
        }
        if bytes[at] == b'(' && super::table_defaults::holds_a_query(&text[at..=at + opening(&text[at + 1..])]) {
            keep(at, ("0A000", format!("cannot use subquery in {noun}")));
            break;
        }
        let word = bytes[at..].iter().take_while(|b| is_identifier_byte(**b)).count();
        if word == 0 {
            qualified &= bytes[at] == b'.';
            at += 1;
            continue;
        }
        let name = text[at..at + word].to_ascii_lowercase();
        at += word;
        if std::mem::take(&mut qualified) {
            continue;
        }
        if bytes.get(at) == Some(&b'.') {
            qualified = name != "pg_catalog" && name != "public";
            continue;
        }
        let open = bytes.len() - after_leading_comments(&text[at..]).len();
        let close = (bytes.get(open) == Some(&b'(')).then(|| matching_close(text, open)).flatten();
        let volatile = |spelled: String| {
            let marked = format!("functions in {noun} must be marked IMMUTABLE");
            matches!(place, Place::IndexKey | Place::IndexPredicate)
                .then(|| super::generated::is_volatile(&spelled))
                .filter(|volatile| *volatile)
                .map(|_| ("42P17", marked))
        };
        let Some(close) = close else {
            if let Some(refusal) = volatile(name) {
                keep(at, refusal);
            }
            continue;
        };
        // A client's own function by the name is what is called, or may be.
        if own(&name) {
            continue;
        }
        let aggregate = super::distinct_on::AGGREGATES.contains(&name.as_str());
        if (aggregate || WINDOW.contains(&name.as_str())) && has_over(&text[close + 1..]) {
            keep(close, ("42P20", format!("window functions are not allowed in {noun}s")));
        } else if aggregate {
            keep(close, ("42803", format!("aggregate functions are not allowed in {noun}s")));
        } else if super::select_sets::built_in(&name).is_some() {
            keep(close, ("0A000", format!("set-returning functions are not allowed in {noun}s")));
        } else if let Some(refusal) = volatile(format!("{name}()")) {
            keep(close, refusal);
        }
    }
    first.map(|(_, refusal)| refusal)
}

/// How much of `inside`, what follows a parenthesis, tells whether it opens a
/// query: to its first parenthesis within.
fn opening(inside: &str) -> usize {
    let lead = inside.len() - after_leading_comments(inside).len();
    lead + inside[lead..].find('(').map_or(inside.len() - lead, |at| at + 1)
}

/// Whether a window follows a call: `OVER (…)`, `OVER w`, after a `FILTER`.
fn has_over(rest: &str) -> bool {
    let rest = after_leading_comments(rest).trim_start();
    if starts_with_keyword(rest, "FILTER") {
        let after = &rest["FILTER".len()..];
        let open = after.len() - after_leading_comments(after).len();
        return matching_close(after, open).is_some_and(|close| has_over(&after[close + 1..]));
    }
    starts_with_keyword(rest, "OVER")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn said(sql: &str) -> Option<Refusal> {
        refusal_among(sql, &|name: &str| name == "f" || name == "every")
    }

    #[test]
    fn what_stands_in_a_query_only_is_refused_by_its_place() {
        for (sql, code, message) in [
            ("ALTER TABLE t ALTER u TYPE int USING u + (SELECT 1)", "0A000", "cannot use subquery in transform expression"),
            ("ALTER TABLE t ALTER u TYPE numeric(10, 2) USING sum(u)", "42803", "aggregate functions are not allowed in transform expressions"),
            ("ALTER TABLE t ADD v int, ALTER u SET DATA TYPE int USING rank() OVER (ORDER BY u)", "42P20", "window functions are not allowed in transform expressions"),
            ("CREATE UNIQUE INDEX i ON t (u) WHERE u > (SELECT max(u) FROM t)", "0A000", "cannot use subquery in index predicate"),
            ("CREATE INDEX ON t (f(u), (u + (SELECT 1)))", "0A000", "cannot use subquery in index expression"),
            ("CREATE INDEX i ON t USING btree (u) WITH (fillfactor = 70) WHERE max(u) > 1", "42803", "aggregate functions are not allowed in index predicates"),
            ("CREATE INDEX i ON t (u) WHERE d > now()", "42P17", "functions in index predicate must be marked IMMUTABLE"),
            ("CREATE INDEX i ON t ((u || current_user))", "42P17", "functions in index expression must be marked IMMUTABLE"),
            ("CREATE TABLE t (a int, b int GENERATED ALWAYS AS (sum(a) OVER ()) STORED)", "42P20", "window functions are not allowed in column generation expressions"),
            ("ALTER TABLE t ALTER b SET EXPRESSION AS (generate_series(1, a))", "0A000", "set-returning functions are not allowed in column generation expressions"),
            ("CREATE TABLE t (a int DEFAULT count(*) NOT NULL)", "42803", "aggregate functions are not allowed in DEFAULT expressions"),
            ("CREATE TABLE t (a int DEFAULT 1 CHECK (a > (SELECT 1)))", "0A000", "cannot use subquery in check constraint"),
            ("CREATE TABLE t (a int, CHECK (sum(a) + (SELECT 1) > 0))", "42803", "aggregate functions are not allowed in check constraints"),
            ("CREATE TABLE t (a int, CHECK (sum((SELECT 1)) > 0))", "0A000", "cannot use subquery in check constraint"),
            ("CREATE DOMAIN d AS int CHECK (VALUE > (SELECT 1))", "0A000", "cannot use subquery in check constraint"),
        ] {
            assert_eq!(said(sql), Some((code, message.to_string())), "{sql}");
        }
    }

    #[test]
    fn what_a_table_may_keep_is_not() {
        for sql in [
            "ALTER TABLE t ALTER u TYPE int USING f(u::int)",
            "ALTER TABLE t ADD CONSTRAINT c UNIQUE USING INDEX i",
            "ALTER TABLE t ADD type text, ADD CONSTRAINT x EXCLUDE USING gist (a WITH =)",
            "CREATE UNIQUE INDEX i ON t (lower(u)) WHERE f(u) > 1 AND every(u)",
            "CREATE INDEX \"count(\" ON t (count, \"current_user\") WHERE note = 'now() (select 1)'",
            "CREATE TABLE t (count int DEFAULT 1, max int CHECK (max > count), d timestamptz DEFAULT now(), CHECK (d < now()))",
            "CREATE TABLE t (a int REFERENCES s ON DELETE SET DEFAULT, u text DEFAULT current_user)",
            "CREATE TABLE t AS SELECT count(*) AS n, (SELECT 1) AS check_ FROM s",
            "CREATE TABLE t (a int, b int GENERATED BY DEFAULT AS IDENTITY)",
            "CREATE VIEW v AS SELECT CASE WHEN true THEN (SELECT 1) END",
            "SELECT 1",
        ] {
            assert_eq!(said(sql), None, "{sql}");
        }
    }
}
