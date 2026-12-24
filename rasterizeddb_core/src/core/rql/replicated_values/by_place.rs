//! Which rows an `UPDATE` or a `DELETE` takes, and in what order, where a
//! node decides that by the place it keeps a row in.
//!
//! A replica runs the statement again. The nodes of a row table hold its rows
//! in one order, the order they were written in. Each node of a column-only
//! table moves its rows into row groups and merges those for itself, so the
//! first ten rows of one node are not the first ten of the next: a statement
//! that asks for "some" rows, or numbers the ones it meets, would change
//! other rows there. It is refused instead.

use rclite::Arc;

use super::{first_word, stored_name, take_identifier};
use crate::core::database::Database;
use crate::core::sql_scan::{dollar_tag_len, is_identifier_byte, skip_comment, skip_quoted};

/// The words of `sql` outside quotes and comments, each with where it starts.
fn words(sql: &str) -> Vec<(usize, &str)> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if let Some(end) = skip_comment(bytes, i) {
            i = end;
        } else if c == b'\'' || c == b'"' || (c == b'$' && dollar_tag_len(bytes, i).is_some()) {
            i = skip_quoted(bytes, i).unwrap_or(bytes.len());
        } else if is_identifier_byte(c) {
            let from = i;
            while i < bytes.len() && is_identifier_byte(bytes[i]) {
                i += 1;
            }
            out.push((from, &sql[from..i]));
        } else {
            i += 1;
        }
    }
    out
}

/// What makes `sql` take rows by their place, if anything does.
fn by_place(sql: &str, words: &[(usize, &str)]) -> Option<&'static str> {
    let has = |name: &str| words.iter().any(|(_, w)| w.eq_ignore_ascii_case(name));
    let calls = |name: &str| {
        words.iter().any(|(at, w)| w.eq_ignore_ascii_case(name) && sql[at + w.len()..].trim_start().starts_with('('))
    };
    if calls("nextval") {
        return Some("nextval()");
    }
    if has("ctid") {
        return Some("ctid");
    }
    // Ordered, the same rows come first on every node.
    let ordered = words.windows(2).any(|w| w[0].1.eq_ignore_ascii_case("ORDER") && w[1].1.eq_ignore_ascii_case("BY"));
    if ordered {
        return None;
    }
    if has("limit") || has("fetch") || has("offset") {
        return Some("LIMIT without ORDER BY");
    }
    calls("row_number").then_some("row_number() without ORDER BY")
}

/// The refusal of `sql` on a node that replicates by statements, when it is
/// an `UPDATE` or a `DELETE` of a column-only table that takes rows by their
/// place.
pub(super) async fn refuse(sql: &str, database: &Arc<Database>) -> Option<String> {
    let verb = first_word(sql)?;
    if !["UPDATE", "DELETE", "WITH"].iter().any(|w| verb.eq_ignore_ascii_case(w)) {
        return None;
    }
    let words = words(sql);
    let what = by_place(sql, &words)?;
    for (i, (at, word)) in words.iter().enumerate() {
        let kind = match word {
            w if w.eq_ignore_ascii_case("UPDATE") => "UPDATE",
            w if w.eq_ignore_ascii_case("DELETE") => "DELETE",
            _ => continue,
        };
        let mut after = at + word.len();
        for (at, next) in words[i + 1..].iter().take(2) {
            if !next.eq_ignore_ascii_case("FROM") && !next.eq_ignore_ascii_case("ONLY") {
                break;
            }
            after = at + next.len();
        }
        let Some((name, _)) = take_identifier(&sql[after..]) else { continue };
        let table = stored_name(name);
        if column_only(database, &table).await {
            return Some(format!(
                "{kind} with {what} is not supported on column-only table \"{table}\" on a node that replicates: replication sends \
                 the statement, not the rows, and every node keeps the table's rows in an order of its own; name the rows by their values"
            ));
        }
    }
    None
}

/// Whether `table`, or a partition of it, is column-only.
async fn column_only(database: &Arc<Database>, table: &str) -> bool {
    let is = |name: &str| database.schema_view(name).is_some_and(|v| v.schema().special.is_column_only());
    if is(table) {
        return true;
    }
    if !database.declared_partitions.contains(table) {
        return false;
    }
    // (Partitions that cannot be read may be of the kind.)
    crate::core::rql::declared_partitions::partition_names(database, table, None)
        .await
        .map_or(true, |names| names.iter().any(|name| is(name)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Breaks when a statement that names its rows by value is refused, or
    /// one that takes them as it meets them is not.
    #[test]
    fn what_takes_rows_by_their_place() {
        for (sql, what) in [
            ("UPDATE t SET a = nextval('s')", Some("nextval()")),
            ("DELETE FROM t WHERE ctid = '(0,1)'", Some("ctid")),
            ("DELETE FROM t WHERE a IN (SELECT a FROM t LIMIT 5)", Some("LIMIT without ORDER BY")),
            ("DELETE FROM t WHERE a IN (SELECT a FROM t FETCH FIRST 5 ROWS ONLY)", Some("LIMIT without ORDER BY")),
            ("UPDATE t SET a = n FROM (SELECT b, row_number() OVER () n FROM t) x WHERE x.b = t.b", Some("row_number() without ORDER BY")),
            ("DELETE FROM t WHERE a IN (SELECT a FROM t ORDER BY a LIMIT 5)", None),
            ("UPDATE t SET a = 1 WHERE b = 'LIMIT nextval(' /* ctid */", None),
            ("UPDATE t SET \"limit\" = 1", None),
            ("DELETE FROM t", None),
        ] {
            assert_eq!(by_place(sql, &words(sql)), what, "{sql}");
        }
    }

    #[cfg(feature = "columnar")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_a_column_only_table_is_refused_it() {
        use crate::core::rql::executor::execute;
        use crate::core::rql::lexer_s1::recognize_query_purpose;
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, "byplace").await);
        for sql in ["CREATE TABLE only_c (a INT, b INT) USING column_only", "CREATE TABLE plain (a INT, b INT)"] {
            let response = execute(recognize_query_purpose(sql).unwrap(), db.clone()).await;
            assert_ne!(response.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&response[1..]));
        }
        for (sql, refused) in [
            ("UPDATE only_c SET a = nextval('s')", true),
            ("DELETE FROM ONLY public.only_c WHERE a IN (SELECT a FROM only_c LIMIT 1)", true),
            ("WITH x AS (SELECT a FROM only_c LIMIT 1) DELETE FROM \"only_c\" USING x WHERE x.a = only_c.a", true),
            ("UPDATE plain SET a = nextval('s')", false),
            ("DELETE FROM only_c WHERE a = 1", false),
            ("INSERT INTO only_c SELECT nextval('s'), 1", false),
        ] {
            assert_eq!(refuse(sql, &db).await.is_some(), refused, "{sql}");
        }
    }
}
