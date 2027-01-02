//! Which rows a write takes, and in what order, where a node decides that by
//! the place it keeps a row in.
//!
//! A replica runs the statement again. The nodes of a row table hold its rows
//! in one order, the order they were written in. Each node of a column-only
//! table moves its rows into row groups and merges those for itself, so the
//! first ten rows of one node are not the first ten of the next: a statement
//! that asks for "some" rows, or numbers the ones it meets, would write other
//! rows there, into this table or from it into another. It is refused
//! instead. An `ORDER BY` decides only what it names: of two rows equal in
//! it either may come first, so every column that is taken must be in it.

use rclite::Arc;

use super::first_word;
use crate::core::database::Database;
use crate::core::sql_scan::{after_leading_comments, dollar_tag_len, is_identifier_byte, skip_comment, skip_quoted};

const NUMBERS: &str = "a window function that goes by the place of a row";
const COLLECTS: &str = "an aggregate that keeps the order of its rows, without an ORDER BY of what it collects";
const SOME: &str = "LIMIT, OFFSET, FETCH or DISTINCT ON without an ORDER BY of every selected column";

/// Calls whose answer goes by the order rows are met in, however the window
/// is ordered: equal rows of it have none.
const NUMBERING: &[&str] = &["row_number", "ntile", "lag", "lead", "first_value", "last_value", "nth_value"];
/// Aggregates that keep the order of their rows.
const COLLECTING: &[&str] = &[
    "array", "array_agg", "string_agg", "json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg", "xmlagg", "any_value",
];

/// Whether a word of `sql` is one that [`by_place`] looks at. Allocates
/// nothing: every write of a node that replicates is asked.
fn may_go_by_place(sql: &str) -> bool {
    const WORDS: &[&str] = &["nextval", "ctid", "limit", "offset", "fetch", "distinct", "rows"];
    let named = |word: &str| WORDS.iter().chain(NUMBERING).chain(COLLECTING).any(|w| word.eq_ignore_ascii_case(w));
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        let from = i;
        if let Some(end) = skip_comment(bytes, i) {
            i = end;
        } else if c == b'\'' || c == b'"' || (c == b'$' && dollar_tag_len(bytes, i).is_some()) {
            i = skip_quoted(bytes, i).unwrap_or(bytes.len());
            if c == b'"' && named(sql[from..i].trim_matches('"')) {
                return true;
            }
        } else if is_identifier_byte(c) {
            while i < bytes.len() && is_identifier_byte(bytes[i]) {
                i += 1;
            }
            if !c.is_ascii_digit() && named(&sql[from..i]) {
                return true;
            }
        } else {
            i += 1;
        }
    }
    false
}

/// A word or a mark of one level of the text.
struct Piece<'a> {
    text: &'a str,
    /// Of a `(`: the level it opens.
    opens: Option<usize>,
}

impl Piece<'_> {
    fn is(&self, word: &str) -> bool {
        self.text.eq_ignore_ascii_case(word)
    }

    /// The name of a column or a function, quoted or not.
    fn names(&self, name: &str) -> bool {
        self.text.trim_matches('"').eq_ignore_ascii_case(name)
    }
}

/// `sql` outside comments, level by level: the first is the statement, and
/// each parenthesis opens another. A quoted string or name is one piece.
fn levels(sql: &str) -> Vec<Vec<Piece<'_>>> {
    let bytes = sql.as_bytes();
    let mut levels: Vec<Vec<Piece<'_>>> = vec![Vec::new()];
    let mut open = vec![0usize];
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if let Some(end) = skip_comment(bytes, i) {
            i = end;
            continue;
        }
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if c == b')' {
            if open.len() > 1 {
                open.pop();
            }
            i += 1;
            continue;
        }
        let from = i;
        let mut opens = None;
        if c == b'\'' || c == b'"' || (c == b'$' && dollar_tag_len(bytes, i).is_some()) {
            i = skip_quoted(bytes, i).unwrap_or(bytes.len());
        } else if is_identifier_byte(c) {
            while i < bytes.len() && is_identifier_byte(bytes[i]) {
                i += 1;
            }
        } else {
            i += 1;
            while !sql.is_char_boundary(i) {
                i += 1;
            }
            if c == b'(' {
                opens = Some(levels.len());
            }
        }
        let level = *open.last().unwrap_or(&0);
        levels[level].push(Piece { text: &sql[from..i], opens });
        if let Some(new) = opens {
            levels.push(Vec::new());
            open.push(new);
        }
    }
    levels
}

/// `pieces` as one text that two spellings of an expression share.
fn spelled(levels: &[Vec<Piece<'_>>], pieces: &[Piece<'_>]) -> String {
    let mut out = String::new();
    for p in pieces {
        if p.text.starts_with(['\'', '"', '$']) {
            out.push_str(p.text);
        } else {
            out.push_str(&p.text.to_ascii_lowercase());
        }
        out.push(' ');
        if let Some(inner) = p.opens {
            out.push_str(&spelled(levels, &levels[inner]));
            out.push_str(") ");
        }
    }
    out
}

fn items<'p, 'a>(pieces: &'p [Piece<'a>]) -> impl Iterator<Item = &'p [Piece<'a>]> {
    pieces.split(|p| p.text == ",")
}

/// Whether the rows of `taken` (a select list, or an aggregate's arguments)
/// are the same whichever of the rows equal in `order` comes first: each item
/// is a constant or is ordered by. `numbered`: `ORDER BY 2` is the second item.
fn decided(levels: &[Vec<Piece<'_>>], taken: &[Piece<'_>], order: &[Piece<'_>], numbered: bool) -> bool {
    let order: Vec<String> = items(order)
        .map(|item| {
            // `x DESC NULLS LAST`.
            let mut end = item.len();
            if end >= 2 && item[end - 2].is("NULLS") {
                end -= 2;
            }
            if end >= 1 && (item[end - 1].is("ASC") || item[end - 1].is("DESC")) {
                end -= 1;
            }
            spelled(levels, &item[..end])
        })
        .collect();
    let aliased: Vec<String> =
        items(taken).filter_map(|item| if let [.., word, alias] = item && word.is("AS") { Some(spelled(levels, std::slice::from_ref(alias))) } else { None }).collect();
    items(taken).enumerate().all(|(i, item)| {
        if let [one] = item
            && (one.text.starts_with('\'') || one.text.bytes().all(|b| b.is_ascii_digit()) || one.is("NULL") || one.is("TRUE") || one.is("FALSE"))
        {
            return true;
        }
        // (In ORDER BY an alias goes before a column of that name.)
        let (value, alias) = match item {
            [value @ .., word, alias] if word.is("AS") => (value, Some(std::slice::from_ref(alias))),
            _ => (item, None),
        };
        let ways = [
            Some(spelled(levels, value)).filter(|v| !aliased.contains(v)),
            alias.map(|a| spelled(levels, a)),
            numbered.then(|| format!("{} ", i + 1)),
        ];
        ways.iter().flatten().any(|way| order.contains(way))
    })
}

/// What stands after `ORDER BY` in `level`, to the clause behind it, and
/// where the two words are.
fn ordered<'p, 'a>(level: &'p [Piece<'a>]) -> Option<(usize, &'p [Piece<'a>])> {
    let at = level.windows(2).position(|w| w[0].is("ORDER") && w[1].is("BY"))?;
    let rest = &level[at + 2..];
    let end = rest.iter().position(|p| ["LIMIT", "OFFSET", "FETCH", "FOR", "ON", "RETURNING"].iter().any(|w| p.is(w))).unwrap_or(rest.len());
    Some((at, &rest[..end]))
}

/// What makes `sql` take rows by their place, if anything does.
fn by_place(sql: &str) -> Option<&'static str> {
    let levels = levels(sql);
    for level in &levels {
        for (i, p) in level.iter().enumerate() {
            let calls = level.get(i + 1).and_then(|next| next.opens);
            if p.names("ctid") {
                return Some("ctid");
            }
            // `ROWS 2 PRECEDING`; `FETCH FIRST 2 ROWS ONLY` is looked at below.
            if p.is("ROWS")
                && level.get(i + 1).is_some_and(|n| n.is("BETWEEN") || n.is("UNBOUNDED") || n.is("CURRENT") || n.text.as_bytes()[0].is_ascii_digit())
            {
                return Some(NUMBERS);
            }
            let Some(inner) = calls else { continue };
            if p.names("nextval") {
                return Some("nextval()");
            }
            if NUMBERING.iter().any(|name| p.names(name)) {
                return Some(NUMBERS);
            }
            if COLLECTING.iter().any(|name| p.names(name)) {
                let of = &levels[inner];
                // `ARRAY(SELECT …)` too.
                let query = of.first().is_some_and(|p| p.is("SELECT"));
                let from = usize::from(query || of.first().is_some_and(|p| p.is("DISTINCT")));
                let to = of.iter().position(|p| p.is("FROM")).unwrap_or(of.len());
                let sorted = ordered(of).is_some_and(|(at, order)| at >= from && decided(&levels, &of[from..to.min(at)], order, query));
                if !sorted {
                    return Some(COLLECTS);
                }
            }
        }
        let distinct_on = level.windows(2).any(|w| w[0].is("DISTINCT") && w[1].is("ON"));
        if !distinct_on && !level.iter().any(|p| p.is("LIMIT") || p.is("OFFSET") || p.is("FETCH")) {
            continue;
        }
        // One query, its select list up to its FROM. (Of a set operation the
        // lists are several.)
        let mut selects = level.iter().enumerate().filter(|(_, p)| p.is("SELECT")).map(|(i, _)| i);
        let one = match (selects.next(), selects.next()) {
            (Some(at), None) => {
                let after = &level[at + 1..];
                let list = match after {
                    [d, on, inner, rest @ ..] if d.is("DISTINCT") && on.is("ON") && inner.opens.is_some() => rest,
                    [word, rest @ ..] if word.is("DISTINCT") || word.is("ALL") => rest,
                    _ => after,
                };
                let end = list.iter().position(|p| p.is("FROM")).unwrap_or(list.len());
                let order: &[Piece<'_>] = match ordered(level) {
                    Some((_, order)) => order,
                    None => &[],
                };
                decided(&levels, &list[..end], order, true)
            }
            _ => false,
        };
        if !one {
            return Some(SOME);
        }
    }
    None
}

/// The refusal of `sql` on a node that replicates by statements, when it is a
/// write that takes rows of a column-only table by their place.
pub(super) async fn refuse(sql: &str, database: &Arc<Database>) -> Option<String> {
    let sql = after_leading_comments(sql);
    let verb = first_word(sql)?;
    let is = |w: &str| verb.eq_ignore_ascii_case(w);
    // `CREATE TABLE … AS` too; a view keeps its query, not its rows.
    let makes_table = || {
        sql.split_ascii_whitespace()
            .skip(1)
            .find(|w| !["TEMP", "TEMPORARY", "UNLOGGED", "LOCAL", "GLOBAL"].iter().any(|k| w.eq_ignore_ascii_case(k)))
            .is_some_and(|w| w.eq_ignore_ascii_case("TABLE"))
    };
    if !(["UPDATE", "DELETE", "WITH", "INSERT", "MERGE"].iter().any(|w| is(w)) || is("CREATE") && makes_table()) || !may_go_by_place(sql) {
        return None;
    }
    let what = by_place(sql)?;
    // Rows that are only added to a table do not go by its order.
    let levels = levels(sql);
    let has = |w: &str| levels.iter().flatten().any(|p| p.is(w));
    let writes = has("INSERT") || has("CREATE");
    let changes = has("UPDATE") || has("DELETE") || has("MERGE");
    if !writes && !changes {
        return None;
    }
    for named in crate::core::rql::lock_set::relation_references(sql) {
        if named.is_written() && !changes {
            continue;
        }
        let table = named.name;
        if column_only(database, &table).await {
            return Some(format!(
                "{} with {what} is not supported with column-only table \"{table}\" on a node that replicates: replication sends the \
                 statement, not the rows, and every node keeps the table's rows in an order of its own; name the rows by their values",
                verb.to_ascii_uppercase()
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
            ("DELETE FROM t WHERE a IN (SELECT a FROM t LIMIT 5)", Some(SOME)),
            ("DELETE FROM t WHERE a IN (SELECT a FROM t FETCH FIRST 5 ROWS ONLY)", Some(SOME)),
            ("UPDATE t SET a = n FROM (SELECT b, row_number() OVER () n FROM t) x WHERE x.b = t.b", Some(NUMBERS)),
            // Rows equal in `b` have no order between them.
            ("UPDATE t SET a = n FROM (SELECT b, row_number() OVER (ORDER BY b) n FROM t) x WHERE x.b = t.b", Some(NUMBERS)),
            ("DELETE FROM t WHERE a IN (SELECT a FROM t ORDER BY b LIMIT 5)", Some(SOME)),
            ("DELETE FROM t WHERE (a, b) IN (SELECT a, b FROM t ORDER BY a LIMIT 5)", Some(SOME)),
            ("DELETE FROM t WHERE a IN (SELECT * FROM u ORDER BY a LIMIT 5)", Some(SOME)),
            // Ordered is another query of the statement.
            ("DELETE FROM t WHERE a IN (SELECT a FROM t LIMIT 5) AND b IN (SELECT b FROM u ORDER BY b)", Some(SOME)),
            ("DELETE FROM t WHERE a IN (SELECT a FROM (SELECT a FROM t ORDER BY a) x LIMIT 5)", Some(SOME)),
            ("DELETE FROM t WHERE a IN (SELECT a FROM t UNION ALL SELECT b FROM t ORDER BY 1 LIMIT 5)", Some(SOME)),
            ("UPDATE t SET a = x.a FROM (SELECT DISTINCT ON (b) b, a FROM u ORDER BY b) x WHERE x.b = t.b", Some(SOME)),
            ("UPDATE t SET a = x.b FROM (SELECT a AS b, b AS c FROM u ORDER BY b LIMIT 5) x", Some(SOME)),
            ("UPDATE t SET a = s FROM (SELECT b, sum(a) OVER (ORDER BY b ROWS 2 PRECEDING) s FROM u) x WHERE x.b = t.b", Some(NUMBERS)),
            ("UPDATE t SET b = (SELECT string_agg(b, ',') FROM u)", Some(COLLECTS)),
            ("UPDATE t SET b = (SELECT string_agg(b, ',' ORDER BY 1) FROM u)", Some(COLLECTS)),
            ("UPDATE t SET b = (SELECT string_agg(b, ',' ORDER BY a) FROM u)", Some(COLLECTS)),
            ("UPDATE t SET c = ARRAY(SELECT a FROM u)", Some(COLLECTS)),
            ("UPDATE t SET b = (SELECT string_agg(b, ',' ORDER BY b DESC) FROM u)", None),
            ("UPDATE t SET c = ARRAY(SELECT a FROM u ORDER BY a)", None),
            ("UPDATE t SET c = ARRAY[1, 2]", None),
            ("DELETE FROM t WHERE a IN (SELECT a FROM t ORDER BY a LIMIT 5)", None),
            ("DELETE FROM t WHERE a IN (SELECT a FROM t GROUP BY a ORDER BY count(*), A DESC NULLS LAST OFFSET 5)", None),
            ("DELETE FROM t WHERE a IN (SELECT lower(b) AS x FROM t ORDER BY x FETCH FIRST 5 ROWS ONLY)", None),
            ("DELETE FROM t WHERE (a, b) IN (SELECT a, b FROM t ORDER BY 2, 1 LIMIT 5)", None),
            ("UPDATE t SET a = x.a FROM (SELECT DISTINCT ON (b) b, a FROM u ORDER BY b, a) x WHERE x.b = t.b", None),
            ("DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a LIMIT 1)", None),
            ("UPDATE t SET a = 1 WHERE b = 'LIMIT nextval(' /* ctid */", None),
            ("UPDATE t SET \"limit\" = 1", None),
            ("UPDATE t SET b = 'ü)(' || '≤' WHERE a ≤ 1", None),
            ("DELETE FROM t", None),
        ] {
            assert_eq!(by_place(sql), what, "{sql}");
            assert!(what.is_none() || may_go_by_place(sql), "{sql}");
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
            // Its rows, taken into another table.
            ("INSERT INTO plain SELECT nextval('s'), b FROM only_c", true),
            ("INSERT INTO plain SELECT a, b FROM only_c LIMIT 1", true),
            ("INSERT INTO plain SELECT a, b FROM only_c ORDER BY a, b LIMIT 1", false),
            ("INSERT INTO only_c SELECT a, b FROM plain LIMIT 1", false),
            ("UPDATE plain SET a = (SELECT a FROM only_c LIMIT 1)", true),
            ("/* one */ DELETE FROM only_c WHERE a IN (SELECT a FROM only_c LIMIT 1)", true),
            ("CREATE TABLE n AS SELECT a FROM only_c LIMIT 1", true),
            ("CREATE VIEW v AS SELECT a FROM only_c LIMIT 1", false),
            ("SELECT a FROM only_c LIMIT 1", false),
        ] {
            assert_eq!(refuse(sql, &db).await.is_some(), refused, "{sql}");
        }
    }
}
