//! An outer column a subquery reads unqualified, qualified by the relation
//! it belongs to: `EXISTS (SELECT 1 FROM ord WHERE customer_id = id)` over
//! `FROM cu` is `… customer_id = cu.id`.
//!
//! The passes that run a correlated subquery (`subquery::exists_to_in`,
//! `correlated::rewrite_select`) find its correlation by qualifier, so an
//! unqualified one was read as the inner relation's column and refused:
//! "unknown identifier 'id' is not defined in the schema". PostgreSQL scopes
//! a name to the nearest query level whose relations have a column of that
//! name, the subquery's own first; this does the same with the schema.
//!
//! Only where the answer is certain. A query level whose columns are not all
//! known (a function not known here in `FROM`, no such relation, `*` over one
//! of them) or a set operation is left as it is written, and so
//! is a name two relations of one level have (PostgreSQL's 42702), a name in
//! a keyword's place (`EXTRACT(year FROM …)`, `NULLS first`) and anything
//! qualified or called. A quoted name is matched by its exact spelling. What
//! is left behind fails as it did.

use crate::core::rql::join::find_keyword;
use crate::core::sql_scan::{is_identifier_byte, matching_close, skip_comment, skip_quoted, split_top_level};

/// A relation of one query level: the qualifier its columns take, as
/// written (`o`, `ord`, `"Ord"`), and its columns, lowercase.
struct Relation {
    qualifier: String,
    columns: Vec<String>,
}

/// One query level's relations, and whether they are all of them.
struct Scope {
    relations: Vec<Relation>,
    complete: bool,
    /// The level's own output names, which its `ORDER BY` may read.
    own: Vec<String>,
}

impl Scope {
    fn has(&self, name: &str) -> bool {
        self.own.iter().any(|c| c == name) || self.relations.iter().any(|r| r.columns.iter().any(|c| c == name))
    }
}

/// The clauses that end a `FROM` list.
pub(super) const AFTER_FROM: &[&str] = &["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];

/// Words never read as a column here: SQL's keywords, and the words that
/// stand in a keyword's place inside a call (`EXTRACT(year …)`, `TRIM(both
/// …)`, `NULLS first`). A column so named stays unqualified.
pub(super) const KEYWORDS: &[&str] = &[
    "ALL", "AND", "ANY", "ARRAY", "AS", "ASC", "ASYMMETRIC", "AT", "BETWEEN", "BIGINT", "BOOLEAN", "BOTH", "BY",
    "BYTEA", "CASE", "CAST", "CENTURY", "CHAR", "CHARACTER", "COLLATE", "CROSS", "CURRENT", "CURRENT_DATE",
    "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT_USER", "DATE", "DAY", "DECADE", "DECIMAL", "DEFAULT", "DESC",
    "DISTINCT", "DOUBLE", "DOW", "DOY", "ELSE", "END", "EPOCH", "ESCAPE", "EXCEPT", "EXCLUDE", "EXISTS", "FALSE",
    "FETCH", "FILTER", "FIRST", "FLOAT", "FOLLOWING", "FOR", "FROM", "FULL", "GROUP", "GROUPS", "HAVING", "HOUR",
    "ILIKE", "IN", "INNER", "INT", "INTEGER", "INTERSECT", "INTERVAL", "IS", "ISNULL", "JOIN", "JSON", "JSONB",
    "LAST", "LATERAL", "LEADING", "LEFT", "LIKE", "LIMIT", "LOCALTIME", "LOCALTIMESTAMP", "LOCKED", "MICROSECONDS",
    "MILLENNIUM", "MILLISECONDS", "MINUTE", "MONTH", "NATURAL", "NEXT", "NO", "NOT", "NOTNULL", "NOWAIT", "NULL",
    "NULLS", "NUMERIC", "OF", "OFFSET", "ON", "ONLY", "OR", "ORDER", "OTHERS", "OUTER", "OVER", "PARTITION",
    "PRECEDING", "PRECISION", "QUARTER", "RANGE", "REAL", "RETURNING", "RIGHT", "ROW", "ROWS", "SECOND",
    "SELECT", "SESSION_USER", "SET", "SHARE", "SIMILAR", "SKIP", "SMALLINT", "SOME", "SYMMETRIC", "TEXT", "THEN",
    "TIES", "TIME", "TIMESTAMP", "TIMESTAMPTZ", "TO", "TRAILING", "TRUE", "UNBOUNDED", "UNION", "UNKNOWN",
    "UPDATE", "USER", "USING", "UUID", "VALUES", "VARCHAR", "VARYING", "WEEK", "WHEN", "WHERE", "WINDOW", "WITH",
    "WITHIN", "WITHOUT", "YEAR", "ZONE",
];

/// `sql` with each unqualified outer column a subquery reads qualified;
/// `None` when there is none (or the statement holds no subquery).
/// `columns_of` gives a table's column names, `None` for no such table.
pub(crate) fn qualify(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    qualified(sql, columns_of, None)
}

/// [`qualify`] over `database`'s tables, and the columns a query's `WHERE`
/// and the calls in its `FROM` list read of its own relations qualified too:
/// a part of it may be read beside another query's relations
/// (`select_sets::arguments_query`). Not a name in `but`, which an item whose
/// columns are not known here has.
pub(crate) fn qualify_conditions_in(database: &crate::core::database::Database, sql: &str, but: &[String]) -> Option<String> {
    qualified(sql, &|name: &str| super::table_column_lists::columns_in(database, name), Some(but))
}

fn qualified(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>, own: Option<&[String]>) -> Option<String> {
    let head = sql.trim_start();
    let with = starts_word(head, "WITH");
    let nests = if own.is_some() {
        true
    } else if starts_word(head, "SELECT") {
        crate::core::rql::subquery::may_nest_select(sql)
    } else {
        sql.contains('(') && crate::core::sql_scan::contains_ignore_ascii_case(sql, b"select")
    };
    if !nests {
        return None;
    }
    let lead = sql.len() - head.len();
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let mut ctx = Ctx { sql, columns_of, edits: &mut edits, ctes: Vec::new(), within_stars: 0, own };
    if with {
        ctx.with_statement(lead)?;
    } else if starts_word(head, "SELECT") {
        ctx.query(lead, sql.len(), &[], false);
    } else if starts_word(head, "UPDATE") || starts_word(head, "DELETE") {
        ctx.write_statement(lead);
    } else {
        return None;
    }
    if edits.is_empty() {
        return None;
    }
    edits.sort_by_key(|e| e.0);
    let mut out = String::with_capacity(sql.len() + edits.len() * 8);
    let mut at = 0;
    for (start, end, text) in edits {
        // The derived tables of an UPDATE's FROM and a DELETE's USING are
        // read twice, in the list and with the rest of the statement: a name
        // qualified both times was cut out of the text past its own start.
        if start < at {
            continue;
        }
        out.push_str(&sql[at..start]);
        out.push_str(&text);
        at = end;
    }
    out.push_str(&sql[at..]);
    Some(out)
}

/// The names of the columns the SELECT at `sql[start..end]` puts out, `*`
/// read as the columns of its relations; `None` where they are not all known.
pub(super) fn output_columns(sql: &str, start: usize, end: usize, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<Vec<String>> {
    let mut edits = Vec::new();
    Ctx { sql, columns_of, edits: &mut edits, ctes: Vec::new(), within_stars: 0, own: None }.output_of(start, end, &[])
}

/// Each query of the `WITH` clause `sql` begins with, and its columns where
/// they are known.
pub(super) fn with_columns(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Vec<(String, Option<Vec<String>>)> {
    let head = sql.trim_start();
    if !starts_word(head, "WITH") {
        return Vec::new();
    }
    let mut edits = Vec::new();
    let mut ctx = Ctx { sql, columns_of, edits: &mut edits, ctes: Vec::new(), within_stars: 0, own: None };
    match ctx.with_statement(sql.len() - head.len()) {
        Some(()) => ctx.ctes,
        None => Vec::new(),
    }
}

/// How many columns the query at `sql[start..end]` puts out, whatever they
/// are called; `None` where a `*` among them is over what is not known.
pub(super) fn output_width(sql: &str, start: usize, end: usize, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<usize> {
    let body = &sql[start..end];
    let body = match is_a_set_operation(body) {
        true => {
            let &(a, b) = crate::core::rql::executor::set_op_branch_spans(body).first()?;
            &body[a..b]
        }
        false => body,
    };
    if starts_word(body, "VALUES") {
        let row = body.trim_start()["VALUES".len()..].trim_start();
        let close = row.starts_with('(').then(|| matching_close(row, 0)).flatten()?;
        return Some(split_top_level(&row[1..close], b',').len());
    }
    if !starts_word(body, "SELECT") {
        return None;
    }
    let list_at = body.len() - body.trim_start().len() + "SELECT".len();
    let list_end = std::iter::once("FROM").chain(AFTER_FROM.iter().copied()).filter_map(|kw| find_keyword(body, kw, list_at)).min();
    let items = split_top_level(&body[list_at..list_end.unwrap_or(body.len())], b',');
    // (`SELECT` alone, of no column, is left to the parser.)
    if items.iter().any(|item| item.trim().is_empty()) {
        return None;
    }
    match items.iter().any(|item| item.trim_end().ends_with('*')) {
        true => output_columns(sql, start, end, columns_of).map(|columns| columns.len()),
        false => Some(items.len()),
    }
}

/// The columns of the call `text` of a function that gives rows, under the
/// name `alias`; `None` for one not known here. `listed` is whether a column
/// list follows: without one, the second array of `unnest(a, b)` is
/// `unnest_1`, as `rql::table_functions` names it.
fn function_columns(text: &str, open: usize, alias: &str, listed: bool) -> Option<Vec<String>> {
    // One column, which goes by the relation's name.
    const NAMED: &[&str] =
        &["generate_series", "generate_subscripts", "unnest", "regexp_split_to_table", "string_to_table", "json_object_keys", "jsonb_object_keys"];
    const VALUE: &[&str] = &["json_array_elements", "jsonb_array_elements", "json_array_elements_text", "jsonb_array_elements_text"];
    const EACH: &[&str] = &["json_each", "jsonb_each", "json_each_text", "jsonb_each_text"];
    let name = text[..open].trim().to_ascii_lowercase();
    let is = |names: &[&str]| names.contains(&name.as_str());
    if is(NAMED) {
        let arrays = if name == "unnest" { split_top_level(&text[open + 1..matching_close(text, open)?], b',').len() } else { 1 };
        if arrays > 1 {
            let named = |n: usize| if n == 0 || listed { name.clone() } else { format!("{name}_{n}") };
            return Some((0..arrays).map(named).collect());
        }
        return Some(vec![folded(alias)]);
    }
    if is(VALUE) {
        return Some(vec!["value".to_string()]);
    }
    is(EACH).then(|| vec!["key".to_string(), "value".to_string()])
}

/// [`without_only`] over `database`'s partitioned tables, for the pass that
/// writes a partitioned table's partitions in its place: run first, that
/// pass left `ONLY` before them and their rows were read.
pub(crate) fn only_of_a_parent(database: &crate::core::database::Database, sql: &str) -> Option<String> {
    without_only(sql, &|name: &str| database.declared_partitions.contains(name))
}

/// [`qualify`] over `database`'s tables, after their alias column lists
/// (`FROM t AS x(a, b)`, `rql::table_column_lists`) are written out: both
/// need the schema, and the derived table a list becomes has the columns
/// a subquery may name. `None` when neither changes `sql`.
pub(crate) fn qualify_in(database: &crate::core::database::Database, sql: &str) -> Option<String> {
    // A partitioned table's own rows are none: `ONLY` of one reads no row.
    let whole = only_of_a_parent(database, sql);
    let sql = whole.as_deref().unwrap_or(sql);
    let listed = crate::core::rql::table_column_lists::rewrite_in(database, sql);
    let sql_now = listed.as_deref().unwrap_or(sql);
    qualify_columns_in(database, sql_now).or(listed).or(whole)
}

/// `FROM ONLY t`, `JOIN ONLY (t)`, as `t`: only a partitioned table
/// (`has_children`) has rows that are not its own. A dump tool reads every
/// table so, and `ONLY` was taken for the table's name. A partitioned table
/// holds none itself: its columns with no row. `None` when there is no
/// `ONLY`; an UPDATE's and a DELETE's target is left as it was.
fn without_only(sql: &str, has_children: &dyn Fn(&str) -> bool) -> Option<String> {
    use crate::core::rql::lock_set::{is_kw, relation_span_at, skip_alias, tokens_spanned, Tok};
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"only") {
        return None;
    }
    let (toks, spans) = tokens_spanned(sql);
    // `TRUNCATE a, ONLY b` and `LOCK a, ONLY b` read their own
    // (`rql::truncate`, `rql::row_lock`).
    if toks.first().is_some_and(|t| is_kw(t, "TRUNCATE") || is_kw(t, "LOCK")) {
        return None;
    }
    let mut cuts: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    for i in 1..toks.len() {
        let after = is_kw(&toks[i - 1], "JOIN")
            || toks[i - 1] == Tok::Punct(',')
            || is_kw(&toks[i - 1], "FROM") && !(i > 1 && is_kw(&toks[i - 2], "DELETE"));
        if !(is_kw(&toks[i], "ONLY") && after) {
            continue;
        }
        let paren = toks.get(i + 1) == Some(&Tok::Punct('('));
        let Some((name, first, next)) = relation_span_at(&toks, if paren { i + 2 } else { i + 1 }) else { continue };
        if paren && toks.get(next) != Some(&Tok::Punct(')')) {
            continue;
        }
        if has_children(&name) {
            let written = &sql[spans[first].start..spans[next - 1].end];
            let past = if paren { next + 1 } else { next };
            let alias = if skip_alias(&toks, past) == past { format!(" {}", crate::core::rql::ctas::quote_ident(&name)) } else { String::new() };
            cuts.push((spans[i].start..spans[past - 1].end, format!("(SELECT * FROM {written} WHERE 1 = 0){alias}")));
            continue;
        }
        cuts.push((spans[i].start..spans[first].start, String::new()));
        if paren {
            cuts.push((spans[next].clone(), String::new()));
        }
    }
    if cuts.is_empty() {
        return None;
    }
    let mut out = String::with_capacity(sql.len());
    let mut at = 0;
    for (cut, text) in cuts {
        out.push_str(&sql[at..cut.start]);
        out.push_str(&text);
        at = cut.end;
    }
    out.push_str(&sql[at..]);
    Some(out)
}

pub(super) fn qualify_columns_in(database: &crate::core::database::Database, sql: &str) -> Option<String> {
    qualify(sql, &|name: &str| {
        database
            .schema_view(name)
            .map(|view| {
                view.schema()
                    .fields
                    .iter()
                    .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                    .map(|f| f.name.clone())
                    .collect()
            })
    })
}

fn starts_word(text: &str, word: &str) -> bool {
    let t = text.trim_start();
    t.len() >= word.len()
        && t.as_bytes()[..word.len()].eq_ignore_ascii_case(word.as_bytes())
        && t.as_bytes().get(word.len()).is_none_or(|b| !is_identifier_byte(*b))
}

/// An identifier as PostgreSQL folds it: a quoted one as written, a bare one
/// lowercase.
fn folded(name: &str) -> String {
    let name = name.trim();
    match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None => name.to_ascii_lowercase(),
    }
}

/// Whether the name at `start` follows an operand with no operator
/// between them, which only an alias written without `AS` does
/// (`max(total) id`, `x::int id`).
pub(super) fn is_bare_alias(sql: &str, start: usize) -> bool {
    const OPERAND_ENDS: &[&str] = &[
        "BIGINT", "BOOLEAN", "BYTEA", "CHAR", "CHARACTER", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP",
        "CURRENT_USER", "DATE", "DECIMAL", "END", "FALSE", "FLOAT", "INT", "INTEGER", "INTERVAL", "JSON", "JSONB",
        "LOCALTIME", "LOCALTIMESTAMP", "NULL", "NUMERIC", "PRECISION", "REAL", "SESSION_USER", "SMALLINT", "TEXT",
        "TIMESTAMP", "TIMESTAMPTZ", "TRUE", "UUID", "VARCHAR", "VARYING",
    ];
    // Words an operand follows that `KEYWORDS` does not hold.
    const OPERATORS: &[&str] = &["OVERLAPS", "PLACING", "VARIADIC"];
    let before = sql[..start].trim_end();
    // `= -- a note` and the name on the next line: what stands before it
    // cannot be told from the note's words.
    if before.rsplit(['\n', '\r']).next().is_some_and(|line| line.contains("--")) {
        return false;
    }
    let word_before = |text: &str| {
        let from = text.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
        text.get(from..).unwrap_or("").to_ascii_uppercase()
    };
    match before.as_bytes().last() {
        Some(b']' | b'"' | b'\'') => true,
        Some(b')') => {
            // `DISTINCT ON (a) b` and `a OPERATOR(pg_catalog.+) b` go on
            // with an operand.
            let mut depth = 0usize;
            let open = before.bytes().rposition(|b| {
                match b {
                    b')' => depth += 1,
                    b'(' => depth -= 1,
                    _ => {}
                }
                depth == 0
            });
            open.is_none_or(|open| !matches!(word_before(before[..open].trim_end()).as_str(), "ON" | "OPERATOR"))
        }
        Some(b) if is_identifier_byte(*b) => {
            let word = word_before(before);
            OPERAND_ENDS.contains(&word.as_str()) || !KEYWORDS.contains(&word.as_str()) && !OPERATORS.contains(&word.as_str())
        }
        _ => false,
    }
}

/// The names a select list gives its columns, `None` when one is not known
/// (`*`, `t.*`, an expression PostgreSQL would name by a cast).
fn output_names(list: &str) -> Option<Vec<String>> {
    Some(select_items(list)?.into_iter().map(|(name, _)| name).collect())
}

/// Each item of a select list as its output name (as [`output_names`]) and
/// its expression without the alias; `None` when a name is not known.
pub(crate) fn select_items(list: &str) -> Option<Vec<(String, String)>> {
    let mut list = list.trim();
    for word in ["DISTINCT", "ALL"] {
        if starts_word(list, word) {
            list = list[word.len()..].trim_start();
            if word == "DISTINCT" && starts_word(list, "ON") {
                let open = list.find('(')?;
                list = list[matching_close(list, open)? + 1..].trim_start();
            }
        }
    }
    let mut names = Vec::new();
    for item in split_top_level(list, b',') {
        let item = item.trim();
        if item == "*" || item.ends_with(".*") {
            return None;
        }
        // `expr AS name`, or `expr name` after a closing parenthesis or a
        // column: the last top-level `AS`, or a trailing bare word.
        let mut alias_at = None;
        let mut from = 0;
        while let Some(p) = find_keyword(item, "AS", from) {
            alias_at = Some(p);
            from = p + 2;
        }
        if let Some(p) = alias_at {
            names.push((folded(&item[p + 2..]), item[..p].trim().to_string()));
            continue;
        }
        let chain = item.split('.').all(|seg| {
            let seg = seg.trim();
            !seg.is_empty()
                && (seg.starts_with('"') && seg.ends_with('"') && seg.len() >= 2
                    || seg.bytes().all(is_identifier_byte) && !seg.as_bytes()[0].is_ascii_digit())
        });
        if chain {
            names.push((folded(item.rsplit('.').next().unwrap_or(item)), item.to_string()));
            continue;
        }
        // An alias without `AS`: of `max(total) id` the name was `max`.
        let word_at = match item.strip_suffix('"') {
            Some(head) => head.rfind('"').unwrap_or(item.len()),
            None => item.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1),
        };
        let word = &item[word_at..];
        if !word.is_empty() && !KEYWORDS.iter().any(|k| word.eq_ignore_ascii_case(k)) && is_bare_alias(item, word_at) {
            names.push((folded(word), item[..word_at].trim().to_string()));
            continue;
        }
        if item.contains("::") {
            return None;
        }
        // `count(*)` is named `count`, a CASE `case`, anything else
        // `?column?`.
        // A slice, not bytes made chars: each byte of a multi-byte letter
        // became a two-byte char, and `word.len()` overran `item`.
        let word = &item[..item.bytes().take_while(|b| is_identifier_byte(*b)).count()];
        let rest = item[word.len()..].trim_start();
        let name = if !word.is_empty() && rest.starts_with('(') {
            word.to_ascii_lowercase()
        } else if word.eq_ignore_ascii_case("CASE") {
            "case".to_string()
        } else {
            "?column?".to_string()
        };
        names.push((name, item.to_string()));
    }
    Some(names)
}

struct Ctx<'a, 'e> {
    sql: &'a str,
    columns_of: &'a dyn Fn(&str) -> Option<Vec<String>>,
    edits: &'e mut Vec<(usize, usize, String)>,
    /// The `WITH` clause's queries so far, and their columns where known.
    ctes: Vec<(String, Option<Vec<String>>)>,
    /// How many `*` are being read within each other ([`Ctx::output_of`]).
    within_stars: u8,
    /// Where a query's conditions name its own columns too, the names left as
    /// they are ([`qualify_conditions_in`]).
    own: Option<&'a [String]>,
}

/// `*` within `*` read this deep and no deeper: each level reads its query
/// once more.
const MOST_STARS: u8 = 3;

impl Ctx<'_, '_> {
    /// The SELECT at `sql[start..end]` (from its `SELECT`), whose enclosing
    /// levels are `outers`, nearest last. In a `lateral` body, and in one
    /// with no `FROM`, the select list does not see its own output names, so
    /// that `(SELECT v)` reads the outer `v`; only `GROUP BY` and `ORDER BY`
    /// do.
    fn query(&mut self, start: usize, end: usize, outers: &[&Scope], lateral: bool) {
        crate::core::stack_limit::must();
        let sql = self.sql;
        let body = &sql[start..end];
        // Each branch of a set operation is a level of its own. (An `ORDER BY`
        // after the last one reads the output's names.)
        if is_a_set_operation(body) {
            for (a, b) in crate::core::rql::executor::set_op_branch_spans(body) {
                let branch = &body[a..b];
                if starts_word(branch, "SELECT") {
                    self.query(start + a, start + b, outers, lateral);
                }
            }
            return;
        }
        let select_list_at = start + body.len() - body.trim_start().len() + "SELECT".len();
        let Some(from) = find_keyword(body, "FROM", 0) else {
            let list_end = AFTER_FROM
                .iter()
                .filter_map(|kw| find_keyword(body, kw, select_list_at - start))
                .min()
                .map_or(end, |p| start + p);
            let mut scope = Scope { relations: Vec::new(), complete: true, own: Vec::new() };
            self.walk(select_list_at, list_end, &scope, outers);
            scope.own = output_names(&self.sql[select_list_at..list_end]).unwrap_or_default();
            self.walk(list_end, end, &scope, outers);
            return;
        };
        // (What is written while a `*` is read is dropped.)
        if !outers.is_empty() && self.within_stars == 0 {
            self.name_a_star(select_list_at, start + from, start, end, outers);
        }
        let from_end = AFTER_FROM.iter().filter_map(|kw| find_keyword(body, kw, from + 4)).min().unwrap_or(body.len());
        let mut scope = self.from_scope(start + from + 4, start + from_end, outers);
        let own = output_names(&self.sql[select_list_at..start + from]).unwrap_or_default();
        if !lateral {
            scope.own = own;
            self.walk(select_list_at, start + from, &scope, outers);
            self.conditions(start + from_end, end, &scope, outers);
            return;
        }
        let own_at = ["GROUP", "ORDER"].iter().filter_map(|kw| find_keyword(body, kw, from_end)).min().unwrap_or(body.len());
        self.walk(select_list_at, start + from, &scope, outers);
        self.conditions(start + from_end, start + own_at, &scope, outers);
        scope.own = own;
        self.walk(start + own_at, end, &scope, outers);
    }

    /// `(SELECT l.* FROM (SELECT max(v) FROM …) l)`: the star of a subquery's
    /// select list at `sql[at..to]` as the one column it is, by which the
    /// passes that read a subquery's value name it.
    fn name_a_star(&mut self, at: usize, to: usize, start: usize, end: usize, outers: &[&Scope]) {
        let list = &self.sql[at..to];
        let item = list.trim();
        let Some(of) = item.strip_suffix('*') else { return };
        if !(of.is_empty() || of.ends_with('.') && of[..of.len() - 1].bytes().all(|b| is_identifier_byte(b) || b == b'"')) {
            return;
        }
        if let Some([name]) = self.output_of(start, end, outers).as_deref()
            && name != "?column?"
        {
            let at = at + (list.len() - list.trim_start().len());
            let named = format!("{of}{}", crate::core::rql::views::quote_ident(name));
            self.edits.push((at, at + item.len(), named));
        }
    }

    /// [`Ctx::walk`] of what follows a `FROM` list. With [`Ctx::own`], the
    /// `WHERE` is read as a query of its own inside this one, whose columns
    /// are outer ones there.
    fn conditions(&mut self, start: usize, end: usize, scope: &Scope, outers: &[&Scope]) {
        let text = &self.sql[start..end];
        if self.own.is_none() || !starts_word(text, "WHERE") {
            return self.walk(start, end, scope, outers);
        }
        let past = AFTER_FROM[1..].iter().filter_map(|kw| find_keyword(text, kw, "WHERE".len())).min().unwrap_or(text.len());
        let inside = Scope { relations: Vec::new(), complete: true, own: Vec::new() };
        let mut levels = outers.to_vec();
        levels.push(scope);
        self.walk(start, start + past, &inside, &levels);
        self.walk(start + past, end, scope, outers);
    }

    /// `WITH a [(…)] AS (…), … <statement>`: each query of the clause, which
    /// reads those before it, and the statement, which reads them all. `None`
    /// when the clause is not whole.
    fn with_statement(&mut self, start: usize) -> Option<()> {
        let sql = self.sql;
        let past = |at: usize| at + (sql[at..].len() - sql[at..].trim_start().len());
        let mut at = past(start + "WITH".len());
        let recursive = starts_word(&sql[at..], "RECURSIVE");
        if recursive {
            at = past(at + "RECURSIVE".len());
        }
        loop {
            let length = match sql.as_bytes().get(at)? {
                b'"' => crate::core::sql_scan::quoted_end(sql.as_bytes(), at, b'"') - at,
                _ => sql.as_bytes()[at..].iter().take_while(|b| is_identifier_byte(**b)).count(),
            };
            if length == 0 {
                return None;
            }
            let name = folded(&sql[at..at + length]);
            at = past(at + length);
            let mut listed = Vec::new();
            if sql[at..].starts_with('(') {
                let close = matching_close(sql, at)?;
                listed = split_top_level(&sql[at + 1..close], b',').iter().map(|c| folded(c)).collect();
                at = past(close + 1);
            }
            for word in ["AS", "NOT", "MATERIALIZED"] {
                if starts_word(&sql[at..], word) {
                    at = past(at + word.len());
                }
            }
            if !sql[at..].starts_with('(') {
                return None;
            }
            let close = matching_close(sql, at)?;
            if recursive {
                self.ctes.push((name.clone(), None));
            }
            let body_at = past(at + 1);
            let mut columns = None;
            if body_at < close && starts_word(&sql[body_at..close], "SELECT") {
                self.query(body_at, close, &[], false);
                columns = self.output_of(body_at, close, &[]);
            } else if starts_word(&sql[body_at..close], "VALUES") {
                let row = past(body_at + "VALUES".len());
                let end = matching_close(sql, row).filter(|_| sql[row..].starts_with('('));
                columns = end.map(|end| (1..=split_top_level(&sql[row + 1..end], b',').len()).map(|n| format!("column{n}")).collect());
            }
            if recursive {
                self.ctes.pop();
            }
            let columns = columns.filter(|c| listed.len() <= c.len()).map(|mut c| {
                c.splice(..listed.len(), listed);
                c
            });
            self.ctes.push((name, columns));
            at = past(close + 1);
            if !sql[at..].starts_with(',') {
                break;
            }
            at = past(at + 1);
        }
        let rest = &sql[at..];
        if starts_word(rest, "SELECT") {
            self.query(at, sql.len(), &[], false);
        } else if (starts_word(rest, "UPDATE") || starts_word(rest, "DELETE"))
            // The target is the table, whatever the clause names so.
            && self.ctes.iter().all(|(name, _)| (self.columns_of)(name).is_none())
        {
            self.write_statement(at);
        }
        Some(())
    }

    /// The names of the columns the SELECT at `sql[start..end]` puts out,
    /// `*` read as the columns of its relations.
    fn output_of(&mut self, start: usize, end: usize, outers: &[&Scope]) -> Option<Vec<String>> {
        let sql = self.sql;
        let body = &sql[start..end];
        let first = ["UNION", "INTERSECT", "EXCEPT"].iter().filter_map(|k| find_keyword(body, k, 0)).min().unwrap_or(body.len());
        let body = &body[..first];
        if let Some(names) = derived_output_names(body) {
            return Some(names);
        }
        let from = find_keyword(body, "FROM", 0)?;
        let mut list = body["SELECT".len()..from].trim();
        for word in ["DISTINCT", "ALL"] {
            if starts_word(list, word) {
                list = list[word.len()..].trim_start();
            }
        }
        let from_end = AFTER_FROM.iter().filter_map(|kw| find_keyword(body, kw, from + 4)).min().unwrap_or(body.len());
        let relations = &body[from + 4..from_end];
        // (A merged column is shown once.)
        if starts_word(list, "ON") || ["USING", "NATURAL"].iter().any(|k| find_keyword(relations, k, 0).is_some()) {
            return None;
        }
        if self.within_stars >= MOST_STARS {
            return None;
        }
        self.within_stars += 1;
        let edited = self.edits.len();
        let scope = self.from_scope(start + from + 4, start + from_end, outers);
        // Its names were qualified when the query itself was read.
        self.edits.truncate(edited);
        self.within_stars -= 1;
        if !scope.complete {
            return None;
        }
        let mut names = Vec::new();
        for item in split_top_level(list, b',') {
            let item = item.trim();
            if item == "*" {
                names.extend(scope.relations.iter().flat_map(|r| r.columns.iter().cloned()));
            } else if let Some(of) = item.strip_suffix(".*") {
                let mut same = scope.relations.iter().filter(|r| folded(&r.qualifier) == folded(of));
                names.extend(same.next()?.columns.iter().cloned());
            } else {
                names.extend(output_names(item)?);
            }
        }
        Some(names)
    }

    /// `UPDATE t … SET … [FROM …] WHERE …`, `DELETE FROM t [USING …] WHERE
    /// …`: the target and the other relations are the level the subqueries
    /// in `SET`, `WHERE` and `RETURNING` correlate with.
    fn write_statement(&mut self, start: usize) {
        let sql = self.sql;
        let body = &sql[start..];
        let (target_at, target_end, list_kw, rest_at) = if starts_word(body, "UPDATE") {
            let Some(set) = find_keyword(body, "SET", 0) else { return };
            (start + 6, start + set, "FROM", start + set)
        } else {
            let Some(from) = find_keyword(body, "FROM", 0) else { return };
            let end = ["USING", "WHERE", "RETURNING"]
                .iter()
                .filter_map(|kw| find_keyword(body, kw, from + 4))
                .min()
                .unwrap_or(body.len());
            (start + from + 4, start + end, "USING", start + end)
        };
        let mut scope = self.from_scope(target_at, target_end, &[]);
        let rest = &sql[rest_at..];
        if let Some(list) = find_keyword(rest, list_kw, 0) {
            let list_end = ["WHERE", "RETURNING"]
                .iter()
                .filter_map(|kw| find_keyword(rest, kw, list + list_kw.len()))
                .min()
                .unwrap_or(rest.len());
            let more = self.from_scope(rest_at + list + list_kw.len(), rest_at + list_end, &[]);
            scope.complete &= more.complete;
            scope.relations.extend(more.relations);
        }
        self.walk(rest_at, sql.len(), &scope, &[]);
    }

    /// The relations of the `FROM` list at `sql[start..end]`. A derived
    /// table's own subqueries are resolved against `outers`, the levels
    /// around the one this list belongs to; a `LATERAL` one's also against
    /// the relations of the list before it.
    fn from_scope(&mut self, start: usize, end: usize, outers: &[&Scope]) -> Scope {
        let sql = self.sql;
        let mut scope = Scope { relations: Vec::new(), complete: true, own: Vec::new() };
        let list = &sql[start..end];
        for piece in split_top_level(list, b',') {
            let piece_at = start + (piece.as_ptr() as usize - list.as_ptr() as usize);
            // Each relation of `a JOIN b ON … JOIN c USING (…)`.
            let mut at = 0;
            loop {
                let next = find_keyword(piece, "JOIN", at);
                let chunk_end = next.unwrap_or(piece.len());
                let mut chunk = &piece[at..chunk_end];
                for kw in ["ON", "USING"] {
                    if let Some(p) = find_keyword(chunk, kw, 0) {
                        chunk = &chunk[..p];
                    }
                }
                let chunk_at = piece_at + at;
                match self.relation(chunk, chunk_at, outers, &scope) {
                    Some(r) => scope.relations.push(r),
                    None => scope.complete = false,
                }
                match next {
                    Some(p) => at = p + 4,
                    None => break,
                }
            }
        }
        scope
    }

    /// One relation of a `FROM` list (`t`, `s.t AS x`, `(SELECT …) d`),
    /// `None` when its columns cannot be known. `before` holds the relations
    /// of the list before this one, which a `LATERAL` one reads.
    fn relation(&mut self, chunk: &str, chunk_at: usize, outers: &[&Scope], before: &Scope) -> Option<Relation> {
        // Join words before the relation, and those of the next join after it.
        const JOIN_WORDS: &[&str] = &["LEFT", "RIGHT", "FULL", "INNER", "OUTER", "CROSS", "NATURAL"];
        let mut text = chunk.trim_start();
        let mut text_at = chunk_at + (chunk.len() - text.len());
        while let Some(w) = JOIN_WORDS.iter().find(|w| starts_word(text, w)) {
            let rest = text[w.len()..].trim_start();
            text_at += text.len() - rest.len();
            text = rest;
        }
        let mut text = text.trim_end();
        while let Some(w) = JOIN_WORDS.iter().find(|w| {
            text.len() > w.len()
                && text.as_bytes()[text.len() - w.len()..].eq_ignore_ascii_case(w.as_bytes())
                && !is_identifier_byte(text.as_bytes()[text.len() - w.len() - 1])
        }) {
            text = text[..text.len() - w.len()].trim_end();
        }
        let lateral = starts_word(text, "LATERAL");
        if lateral {
            let rest = text["LATERAL".len()..].trim_start();
            text_at += text.len() - rest.len();
            text = rest;
        }
        if starts_word(text, "ONLY") {
            let rest = text[4..].trim_start();
            text_at += text.len() - rest.len();
            text = rest;
        }
        let (columns, after) = if text.starts_with('(') {
            let close = matching_close(text, 0)?;
            let inner = text[1..close].trim();
            // A `VALUES` list's `column1`, …; one with queries in it is left.
            if starts_word(inner, "VALUES") && !crate::core::sql_scan::contains_ignore_ascii_case(inner, b"select") {
                let row = inner["VALUES".len()..].trim_start();
                let end = if row.starts_with('(') { matching_close(row, 0)? } else { return None };
                let names = (1..=split_top_level(&row[1..end], b',').len()).map(|n| format!("column{n}")).collect();
                let after = &text[close + 1..];
                return self.aliased(Some(names), after, &alias_of(after)?);
            }
            if !starts_word(inner, "SELECT") {
                return None;
            }
            let inner_at = text_at + 1 + (text[1..close].len() - text[1..close].trim_start().len());
            if lateral {
                let mut levels = outers.to_vec();
                levels.push(before);
                self.query(inner_at, inner_at + inner.len(), &levels, true);
                self.name_outer_items(inner, inner_at, &levels, &[]);
            } else {
                self.query(inner_at, inner_at + inner.len(), outers, false);
            }
            let names = self.output_of(inner_at, inner_at + inner.len(), outers);
            // (`UNION ALL (SELECT id UNION SELECT 3)`, a derived table by now.)
            if !lateral && let Some(names) = &names {
                let twice: Vec<String> = (1..names.len()).filter(|&i| names[..i].contains(&names[i])).map(|i| names[i].clone()).collect();
                self.name_outer_items(inner, inner_at, outers, &twice);
            }
            (names, &text[close + 1..])
        } else {
            // A name, `schema.name`, quoted or not; a call is a function.
            let bytes = text.as_bytes();
            let mut i = 0;
            loop {
                if bytes.get(i) == Some(&b'"') {
                    i = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                } else {
                    while i < bytes.len() && is_identifier_byte(bytes[i]) {
                        i += 1;
                    }
                }
                if bytes.get(i) == Some(&b'.') {
                    i += 1;
                } else {
                    break;
                }
            }
            if i == 0 || text[i..].trim_start().starts_with('(') {
                self.arguments(text, text_at, outers, before);
                if i == 0 {
                    return None;
                }
                let open = i + (text[i..].len() - text[i..].trim_start().len());
                let mut after = text[matching_close(text, open)? + 1..].trim_start();
                let numbered = starts_word(after, "WITH");
                if numbered {
                    after = after["WITH".len()..].trim_start();
                    if !starts_word(after, "ORDINALITY") {
                        return None;
                    }
                    after = after["ORDINALITY".len()..].trim_start();
                }
                let alias = alias_of(after).unwrap_or_else(|| text[..i].to_string());
                let mut columns = function_columns(text, open, &alias, after.ends_with(')'));
                if numbered && let Some(columns) = &mut columns {
                    columns.push("ordinality".to_string());
                }
                return self.aliased(columns, after, &alias);
            }
            // `ROWS FROM (f(), …)`.
            if starts_word(&text[i..], "FROM") {
                return None;
            }
            let name = &text[..i];
            let last = name.rsplit('.').next().unwrap_or(name);
            let cte = self.ctes.iter().rev().find(|(cte, _)| *cte == folded(name));
            let columns = match cte {
                Some((_, columns)) => columns.clone(),
                None => (self.columns_of)(&folded(last)),
            };
            return self.aliased(columns, &text[i..], last);
        };
        let alias = alias_of(after)?;
        self.aliased(columns, after, &alias)
    }

    /// Qualifies what the arguments of the function `text`, an item of a
    /// `FROM` list, read of the levels around its query. (What they read of
    /// the items before it is `lateral::qualify_outer_columns`'.) Not the
    /// names that `JSON_TABLE(… COLUMNS (id int …))` gives its own columns,
    /// nor those in a `ROWS FROM (f() AS (id int))`.
    fn arguments(&mut self, text: &str, text_at: usize, outers: &[&Scope], before: &Scope) {
        let Some(open) = text.find('(').filter(|_| !outers.is_empty() || self.own.is_some()) else { return };
        if text[..open].trim_end().contains(char::is_whitespace) {
            return;
        }
        if let Some(close) = matching_close(text, open) {
            let end = find_keyword(&text[..close], "COLUMNS", open + 1).unwrap_or(close);
            if self.own.is_some() {
                let inside = Scope { relations: Vec::new(), complete: true, own: Vec::new() };
                let mut levels = outers.to_vec();
                levels.push(before);
                return self.walk(text_at + open + 1, text_at + end, &inside, &levels);
            }
            self.walk(text_at + open + 1, text_at + end, before, outers);
        }
    }

    /// Names each item of a derived table's select list that is an outer
    /// column and nothing else (`(SELECT bs.v)`, and `(SELECT v)` as it was
    /// just qualified) by an alias: the column's value is put in its place
    /// before the body runs, and `l.v` was then no column of `l`. Not by a
    /// name in `twice`: a relation cannot have two columns of one name, and
    /// `(SELECT cu.id, o.id, o.total …) q` may be read for `q.total` alone.
    fn name_outer_items(&mut self, inner: &str, inner_at: usize, levels: &[&Scope], twice: &[String]) {
        crate::core::stack_limit::must();
        if levels.is_empty() {
            return;
        }
        // The first branch of a set operation names its columns.
        if is_a_set_operation(inner) {
            if let Some(&(a, b)) = crate::core::rql::executor::set_op_branch_spans(inner).first()
                && starts_word(&inner[a..b], "SELECT")
                && inner[a..b].starts_with(['S', 's'])
            {
                self.name_outer_items(&inner[a..b], inner_at + a, levels, twice);
            }
            return;
        }
        let mut list_at = "SELECT".len();
        // (`SELECT DISTINCT v` names it too.)
        for word in ["DISTINCT", "ALL"] {
            let rest = &inner[list_at..];
            if starts_word(rest, word) {
                list_at += rest.len() - rest.trim_start().len() + word.len();
                let rest = &inner[list_at..];
                if starts_word(rest, "ON")
                    && let Some(open) = rest.find('(')
                    && let Some(close) = matching_close(rest, open)
                {
                    list_at += close + 1;
                }
                break;
            }
        }
        let list_end = std::iter::once("FROM")
            .chain(AFTER_FROM.iter().copied())
            .filter_map(|kw| find_keyword(inner, kw, list_at))
            .min()
            .unwrap_or(inner.len());
        let read = super::lateral::items_before(inner, super::lateral::clause_end_of_from(inner));
        for item in split_top_level(&inner[list_at..list_end], b',') {
            let at = inner_at + (item.as_ptr() as usize - inner.as_ptr() as usize) + (item.len() - item.trim_start().len());
            let item = item.trim();
            let end = at + item.len();
            let plain = |name: &str| {
                name.bytes().next().is_some_and(|b| is_identifier_byte(b) && !b.is_ascii_digit()) && name.bytes().all(is_identifier_byte)
                    || name.len() > 2 && crate::core::sql_scan::quoted_end(name.as_bytes(), 0, b'"') == name.len() && name.starts_with('"')
            };
            let outer = match item.split_once('.') {
                Some((qualifier, column)) => {
                    plain(qualifier)
                        && plain(column)
                        && !read.iter().any(|(alias, _)| folded(alias) == folded(qualifier))
                        && levels.iter().any(|l| l.relations.iter().any(|r| folded(&r.qualifier) == folded(qualifier)))
                }
                None => plain(item) && self.edits.iter().any(|(s, e, _)| (*s, *e) == (at, end)),
            };
            // (A write's list is read twice.)
            if outer && !self.edits.iter().any(|(s, e, _)| (*s, *e) == (end, end)) {
                let name = item.split_once('.').map_or(item, |(_, column)| column);
                if !twice.contains(&folded(name)) {
                    self.edits.push((end, end, format!(" AS {name}")));
                }
            }
        }
    }

    /// The relation `after` names (`[AS] alias [(c1, c2)]`), whose columns
    /// are `columns` unless the list renames them; `default` when no alias.
    fn aliased(&self, columns: Option<Vec<String>>, after: &str, default: &str) -> Option<Relation> {
        let mut rest = after.trim_start();
        if starts_word(rest, "AS") {
            rest = rest[2..].trim_start();
        }
        let (qualifier, rest) = match alias_of(rest) {
            Some(alias) if !KEYWORDS.iter().any(|k| alias.eq_ignore_ascii_case(k)) => {
                let tail = rest[alias.len()..].trim_start();
                (alias, tail)
            }
            _ => (default.to_string(), rest),
        };
        let columns = if rest.starts_with('(') {
            let close = matching_close(rest, 0)?;
            let renamed: Vec<String> = split_top_level(&rest[1..close], b',').iter().map(|c| folded(c)).collect();
            let mut all = columns.unwrap_or_default();
            if renamed.len() > all.len() {
                return None;
            }
            all.splice(..renamed.len(), renamed);
            all
        } else {
            columns?
        };
        Some(Relation { qualifier, columns })
    }

    /// Walks `sql[start..end]`, a part of a query level `scope` reads, for
    /// its subqueries and, in a subquery, the outer columns it names.
    fn walk(&mut self, start: usize, end: usize, scope: &Scope, outers: &[&Scope]) {
        crate::core::stack_limit::must();
        let sql = self.sql;
        let bytes = sql.as_bytes();
        let mut i = start;
        while i < end {
            // A quoted name (`"roleSlug"`, n8n's migrations): an outer column
            // by its exact spelling, qualified as it is written.
            if bytes[i] == b'"' && !outers.is_empty() && (i == 0 || bytes[i - 1] != b'.') {
                let close = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                if close > i + 1 && close <= end {
                    if let Some(edit) = self.resolve_quoted(i, close, scope, outers) {
                        self.edits.push((i, close, edit));
                    }
                }
                i = close.max(i + 1);
                continue;
            }
            if let Some(next) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
                i = next.max(i + 1);
                continue;
            }
            if bytes[i] == b'(' {
                let inner = sql[i + 1..end].trim_start();
                if starts_word(inner, "SELECT") || starts_word(inner, "WITH") || starts_word(inner, "VALUES") {
                    let Some(close) = matching_close(sql, i) else { return };
                    if starts_word(inner, "SELECT") {
                        let inner_at = end - inner.len();
                        let mut nested: Vec<&Scope> = outers.to_vec();
                        nested.push(scope);
                        let edited = self.edits.len();
                        self.query(inner_at, close, &nested, false);
                        if scope.relations.len() > 1 && scope.complete {
                            let reads = self.edits.len() > edited || names_one_of(&sql[inner_at..close], &scope.relations);
                            if reads {
                                self.operand(start, i, scope);
                            }
                        }
                    }
                    i = close + 1;
                    continue;
                }
                i += 1;
                continue;
            }
            let starts = is_identifier_byte(bytes[i])
                && !bytes[i].is_ascii_digit()
                && (i == 0 || !(is_identifier_byte(bytes[i - 1]) || matches!(bytes[i - 1], b'.' | b'"' | b'$')));
            if !starts {
                i += 1;
                continue;
            }
            let mut j = i;
            while j < end && is_identifier_byte(bytes[j]) {
                j += 1;
            }
            if !outers.is_empty() {
                if let Some(edit) = self.resolve(i, j, scope, outers) {
                    self.edits.push((i, j, edit));
                }
            }
            i = j;
        }
    }

    /// The bare columns a correlated `IN`, `ANY` or `ALL` subquery opened at
    /// `open` is compared with, qualified: the test moves into the subquery
    /// (`executor::correlated_in_as_exists`), where the one relation of
    /// several that has the column is not told any more. All of them for
    /// certain, or none.
    fn operand(&mut self, level: usize, open: usize, scope: &Scope) {
        let sql = self.sql;
        let bytes = sql.as_bytes();
        let without = |text_end: usize, word: &str| -> Option<usize> {
            let text = sql[level..text_end].trim_end();
            let cut = text.len().checked_sub(word.len())?;
            let whole = text.get(cut..)?.eq_ignore_ascii_case(word) && (cut == 0 || !is_identifier_byte(text.as_bytes()[cut - 1]));
            whole.then(|| level + text[..cut].trim_end().len())
        };
        let end = match without(open, "IN") {
            Some(at) => without(at, "NOT").unwrap_or(at),
            None => {
                let Some(at) = ["ANY", "SOME", "ALL"].iter().find_map(|w| without(open, w)) else { return };
                let operand = sql[level..at].trim_end_matches(['=', '<', '>', '!']);
                if level + operand.len() == at {
                    return;
                }
                level + operand.trim_end().len()
            }
        };
        let Some(start) = crate::core::sql_scan::operand_start(sql, end).filter(|at| *at >= level) else { return };
        let mut found: Vec<(usize, usize, String)> = Vec::new();
        let mut i = start;
        while i < end {
            if bytes[i] != b'"' && let Some(next) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
                i = next.max(i + 1);
                continue;
            }
            // A subquery's names are its own.
            if bytes[i] == b'(' && ["SELECT", "WITH", "VALUES"].iter().any(|w| starts_word(&sql[i + 1..end], w)) {
                return;
            }
            if !(bytes[i] == b'"' || is_identifier_byte(bytes[i])) {
                i += 1;
                continue;
            }
            let at = i;
            if bytes[i] == b'"' {
                i = crate::core::sql_scan::quoted_end(bytes, i, b'"').max(i + 1);
            } else {
                i += bytes[i..end].iter().take_while(|b| is_identifier_byte(**b)).count();
            }
            let word = &sql[at..i.min(end)];
            let before = sql[level..at].trim_end();
            let after = sql[i.min(end)..end].trim_start();
            if bytes[at].is_ascii_digit()
                || before.ends_with('.')
                || before.ends_with("::")
                || before.ends_with('$')
                || after.starts_with(['.', '(', '\''])
                || KEYWORDS.iter().any(|k| word.eq_ignore_ascii_case(k))
            {
                continue;
            }
            let name = folded(word);
            let holding: Vec<&Relation> = scope.relations.iter().filter(|r| r.columns.iter().any(|c| *c == name)).collect();
            let [only] = holding.as_slice() else { return };
            found.push((at, i, format!("{}.{word}", only.qualifier)));
        }
        self.edits.extend(found);
    }

    /// `sql[start..end]`, a quoted name, qualified when it is an outer
    /// level's column for certain: matched as written, case and all.
    fn resolve_quoted(&self, start: usize, end: usize, scope: &Scope, outers: &[&Scope]) -> Option<String> {
        let sql = self.sql;
        let quoted = &sql[start..end];
        let after = sql[end..].trim_start();
        if after.starts_with('.') || after.starts_with('(') {
            return None;
        }
        let before = sql[..start].trim_end();
        let previous: String = before.bytes().rev().take_while(|b| is_identifier_byte(*b)).collect::<Vec<u8>>().into_iter().rev().map(|b| b as char).collect();
        if ["AS", "OVER", "WINDOW", "FROM", "JOIN", "UPDATE", "INTO", "TABLE"].iter().any(|k| previous.eq_ignore_ascii_case(k)) {
            return None;
        }
        let name = folded(quoted);
        if scope.has(&name) || !scope.complete || self.own.is_some_and(|but| but.contains(&name)) {
            return None;
        }
        for outer in outers.iter().rev() {
            let holding: Vec<&Relation> = outer.relations.iter().filter(|r| r.columns.iter().any(|c| *c == name)).collect();
            match holding.len() {
                0 if outer.complete => continue,
                1 if is_bare_alias(sql, start) => return None,
                1 => return Some(format!("{}.{}", holding[0].qualifier, quoted)),
                _ => return None,
            }
        }
        None
    }

    /// `sql[start..end]`, a name read where `scope` is, qualified when it is
    /// an outer level's column for certain.
    fn resolve(&self, start: usize, end: usize, scope: &Scope, outers: &[&Scope]) -> Option<String> {
        let sql = self.sql;
        let word = &sql[start..end];
        if KEYWORDS.iter().any(|k| word.eq_ignore_ascii_case(k)) {
            return None;
        }
        let after = sql[end..].trim_start();
        // Qualified (`t.x`), a call, a typed literal (`date '…'`), a named
        // argument.
        if after.starts_with('.') || after.starts_with('(') || after.starts_with('\'') || after.starts_with("=>") || after.starts_with(":=") {
            return None;
        }
        let before = sql[..start].trim_end();
        if before.ends_with('.') || before.ends_with("::") || before.ends_with('\'') {
            return None;
        }
        let previous: String = before.bytes().rev().take_while(|b| is_identifier_byte(*b)).collect::<Vec<u8>>().into_iter().rev().map(|b| b as char).collect();
        if ["AS", "OVER", "WINDOW"].iter().any(|k| previous.eq_ignore_ascii_case(k)) {
            return None;
        }
        if let Some(call) = before.strip_suffix('(') {
            let name: String = call.trim_end().bytes().rev().take_while(|b| is_identifier_byte(*b)).collect::<Vec<u8>>().into_iter().rev().map(|b| b as char).collect();
            if name.eq_ignore_ascii_case("EXTRACT") {
                return None;
            }
        }
        let name = word.to_ascii_lowercase();
        if scope.has(&name) || !scope.complete || self.own.is_some_and(|but| but.contains(&name)) {
            return None;
        }
        for outer in outers.iter().rev() {
            let holding: Vec<&Relation> = outer.relations.iter().filter(|r| r.columns.iter().any(|c| *c == name)).collect();
            match holding.len() {
                0 if outer.complete => continue,
                1 if is_bare_alias(sql, start) => return None,
                1 => return Some(format!("{}.{}", holding[0].qualifier, word)),
                _ => return None,
            }
        }
        None
    }
}

fn is_a_set_operation(query: &str) -> bool {
    ["UNION", "INTERSECT", "EXCEPT"].iter().any(|k| find_keyword(query, k, 0).is_some())
}

/// Whether `text` qualifies a name by one of `relations`.
fn names_one_of(text: &str, relations: &[Relation]) -> bool {
    relations.iter().any(|r| crate::core::sql_scan::contains_ignore_ascii_case(text, format!("{}.", r.qualifier).as_bytes()))
}

/// The alias a relation's text starts with: a bare word or a quoted name.
fn alias_of(text: &str) -> Option<String> {
    let text = text.trim_start();
    let text = if starts_word(text, "AS") { text[2..].trim_start() } else { text };
    let bytes = text.as_bytes();
    if bytes.first() == Some(&b'"') {
        let end = crate::core::sql_scan::quoted_end(bytes, 0, b'"');
        return Some(text[..end].to_string());
    }
    let n = bytes.iter().take_while(|b| is_identifier_byte(**b)).count();
    (n > 0 && !bytes[0].is_ascii_digit()).then(|| text[..n].to_string())
}

/// A derived table's column names, from its select list.
fn derived_output_names(inner: &str) -> Option<Vec<String>> {
    crate::core::stack_limit::must();
    // The first branch of a set operation names its columns.
    if is_a_set_operation(inner) {
        let &(a, b) = crate::core::rql::executor::set_op_branch_spans(inner).first()?;
        return if starts_word(&inner[a..b], "SELECT") { derived_output_names(&inner[a..b]) } else { None };
    }
    let list_at = inner.len() - inner.trim_start().len() + "SELECT".len();
    let list_end = find_keyword(inner, "FROM", 0).unwrap_or(inner.len());
    let list_end = AFTER_FROM.iter().filter_map(|kw| find_keyword(&inner[..list_end], kw, list_at)).min().unwrap_or(list_end);
    output_names(&inner[list_at..list_end])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(sql: &str) -> Option<String> {
        let columns = |table: &str| -> Option<Vec<String>> {
            let cols: &[&str] = match table {
                "cu" => &["id", "name"],
                "ord" => &["oid", "customer_id", "total", "name"],
                "item" => &["oid", "sku"],
                "other" => &["id", "x"],
                _ => return None,
            };
            Some(cols.iter().map(|c| c.to_string()).collect())
        };
        qualify(sql, &columns)
    }

    /// Mutation caught: a partitioned table's `ONLY` dropped (its rows would
    /// appear), a write's target or a `FETCH … ONLY` cut.
    #[test]
    fn only_before_a_plain_table_says_nothing() {
        let cut = |sql: &str| without_only(sql, &|name: &str| name == "parent");
        assert_eq!(cut("SELECT a FROM ONLY public.\"Mixed Case\"").as_deref(), Some("SELECT a FROM public.\"Mixed Case\""));
        assert_eq!(
            cut("SELECT 1 FROM only (t) x JOIN ONLY u ON true, ONLY w").as_deref(),
            Some("SELECT 1 FROM t x JOIN u ON true, w")
        );
        // A partitioned table's own rows: none.
        assert_eq!(
            cut("SELECT 1 FROM ONLY parent p JOIN ONLY (public.parent) ON true").as_deref(),
            Some("SELECT 1 FROM (SELECT * FROM parent WHERE 1 = 0) p JOIN (SELECT * FROM public.parent WHERE 1 = 0) parent ON true")
        );
        for kept in [
            "DELETE FROM ONLY t",
            "TRUNCATE t, ONLY parent",
            "LOCK TABLE t, ONLY parent IN SHARE MODE",
            "UPDATE ONLY t SET a = 1",
            "SELECT 1 FROM t FETCH FIRST 5 ROWS ONLY",
            "SELECT 'FROM ONLY t', \"only\" FROM t",
        ] {
            assert_eq!(cut(kept), None, "{kept}");
        }
    }

    #[test]
    fn an_outer_column_named_bare_is_qualified() {
        assert_eq!(
            run("SELECT name FROM cu WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = id)").as_deref(),
            Some("SELECT name FROM cu WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = cu.id)")
        );
        assert_eq!(
            run("SELECT name, (SELECT count(*) FROM ord o WHERE o.customer_id = id) FROM cu c").as_deref(),
            Some("SELECT name, (SELECT count(*) FROM ord o WHERE o.customer_id = c.id) FROM cu c")
        );
        // Beside the rows of a function, whose own columns stay its.
        assert_eq!(
            run("SELECT id, (SELECT max(g + id) FROM generate_series(1, 3) g) FROM cu").as_deref(),
            Some("SELECT id, (SELECT max(g + cu.id) FROM generate_series(1, 3) g) FROM cu")
        );
        assert_eq!(
            run("SELECT (SELECT (ARRAY[id, 4])[e.name] FROM (SELECT 1 AS o) z CROSS JOIN LATERAL generate_series(1, cardinality(ARRAY[id, 4])) AS e(name) WHERE name > 0) FROM cu")
                .as_deref(),
            Some("SELECT (SELECT (ARRAY[cu.id, 4])[e.name] FROM (SELECT 1 AS o) z CROSS JOIN LATERAL generate_series(1, cardinality(ARRAY[cu.id, 4])) AS e(name) WHERE name > 0) FROM cu")
        );
        // A star that is one column, by its name.
        assert_eq!(
            run("SELECT (SELECT l.* FROM (SELECT max(total) FROM ord WHERE customer_id = id) l) FROM cu").as_deref(),
            Some(r#"SELECT (SELECT l."max" FROM (SELECT max(total) FROM ord WHERE customer_id = cu.id) l) FROM cu"#)
        );
        assert_eq!(run("SELECT (SELECT * FROM ord LIMIT 1) FROM cu"), None);
        // A query's own columns too, where a part of it is read elsewhere.
        let own = |sql: &str| {
            let columns = |table: &str| (table == "cu").then(|| vec!["id".to_string(), "name".to_string()]);
            qualified(sql, &columns, Some(&["g1".to_string()]))
        };
        assert_eq!(
            own("SELECT id FROM cu c, f(id, 2) x WHERE name = 'a' AND g1 > 1 ORDER BY id").as_deref(),
            Some("SELECT id FROM cu c, f(c.id, 2) x WHERE c.name = 'a' AND g1 > 1 ORDER BY id")
        );
        assert_eq!(
            own("SELECT id FROM cu WHERE id IN (1, 4) AND EXISTS (SELECT 1 FROM cu q, f(q.id) x WHERE q.id = 2)").as_deref(),
            Some("SELECT id FROM cu WHERE cu.id IN (1, 4) AND EXISTS (SELECT 1 FROM cu q, f(q.id) x WHERE q.id = 2)")
        );
        // Beside its rows' numbers, and the rows of several arrays.
        assert_eq!(
            run("SELECT (SELECT max(u + id) FROM unnest('{1}'::int[]) WITH ORDINALITY u WHERE ordinality < id) FROM cu").as_deref(),
            Some("SELECT (SELECT max(u + cu.id) FROM unnest('{1}'::int[]) WITH ORDINALITY u WHERE ordinality < cu.id) FROM cu")
        );
        assert_eq!(
            run("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM unnest('{1}'::int[], '{2}'::int[]) AS u(k) WHERE k = id AND unnest = 2)").as_deref(),
            Some("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM unnest('{1}'::int[], '{2}'::int[]) AS u(k) WHERE k = cu.id AND unnest = 2)")
        );
        // In a function's arguments, beside another item of the list.
        assert_eq!(
            run("SELECT (SELECT g FROM (SELECT 1 AS q) z, generate_series(CAST((id) AS int), q) g LIMIT 1) FROM cu").as_deref(),
            Some("SELECT (SELECT g FROM (SELECT 1 AS q) z, generate_series(CAST((cu.id) AS int), q) g LIMIT 1) FROM cu")
        );
        for kept in [
            // What a function not known here gives may have the name.
            "SELECT (SELECT max(id) FROM rows_of_mine(1)) FROM cu",
            "SELECT (SELECT name FROM unnest('{1}'::int[]) name) FROM cu",
            "SELECT (SELECT g FROM (SELECT 1 AS q) z, make_interval(id => 1) g) FROM cu",
            "SELECT (SELECT g FROM (SELECT 1 AS q) z, make_interval(id := 1) g) FROM cu",
            "SELECT (SELECT x.id FROM (SELECT 1 AS q) z, json_table('[]'::jsonb, '$[*]' COLUMNS (id int PATH '$.id')) x) FROM cu",
            "SELECT (SELECT x.id FROM (SELECT 1 AS q) z, LATERAL ROWS FROM (json_to_record('{}') AS (id int)) x) FROM cu",
        ] {
            assert_eq!(run(kept), None, "{kept}");
        }
        // Two levels out, past one that does not have it.
        assert_eq!(
            run("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM ord WHERE EXISTS (SELECT 1 FROM item WHERE item.oid = ord.oid AND sku = name))")
                .as_deref(),
            Some("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM ord WHERE EXISTS (SELECT 1 FROM item WHERE item.oid = ord.oid AND sku = ord.name))"),
            "name is ord's: the nearest level that has it"
        );
        assert_eq!(
            run("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM item WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = id))").as_deref(),
            Some("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM item WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = cu.id))")
        );
        // An alias without AS is the derived table's column, not `max`.
        assert_eq!(run("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM (SELECT max(total) id FROM ord) s WHERE id = 3)"), None);
        // A derived table names its columns; a renamed one by its list.
        assert_eq!(
            run("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM (SELECT customer_id AS k FROM ord) s WHERE s.k = id)").as_deref(),
            Some("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM (SELECT customer_id AS k FROM ord) s WHERE s.k = cu.id)")
        );
        assert_eq!(
            run("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM (SELECT customer_id, total FROM ord) AS s(k, t) WHERE k = id)").as_deref(),
            Some("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM (SELECT customer_id, total FROM ord) AS s(k, t) WHERE k = cu.id)")
        );
        // The target of a write.
        assert_eq!(
            run("DELETE FROM cu WHERE NOT EXISTS (SELECT 1 FROM ord WHERE customer_id = id)").as_deref(),
            Some("DELETE FROM cu WHERE NOT EXISTS (SELECT 1 FROM ord WHERE customer_id = cu.id)")
        );
        assert_eq!(
            run("UPDATE cu SET name = 'x' WHERE id IN (SELECT customer_id FROM ord WHERE total > 1 AND customer_id = id)").as_deref(),
            Some("UPDATE cu SET name = 'x' WHERE id IN (SELECT customer_id FROM ord WHERE total > 1 AND customer_id = cu.id)")
        );
    }

    /// `LATERAL (SELECT v || B'1')` failed over `v`, which is a column of the
    /// item before it.
    #[test]
    fn a_lateral_body_reads_the_items_before_it() {
        for (sql, there) in [
            (
                "SELECT l.b FROM cu, LATERAL (SELECT name || 'x' WHERE id = 1) l(b) WHERE id = 1",
                "SELECT l.b FROM cu, LATERAL (SELECT cu.name || 'x' WHERE cu.id = 1) l(b) WHERE id = 1",
            ),
            // The nearest: the body's own column wins, and `total` is ord's.
            (
                "SELECT 1 FROM cu c LEFT JOIN LATERAL (SELECT max(total) id, name FROM ord WHERE customer_id = id) l ON true",
                "SELECT 1 FROM cu c LEFT JOIN LATERAL (SELECT max(total) id, name FROM ord WHERE customer_id = c.id) l ON true",
            ),
            // An item that is the outer column keeps its name.
            ("SELECT l.id FROM cu, LATERAL (SELECT id) l", "SELECT l.id FROM cu, LATERAL (SELECT cu.id AS id) l"),
            (
                "SELECT l.id FROM cu, LATERAL (SELECT cu.id, sku FROM item) l",
                "SELECT l.id FROM cu, LATERAL (SELECT cu.id AS id, sku FROM item) l",
            ),
            // So does one of a derived table in a subquery.
            (
                "SELECT 1 FROM cu, LATERAL (SELECT 1 AS x UNION ALL SELECT * FROM (SELECT id UNION SELECT 3) q) l",
                r#"SELECT 1 FROM cu, LATERAL (SELECT 1 AS x UNION ALL SELECT "id" FROM (SELECT cu.id AS id UNION SELECT 3) q) l"#,
            ),
            (
                "SELECT (SELECT max(q.id) FROM (SELECT cu.id, o.total FROM ord o) q) FROM cu",
                "SELECT (SELECT max(q.id) FROM (SELECT cu.id AS id, o.total FROM ord o) q) FROM cu",
            ),
            // One lateral item reads another.
            (
                "SELECT 1 FROM ord, LATERAL (SELECT total + 1 AS more) a, LATERAL (SELECT more * 2 AS twice) b",
                "SELECT 1 FROM ord, LATERAL (SELECT ord.total + 1 AS more) a, LATERAL (SELECT a.more * 2 AS twice) b",
            ),
        ] {
            assert_eq!(run(sql).as_deref(), Some(there), "{sql}");
        }
        for kept in [
            // Not LATERAL: it does not see the item before it.
            "SELECT 1 FROM cu, (SELECT id) l",
            // Two items have it.
            "SELECT 1 FROM cu, other, LATERAL (SELECT id + 1) l",
            // An output name in ORDER BY, and an alias without AS.
            "SELECT 1 FROM cu, LATERAL (SELECT total AS id FROM ord ORDER BY id LIMIT 1) l",
            "SELECT 1 FROM cu, LATERAL (SELECT total::int id FROM ord) l",
            "SELECT 1 FROM cu, LATERAL (SELECT CASE WHEN total > 1 THEN 2 END id FROM ord) l",
            // Another item of a derived table has the name.
            "SELECT (SELECT sum(q.total) FROM (SELECT cu.id, o.oid AS id, o.total FROM ord o) q) FROM cu",
            "SELECT (SELECT sum(q.total) FROM (SELECT cu.name, o.* FROM ord o) q) FROM cu",
        ] {
            assert_eq!(run(kept), None, "{kept}");
        }
    }

    /// A bare outer column was found over no query of a `WITH` clause and no
    /// `*`: "unknown identifier 'id' is not defined in the schema".
    #[test]
    fn the_queries_of_a_with_clause_and_stars_have_columns() {
        for (sql, there) in [
            (
                "WITH c AS (SELECT * FROM cu) SELECT l.b FROM c, LATERAL (SELECT id + 1) l(b)",
                "WITH c AS (SELECT * FROM cu) SELECT l.b FROM c, LATERAL (SELECT c.id + 1) l(b)",
            ),
            (
                "WITH c(k, n) AS (SELECT id, name FROM cu) SELECT 1 FROM c x WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = k)",
                "WITH c(k, n) AS (SELECT id, name FROM cu) SELECT 1 FROM c x WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = x.k)",
            ),
            // Within the clause, over the query before it.
            (
                "WITH c AS (SELECT * FROM cu), d AS NOT MATERIALIZED (SELECT (SELECT max(total) FROM ord WHERE customer_id = id) FROM c) SELECT * FROM d",
                "WITH c AS (SELECT * FROM cu), d AS NOT MATERIALIZED (SELECT (SELECT max(total) FROM ord WHERE customer_id = c.id) FROM c) SELECT * FROM d",
            ),
            // The clause's query, not the table it is named like.
            (
                "WITH ord AS (SELECT id AS k FROM cu) SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM ord WHERE k = name)",
                "WITH ord AS (SELECT id AS k FROM cu) SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM ord WHERE k = cu.name)",
            ),
            (
                "SELECT 1 FROM (SELECT c.*, 1 AS more FROM cu c) s WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = id AND total = more)",
                "SELECT 1 FROM (SELECT c.*, 1 AS more FROM cu c) s WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = s.id AND total = s.more)",
            ),
            (
                "SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM (SELECT * FROM ord) s WHERE s.customer_id = id)",
                "SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM (SELECT * FROM ord) s WHERE s.customer_id = cu.id)",
            ),
            (
                "WITH c AS (SELECT id AS k FROM cu) UPDATE ord SET total = (SELECT max(k) FROM c WHERE k = customer_id)",
                "WITH c AS (SELECT id AS k FROM cu) UPDATE ord SET total = (SELECT max(k) FROM c WHERE k = ord.customer_id)",
            ),
        ] {
            assert_eq!(run(sql).as_deref(), Some(there), "{sql}");
        }
        for kept in [
            // Both have it.
            "WITH c AS (SELECT id FROM cu) SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM c WHERE id = 1)",
            // The one recursion's columns are not known within it.
            "WITH RECURSIVE r AS (SELECT id FROM cu WHERE EXISTS (SELECT 1 FROM r WHERE total = name)) SELECT 1",
            "WITH c AS (SELECT * FROM cu JOIN other USING (id)) SELECT 1 FROM c WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = x)",
        ] {
            assert_eq!(run(kept), None, "{kept}");
        }
    }

    /// The names of a derived table in an UPDATE's FROM were qualified
    /// twice over, and the connection's task ended in a panic.
    #[test]
    fn a_write_s_list_is_qualified_once() {
        for (sql, there) in [
            (
                "UPDATE item SET sku = l.s FROM cu, LATERAL (SELECT name || 'x') l(s) WHERE cu.id = item.oid",
                "UPDATE item SET sku = l.s FROM cu, LATERAL (SELECT cu.name || 'x') l(s) WHERE cu.id = item.oid",
            ),
            (
                "UPDATE item SET sku = l.name FROM cu, LATERAL (SELECT name) l WHERE cu.id = item.oid",
                "UPDATE item SET sku = l.name FROM cu, LATERAL (SELECT cu.name AS name) l WHERE cu.id = item.oid",
            ),
            (
                "DELETE FROM item USING cu, LATERAL (SELECT name || 'x') l(s) WHERE l.s = sku",
                "DELETE FROM item USING cu, LATERAL (SELECT cu.name || 'x') l(s) WHERE l.s = sku",
            ),
            (
                "UPDATE item SET sku = s.n FROM (SELECT customer_id AS c, (SELECT max(cu.name) FROM cu WHERE id = customer_id) AS n FROM ord) s WHERE s.c = 1",
                "UPDATE item SET sku = s.n FROM (SELECT customer_id AS c, (SELECT max(cu.name) FROM cu WHERE id = ord.customer_id) AS n FROM ord) s WHERE s.c = 1",
            ),
        ] {
            assert_eq!(run(sql).as_deref(), Some(there), "{sql}");
        }
        assert_eq!(
            run("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = -- a note\n id)").as_deref(),
            Some("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = -- a note\n cu.id)")
        );
    }

    #[test]
    fn what_is_not_certainly_outer_is_left_alone() {
        for sql in [
            // The subquery's own column wins.
            "SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM ord WHERE name = 'a')",
            // Two outer relations have it: PostgreSQL's 42702.
            "SELECT 1 FROM cu, other WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = id)",
            // A relation whose columns are not known, inside or out.
            "SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM nope WHERE customer_id = id)",
            "SELECT 1 FROM nope WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = id)",
            "SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM (SELECT * FROM nope) s WHERE s.customer_id = id)",
            "WITH c AS (SELECT * FROM nope) SELECT 1 FROM c WHERE EXISTS (SELECT 1 FROM ord WHERE customer_id = id)",
            "SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM rows_of_mine(1, 3) g WHERE g = id)",
            // Qualified, called, typed, quoted, a keyword's place.
            "SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM ord WHERE ord.customer_id = cu.id)",
            "SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM item WHERE sku = 'id')",
            // A set operation.
            "SELECT 1 FROM cu WHERE id IN (SELECT customer_id FROM ord UNION SELECT id FROM other)",
            // No subquery reads an outer column.
            "SELECT id FROM cu WHERE id IN (SELECT customer_id FROM ord)",
            "SELECT 1",
        ] {
            assert_eq!(run(sql), None, "{sql}");
        }
        // An alias of the subquery's own select list, in its ORDER BY.
        assert_eq!(run("SELECT 1 FROM cu WHERE id IN (SELECT customer_id AS id2 FROM ord ORDER BY id2 LIMIT 1)"), None);
        // EXTRACT's field is no column even where an outer one has its name.
        let columns = |table: &str| -> Option<Vec<String>> {
            match table {
                "a" => Some(vec!["year".into(), "k".into()]),
                "b" => Some(vec!["d".into(), "k".into()]),
                _ => None,
            }
        };
        assert_eq!(qualify("SELECT 1 FROM a WHERE EXISTS (SELECT 1 FROM b WHERE extract(year FROM d) = 1)", &columns), None);
        // A quoted name is resolved too, by its exact spelling (n8n's
        // `"roleSlug"`).
        assert_eq!(
            run("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM item WHERE sku = \"id\")").as_deref(),
            Some("SELECT 1 FROM cu WHERE EXISTS (SELECT 1 FROM item WHERE sku = cu.\"id\")")
        );
    }
}
