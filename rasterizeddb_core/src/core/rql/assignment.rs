//! Whether an `INSERT` or an `UPDATE` assigns a column a type it does not take.
//!
//! PostgreSQL decides this from the types, before a row is read:
//! `INSERT INTO t (n) SELECT s FROM u`, `s` text and `n` integer, is 42804
//! ("column \"n\" is of type integer but expression is of type text") however
//! `s` reads. The rows were written as literals here, so the statement failed
//! only on the first text that was no number (22P02), and stored the rows
//! where each happened to be one or there was none.
//!
//! Only a value whose type is certain is judged: a column of a table, a
//! cast that is the whole value, a concatenation with a text in it, a call of
//! a function of one result type. What another expression computes is not
//! always the type PostgreSQL gives it, and a statement that is right must
//! not be refused for that.
//!
//! A string or a number written in the statement decides nothing: a bound
//! parameter, a function's argument and a PL/pgSQL variable are in the text
//! as such a constant, and their type is not. `CASE id WHEN $1 THEN $2::date
//! … END` reads as a `CASE` of strings here and is a date. TRUE and a
//! condition are booleans, whoever wrote them.
//!
//! The MySQL and SQL Server front ends convert text and numbers into each
//! other on assignment, as those servers do, and are not asked.

use crate::core::database::Database;

tokio::task_local! {
    /// `true` around a session of a front end whose SQL converts on
    /// assignment.
    pub(crate) static IMPLICIT_ASSIGNMENT: bool;
}

/// The same, as a parameter of the session: a front-end node's sessions run
/// on the cluster, where no task-local of this node reaches.
pub(crate) const IMPLICIT_PARAMETER: &str = "rdb.implicit_assignment";

/// What a type is, for the casts PostgreSQL's `pg_cast` has between two of
/// them in an assignment.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Family {
    Text,
    Number,
    Boolean,
    /// Dates, times and intervals, some of which become another
    /// ([`moment_becomes`]).
    Moment,
    Uuid,
    Document,
    Bytes,
    Array,
}

fn family(oid: i64) -> Option<Family> {
    Some(match oid {
        25 | 1042 | 1043 => Family::Text,
        20 | 21 | 23 | 700 | 701 | 1700 => Family::Number,
        16 => Family::Boolean,
        1082 | 1083 | 1114 | 1184 | 1186 | 1266 => Family::Moment,
        2950 => Family::Uuid,
        114 | 3802 => Family::Document,
        17 => Family::Bytes,
        199 | 1000 | 1001 | 1005 | 1007 | 1009 | 1014 | 1015 | 1016 | 1021 | 1022 | 1115 | 1182 | 1185 | 1231 | 2951 | 3807 => Family::Array,
        _ => return None,
    })
}

/// Whether a value of type `from` may be assigned to a column of type `to`;
/// `true` wherever this does not know both.
fn assignable(from: i64, to: i64) -> bool {
    match (family(from), family(to)) {
        (_, Some(Family::Text)) => true,
        (Some(Family::Moment), Some(Family::Moment)) => moment_becomes(from, to),
        (Some(from), Some(to)) => from == to,
        _ => true,
    }
}

/// The casts among dates, times and intervals that PostgreSQL makes in an
/// assignment.
fn moment_becomes(from: i64, to: i64) -> bool {
    const DATE: i64 = 1082;
    const TIME: i64 = 1083;
    const TIMESTAMP: i64 = 1114;
    const TIMESTAMPTZ: i64 = 1184;
    const INTERVAL: i64 = 1186;
    const TIMETZ: i64 = 1266;
    from == to
        || match to {
            DATE => matches!(from, TIMESTAMP | TIMESTAMPTZ),
            TIME => matches!(from, TIMESTAMP | TIMESTAMPTZ | INTERVAL | TIMETZ),
            TIMESTAMP => matches!(from, DATE | TIMESTAMPTZ),
            TIMESTAMPTZ => matches!(from, DATE | TIMESTAMP),
            INTERVAL => from == TIME,
            TIMETZ => matches!(from, TIME | TIMESTAMPTZ),
            _ => true,
        }
}

/// PostgreSQL's 42804 for `stmt`, an `INSERT` one of whose values is of a
/// type its target column does not take, or an `UPDATE` that
/// assigns such a column, or an `ALTER TABLE` that gives a column a type its
/// default does not have. `None` for every other statement.
pub(crate) fn refusal(database: &Database, stmt: &str) -> Option<String> {
    let head = stmt.trim_start();
    if IMPLICIT_ASSIGNMENT.try_with(|on| *on).unwrap_or(false) {
        return None;
    }
    if crate::core::sql_scan::starts_with_keyword(head, "UPDATE") {
        return update_refusal(database, head);
    }
    if crate::core::sql_scan::starts_with_keyword(head, "ALTER") {
        return super::default_types::retyped(database, head);
    }
    if !crate::core::sql_scan::starts_with_keyword(head, "INSERT") {
        return None;
    }
    let without_returning = crate::core::rql::lexer_ir::returning_split(head).map_or(head, |(h, _)| h);
    selected_refusal(database, without_returning)
        .or_else(|| listed_refusal(database, without_returning))
        .or_else(|| conflict_refusal(database, without_returning))
}

/// [`refusal`] of the values an `INSERT … VALUES` lists.
fn listed_refusal(database: &Database, insert: &str) -> Option<String> {
    use crate::core::sql_scan::{contains_ignore_ascii_case, split_top_level};
    let at = crate::core::rql::join::find_keyword(insert, "VALUES", 0)?;
    let (prefix, rows) = (&insert[..at], &insert[at + "VALUES".len()..]);
    // The one look a list of plain constants pays: a cast, a `||`, a call, a
    // query or a word for the time.
    let calls = rows.as_bytes().windows(2).any(|w| w[1] == b'(' && (w[0].is_ascii_alphanumeric() || w[0] == b'_'));
    let words = ["select", "current_", "localtime"];
    if !calls && !rows.contains("::") && !rows.contains("||") && !words.iter().any(|w| contains_ignore_ascii_case(rows, w.as_bytes())) {
        return None;
    }
    let says_a_type = |text: &str| text.contains("::") || text.contains("||") || text.contains('(');
    let rows = match crate::core::rql::join::find_phrase(rows, &["ON", "CONFLICT"], 0) {
        Some(at) => &rows[..at],
        None => rows,
    };
    let targets = target_columns(database, prefix)?;
    let scope = Scope { database, sources: None, seen: Default::default() };
    split_top_level(rows, b',').into_iter().find_map(|row| {
        let row = row.trim().trim_end_matches(';').trim_end().strip_prefix('(')?.strip_suffix(')')?;
        split_top_level(row, b',').into_iter().zip(&targets).find_map(|(value, (name, to))| {
            let value = value.trim();
            if !says_a_type(value) && clock_type(value).is_none() {
                return None;
            }
            let from = match scope.kind(value) {
                Typed::Known(from) => from,
                _ if joins_strings(value) && takes_no_joined(*to) => 25,
                _ => return None,
            };
            (!takes(from, *to)).then(|| mismatch(name, *to, from))
        })
    })
}

/// [`refusal`] of the values an `INSERT … SELECT` gives.
fn selected_refusal(database: &Database, insert: &str) -> Option<String> {
    let (prefix, source) = crate::core::rql::lexer_ir::insert_select_source(insert)?;
    let source = match crate::core::rql::join::find_phrase(source, &["ON", "CONFLICT"], 0) {
        Some(at) => &source[..at],
        None => source,
    };
    let targets = target_columns(database, prefix)?;
    let kinds = select_kinds(database, source)?;
    kinds.iter().zip(&targets).find_map(|(from, (name, to))| {
        let Typed::Known(from) = *from else { return None };
        (!takes(from, *to)).then(|| mismatch(name, *to, from))
    })
}

/// [`refusal`] of what `ON CONFLICT … DO UPDATE SET` assigns: values of the
/// row that stands and of the one that was to be inserted.
fn conflict_refusal(database: &Database, insert: &str) -> Option<String> {
    use crate::core::rql::join::{find_keyword, find_phrase};
    if !insert.contains('=') {
        return None;
    }
    let conflict = find_phrase(insert, &["ON", "CONFLICT"], 0)?;
    let update = find_phrase(insert, &["DO", "UPDATE"], conflict)?;
    let set = find_keyword(insert, "SET", update)? + 3;
    let end = find_keyword(insert, "WHERE", set).unwrap_or(insert.len());
    // `t`, `t AS x`: what stands before the columns or the rows.
    let named = insert.get("INSERT INTO".len()..conflict)?.trim_start();
    let stop = ["VALUES", "SELECT", "WITH", "OVERRIDING", "DEFAULT", "TABLE"].iter().filter_map(|k| find_keyword(named, k, 0)).chain(named.find('(')).min()?;
    let target = named[..stop].trim();
    let table = target.split_whitespace().next()?;
    assigned_refusal(database, table.trim_matches('"'), &format!("{target}, {table} AS excluded"), &insert[set..end])
}

/// PostgreSQL's 42804 for a number a client writes for a boolean column, in
/// an `INSERT`, an `UPDATE` or a `MERGE`. Of a client's own text alone: a
/// bound boolean stands in a statement as such a number. `real` gives the
/// name a session's temporary table is kept under.
pub(crate) fn number_for_boolean(database: &Database, stmt: &str, real: &dyn Fn(&str) -> Option<String>) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    let head = crate::core::sql_scan::after_leading_comments(stmt).trim_start();
    let is = |word: &str| crate::core::sql_scan::starts_with_keyword(head, word);
    let (insert, update) = (is("INSERT"), is("UPDATE"));
    if !(insert || update || is("MERGE")) || crate::core::statement_clock::front_end() || IMPLICIT_ASSIGNMENT.try_with(|on| *on).unwrap_or(false) {
        return None;
    }
    let mut words = head.split(|c: char| c.is_whitespace() || c == '(').filter(|w| !w.is_empty()).skip(if update { 1 } else { 2 });
    let table = words.next().map(|w| if update && w.eq_ignore_ascii_case("ONLY") { words.next().unwrap_or(w) } else { w })?;
    let table = crate::core::sql_scan::last_name_segment(table).trim_matches('"');
    let kept = real(table);
    let kept = kept.as_deref().unwrap_or(table);
    // The one look most statements pay.
    if !database.relation(kept)?.schema().fields.iter().any(|f| !f.is_deleted && f.db_type == crate::core::db_type::DbType::BOOL) {
        return None;
    }
    let columns = crate::core::rql::catalog_model::column_types(database, kept)?;
    let found = |name: &str| {
        let name = crate::core::sql_scan::last_name_segment(name.trim()).trim();
        let bare = name.trim_matches('"');
        columns.iter().find(|(n, _)| if name.starts_with('"') { n == bare } else { n.eq_ignore_ascii_case(bare) })
    };
    let judged = |column: Option<&(String, i64)>, value: &str| {
        let (name, to) = column.filter(|(_, to)| *to == 16)?;
        written_number(value).map(|from| mismatch(name, *to, from))
    };
    let assigned = |list: &str| crate::core::sql_scan::split_top_level(list, b',').into_iter().find_map(|one| {
        let (name, value) = one.split_once('=')?;
        judged(found(name), value)
    });
    let row = |names: Option<&[&str]>, values: &[&str]| {
        values.iter().enumerate().find_map(|(at, value)| {
            let column = match names {
                Some(names) => names.get(at).and_then(|name| found(name)),
                None => columns.get(at),
            };
            judged(column, value)
        })
    };
    let head = crate::core::rql::lexer_ir::returning_split(head).map_or(head, |(h, _)| h).trim_end().trim_end_matches(';');
    if update {
        let set = find_keyword(head, "SET", 0)? + 3;
        let end = ["FROM", "WHERE"].iter().filter_map(|k| find_keyword(head, k, set)).min().unwrap_or(head.len());
        return assigned(&head[set..end]);
    }
    if !insert {
        let Some(Ok(merge)) = crate::core::rql::merge::parse_merge(head) else { return None };
        return merge.clauses.iter().find_map(|clause| match &clause.action {
            crate::core::rql::merge::Action::Update(list) => list.iter().find_map(|(name, value)| {
                judged(columns.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)), value)
            }),
            crate::core::rql::merge::Action::Insert { columns: names, values: Some(values) } => {
                let names: Option<Vec<&str>> = names.as_ref().map(|names| names.iter().map(String::as_str).collect());
                row(names.as_deref(), &values.iter().map(String::as_str).collect::<Vec<_>>())
            }
            _ => None,
        });
    }
    let conflict = crate::core::rql::join::find_phrase(head, &["ON", "CONFLICT"], 0);
    let rows = &head[..conflict.unwrap_or(head.len())];
    let of_rows = match find_keyword(rows, "VALUES", 0) {
        Some(at) => {
            let names = rows[..at].find('(').and_then(|open| Some(&rows[open + 1..crate::core::rql::expr::matching_paren(rows, open)?]));
            let names: Option<Vec<&str>> = names.map(|names| crate::core::sql_scan::split_top_level(names, b','));
            crate::core::sql_scan::split_top_level(&rows[at + 6..], b',').into_iter().find_map(|one| {
                let inner = one.trim().strip_prefix('(')?.strip_suffix(')')?;
                row(names.as_deref(), &crate::core::sql_scan::split_top_level(inner, b','))
            })
        }
        None => crate::core::rql::lexer_ir::insert_select_source(rows).and_then(|(prefix, source)| {
            let names = prefix.find('(').and_then(|open| Some(&prefix[open + 1..crate::core::rql::expr::matching_paren(prefix, open)?]));
            let names: Option<Vec<&str>> = names.map(|names| crate::core::sql_scan::split_top_level(names, b','));
            row(names.as_deref(), &select_items(source)?.0)
        }),
    };
    of_rows.or_else(|| {
        let update = crate::core::rql::join::find_phrase(head, &["DO", "UPDATE"], conflict?)?;
        let set = find_keyword(head, "SET", update)? + 3;
        assigned(&head[set..find_keyword(head, "WHERE", set).unwrap_or(head.len())])
    })
}

/// The type of `value` where it is a number and nothing more, in parentheses
/// or not.
fn written_number(value: &str) -> Option<i64> {
    let value = value.trim();
    if !value.starts_with(|c: char| c.is_ascii_digit() || "(-+.".contains(c)) {
        return None;
    }
    match in_parentheses(value) {
        Some(inner) => written_number(inner),
        None => number_type(value),
    }
}

/// What is known of a value's type before a row is read.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Typed {
    Known(i64),
    /// A string or NULL, which may stand for a parameter of any type: read as
    /// the type of the column it is assigned to, or of what it is beside.
    Literal,
    /// Whatever the value computes to: not judged.
    Uncertain,
}

/// The one type several values settle on, as the branches of a set operation
/// or the results of a `CASE` do.
fn settled(kinds: &[Typed]) -> Typed {
    if kinds.contains(&Typed::Uncertain) {
        return Typed::Uncertain;
    }
    let mut known = kinds.iter().filter_map(|k| match k {
        Typed::Known(oid) => Some(*oid),
        _ => None,
    });
    // (Strings alone: they may be parameters of a type that is not text.)
    let Some(first) = known.next() else { return Typed::Uncertain };
    match family(first) {
        Some(f) if known.all(|oid| family(oid) == Some(f)) => Typed::Known(first),
        _ => Typed::Uncertain,
    }
}

/// The type of each result column of `source`, a SELECT or several joined by
/// set operations; `None` for what is neither (a `WITH`, a bracketed branch).
fn select_kinds(database: &Database, source: &str) -> Option<Vec<Typed>> {
    use crate::core::rql::join::find_keyword;
    let source = source.trim().trim_end_matches(';').trim_end();
    let mut branches: Vec<&str> = Vec::new();
    let mut rest = source;
    loop {
        let cut = ["UNION", "INTERSECT", "EXCEPT"].iter().filter_map(|k| find_keyword(rest, k, 0).map(|at| (at, k.len()))).min();
        let Some((at, len)) = cut else {
            branches.push(rest);
            break;
        };
        branches.push(&rest[..at]);
        rest = rest[at + len..].trim_start();
        for word in ["ALL", "DISTINCT"] {
            if crate::core::sql_scan::starts_with_keyword(rest, word) {
                rest = rest[word.len()..].trim_start();
            }
        }
    }
    if let [only] = branches[..] {
        let (kinds, distinct) = branch_kinds(database, only)?;
        return Some(if distinct { kinds.iter().map(|k| settled(&[*k])).collect() } else { kinds });
    }
    let each: Vec<Vec<Typed>> = branches.iter().map(|b| branch_kinds(database, b).map(|(k, _)| k)).collect::<Option<_>>()?;
    let width = each[0].len();
    each.iter().all(|b| b.len() == width).then(|| (0..width).map(|c| settled(&each.iter().map(|b| b[c]).collect::<Vec<_>>())).collect())
}

/// One SELECT's result columns, and whether it is `DISTINCT`.
fn branch_kinds(database: &Database, source: &str) -> Option<(Vec<Typed>, bool)> {
    let source = source.trim();
    let origins = crate::core::rql::catalog_model::column_origins(database, source);
    let column = |o: &Option<crate::core::rql::catalog_model::ColumnOrigin>| o.as_ref().map(|o| Typed::Known(o.type_oid as i64));
    let distinct = crate::core::sql_scan::starts_with_keyword(source.get(6..).unwrap_or("").trim_start(), "DISTINCT");
    let kinds = match (origins, select_items(source)) {
        // Each item as it is written: a column, or a value whose type its
        // spelling fixes.
        (origins, Some((items, sources))) if origins.as_ref().is_none_or(|o| o.len() == items.len()) => {
            let scope = Scope { database, sources, seen: Default::default() };
            let computed = items.iter().map(|item| scope.kind(item));
            match origins {
                Some(origins) => origins.iter().zip(computed).map(|(o, c)| column(o).unwrap_or(c)).collect(),
                None => computed.collect(),
            }
        }
        // `*` among them: the columns alone.
        (Some(origins), _) => origins.iter().map(|o| column(o).unwrap_or(Typed::Uncertain)).collect(),
        (None, _) => return None,
    };
    Some((kinds, distinct))
}

/// Whether an element, or a slice, of type `to` takes a value of type `from`:
/// [`assignable`], and of two arrays by their elements.
pub(crate) fn takes(from: i64, to: i64) -> bool {
    if from == STRINGS_JOINED {
        return !takes_no_joined(to);
    }
    let element = |oid: i64| i32::try_from(oid).ok().and_then(crate::pg_params::array_element_oid).map(i64::from);
    match (element(from), element(to)) {
        (Some(from), Some(to)) => assignable(from, to),
        // (A value of no known family is not judged.)
        (None, Some(_)) => family(from).is_none(),
        (Some(_), None) => matches!(family(to), Some(Family::Text) | None),
        (None, None) => assignable(from, to),
    }
}

/// What two strings and nothing else joined are where their type matters
/// ([`joins_strings`]).
pub(crate) const STRINGS_JOINED: i64 = -25;

/// Whether `value` is strings alone, joined: a text, unless they stand for
/// parameters that are arrays, documents or byte strings.
fn joins_strings(value: &str) -> bool {
    concatenated(value).is_some_and(|parts| parts.iter().all(|p| is_string(p)))
}

/// Whether nothing that `||` gives can be assigned to a `to`.
fn takes_no_joined(to: i64) -> bool {
    matches!(family(to), Some(Family::Number | Family::Boolean | Family::Moment | Family::Uuid))
}

/// The type of `value` among the columns of the `FROM` list `sources`, where
/// its spelling fixes one.
pub(crate) fn known_type(database: &Database, sources: Option<&str>, value: &str) -> Option<i64> {
    if IMPLICIT_ASSIGNMENT.try_with(|on| *on).unwrap_or(false) {
        return None;
    }
    match (Scope { database, sources, seen: Default::default() }).kind(value) {
        Typed::Known(oid) => Some(oid),
        _ if joins_strings(value.trim()) => Some(STRINGS_JOINED),
        _ => None,
    }
}

/// [`known_type`] of an expression a column keeps, a `DEFAULT` or a
/// generated column's: no parameter stands in it as a constant, so TRUE is a
/// boolean, as a condition is.
pub(crate) fn declared_type(database: &Database, sources: Option<&str>, value: &str) -> Option<i64> {
    let value = crate::core::sql_scan::without_outer_parentheses(value).trim();
    let implicit = IMPLICIT_ASSIGNMENT.try_with(|on| *on).unwrap_or(false);
    known_type(database, sources, value).or_else(|| if implicit { None } else { number_type(value).or_else(|| clock_type(value)) })
}

/// The type of `value`, one of SQL's words for the time that take no
/// parentheses but a precision's.
fn clock_type(value: &str) -> Option<i64> {
    let (word, precision) = match value.split_once('(') {
        Some((word, rest)) => (word.trim_end(), Some(rest.trim_end().strip_suffix(')')?.trim())),
        None => (value, None),
    };
    if precision.is_some_and(|p| p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit())) {
        return None;
    }
    Some(match word.to_ascii_uppercase().as_str() {
        "CURRENT_DATE" if precision.is_none() => 1082,
        "CURRENT_TIME" => 1266,
        "CURRENT_TIMESTAMP" => 1184,
        "LOCALTIME" => 1083,
        "LOCALTIMESTAMP" => 1114,
        _ => return None,
    })
}

/// The type of `value`, a number as PostgreSQL reads one written: the
/// narrowest of integer, bigint and numeric that holds it.
fn number_type(value: &str) -> Option<i64> {
    let digits = value.strip_prefix(['-', '+']).unwrap_or(value).trim_start();
    if !digits.starts_with(|c: char| c.is_ascii_digit() || c == '.') || digits.parse::<f64>().is_err() {
        return None;
    }
    Some(match digits.parse::<i64>() {
        Ok(n) if n <= i64::from(i32::MAX) => 23,
        Ok(_) => 20,
        Err(_) => 1700,
    })
}

/// Whether `value` is TRUE, FALSE or a condition.
fn is_truth(value: &str) -> bool {
    ["TRUE", "FALSE"].iter().any(|w| value.eq_ignore_ascii_case(w)) || crate::core::rql::expr::is_predicate(value)
}

/// What stands in the parentheses around the whole of `value`, when it is one
/// value and no query.
fn in_parentheses(value: &str) -> Option<&str> {
    let inner = value.strip_prefix('(')?;
    if crate::core::rql::expr::matching_paren(value, 0) != Some(value.len() - 1) {
        return None;
    }
    let inner = inner[..inner.len() - 1].trim();
    let query = ["SELECT", "WITH", "VALUES", "TABLE"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(inner, w));
    (!query && !inner.is_empty() && crate::core::sql_scan::split_top_level(inner, b',').len() == 1).then_some(inner)
}

/// The type of each result column of `query`, where it is certain.
pub(crate) fn known_types(database: &Database, query: &str) -> Option<Vec<Option<i64>>> {
    if IMPLICIT_ASSIGNMENT.try_with(|on| *on).unwrap_or(false) {
        return None;
    }
    let kinds = select_kinds(database, query)?;
    Some(kinds.into_iter().map(|k| if let Typed::Known(oid) = k { Some(oid) } else { None }).collect())
}

/// The type of each result column of `query`, one as it is written, no value
/// put in for a parameter: a string's and `NULL`'s, which nothing gives
/// another, is `text`.
pub(crate) fn written_types(database: &Database, query: &str) -> Option<Vec<Option<i64>>> {
    // (The branches of a set operation settle on a type together.)
    if ["UNION", "INTERSECT", "EXCEPT"].iter().any(|k| crate::core::rql::join::find_keyword(query, k, 0).is_some()) {
        return None;
    }
    let (items, sources) = select_items(query)?;
    let of = |item: &&str| {
        let item = item.trim();
        if is_string(item) || item.eq_ignore_ascii_case("NULL") {
            return Some(25);
        }
        if !item.is_empty() && item.bytes().all(|b| b.is_ascii_digit()) && item.parse::<i32>().is_ok() {
            return Some(23);
        }
        declared_type(database, sources, item).filter(|oid| *oid != STRINGS_JOINED)
    };
    Some(items.iter().map(of).collect())
}

/// The items of one `SELECT`, without their aliases, and what follows its
/// `FROM`; `None` for `DISTINCT ON`, a `*` item, or what is no SELECT.
fn select_items(source: &str) -> Option<(Vec<&str>, Option<&str>)> {
    use crate::core::rql::join::find_keyword;
    let source = source.trim().trim_end_matches(';').trim_end();
    if !crate::core::sql_scan::starts_with_keyword(source, "SELECT") {
        return None;
    }
    let mut list = source[6..].trim_start();
    if crate::core::sql_scan::starts_with_keyword(list, "DISTINCT") {
        list = list[8..].trim_start();
        if crate::core::sql_scan::starts_with_keyword(list, "ON") {
            return None;
        }
    } else if crate::core::sql_scan::starts_with_keyword(list, "ALL") {
        list = list[3..].trim_start();
    }
    let (list, sources) = match find_keyword(list, "FROM", 0) {
        Some(at) => (&list[..at], Some(list[at + 4..].trim())),
        None => {
            let end = ["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "WINDOW"]
                .iter()
                .filter_map(|k| find_keyword(list, k, 0))
                .min()
                .unwrap_or(list.len());
            (&list[..end], None)
        }
    };
    let items = crate::core::sql_scan::split_top_level(list, b',')
        .into_iter()
        .map(|item| crate::core::rql::lexer_query::split_alias(item.trim()).0.trim())
        .collect::<Vec<_>>();
    (!items.iter().any(|i| i.is_empty() || i.ends_with('*'))).then_some((items, sources))
}

/// Where a value's columns come from: what follows a `FROM`.
struct Scope<'a> {
    database: &'a Database,
    sources: Option<&'a str>,
    /// Each name asked for, with its type.
    seen: std::cell::RefCell<Vec<(String, Option<i64>)>>,
}

impl Scope<'_> {
    fn column(&self, name: &str) -> Option<i64> {
        if let Some((_, oid)) = self.seen.borrow().iter().find(|(n, _)| n == name) {
            return *oid;
        }
        let oid = self.sources.and_then(|sources| {
            let origins = crate::core::rql::catalog_model::column_origins(self.database, &format!("SELECT {name} FROM {sources}"))?;
            match &origins[..] {
                [Some(origin)] => Some(origin.type_oid as i64),
                _ => None,
            }
        });
        self.seen.borrow_mut().push((name.to_string(), oid));
        oid
    }

    /// The type `value` has, where its spelling fixes one: a column, a cast,
    /// a concatenation with a text, a call of a function that returns one
    /// type whatever it is given, or its first argument's, a `CASE` over
    /// them, a subquery of one such item.
    fn kind(&self, value: &str) -> Typed {
        let value = value.trim();
        if is_string(value) || value.eq_ignore_ascii_case("NULL") {
            return Typed::Literal;
        }
        if is_column_name(value) {
            return self.column(value).map_or(Typed::Uncertain, Typed::Known);
        }
        if let Some(oid) = spelled_type(value).or_else(|| clock_type(value)) {
            return Typed::Known(oid);
        }
        if let Some(inner) = in_parentheses(value) {
            return self.kind(inner);
        }
        if is_truth(value) {
            return Typed::Known(16);
        }
        if let Some(parts) = concatenated(value) {
            // Each a string, a text column or a value cast to text, and not
            // strings alone. An array or a document concatenates to its own
            // type.
            let kinds: Vec<Typed> = parts.iter().map(|part| self.kind(part)).collect();
            let text = |k: &Typed| matches!(k, Typed::Known(oid) if family(*oid) == Some(Family::Text));
            let texts = kinds.iter().any(text) && kinds.iter().all(|k| *k == Typed::Literal || text(k));
            return if texts { Typed::Known(25) } else { Typed::Uncertain };
        }
        if let Some(results) = case_results(value) {
            return settled(&results.iter().map(|r| self.kind(r)).collect::<Vec<_>>());
        }
        let Some(open) = value.find('(') else { return Typed::Uncertain };
        if crate::core::rql::expr::matching_paren(value, open) != Some(value.len() - 1) {
            return Typed::Uncertain;
        }
        let inner = value[open + 1..value.len() - 1].trim();
        let name = value[..open].trim();
        if name.is_empty() && crate::core::sql_scan::starts_with_keyword(inner, "SELECT") {
            // A subquery's one column, a string among them, is text.
            return match select_kinds(self.database, inner).as_deref() {
                Some([one]) => settled(&[*one]),
                _ => Typed::Uncertain,
            };
        }
        if name.eq_ignore_ascii_case("min") || name.eq_ignore_ascii_case("max") {
            return match self.kind(inner) {
                Typed::Known(oid) => Typed::Known(oid),
                _ => Typed::Uncertain,
            };
        }
        // Text of a text alone: `lower(r)` is a range's bound, `substr(b, 1)`
        // of a bytea is a bytea.
        if ["lower", "upper", "btrim", "ltrim", "rtrim", "substr"].iter().any(|f| name.eq_ignore_ascii_case(f)) {
            let first = crate::core::sql_scan::split_top_level(inner, b',').first().map_or("", |a| a.trim());
            return match self.kind(first) {
                Typed::Known(oid) if family(oid) == Some(Family::Text) => Typed::Known(25),
                _ => Typed::Uncertain,
            };
        }
        Typed::Uncertain
    }
}

/// The results of a `CASE … END` that holds no other `CASE`: what follows
/// each `THEN`, and its `ELSE`.
fn case_results(value: &str) -> Option<Vec<&str>> {
    use crate::core::rql::join::find_keyword;
    if !crate::core::sql_scan::starts_with_keyword(value, "CASE")
        || !value.get(value.len().checked_sub(3)?..)?.eq_ignore_ascii_case("END")
        || find_keyword(value, "CASE", 4).is_some()
    {
        return None;
    }
    let body = &value[..value.len() - 3];
    let mut results = Vec::new();
    let mut at = 0;
    // Where each word stands next, kept until it is passed: the `ELSE` was
    // looked for to the end of the statement at every branch.
    let mut ends = ["WHEN", "ELSE"].map(|k| (k, find_keyword(body, k, 0)));
    while let Some(then) = find_keyword(body, "THEN", at) {
        let from = then + 4;
        for (k, next) in &mut ends {
            if next.is_some_and(|n| n < from) {
                *next = find_keyword(body, k, from);
            }
        }
        let end = ends.iter().filter_map(|(_, next)| *next).min().unwrap_or(body.len());
        results.push(body[from..end].trim());
        at = end;
    }
    if let Some(other) = find_keyword(body, "ELSE", at) {
        results.push(body[other + 4..].trim());
    }
    (!results.is_empty()).then_some(results)
}

/// The operands of a top-level `||`, two or more.
fn concatenated(value: &str) -> Option<Vec<&str>> {
    let pieces = crate::core::sql_scan::split_top_level(value, b'|');
    (pieces.len() >= 3
        && pieces.len() % 2 == 1
        && pieces.iter().enumerate().all(|(i, p)| p.trim().is_empty() == (i % 2 == 1)))
    .then(|| pieces.iter().step_by(2).map(|p| p.trim()).collect())
}

/// `'…'` and nothing after it.
fn is_string(value: &str) -> bool {
    let Some(inner) = value.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')) else { return false };
    !inner.replace("''", "").contains('\'')
}

/// The type a value's own spelling names: `x::int`, `CAST(x AS int)`, or a
/// call of a function of one result type.
fn spelled_type(value: &str) -> Option<i64> {
    let known = |name: &str| Some(crate::core::rql::catalog_model::type_oid_by_name(name)).filter(|oid| *oid != 0);
    if concatenated(value).is_some() {
        return None;
    }
    if let Some((operand, name)) = crate::core::rql::expr::trailing_cast(value) {
        // The cast is of the last operand alone in `a - b::date`.
        if !is_one_term(operand) {
            return None;
        }
        // `a::int + 1` ends in no type's name.
        return name.chars().all(|c| c.is_alphanumeric() || " _()[],".contains(c)).then(|| known(name)).flatten();
    }
    let open = value.find('(')?;
    if crate::core::rql::expr::matching_paren(value, open)? != value.len() - 1 {
        return None;
    }
    let name = value[..open].trim().to_ascii_lowercase();
    if name == "cast" {
        let inner = &value[open + 1..value.len() - 1];
        let at = crate::core::rql::join::find_keyword(inner, "AS", 0)?;
        return known(inner[at + 2..].trim());
    }
    Some(match name.as_str() {
        "replace" | "md5" | "concat" | "concat_ws" | "left" | "right" | "repeat" | "lpad" | "rpad" | "initcap" | "to_char" => 25,
        "length" | "char_length" | "character_length" | "strpos" => 23,
        "count" => 20,
        "gen_random_uuid" => 2950,
        "now" => 1184,
        _ => return None,
    })
}

/// Whether a `::` after `text` casts all of it: a name, a constant, a call or
/// a bracketed value, a cast of one of these. `::` binds tighter than every
/// operator, so of `a - b` it casts `b`.
fn is_one_term(text: &str) -> bool {
    let text = text.trim();
    if let Some((operand, name)) = crate::core::rql::expr::trailing_cast(text) {
        return name.chars().all(|c| c.is_alphanumeric() || " _()[],".contains(c)) && is_one_term(operand);
    }
    if is_string(text) || is_column_name(text) || (!text.is_empty() && text.bytes().all(|b| b.is_ascii_digit() || b == b'.')) {
        return true;
    }
    // `ARRAY['1']`
    if text.get(..5).is_some_and(|w| w.eq_ignore_ascii_case("ARRAY")) && text[5..].trim_start().starts_with('[') {
        let open = text.len() - text[5..].trim_start().len();
        return crate::core::sql_scan::matching_close(text, open) == Some(text.len() - 1);
    }
    let Some(open) = text.find('(') else { return false };
    let name = text[..open].trim();
    (name.is_empty() || (is_column_name(name) && !name.eq_ignore_ascii_case("not")))
        && crate::core::rql::expr::matching_paren(text, open) == Some(text.len() - 1)
}

fn mismatch(name: &str, to: i64, from: i64) -> String {
    let named = |oid| crate::core::rql::catalog_model::format_type(oid, None).unwrap_or_else(|| "unknown".into());
    format!("column \"{name}\" is of type {} but expression is of type {}", named(to), named(from))
}

/// The same for `UPDATE t SET n = s`: an assignment whose right side is a
/// column, of the table or of one in `FROM`, or a value of a spelled type.
fn update_refusal(database: &Database, head: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    let head = crate::core::rql::lexer_ir::returning_split(head).map_or(head, |(h, _)| h);
    let head = head.trim_end().trim_end_matches(';');
    let set = find_keyword(head, "SET", 0)?;
    let target = head.get("UPDATE".len()..set)?.trim();
    let target = match target.get(..5) {
        Some(only) if only.eq_ignore_ascii_case("ONLY ") => target[5..].trim_start(),
        _ => target,
    };
    let rest = &head[set + 3..];
    let from = find_keyword(rest, "FROM", 0);
    let end = [from, find_keyword(rest, "WHERE", 0)].into_iter().flatten().min().unwrap_or(rest.len());
    let sources = match from {
        Some(at) if at == end => {
            let tail = &rest[at + 4..];
            let stop = find_keyword(tail, "WHERE", 0).unwrap_or(tail.len());
            format!("{target}, {}", tail[..stop].trim())
        }
        _ => target.to_string(),
    };
    let table = target.split_whitespace().next()?.trim_matches('"');
    assigned_refusal(database, table, &sources, &rest[..end])
}

/// The first of `list`, the assignments to columns of `table`, whose value,
/// read among the columns of `sources`, its column does not take.
fn assigned_refusal(database: &Database, table: &str, sources: &str, list: &str) -> Option<String> {
    let columns = crate::core::rql::catalog_model::column_types(database, table)?;
    let mut judged: Vec<(&(String, i64), String)> = Vec::new();
    for assignment in crate::core::rql::lexer_ct::split_definitions(list) {
        let Some((left, value)) = assignment.split_once('=') else { continue };
        let (left, value) = (left.trim(), value.trim());
        let exact = left.starts_with('"');
        let bare = left.trim_matches('"');
        if let Some(column) = columns.iter().find(|(n, _)| if exact { n == bare } else { n.eq_ignore_ascii_case(bare) }) {
            judged.push((column, value.to_string()));
        }
    }
    let scope = Scope { database, sources: Some(sources), seen: Default::default() };
    judged.iter().find_map(|((name, to), value)| {
        let from = match scope.kind(value) {
            Typed::Known(from) => from,
            _ if joins_strings(value) && takes_no_joined(*to) => 25,
            _ => return None,
        };
        (!takes(from, *to)).then(|| mismatch(name, *to, from))
    })
}

/// `s`, `t.s`, `"S"`: a name, with no operator, call, cast or literal, and no
/// word that is a value of its own.
fn is_column_name(value: &str) -> bool {
    let plain = |part: &str| {
        let part = part.strip_prefix('"').and_then(|p| p.strip_suffix('"')).unwrap_or(part);
        !part.is_empty()
            && !part.starts_with(|c: char| c.is_ascii_digit())
            && part.chars().all(|c| c.is_alphanumeric() || c == '_')
    };
    let parts: Vec<&str> = value.split('.').collect();
    parts.len() <= 2
        && parts.iter().all(|p| plain(p))
        && !["DEFAULT", "NULL", "TRUE", "FALSE", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT_USER", "LOCALTIME", "LOCALTIMESTAMP", "SESSION_USER", "USER"]
            .iter()
            .any(|w| value.eq_ignore_ascii_case(w))
}

/// The columns an `INSERT` assigns, in order, each with its type's oid.
fn target_columns(database: &Database, prefix: &str) -> Option<Vec<(String, i64)>> {
    let rest = prefix.trim_start();
    let rest = rest.get("INSERT INTO".len()..)?.trim();
    let (table, list) = match rest.find('(') {
        Some(open) => {
            let close = crate::core::rql::expr::matching_paren(rest, open)?;
            (rest[..open].trim(), Some(&rest[open + 1..close]))
        }
        None => (rest, None),
    };
    // `t AS x`, `t OVERRIDING …`: the first word names the table.
    let table = table.split_whitespace().next()?.trim_matches('"');
    let columns = crate::core::rql::catalog_model::column_types(database, table)?;
    let Some(list) = list else { return Some(columns) };
    crate::core::rql::lexer_ct::split_definitions(list)
        .iter()
        .map(|name| {
            let name = name.trim();
            let exact = name.starts_with('"');
            let bare = name.trim_matches('"');
            columns
                .iter()
                .find(|(n, _)| if exact { n == bare } else { n.eq_ignore_ascii_case(bare) })
                .cloned()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_type_a_spelling_fixes() {
        for (v, oid) in [("s::int", 23), ("CAST(s AS numeric(10,2))", 1700), ("replace(s, 'a', 'b')", 25), ("length(s)", 23), ("count(*)", 20), ("x::timestamp with time zone", 1184), ("f(x)::int", 23), ("(a - b)::int", 23), ("s::text::int", 23), ("'5'::int", 23), ("t.\"S\"::date", 1082), ("ARRAY['1']::text[]", 1009)] {
            assert_eq!(spelled_type(v), Some(oid), "{v}");
        }
        // A cast of the last operand is not the whole value's.
        for v in [
            "a - b::date", "s = 'x'::text", "d + 1::int", "j -> 'k'::text", "x = 1 and id = 1::int", "'1 day'::interval * 2::int",
            "ARRAY[1] || ARRAY[2]::bigint[]", "not (a)::text", "not a::text", "-b::text", "f(a) - (b)::date", "a::date - b::date", "lower(r)", "substr(b, 1, 2)",
        ] {
            assert_eq!(spelled_type(v), None, "{v}");
        }
        for v in ["s::int + 1", "'5'", "f(s)", "lower(s) || 'a'", "s::mood", "length(s) + length(t)", "(s)", "1"] {
            assert_eq!(spelled_type(v), None, "{v}");
        }
        assert_eq!(concatenated("a || 'b|c' || f(x, y)"), Some(vec!["a", "'b|c'", "f(x, y)"]));
        assert!(joins_strings("'5' || '6'") && !joins_strings("'5'") && !joins_strings("a || '6'"));
        // (Strings may stand for arrays, documents or byte strings.)
        assert!(!takes(STRINGS_JOINED, 23) && !takes(STRINGS_JOINED, 2950) && takes(STRINGS_JOINED, 1007) && takes(STRINGS_JOINED, 3802));
        assert!(takes(STRINGS_JOINED, 25) && takes(STRINGS_JOINED, 17) && takes(STRINGS_JOINED, 99_999));
        assert_eq!(concatenated("a | b"), None);
        assert_eq!(concatenated("a"), None);
        assert!(is_string("'it''s'") && !is_string("'a' + 'b'") && !is_string("a"));
        let (items, sources) = select_items("SELECT DISTINCT a AS x, f(b, c) y, 'k' FROM t WHERE a > 1").unwrap();
        assert_eq!((items, sources), (vec!["a", "f(b, c)", "'k'"], Some("t WHERE a > 1")));
        assert_eq!(select_items("SELECT 'a' || 'b' LIMIT 1").unwrap(), (vec!["'a' || 'b'"], None));
        assert!(select_items("SELECT * FROM t").is_none() && select_items("WITH w AS (SELECT 1) SELECT 2").is_none());
        assert_eq!(case_results("CASE WHEN a THEN 'x' WHEN b THEN f(c, d) ELSE NULL END"), Some(vec!["'x'", "f(c, d)", "NULL"]));
        assert_eq!(case_results("CASE WHEN a THEN CASE WHEN b THEN 1 END END"), None);
        assert_eq!(settled(&[Typed::Literal, Typed::Literal]), Typed::Uncertain);
        for v in ["true", "FALSE", "a > 1", "a IS NULL", "NOT b", "x IN (1, 2)"] {
            assert!(is_truth(v), "{v}");
        }
        for v in ["'true'", "a", "CASE WHEN a > 1 THEN 2 END", "f(a > 1)", "a + 1", "d -> 'k'"] {
            assert!(!is_truth(v), "{v}");
        }
        assert_eq!(in_parentheses("( true )"), Some("true"));
        for v in ["(a) + (b)", "(1, 2)", "(SELECT 1)", "f(a)", "()"] {
            assert_eq!(in_parentheses(v), None, "{v}");
        }
        assert_eq!(["1", "-1", "3000000000", "1.5", "1e3"].map(number_type), [Some(23), Some(23), Some(20), Some(1700), Some(1700)]);
        assert_eq!(["a1", "'1'", "", "1 + 1", "infinity"].map(number_type), [None; 5]);
        assert_eq!(["current_date", "LOCALTIME", "current_timestamp (3)"].map(clock_type), [Some(1082), Some(1083), Some(1184)]);
        assert_eq!(["current_date - 1", "current_user", "current_time()"].map(clock_type), [None; 3]);
        assert_eq!(settled(&[Typed::Literal, Typed::Known(23)]), Typed::Known(23));
        assert_eq!(settled(&[Typed::Known(20), Typed::Known(23)]), Typed::Known(20));
        assert_eq!(settled(&[Typed::Known(25), Typed::Known(23)]), Typed::Uncertain);
        assert_eq!(settled(&[Typed::Literal, Typed::Uncertain]), Typed::Uncertain);
    }

    #[test]
    fn a_value_that_is_a_column_name() {
        for v in ["s", "t.s", "\"S\"", "rb.\"S\"", "_a1"] {
            assert!(is_column_name(v), "{v}");
        }
        for v in ["'s'", "s || ''", "s::int", "1", "1.5", "f(s)", "null", "DEFAULT", "true", "a.b.c", "$1", "current_user", "-s", ""] {
            assert!(!is_column_name(v), "{v}");
        }
    }

    #[test]
    fn what_postgresql_assigns() {
        // Text goes into text alone; anything goes into text.
        for to in [23, 1700, 16, 1082, 1184, 2950, 3802, 17, 1007] {
            assert!(!assignable(25, to), "text into {to}");
            assert!(!assignable(1043, to), "varchar into {to}");
            assert!(assignable(to, 25), "{to} into text");
        }
        assert!(assignable(20, 23) && assignable(1700, 23) && assignable(701, 1700));
        assert!(!assignable(16, 23) && !assignable(23, 16) && !assignable(23, 1082) && !assignable(3802, 23));
        assert!(assignable(1082, 1184) && assignable(1184, 1082) && assignable(114, 3802));
        assert!(!assignable(1082, 1083) && !assignable(1083, 1082) && !assignable(1186, 1082) && !assignable(1114, 1266));
        assert!(assignable(1083, 1186) && assignable(1186, 1083) && assignable(1184, 1266) && assignable(1266, 1083));
        // A type not known here is not judged.
        assert!(assignable(25, 99_999) && assignable(99_999, 23));
    }
}
