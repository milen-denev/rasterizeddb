//! An item that reads the row beside it (`rql::lateral`), asked once for all
//! of the outer values it is run for: they are put into a relation of their
//! own, and the item is joined to that.
//!
//! ```text
//! SELECT u.v AS __v FROM u WHERE u.name = t.name AND u.kind = t.kind
//! SELECT u.v AS __v, __lat_o.__lat_n::text AS __lat_bk FROM u, <values> __lat_o
//!  WHERE u.name = __lat_o.__lat_o1 AND u.kind = __lat_o.__lat_o2
//! ```
//!
//! Each row comes with the number of the value it is for, so nothing turns on
//! how a value is written as text, or on how it compares. A function of the
//! item that answers anew each time is called for each of its rows, as when
//! the item is run for each value.

use rclite::Arc;

use super::cte::KeyedRows;
use super::distinct_on::{calls_an_aggregate, may_call_an_aggregate};
use super::join::{all_of, cancel_reason, find_keyword};
use super::lateral::{clause_end_of_from, conjuncts, is_word, items_before, names_word, quote, same_name, substitute, without_casts, word_at};
use super::type_modifier::TextTypmod;
use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::mvcc::transaction::TxId;

/// Fewer outer values are asked for one by one.
const FEWEST: usize = 16;
/// The most rows that are compared with each value beside those its
/// equalities find for it alone: all of the item's tables where no equality
/// joins them, and otherwise those of the values that are alike in what the
/// equalities read. A run for one value may read an index.
const MOST_COMPARED: u64 = 256;
/// The most pairs of a row and a value in one query.
const MOST_PAIRS: u64 = 1 << 24;
/// With an equality: rows of the item's tables that are read as fast as the
/// item is run for one value.
const READ_FOR_ONE: u64 = 1000;

/// The relation of the outer values, as the item names it.
const VALUES: &str = "__lat_o";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    /// All of its rows.
    Every,
    /// The first of them (`LIMIT 1`).
    First,
    /// One row of aggregates.
    Folded,
}

/// An item as this asks it, its outer columns read of [`VALUES`].
#[derive(Debug)]
struct Asked {
    kind: Kind,
    list: String,
    from: String,
    condition: String,
    order: String,
    /// Its tables.
    tables: Vec<String>,
    /// The outer columns that equal one of its own, counted through all the
    /// outer items.
    equal: Vec<usize>,
    /// Its list reads an outer column.
    list_reads: bool,
    /// The columns of [`VALUES`] an aggregate's list may read.
    keys: usize,
}

impl Asked {
    fn query(&self, values: &str, cap: usize) -> String {
        let mut sql = format!("SELECT {}, {VALUES}.__lat_n::text AS __lat_bk FROM {}, {values} {VALUES}", self.list, self.from);
        if !self.condition.is_empty() {
            sql.push_str(&format!(" WHERE {}", self.condition));
        }
        match self.kind {
            Kind::Folded => {
                sql.push_str(&format!(" GROUP BY {VALUES}.__lat_n"));
                if self.list_reads {
                    (1..=self.keys).for_each(|n| sql.push_str(&format!(", {VALUES}.__lat_o{n}")));
                }
            }
            Kind::First => sql.push_str(&format!(" {} LIMIT {}", self.order, cap + 1)),
            Kind::Every => sql.push_str(&format!(" {}", self.order)),
        }
        sql
    }
}

/// `body` as it is asked for all outer values. `alike(relation, column, n)`:
/// whether that column equals the outer value `n` by an equality a join finds
/// its rows by. `None` for a body of another shape: nested queries, grouping,
/// set operations, windows, and what is no table in its `FROM`.
fn read(
    body: &str,
    outers: &[(String, String, Vec<String>)],
    types: &[String],
    alike: &dyn Fn(&str, &str, usize) -> bool,
) -> Option<Asked> {
    let body = body.trim().trim_end_matches(';').trim_end();
    let lead = "SELECT".len();
    if !word_at(body, 0, "SELECT") || body.as_bytes().get(lead).is_some_and(|b| is_word(*b)) || names_word(&body[lead..], "SELECT") {
        return None;
    }
    const OTHERS: [&str; 11] =
        ["GROUP", "HAVING", "WINDOW", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "OFFSET", "LATERAL", "TABLESAMPLE"];
    if OTHERS.iter().any(|w| find_keyword(body, w, 0).is_some()) {
        return None;
    }
    let from = find_keyword(body, "FROM", 0)?;
    let list = body[lead..from].trim();
    if ["DISTINCT", "ALL"].iter().any(|w| word_at(list, 0, w) && list.as_bytes().get(w.len()).is_some_and(|b| !is_word(*b)))
        || names_word(list, "OVER")
        || crate::core::sql_scan::split_top_level(list, b',').iter().any(|item| item.trim().ends_with('*'))
    {
        return None;
    }
    let from_end = clause_end_of_from(body);
    let where_at = find_keyword(body, "WHERE", from).filter(|at| *at == from_end);
    let limit_at = find_keyword(body, "LIMIT", from_end);
    let order_at = find_keyword(body, "ORDER", from_end).filter(|at| limit_at.is_none_or(|limit| *at < limit));
    if limit_at.is_some_and(|at| !body[at + "LIMIT".len()..].trim().eq("1")) {
        return None;
    }
    let kind = match (calls_an_aggregate(list), limit_at) {
        (true, None) if order_at.is_none() => Kind::Folded,
        (true, _) => return None,
        (false, _) if may_call_an_aggregate(list) => return None,
        (false, Some(_)) => Kind::First,
        (false, None) => Kind::Every,
    };
    let mut text = body.len();
    let mut cut = |at: Option<usize>| -> String {
        let Some(at) = at else { return String::new() };
        let part = body[at..text].trim().to_string();
        text = at;
        part
    };
    cut(limit_at);
    let order = cut(order_at);
    let condition = cut(where_at);
    // (Whatever else there is after the items is of no shape known here.)
    if text != from_end && !body[from_end..text].trim().is_empty() {
        return None;
    }
    let items = body[from + "FROM".len()..from_end].trim();
    let tables = items_before(body, from_end);
    let named = |part: &str| outers.iter().any(|(alias, _, _)| names_word(part, alias));
    if tables.is_empty() || named(items) || tables.iter().any(|(_, relation)| relation.trim_start().starts_with('(')) {
        return None;
    }

    // An outer column cast to the type it has, or to a wider integer, joins
    // by none: a function's arguments are cast so.
    let own = |outer: usize, column: &str| -> &'static [&'static str] {
        let before: usize = outers[..outer].iter().map(|(_, _, columns)| columns.len()).sum();
        let Some(at) = outers[outer].2.iter().position(|c| c.eq_ignore_ascii_case(column)) else { return &[] };
        match types.get(before + at).map(|ty| ty.to_ascii_uppercase()).as_deref() {
            Some("SMALLINT") => &["smallint", "int2", "integer", "int", "int4", "bigint", "int8"],
            Some("INTEGER") => &["integer", "int", "int4", "bigint", "int8"],
            Some("BIGINT") => &["bigint", "int8"],
            Some("TEXT" | "VARCHAR") => &["text", "varchar", "character varying"],
            Some("UUID") => &["uuid"],
            Some("DATE") => &["date"],
            _ => &[],
        }
    };
    let word = |t: &str| !t.is_empty() && t.bytes().all(is_word) && !t.as_bytes()[0].is_ascii_digit();
    let plain = |text: &str| -> Option<(String, String)> {
        let Some((qualifier, name)) = text.trim().split_once('.') else {
            let [(only, _)] = tables.as_slice() else { return None };
            return word(text.trim()).then(|| (only.clone(), text.trim().to_string()));
        };
        (word(qualifier) && word(name)).then(|| (qualifier.to_string(), name.to_string()))
    };
    let outer_at = |side: &(String, String)| {
        let mut before = 0;
        for (alias, _, columns) in outers {
            if same_name(alias, &side.0) {
                return columns.iter().position(|c| c.eq_ignore_ascii_case(&side.1)).map(|at| before + at);
            }
            before += columns.len();
        }
        None
    };
    let joins = |term: &str| -> Option<usize> {
        let (left, right) = term.split_once('=')?;
        if right.contains('=') || left.ends_with(['<', '>', '!']) {
            return None;
        }
        let (left, right) = (plain(left)?, plain(right)?);
        let (inner, at) = match (outer_at(&left), outer_at(&right)) {
            (Some(at), None) => (right, at),
            (None, Some(at)) => (left, at),
            _ => return None,
        };
        let (_, relation) = tables.iter().find(|(name, _)| same_name(name, &inner.0))?;
        alike(relation, &inner.1, at).then_some(at)
    };
    let mut equal: Vec<usize> = Vec::new();
    let mut terms: Vec<String> = match condition.is_empty() {
        true => Vec::new(),
        false => conjuncts(condition["WHERE".len()..].trim()),
    };
    for term in terms.iter_mut().filter(|term| named(term)) {
        let mut bare = term.clone();
        for (at, (alias, _, _)) in outers.iter().enumerate() {
            bare = without_casts(&bare, alias, &|column: &str| own(at, column));
        }
        if let Some(at) = joins(&bare) {
            equal.push(at);
            *term = bare;
        }
    }
    let condition = if terms.is_empty() { String::new() } else { all_of(&terms) };

    let of_values = |part: &str| -> Option<String> {
        let mut part = part.to_string();
        let mut n = 0;
        for (alias, _, columns) in outers {
            let read: Vec<String> = (1..=columns.len()).map(|c| format!("{VALUES}.__lat_o{}", n + c)).collect();
            n += columns.len();
            part = substitute(&part, alias, columns, &read);
        }
        // (A whole row of it, or a column read in another spelling.)
        (!named(&part)).then_some(part)
    };
    Some(Asked {
        kind,
        list: of_values(list)?,
        from: items.to_string(),
        condition: of_values(&condition)?,
        order: of_values(&order)?,
        tables: tables.into_iter().map(|(_, relation)| relation).collect(),
        equal,
        list_reads: named(list),
        keys: outers.iter().map(|(_, _, columns)| columns.len()).sum(),
    })
}

/// The rows of the item `body` for each of `tuples`, the values it reads of
/// `outers`, with the `keys` of its tuple after its own columns. `one`: the
/// item is a value, and a second row for a tuple is PostgreSQL's 21000.
/// `body_of` writes the item for one tuple. `None` where it is no such item,
/// or is run faster for each tuple.
#[allow(clippy::too_many_arguments)]
pub(super) async fn asked_together(
    body: &str,
    outers: &[(String, String, Vec<String>)],
    types: &[String],
    tuples: &[Vec<Option<String>>],
    keys: &[Vec<String>],
    body_of: &(dyn Fn(usize) -> String + Sync),
    one: bool,
    database: &Arc<Database>,
    tx: TxId,
) -> Result<Option<KeyedRows>, String> {
    // Types whose text is read back as the same value.
    const READ_BACK: [&str; 11] = [
        "SMALLINT", "INTEGER", "BIGINT", "TEXT", "VARCHAR", "UUID", "DATE", "BOOLEAN", "TIMESTAMP", "TIMESTAMPTZ", "DOUBLE PRECISION",
    ];
    if tuples.len() < FEWEST || !types.iter().all(|ty| READ_BACK.iter().any(|t| ty.eq_ignore_ascii_case(t))) {
        return Ok(None);
    }
    let Some(asked) = read(body, outers, types, &|relation, column, at| alike(database, relation, column, &types[at])) else {
        return Ok(None);
    };
    let mut rows = 0u64;
    for table in &asked.tables {
        let table = table.trim().trim_matches('"');
        // (What is equal under a collation is not found by a join on text.)
        if database.schema_view(table).is_none_or(|view| super::collation::any(&view.schema().fields)) {
            return Ok(None);
        }
        rows = rows.saturating_add(super::join_parts::rows_about(database, table).await);
    }
    // `u.kind = t.kind AND u.at < t.at` pairs a row with every value of its
    // kind: ten kinds and two thousand values took twenty seconds so, and one
    // when each was asked for by itself.
    let of = tuples.len() as u64;
    let few = match most_alike(&asked.equal, asked.keys, tuples) {
        None => rows <= MOST_COMPARED && asked.tables.len() == 1,
        Some(1) => rows <= READ_FOR_ONE.saturating_mul(of),
        Some(alike) => rows.saturating_mul(alike) <= MOST_COMPARED.saturating_mul(of).min(MOST_PAIRS),
    };
    // Its first row of many: a call that is counted would be made for each.
    let anew = asked.kind == Kind::First && answers_anew(&asked.list, database);
    if !few || anew {
        return Ok(None);
    }

    let most = match asked.equal.is_empty() {
        true => (MOST_PAIRS / rows.max(1)) as usize,
        false => tuples.len(),
    };
    let mut all: KeyedRows = (Vec::new(), None);
    for (part, given) in tuples.chunks(most).enumerate() {
        let from = part * most;
        let mut temps: Vec<String> = Vec::new();
        let of_part = |at: usize| body_of(from + at);
        let keys = &keys[from..from + given.len()];
        let ran = Box::pin(rows_of(&asked, body, types, given, keys, &of_part, one, &mut temps, database, tx)).await;
        super::cte::drop_temps(database, &temps, tx).await;
        let Some((rows, scales)) = ran? else { return Ok(None) };
        // (The scale of a column that has none may differ from part to part.)
        if part > 0 && scales != all.1 {
            return Ok(None);
        }
        all.0.extend(rows);
        all.1 = scales;
    }
    Ok(Some(all))
}

/// How many of `tuples` are alike at most in the columns `equal`, of all
/// `keys` of them; `None` where there are no such columns.
fn most_alike(equal: &[usize], keys: usize, tuples: &[Vec<Option<String>>]) -> Option<u64> {
    if equal.is_empty() {
        return None;
    }
    if (0..keys).all(|at| equal.contains(&at)) {
        return Some(1);
    }
    let mut alike: std::collections::HashMap<Vec<&str>, u64> = std::collections::HashMap::new();
    for tuple in tuples {
        // (A NULL equals nothing.)
        let Some(values) = equal.iter().map(|at| tuple.get(*at).and_then(Option::as_deref)).collect::<Option<Vec<&str>>>() else {
            continue;
        };
        *alike.entry(values).or_default() += 1;
    }
    Some(alike.into_values().max().unwrap_or(1))
}

fn answers_anew(text: &str, database: &Arc<Database>) -> bool {
    super::replicated_values::calls_volatile(text)
        || super::generated::moves_a_sequence(text)
        || super::stored_calls::calls_volatile(database.id, text)
}

fn alike(database: &Arc<Database>, relation: &str, column: &str, ty: &str) -> bool {
    let Some(view) = database.schema_view(relation.trim().trim_matches('"')) else { return false };
    let fields = &view.schema().fields;
    let named = |f: &&crate::core::row::schema::SchemaField| !f.is_deleted && f.name.eq_ignore_ascii_case(column);
    let Some(field) = fields.iter().find(named) else { return false };
    let integer = |name: &str| ["SMALLINT", "INTEGER", "BIGINT"].iter().any(|t| name.eq_ignore_ascii_case(t));
    match field.literal_type() {
        // (A `character(n)` counts its blanks for nothing.)
        DbType::STRING => {
            !matches!(field.text_typmod(), Some(TextTypmod::Bpchar(_))) && ["TEXT", "VARCHAR"].iter().any(|t| ty.eq_ignore_ascii_case(t))
        }
        inner => super::lateral::cast_type_name(&inner).is_some_and(|name| name.eq_ignore_ascii_case(ty) || integer(&name) && integer(ty)),
    }
}

/// [`asked_together`]'s query and its rows, the relations made for it named
/// in `temps`.
#[allow(clippy::too_many_arguments)]
async fn rows_of(
    asked: &Asked,
    body: &str,
    types: &[String],
    tuples: &[Vec<Option<String>>],
    keys: &[Vec<String>],
    body_of: &(dyn Fn(usize) -> String + Sync),
    one: bool,
    temps: &mut Vec<String>,
    database: &Arc<Database>,
    tx: TxId,
) -> Result<Option<KeyedRows>, String> {
    // Anything that fails here is asked for each value, whose run says why.
    macro_rules! or_for_each {
        ($what:expr) => {
            match $what {
                Ok(done) => done,
                Err(e) => {
                    cancel_reason()?;
                    log::debug!("an item asked for {} outer values at once failed ({e}); run for each", tuples.len());
                    return Ok(None);
                }
            }
        };
    }
    let values = super::cte::temp_name_for("lat_o", body, 300);
    let columns: String = types.iter().enumerate().map(|(n, ty)| format!(", __lat_o{} {ty}", n + 1)).collect();
    or_for_each!(super::cte::create_temporary(&format!("CREATE TABLE {values} (__lat_n BIGINT{columns})"), database, tx).await);
    temps.push(values.clone());
    let names: String = (1..=types.len()).map(|n| format!(", __lat_o{n}")).collect();
    let mut at = 0;
    for part in tuples.chunks(2000) {
        cancel_reason()?;
        let mut insert = format!("INSERT INTO {values} (__lat_n{names}) VALUES ");
        for tuple in part {
            insert.push_str(if insert.ends_with(')') { ", (" } else { "(" });
            insert.push_str(&at.to_string());
            for value in tuple {
                insert.push_str(", ");
                insert.push_str(&value.as_deref().map_or_else(|| "NULL".to_string(), quote));
            }
            insert.push(')');
            at += 1;
        }
        or_for_each!(super::executor::run_statement(&insert, database, tx).await);
    }

    let cap = (tuples.len() * 64).clamp(1024, 500_000);
    let query = asked.query(&values, cap);
    let (got, got_scales) = or_for_each!(super::executor::run_query_rows_scaled(&query, database, tx).await);
    if asked.kind == Kind::First && got.len() > cap {
        return Ok(None);
    }
    let scales = got_scales.map(|mut scales| {
        scales.pop();
        scales
    });
    let mut seen = vec![false; tuples.len()];
    let mut rows: Vec<crate::core::row::row::Row> = Vec::with_capacity(got.len());
    for mut row in got {
        let Some(number) = row.columns.pop() else { return Ok(None) };
        let number = std::str::from_utf8(number.data.into_slice()).ok().and_then(|n| n.parse::<usize>().ok());
        let Some(number) = number.filter(|n| *n < tuples.len()) else { return Ok(None) };
        if std::mem::replace(&mut seen[number], true) {
            match asked.kind {
                Kind::First => continue,
                Kind::Folded => return Ok(None),
                Kind::Every if one => return Err("more than one row returned by a subquery used as an expression".to_string()),
                Kind::Every => {}
            }
        }
        with_keys(&mut row, &keys[number]);
        rows.push(row);
    }
    if asked.kind != Kind::Folded {
        return Ok(Some((rows, scales)));
    }

    // An aggregate has a row over none too: the same one for every value that
    // had no rows, unless its list says otherwise.
    let own = asked.list_reads || answers_anew(&asked.list, database);
    let mut empty: Option<crate::core::row::row::Row> = None;
    for (number, _) in seen.iter().enumerate().filter(|(_, seen)| !**seen) {
        let mut row = match empty.clone().filter(|_| !own) {
            Some(row) => row,
            None => {
                cancel_reason()?;
                let (mut got, _) = or_for_each!(super::executor::run_query_rows_scaled(&body_of(number), database, tx).await);
                let Some(row) = got.pop().filter(|_| got.is_empty()) else { return Ok(None) };
                empty = Some(row.clone());
                row
            }
        };
        with_keys(&mut row, &keys[number]);
        rows.push(row);
    }
    Ok(Some((rows, scales)))
}

fn with_keys(row: &mut crate::core::row::row::Row, keys: &[String]) {
    for key in keys {
        let mut block = crate::memory_pool::MEMORY_POOL.acquire(key.len());
        block.into_slice_mut().copy_from_slice(key.as_bytes());
        row.columns.push(crate::core::row::row::Column { schema_id: 0, data: block, column_type: DbType::STRING });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_alike_in_what_an_equality_reads_are_counted() {
        let tuple = |a: Option<&str>, b: &str| vec![a.map(str::to_string), Some(b.to_string())];
        let tuples = [tuple(Some("x"), "1"), tuple(Some("x"), "2"), tuple(Some("y"), "1"), tuple(None, "1"), tuple(None, "2"), tuple(None, "3")];
        assert_eq!(most_alike(&[], 2, &tuples), None);
        assert_eq!(most_alike(&[0], 2, &tuples), Some(2));
        assert_eq!(most_alike(&[1], 2, &tuples), Some(3));
        assert_eq!(most_alike(&[1, 0], 2, &tuples), Some(1));
    }

    #[test]
    fn an_item_is_joined_to_the_values_it_reads() {
        let outers = [("t".to_string(), "t".to_string(), vec!["a".to_string(), "b".to_string()])];
        let types = ["INTEGER".to_string(), "TEXT".to_string()];
        let query = |body: &str| {
            read(body, &outers, &types, &|_, column, _| column != "other").map(|asked| (asked.query("v", 9), !asked.equal.is_empty()))
        };
        for (body, want, by_equality) in [
            (
                "SELECT u.v AS __v FROM u WHERE u.k = (CAST((t.b) AS text)) AND u.n > 1",
                "SELECT u.v AS __v, __lat_o.__lat_n::text AS __lat_bk FROM u, v __lat_o WHERE u.k = __lat_o.__lat_o2 AND u.n > 1",
                true,
            ),
            (
                "SELECT v + random() FROM u WHERE k = t.b AND n = t.a ORDER BY v DESC LIMIT 1",
                "SELECT v + random(), __lat_o.__lat_n::text AS __lat_bk FROM u, v __lat_o WHERE k = __lat_o.__lat_o2 AND n = __lat_o.__lat_o1 ORDER BY v DESC LIMIT 10",
                true,
            ),
            (
                "SELECT name FROM u WHERE t.a >= lo AND t.a < hi",
                "SELECT name, __lat_o.__lat_n::text AS __lat_bk FROM u, v __lat_o WHERE __lat_o.__lat_o1 >= lo AND __lat_o.__lat_o1 < hi",
                false,
            ),
            (
                "SELECT count(*) FROM u WHERE u.other = t.a",
                "SELECT count(*), __lat_o.__lat_n::text AS __lat_bk FROM u, v __lat_o WHERE u.other = __lat_o.__lat_o1 GROUP BY __lat_o.__lat_n",
                false,
            ),
            (
                "SELECT max(v) + t.a FROM u WHERE k = t.b",
                "SELECT max(v) + __lat_o.__lat_o1, __lat_o.__lat_n::text AS __lat_bk FROM u, v __lat_o WHERE k = __lat_o.__lat_o2 GROUP BY __lat_o.__lat_n, __lat_o.__lat_o1, __lat_o.__lat_o2",
                true,
            ),
        ] {
            let (text, equality) = query(body).unwrap_or_else(|| panic!("{body}"));
            // (Terms joined together may stand in parentheses.)
            let bare = |text: &str| text.replace(['(', ')'], "").split_whitespace().collect::<Vec<_>>().join(" ");
            assert_eq!((bare(&text), equality), (bare(want), by_equality), "{body}");
        }
        for body in [
            "SELECT * FROM u WHERE k = t.b",
            "SELECT v FROM u WHERE k = t.b GROUP BY v",
            "SELECT v FROM u WHERE k = t.b LIMIT 2",
            "SELECT v FROM u WHERE k = t.b UNION SELECT 1",
            "SELECT DISTINCT v FROM u WHERE k = t.b",
            "SELECT v FROM u WHERE k = (SELECT t.b)",
            "SELECT v FROM (SELECT 1 AS v) u WHERE v = t.a",
            "SELECT v FROM u JOIN w ON w.k = t.b",
            "SELECT count(*) OVER () FROM u WHERE k = t.b",
            "SELECT v FROM u WHERE k = t.B2",
            "SELECT count(*) FROM u WHERE k = t.b LIMIT 1",
        ] {
            assert!(query(body).is_none(), "{body}");
        }
    }
}
