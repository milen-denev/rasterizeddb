//! Relations a `FROM` list computes rather than reads: `(VALUES (…), (…))
//! alias(cols)`, `generate_series(start, stop [, step])`, `unnest(array
//! [, …])` and the jsonb ones (`jsonb_each[_text]`,
//! `jsonb_array_elements[_text]`, `jsonb_object_keys`,
//! `json[b]_to_record[set]`), `regexp_matches`, `regexp_split_to_table`,
//! `string_to_table`, `jsonb_path_query`, `JSON_TABLE` and `ROWS FROM (…)`,
//! each optionally `WITH ORDINALITY`.
//!
//! Each was "relation '…' does not exist", though `generate_series` is how
//! applications fill a calendar and test fixtures make rows, and `unnest`
//! how an ORM passes a list. Their arguments are constants, so the rows are
//! computed once and the item materialised into a statement temporary, as a
//! CTE or a derived table is (`cte::materialize_derived`); the describe path
//! takes the columns alone (`columns_of`). A call reading another relation's
//! column (`generate_series(1, t.n)`) is refused here with a message
//! `lateral::is_outer_reference_refusal` recognises, and is then run as the
//! implicit `LATERAL` item it is (`core::rql::lateral`). A set-returning call
//! inside an expression is refused (0A000).

use crate::core::cancel::{A_ROW, must_turn, turn};
use crate::core::db_type::DbType;
use crate::core::large_memory::Growth;
use crate::core::rql::expr::{ArithOp, Value};
use crate::core::rql::pg_numeric::PgNum;
use crate::core::rql::wide_numeric::AnyNum;

/// The most messages of a topic one item may read.
#[cfg(feature = "broker")]
const MAX_MESSAGES: usize = 1_000_000;
/// What one row of one short value takes while the rows are made.
const ROW_BYTES: u64 = 96;

/// One computed `FROM` item found in a statement.
#[derive(Debug, Clone)]
pub struct Item {
    /// The byte range of the item in the statement, alias and column list
    /// included.
    pub start: usize,
    pub end: usize,
    pub kind: Kind,
    /// The alias the statement gives it, or the function's name.
    pub alias: String,
    /// The column names as the statement gives them.
    pub columns: Vec<String>,
    pub ordinality: bool,
}

#[derive(Debug, Clone)]
pub enum Kind {
    /// Each row's values as written.
    Values(Vec<Vec<String>>),
    GenerateSeries(Vec<String>),
    Unnest(Vec<String>),
    /// A jsonb set-returning function and its arguments.
    Jsonb(JsonbFn, Vec<String>),
    /// `regexp_matches` and `jsonb_path_query`: a row per match or item.
    Found(Finder, Vec<String>),
    /// `ROWS FROM (f(…), g(…))`: their rows side by side.
    Together(Vec<Item>),
    /// `JSON_TABLE(doc, path COLUMNS (…))`, the columns and what follows
    /// them one literal (`more_syntax`).
    JsonTable(Vec<String>),
    /// `broker_read(topic, …)`, `broker_read_binary(topic, …)`: a broker
    /// topic's messages, once the session has let the statement read the
    /// topic ([`let_read_topic`]).
    Topic { args: Vec<String>, binary: bool },
    /// `pg_logical_slot_get_changes(slot, …)`, which consumes, and
    /// `pg_logical_slot_peek_changes(slot, …)`: a replication slot's changes
    /// (`slot_changes`).
    Slot { args: Vec<String>, consume: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Finder {
    RegexpMatches,
    JsonbPathQuery,
}

/// The jsonb functions a `FROM` item may call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonbFn {
    Each,
    EachText,
    ArrayElements,
    ArrayElementsText,
    ObjectKeys,
    ToRecord,
    ToRecordset,
    /// The `json` forms: the text as stored, an object's members in the
    /// order written (and each of them), a value's own spelling.
    JsonEach,
    JsonEachText,
    JsonArrayElements,
    JsonArrayElementsText,
    JsonObjectKeys,
    JsonToRecord,
    JsonToRecordset,
}

impl JsonbFn {
    /// Whether its columns are those of a column definition list.
    fn gives_records(self) -> bool {
        matches!(self, JsonbFn::ToRecord | JsonbFn::ToRecordset | JsonbFn::JsonToRecord | JsonbFn::JsonToRecordset)
    }

    /// Whether it reads the document's text as stored ([`json_rows`]).
    fn reads_text(self) -> bool {
        matches!(
            self,
            JsonbFn::JsonEach
                | JsonbFn::JsonEachText
                | JsonbFn::JsonArrayElements
                | JsonbFn::JsonArrayElementsText
                | JsonbFn::JsonObjectKeys
                | JsonbFn::JsonToRecord
                | JsonbFn::JsonToRecordset
        )
    }
}

/// Each jsonb function's name, longest first where one begins another.
const JSONB_FUNCTIONS: &[(&str, JsonbFn)] = &[
    ("JSONB_ARRAY_ELEMENTS_TEXT", JsonbFn::ArrayElementsText),
    ("JSONB_ARRAY_ELEMENTS", JsonbFn::ArrayElements),
    ("JSONB_EACH_TEXT", JsonbFn::EachText),
    ("JSONB_EACH", JsonbFn::Each),
    ("JSONB_OBJECT_KEYS", JsonbFn::ObjectKeys),
    ("JSONB_TO_RECORDSET", JsonbFn::ToRecordset),
    ("JSONB_TO_RECORD", JsonbFn::ToRecord),
    ("JSON_ARRAY_ELEMENTS_TEXT", JsonbFn::JsonArrayElementsText),
    ("JSON_ARRAY_ELEMENTS", JsonbFn::JsonArrayElements),
    ("JSON_EACH_TEXT", JsonbFn::JsonEachText),
    ("JSON_EACH", JsonbFn::JsonEach),
    ("JSON_OBJECT_KEYS", JsonbFn::JsonObjectKeys),
    ("JSON_TO_RECORDSET", JsonbFn::JsonToRecordset),
    ("JSON_TO_RECORD", JsonbFn::JsonToRecord),
];

/// The other functions a `FROM` list computes rows by.
const ROW_FUNCTIONS: &[&str] = &[
    "GENERATE_SERIES", "GENERATE_SUBSCRIPTS", "UNNEST", "REGEXP_SPLIT_TO_TABLE", "REGEXP_MATCHES", "STRING_TO_TABLE",
    "JSONB_PATH_QUERY", "JSON_TABLE", "TS_STAT", "__RDB_ROWS_FROM", "__RDB_JSON_TABLE",
];

/// Whether `name`, unquoted, is that of a function the engine computes rows
/// by in a `FROM` list.
pub(crate) fn is_row_function(name: &str) -> bool {
    JSONB_FUNCTIONS.iter().map(|(f, _)| f).chain(ROW_FUNCTIONS).any(|f| f.eq_ignore_ascii_case(name))
}

/// Whether `call`, a call of an [`is_row_function`] as written, has the
/// arguments its reader takes: it is computed then, whatever table has the
/// name. `JSON_TABLE` and `ts_stat` are written out as another item before a
/// statement runs (`more_syntax`); one that is not is a call of neither.
pub(crate) fn computes(call: &str) -> bool {
    let written_out = ["JSON_TABLE", "TS_STAT"].iter().any(|f| crate::core::sql_scan::starts_with_keyword(call, f));
    match written_out {
        true => crate::core::rql::more_syntax::rewrite(call)
            .is_some_and(|text| !["JSON_TABLE", "TS_STAT"].iter().any(|f| crate::core::sql_scan::starts_with_keyword(&text, f))),
        false => item_at(call, 0, call.len()).is_some(),
    }
}

/// A computed relation: its column names and types, and its rows as SQL
/// literals (`NULL` for a NULL).
#[derive(Debug, Clone)]
pub struct Computed {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<String>>,
}

/// A computed relation's column: its name, its type and that as SQL.
pub(crate) type Column = (String, DbType, String);

const CLAUSE_ENDS: &[&str] = &["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "FOR", "WINDOW", "RETURNING", "ON"];

/// The first computed item of the statement's top-level `FROM` list (or a
/// `JOIN`'s right side), `None` when it has none.
pub fn next_item(sql: &str) -> Option<Item> {
    use crate::core::rql::join::find_keyword;
    let mut search = 0usize;
    // `DELETE FROM t USING unnest(…) AS v(id)`: the list a DELETE reads.
    let mut using = if crate::core::sql_scan::starts_with_keyword(sql.trim_start(), "DELETE") {
        find_keyword(sql, "USING", 0).map(|at| at + "USING".len())
    } else {
        None
    };
    while let Some(list_start) = using.take().or_else(|| find_keyword(sql, "FROM", search).map(|from| from + 4)) {
        // The list runs past each join's `ON`: stopping at the first one saw
        // only the first `JOIN`, so `a JOIN b ON … JOIN (VALUES …) m(x) ON …`
        // left its `VALUES` item unread ("missing FROM-clause entry for
        // table m").
        let list_end = CLAUSE_ENDS
            .iter()
            .filter(|k| **k != "ON")
            .filter_map(|k| find_keyword(sql, k, list_start))
            .filter(|p| *p > list_start)
            .min()
            .unwrap_or(sql.len());
        // Item starts: after FROM, after a top-level comma, after JOIN.
        let mut starts = vec![list_start];
        let bytes = sql.as_bytes();
        let (mut depth, mut i) = (0i32, list_start);
        while i < list_end {
            if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
                i = end.max(i + 1);
                continue;
            }
            match bytes[i] {
                b'(' => depth += 1,
                b')' => depth -= 1,
                b',' if depth == 0 => starts.push(i + 1),
                _ => {}
            }
            i += 1;
        }
        let mut join_from = list_start;
        while let Some(at) = find_keyword(sql, "JOIN", join_from).filter(|p| *p < list_end) {
            starts.push(at + 4);
            join_from = at + 4;
        }
        starts.sort_unstable();
        for start in starts {
            let lead = sql[start..].len() - sql[start..].trim_start().len();
            // One item ends where its own `ON` begins.
            let item_end = find_keyword(sql, "ON", start).filter(|p| *p < list_end).unwrap_or(list_end);
            if let Some(item) = item_at(sql, start + lead, item_end) {
                return Some(item);
            }
        }
        search = list_start.max(search);
    }
    None
}

fn item_at(sql: &str, at: usize, limit: usize) -> Option<Item> {
    let rest = &sql[at..];
    let upper: String = rest.chars().take(32).collect::<String>().to_ascii_uppercase();
    let jsonb = JSONB_FUNCTIONS.iter().find(|(name, _)| {
        upper.starts_with(name) && upper.as_bytes().get(name.len()).is_none_or(|b| !crate::core::sql_scan::is_identifier_byte(*b))
    });
    let (kind_name, open) = if let Some((name, _)) = jsonb {
        (*name, at + name.len())
    } else if upper.starts_with("GENERATE_SERIES") {
        ("GENERATE_SERIES", at + "GENERATE_SERIES".len())
    } else if upper.starts_with("GENERATE_SUBSCRIPTS") {
        ("GENERATE_SUBSCRIPTS", at + "GENERATE_SUBSCRIPTS".len())
    } else if let Some(name) = ["BROKER_READ_BINARY", "BROKER_READ", "PG_LOGICAL_SLOT_GET_CHANGES", "PG_LOGICAL_SLOT_PEEK_CHANGES", "REGEXP_SPLIT_TO_TABLE", "REGEXP_MATCHES", "STRING_TO_TABLE", "JSONB_PATH_QUERY", "__RDB_ROWS_FROM", "__RDB_JSON_TABLE"]
        .into_iter()
        .find(|n| upper.starts_with(n) && !upper.as_bytes().get(n.len()).is_some_and(|b| crate::core::sql_scan::is_identifier_byte(*b)))
    {
        (name, at + name.len())
    } else if upper.starts_with("UNNEST") {
        ("UNNEST", at + "UNNEST".len())
    } else if rest.starts_with('(') && crate::core::sql_scan::starts_with_keyword(rest[1..].trim_start(), "VALUES") {
        ("VALUES", at)
    } else {
        return None;
    };
    let open = open + (sql[open..].len() - sql[open..].trim_start().len());
    if sql.as_bytes().get(open) != Some(&b'(') {
        return None;
    }
    let close = crate::core::sql_scan::matching_close(sql, open)?;
    let inside = &sql[open + 1..close];
    let kind = match kind_name {
        "VALUES" => {
            let body = inside.trim_start();
            let body = body[6..].trim();
            let mut rows = Vec::new();
            for tuple in crate::core::sql_scan::split_top_level(body, b',') {
                let t = tuple.trim();
                let inner = t.strip_prefix('(').and_then(|x| x.strip_suffix(')'))?;
                rows.push(crate::core::sql_scan::split_top_level(inner, b',').iter().map(|v| v.trim().to_string()).collect());
            }
            Kind::Values(rows)
        }
        name => {
            let args: Vec<String> = if inside.trim().is_empty() {
                Vec::new()
            } else {
                crate::core::sql_scan::split_top_level(inside, b',').iter().map(|a| a.trim().to_string()).collect()
            };
            match jsonb {
                Some((_, f)) => Kind::Jsonb(*f, args),
                None if name == "UNNEST" => Kind::Unnest(args),
                None if name == "REGEXP_SPLIT_TO_TABLE" => Kind::Unnest(vec![format!("regexp_split_to_array({inside})")]),
                None if name == "STRING_TO_TABLE" => Kind::Unnest(vec![format!("string_to_array({inside})")]),
                None if name == "REGEXP_MATCHES" => Kind::Found(Finder::RegexpMatches, args),
                None if name == "JSONB_PATH_QUERY" => Kind::Found(Finder::JsonbPathQuery, args),
                None if name == "BROKER_READ" => Kind::Topic { args, binary: false },
                None if name == "BROKER_READ_BINARY" => Kind::Topic { args, binary: true },
                None if name == "PG_LOGICAL_SLOT_GET_CHANGES" => Kind::Slot { args, consume: true },
                None if name == "PG_LOGICAL_SLOT_PEEK_CHANGES" => Kind::Slot { args, consume: false },
                None if name == "__RDB_JSON_TABLE" => Kind::JsonTable(args),
                None if name == "__RDB_ROWS_FROM" => {
                    Kind::Together(args.iter().map(|a| item_at(a, 0, a.len()).or_else(|| of_one_value(a))).collect::<Option<Vec<_>>>()?)
                }
                // `generate_subscripts(a, dim [, reverse])`: the subscripts
                // of that dimension; none for a NULL or an empty array. It
                // was "relation 'generate_subscripts(…' does not exist".
                None if name == "GENERATE_SUBSCRIPTS" => {
                    let (array, dimension) = match args.as_slice() {
                        [array, dimension] | [array, dimension, _] => (array, dimension),
                        _ => return None,
                    };
                    let first = format!("coalesce(array_lower({array}, {dimension}), 1)");
                    let last = format!("coalesce(array_upper({array}, {dimension}), 0)");
                    let reverse = args.get(2).is_some_and(|r| r.eq_ignore_ascii_case("true"));
                    Kind::GenerateSeries(if reverse {
                        vec![last, first, "-1".to_string()]
                    } else {
                        vec![first, last]
                    })
                }
                None => Kind::GenerateSeries(args),
            }
        }
    };
    // The tail: [WITH ORDINALITY] [AS] [alias] [(columns)].
    let mut cursor = close + 1;
    let word_at = |c: usize| -> (usize, String) {
        let s = &sql[c..limit.max(c)];
        let lead = s.len() - s.trim_start().len();
        let w: String = s[lead..].chars().take_while(|ch| ch.is_alphanumeric() || *ch == '_' || *ch == '"').collect();
        (c + lead, w)
    };
    let mut ordinality = false;
    let (p, w) = word_at(cursor);
    if w.eq_ignore_ascii_case("WITH") {
        let (q, w2) = word_at(p + 4);
        if w2.eq_ignore_ascii_case("ORDINALITY") {
            ordinality = true;
            cursor = q + w2.len();
        }
    }
    let (p, w) = word_at(cursor);
    let mut alias = None;
    if w.eq_ignore_ascii_case("AS") {
        let (q, name) = word_at(p + 2);
        alias = Some(name.trim_matches('"').to_string());
        cursor = q + name.len();
    } else if !w.is_empty() && !is_keyword(&w) {
        alias = Some(w.trim_matches('"').to_string());
        cursor = p + w.len();
    }
    let mut columns = Vec::new();
    let s = &sql[cursor..limit.max(cursor)];
    let lead = s.len() - s.trim_start().len();
    if alias.is_some() && s[lead..].starts_with('(') {
        let open = cursor + lead;
        let close = crate::core::sql_scan::matching_close(sql, open)?;
        // A column definition list (`jsonb_to_record(…) AS r(a int, b
        // text)`) keeps each type after its name.
        columns = crate::core::sql_scan::split_top_level(&sql[open + 1..close], b',')
            .iter()
            .map(|c| {
                let c = c.trim();
                match c.split_once(char::is_whitespace) {
                    Some((name, ty)) => format!("{} {}", name.trim_matches('"'), ty.trim()),
                    None => c.trim_matches('"').to_string(),
                }
            })
            .collect();
        cursor = close + 1;
    }
    let lowered = kind_name.to_ascii_lowercase();
    let default = match kind_name {
        "GENERATE_SERIES" => "generate_series",
        "UNNEST" => "unnest",
        "VALUES" => "",
        "__RDB_ROWS_FROM" => "rows_from",
        "__RDB_JSON_TABLE" => "json_table",
        _ => lowered.as_str(),
    };
    let alias = match alias {
        Some(a) if !a.is_empty() => a,
        _ if kind_name == "VALUES" => return None,
        _ => default.to_string(),
    };
    Some(Item { start: at, end: cursor, kind, alias, columns, ordinality })
}

/// `call`, a function of one value, as the item of one row it is beside others
/// in `ROWS FROM (…)`.
fn of_one_value(call: &str) -> Option<Item> {
    let open = call.find('(')?;
    let name = call[..open].trim();
    let one = crate::core::rql::expr::is_function(name) || ["cast", "extract"].iter().any(|f| name.eq_ignore_ascii_case(f));
    if !one || crate::core::sql_scan::matching_close(call, open)? + 1 != call.trim_end().len() {
        return None;
    }
    let column = crate::core::rql::distinct_on::figure_name(call);
    let kind = Kind::Values(vec![vec![call.to_string()]]);
    Some(Item { start: 0, end: call.len(), kind, alias: column.clone(), columns: vec![column], ordinality: false })
}

fn is_keyword(word: &str) -> bool {
    [
        "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "FOR", "WINDOW", "JOIN",
        "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "ON", "USING", "RETURNING", "WITH",
    ]
    .iter()
    .any(|k| k.eq_ignore_ascii_case(word))
}

/// A constant argument's value. One reading a column has no value here: a
/// lateral reference.
pub(super) fn constant(text: &str, what: &str) -> Result<Value, String> {
    // In another zone than UTC a wall clock says that it is one.
    evaluated(text, what, !crate::core::session_zone::current().is_utc()).map(|(value, _)| value)
}

/// [`constant`]'s value and the expression it came from; with `walls` a
/// `timestamp` is told from a `timestamptz` as `DbType::TIMESTAMP`.
fn evaluated(text: &str, what: &str, walls: bool) -> Result<(Value, crate::core::rql::expr::Expr), String> {
    let expr = crate::core::rql::expr::parse(text, &[]).map_err(|_| {
        format!("{what} over another relation's column ('{text}', a LATERAL reference) is not supported yet")
    })?;
    let value = crate::core::rql::expr::eval_aggregate_argument(&expr, &crate::core::row::row::Row::default(), &[])?;
    let value = match value {
        Value::Data { bytes, db_type: DbType::DATETIME } if walls && crate::core::rql::zoned::is_wall(&expr) => {
            Value::Data { bytes, db_type: DbType::TIMESTAMP }
        }
        value => value,
    };
    let value = match crate::core::rql::expr::display_scale(&expr) {
        Some(scale) => crate::core::rql::pg_functions::shown_at(value, scale),
        None => value,
    };
    Ok((value, expr))
}

/// Values of one column: the `timestamp`s among `timestamptz`s as the instants
/// they name in the session's zone ([`constant`] tells the two apart there).
fn one_kind_of_timestamp<'a>(values: impl Iterator<Item = &'a mut Value>) {
    let values: Vec<&mut Value> = values.collect();
    if !values.iter().any(|v| v.db_type() == Some(&DbType::TIMESTAMP)) || !values.iter().any(|v| v.db_type() == Some(&DbType::DATETIME)) {
        return;
    }
    let zone = crate::core::session_zone::current();
    for value in values {
        if let Value::Data { bytes, db_type } = value
            && *db_type == DbType::TIMESTAMP
            && let Ok(wall) = <[u8; 8]>::try_from(bytes.as_slice())
        {
            *bytes = zone.to_utc(i64::from_le_bytes(wall)).to_le_bytes().to_vec();
            *db_type = DbType::DATETIME;
        }
    }
}

/// The type of an argument whose value is NULL, as it is written: `CAST(NULL
/// AS bigint)` is a bigint. `None` where nothing tells it, or it is text,
/// which a bare NULL is taken for too.
fn null_type(text: &str) -> Option<DbType> {
    let expr = crate::core::rql::expr::parse(text, &[]).ok()?;
    let ty = match crate::core::rql::expr::static_type(&expr) {
        DbType::DATETIME if crate::core::rql::zoned::is_wall(&expr) => DbType::TIMESTAMP,
        ty => ty,
    };
    Some(ty).filter(|t| !matches!(t, DbType::STRING | DbType::NULL))
}

pub(super) fn literal_of(value: &Value) -> Result<String, String> {
    match value {
        Value::Null => Ok("NULL".to_string()),
        Value::Data { bytes, db_type: DbType::DECIMAL } => {
            Ok(crate::core::rql::expr::decimal_value_as_pgnum(bytes)?.to_text())
        }
        Value::Data { bytes, db_type } => crate::core::rql::subquery::value_to_literal(db_type, bytes)
            .ok_or_else(|| format!("a {} value could not be materialised", crate::core::value_codec::pg_input_type_name(db_type))),
    }
}

/// The SQL type a column of `db_type` is declared with in the temporary.
pub(crate) fn sql_type(db_type: &DbType, scale: Option<u32>, timestamp: bool) -> String {
    match db_type {
        DbType::I16 => "SMALLINT".into(),
        DbType::F32 => "REAL".into(),
        DbType::TIMESTAMP => "TIMESTAMP".into(),
        DbType::I32 => "INTEGER".into(),
        DbType::I64 => "BIGINT".into(),
        DbType::DECIMAL => match scale {
            Some(s) => format!("NUMERIC(38,{s})"),
            None => "NUMERIC".into(),
        },
        DbType::F64 => "DOUBLE PRECISION".into(),
        DbType::BOOL => "BOOLEAN".into(),
        DbType::DATE => "DATE".into(),
        DbType::DATETIME if timestamp => "TIMESTAMP".into(),
        DbType::DATETIME => "TIMESTAMPTZ".into(),
        DbType::INTERVAL => "INTERVAL".into(),
        DbType::UUID => "UUID".into(),
        DbType::JSONB => "JSONB".into(),
        // `unnest(answers)` over an `inet[]`: addresses, so `x <<= net` reads.
        DbType::INET => "INET".into(),
        DbType::CIDR => "CIDR".into(),
        // As itself, or `string_agg` joined a bytea's printed form and a
        // range aggregate met text.
        DbType::BYTEA => "BYTEA".into(),
        DbType::TIME => "TIME".into(),
        other if crate::core::rql::pg_functions::is_range(other) => {
            crate::core::value_codec::pg_input_type_name(other).to_ascii_uppercase()
        }
        _ => "TEXT".into(),
    }
}

/// Memory for `rows` short rows, while they are made.
fn room_for(rows: usize) -> Result<Growth, String> {
    let mut room = Growth::default();
    room.reach(rows as u64 * ROW_BYTES)?;
    Ok(room)
}

/// The item's rows, computed from its constant arguments.
pub fn compute(item: &Item) -> Result<Computed, String> {
    let computed = match &item.kind {
        Kind::GenerateSeries(args) => {
            let (column, mut series) = generate_series(args, &item.alias)?;
            let mut rows = Vec::new();
            let mut room = Growth::default();
            let mut bytes = 0u64;
            while let Some(value) = series.next_value()? {
                bytes += ROW_BYTES + value.len() as u64;
                room.reach(bytes)?;
                rows.push(vec![value]);
            }
            Computed { columns: vec![column], rows }
        }
        Kind::Unnest(args) => unnest(args)?,
        Kind::Values(rows) => values(rows)?,
        Kind::Jsonb(f, args) => jsonb_rows(*f, args, &item.columns)?,
        Kind::Found(f, args) => found(*f, args)?,
        Kind::Together(items) => together(items)?,
        Kind::JsonTable(args) => json_table(args)?,
        Kind::Topic { binary, .. } => topic_columns(*binary),
        Kind::Slot { .. } => slot_columns(),
    };
    finished(item, computed)
}

/// An item's columns, and its rows as they are asked for: a series' are made
/// then, so one of any length takes no memory of its own.
pub(crate) struct Filling {
    pub(crate) columns: Vec<Column>,
    rows: Rows,
    /// The rows given, which an ordinality counts.
    given: u64,
    ordinality: bool,
    /// The most rows to give in all.
    most: u64,
}

enum Rows {
    Made(std::vec::IntoIter<Vec<String>>),
    Series(Series),
    /// A slot's, which the statement keeps, and how many were given.
    #[cfg(feature = "logical_replication")]
    Kept(crate::core::rql::slot_changes::Rows, usize),
}

impl Filling {
    /// The next rows, `n` at most; none when there are no more.
    pub(crate) fn next_rows(&mut self, n: usize) -> Result<Vec<Vec<String>>, String> {
        let mut out = Vec::new();
        while out.len() < n && self.given < self.most {
            let row = match &mut self.rows {
                Rows::Made(rows) => rows.next(),
                Rows::Series(series) => series.next_value()?.map(|value| match self.ordinality {
                    true => vec![value, (self.given + 1).to_string()],
                    false => vec![value],
                }),
                #[cfg(feature = "logical_replication")]
                Rows::Kept(rows, at) => {
                    let mut row = rows.get(*at).cloned();
                    *at += 1;
                    if self.ordinality && let Some(row) = &mut row {
                        row.push((self.given + 1).to_string());
                    }
                    row
                }
            };
            let Some(row) = row else { break };
            self.given += 1;
            out.push(row);
        }
        Ok(out)
    }

    /// Gives `n` rows at most.
    pub(crate) fn stop_after(&mut self, n: u64) {
        self.most = n;
    }

    /// Whether this is a series of more than `n` rows.
    pub(crate) fn is_longer_than(&self, n: u64) -> Result<bool, String> {
        match &self.rows {
            Rows::Series(series) if self.most > n => series.is_longer_than(n),
            _ => Ok(false),
        }
    }
}

/// [`compute_in`], with a series' rows not made yet.
pub(crate) async fn filling(item: &Item, database: &rclite::Arc<crate::core::database::Database>) -> Result<Filling, String> {
    let filling = |columns, rows| Filling { columns, rows, given: 0, ordinality: item.ordinality, most: u64::MAX };
    if let Kind::GenerateSeries(args) = &item.kind {
        let (column, series) = generate_series(args, &item.alias)?;
        let named = finished(item, Computed { columns: vec![column], rows: Vec::new() })?;
        return Ok(filling(named.columns, Rows::Series(series)));
    }
    if let Kind::Slot { args, consume } = &item.kind {
        #[cfg(feature = "logical_replication")]
        {
            // The item is made out before the slot is read.
            let named = finished(item, slot_columns())?;
            let rows = Box::pin(crate::core::rql::slot_changes::rows(args, *consume, database)).await?;
            return Ok(filling(named.columns, Rows::Kept(rows, 0)));
        }
        #[cfg(not(feature = "logical_replication"))]
        {
            let _ = (args, consume);
            return Err("0A000: this build has no logical replication".to_string());
        }
    }
    // Made side by side with nothing read, the slot's rows would be missing.
    if matches!(&item.kind, Kind::Together(items) if items.iter().any(|i| matches!(i.kind, Kind::Slot { .. }))) {
        return Err("0A000: a replication slot's changes in ROWS FROM (…) are not supported; name the function in FROM".to_string());
    }
    let computed = compute_in(item, database).await?;
    Ok(filling(computed.columns, Rows::Made(computed.rows.into_iter())))
}

/// The item's columns as they are declared, a series' without making a row.
pub(crate) fn declared(item: &Item) -> Result<Vec<Column>, String> {
    let Kind::GenerateSeries(args) = &item.kind else { return Ok(compute(item)?.columns) };
    let (column, _) = generate_series(args, &item.alias)?;
    Ok(finished(item, Computed { columns: vec![column], rows: Vec::new() })?.columns)
}

/// [`compute`], for an item that reads the database too: a broker topic's
/// messages.
async fn compute_in(item: &Item, database: &crate::core::database::Database) -> Result<Computed, String> {
    let Kind::Topic { args, binary } = &item.kind else { return compute(item) };
    let mut computed = topic_columns(*binary);
    #[cfg(feature = "broker")]
    {
        let unvouched = "broker_read reads as the role of the session that runs the statement; it cannot be called from a stored definition (not supported)";
        let read = crate::core::broker::sql::ReadArgs::parse(args, *binary)?;
        if !crate::core::cancel::current().is_some_and(|s| s.holds(|t: &ReadableTopic| t.0 == read.topic)) {
            return Err(unvouched.to_string());
        }
        computed.rows = crate::core::broker::sql::read_for_select(&database.broker, &read, MAX_MESSAGES).await?;
    }
    #[cfg(not(feature = "broker"))]
    {
        let _ = (args, database, &mut computed);
        return Err("broker_read: this build has no message broker (not supported)".to_string());
    }
    #[allow(unreachable_code)]
    finished(item, computed)
}

/// A topic the running statement's role may read, kept with the statement
/// ([`crate::core::cancel::StatementCancel::hold`]): nothing in the
/// statement's text says so, where another could copy it.
struct ReadableTopic(String);

/// Lets the running statement read `topic`: the session's role may.
pub fn let_read_topic(topic: String) {
    if let Some(statement) = crate::core::cancel::current() {
        statement.hold(std::sync::Arc::new(ReadableTopic(topic)));
    }
}

fn topic_columns(binary: bool) -> Computed {
    let column = |name: &str, ty: DbType, sql: &str| (name.to_string(), ty, sql.to_string());
    let (value, value_sql) = if binary { (DbType::BYTEA, "BYTEA") } else { (DbType::STRING, "TEXT") };
    Computed {
        columns: vec![
            column("partition", DbType::I32, "INTEGER"),
            column("offset", DbType::I64, "BIGINT"),
            column("time", DbType::DATETIME, "TIMESTAMPTZ"),
            column("key", value.clone(), value_sql),
            column("value", value, value_sql),
            column("headers", DbType::JSONB, "JSONB"),
        ],
        rows: Vec::new(),
    }
}

/// As the call alone is described (`pgwire::logical_replication`): a
/// position is text here, there being no `pg_lsn`.
fn slot_columns() -> Computed {
    let column = |name: &str| (name.to_string(), DbType::STRING, "TEXT".to_string());
    Computed { columns: vec![column("lsn"), column("xid"), column("data")], rows: Vec::new() }
}

/// The item's ordinality and column names over what its function gave.
fn finished(item: &Item, mut computed: Computed) -> Result<Computed, String> {
    if item.ordinality {
        computed.columns.push(("ordinality".into(), DbType::I64, "BIGINT".into()));
        for (i, row) in computed.rows.iter_mut().enumerate() {
            row.push((i + 1).to_string());
        }
    }
    // A column list renames the columns, in order (fewer names leave the
    // rest as they were).
    if item.columns.len() > computed.columns.len() {
        return Err(format!(
            "table \"{}\" has {} columns available but {} columns specified",
            item.alias,
            computed.columns.len(),
            item.columns.len()
        ));
    }
    // A definition list (the record functions') has named them already.
    if !matches!(item.kind, Kind::Jsonb(f, _) if f.gives_records()) {
        for (column, name) in computed.columns.iter_mut().zip(&item.columns) {
            column.0 = name.clone();
        }
    }
    // A single-column function named by its alias alone takes the alias's
    // name, as PostgreSQL names it.
    if item.columns.is_empty()
        && matches!(item.kind, Kind::GenerateSeries(_) | Kind::Unnest(_) | Kind::Found(..) | Kind::Jsonb(JsonbFn::ObjectKeys | JsonbFn::JsonObjectKeys, _))
        && computed.columns.len() - usize::from(item.ordinality) == 1
    {
        computed.columns[0].0 = item.alias.clone();
    }
    // Two columns of one name (`unnest(a, b)`, both `unnest`) cannot both be
    // a temporary's: the second is `unnest_1`.
    if item.columns.is_empty() {
        for i in 1..computed.columns.len() {
            let name = computed.columns[i].0.clone();
            let taken = |n: &str, columns: &[(String, DbType, String)]| columns[..i].iter().any(|c| c.0.eq_ignore_ascii_case(n));
            if taken(&name, &computed.columns) {
                let free = (1..).map(|k| format!("{name}_{k}")).find(|n| !taken(n, &computed.columns));
                computed.columns[i].0 = free.expect("an unused number");
            }
        }
    }
    let names: Vec<&str> = computed.columns.iter().map(|c| c.0.as_str()).collect();
    for (i, n) in names.iter().enumerate() {
        if names[..i].iter().any(|m| m.eq_ignore_ascii_case(n)) {
            return Err(format!("the computed relation '{}' names column \"{n}\" twice; give it a column list", item.alias));
        }
    }
    Ok(computed)
}

fn generate_series(args: &[String], alias: &str) -> Result<(Column, Series), String> {
    if !(2..=3).contains(&args.len()) {
        return Err(format!("function generate_series({} arguments) does not exist", args.len()));
    }
    let mut values: Vec<Value> =
        args.iter().map(|a| evaluated(a, "generate_series", true).map(|(value, _)| value)).collect::<Result<_, _>>()?;
    // A string constant beside an instant is one of its kind, or the step.
    for i in 0..values.len() {
        let text = args[i].trim();
        if values[i].db_type() != Some(&DbType::STRING) || crate::core::sql_scan::quoted_end(text.as_bytes(), 0, b'\'') != text.len() || !text.starts_with('\'') {
            continue;
        }
        let kind = match values[usize::from(i == 0)].db_type() {
            Some(DbType::TIMESTAMP) if i < 2 => "timestamp",
            Some(DbType::DATETIME | DbType::DATE) if i < 2 => "timestamptz",
            Some(DbType::TIMESTAMP | DbType::DATETIME | DbType::DATE) => "interval",
            _ => continue,
        };
        values[i] = evaluated(&format!("{text}::{kind}"), "generate_series", true)?.0;
    }
    // A NULL's type is the one it is written with.
    let types: Vec<Option<DbType>> =
        values.iter().zip(args).map(|(v, a)| v.db_type().filter(|t| **t != DbType::NULL).cloned().or_else(|| null_type(a))).collect();
    // What the column is declared as: `timestamp` for one, `timestamptz` for
    // an instant or a date, which PostgreSQL widens to one.
    let bound = types[..2].iter().flatten().find(|t| matches!(t, DbType::DATETIME | DbType::TIMESTAMP | DbType::DATE));
    let without_zone = bound == Some(&DbType::TIMESTAMP);
    for value in &mut values {
        if let Value::Data { db_type, .. } = value
            && *db_type == DbType::TIMESTAMP
        {
            *db_type = DbType::DATETIME;
        }
    }
    // No rows, and the column the types of the arguments give it.
    if values.iter().any(Value::is_null) {
        let any = |t: DbType| types.contains(&Some(t));
        let (ty, sql) = if bound.is_some() {
            if without_zone { (DbType::TIMESTAMP, "TIMESTAMP") } else { (DbType::DATETIME, "TIMESTAMPTZ") }
        } else if any(DbType::DECIMAL) {
            (DbType::DECIMAL, "NUMERIC")
        } else if any(DbType::I64) {
            (DbType::I64, "BIGINT")
        } else {
            (DbType::I32, "INTEGER")
        };
        return Ok(((alias.to_string(), ty, sql.into()), Series::None));
    }
    let ty = |v: &Value| v.db_type().cloned().unwrap_or(DbType::NULL);
    let integer = |t: &DbType| matches!(t, DbType::I16 | DbType::I32 | DbType::I64);
    let (start_t, stop_t) = (ty(&values[0]), ty(&values[1]));
    // Integers.
    if integer(&start_t) && integer(&stop_t) && values.get(2).is_none_or(|s| integer(&ty(s))) {
        let int = |v: &Value| crate::core::rql::expr::as_i64(v).ok_or_else(|| "an integer could not be read".to_string());
        let (start, stop) = (int(&values[0])?, int(&values[1])?);
        let step = match values.get(2) {
            Some(s) => int(s)?,
            None => 1,
        };
        if step == 0 {
            return Err("step size cannot equal zero".to_string());
        }
        let wide = [&start_t, &stop_t].into_iter().chain(values.get(2).map(|_| &start_t)).any(|t| *t == DbType::I64)
            || values.iter().any(|v| ty(v) == DbType::I64);
        let (t, s) = if wide { (DbType::I64, "BIGINT") } else { (DbType::I32, "INTEGER") };
        return Ok(((alias.to_string(), t, s.into()), Series::Integers { next: Some(start), stop, step }));
    }
    // NUMERIC (an integer mixed in counts as one).
    let numeric = |t: &DbType| *t == DbType::DECIMAL || integer(t);
    if values.iter().all(|v| numeric(&ty(v))) {
        let num = |v: &Value| -> Result<AnyNum, String> {
            match v {
                Value::Data { bytes, db_type: DbType::DECIMAL } => crate::core::rql::expr::decimal_value_as_any(bytes),
                other => Ok(AnyNum::N(PgNum::int(
                    crate::core::rql::expr::as_i64(other).ok_or("an integer could not be read")? as i128,
                ))),
            }
        };
        let (start, stop) = (num(&values[0])?, num(&values[1])?);
        let step = match values.get(2) {
            Some(s) => num(s)?,
            None => AnyNum::N(PgNum::int(1)),
        };
        if step.is_zero() {
            return Err("step size cannot equal zero".to_string());
        }
        let scale = start.scale().max(stop.scale()).max(step.scale());
        let up = !step.is_negative();
        // Every row stands between the two, so none is wider than both.
        let wide = [&start, &stop].iter().any(|n| matches!(n.round_to(scale), AnyNum::W(_)));
        let series = Series::Numerics { next: start, stop, step, scale, up };
        if wide || scale > 38 {
            return Ok(((alias.to_string(), DbType::DECIMAL, "NUMERIC".into()), series));
        }
        return Ok(((alias.to_string(), DbType::DECIMAL, format!("NUMERIC(38,{scale})")), series));
    }
    // Timestamps (a date is its midnight) by an interval.
    let instant = |t: &DbType| matches!(t, DbType::DATETIME | DbType::TIMESTAMP | DbType::DATE);
    if instant(&start_t) && instant(&stop_t) && values.get(2).is_some_and(|s| ty(s) == DbType::INTERVAL) {
        let step = &values[2];
        let iv = match step {
            Value::Data { bytes, .. } => crate::core::pg_types::decode_interval(bytes).ok_or("an interval could not be read")?,
            Value::Null => unreachable!("NULL answered above"),
        };
        if iv.months == 0 && iv.days == 0 && iv.micros == 0 {
            return Err("step size cannot equal zero".to_string());
        }
        if iv.infinity().is_some() {
            return Err("step size cannot be infinite".to_string());
        }
        let forward = iv.months > 0 || (iv.months == 0 && (iv.days > 0 || (iv.days == 0 && iv.micros > 0)));
        let zone = crate::core::session_zone::current();
        let midnight = |v: &Value| -> Result<Value, String> {
            match v {
                Value::Data { bytes, db_type: DbType::DATE } => {
                    let days = i32::from_be_bytes(bytes.as_slice().try_into().map_err(|_| "a date could not be read")?);
                    let us = crate::core::date_input::day_start_us(days);
                    let us = zone.to_utc(us);
                    Ok(Value::Data { bytes: us.to_le_bytes().to_vec(), db_type: DbType::DATETIME })
                }
                other => Ok(other.clone()),
            }
        };
        let (start, stop) = (midnight(&values[0])?, midnight(&values[1])?);
        let (t, s) = match without_zone {
            true => (DbType::TIMESTAMP, "TIMESTAMP"),
            false => (DbType::DATETIME, "TIMESTAMPTZ"),
        };
        let series = Series::Times { next: start, stop, step: step.clone(), by: iv, forward, without_zone };
        return Ok(((alias.to_string(), t, s.into()), series));
    }
    Err(format!(
        "function generate_series({}) does not exist",
        values.iter().map(|v| crate::core::value_codec::pg_input_type_name(&ty(v))).collect::<Vec<_>>().join(", ")
    ))
}

/// The values a `generate_series` still has to give.
#[derive(Clone)]
enum Series {
    None,
    Integers { next: Option<i64>, stop: i64, step: i64 },
    Numerics { next: AnyNum, stop: AnyNum, step: AnyNum, scale: u32, up: bool },
    /// `by` is `step`, read.
    Times { next: Value, stop: Value, step: Value, by: crate::core::pg_types::Interval, forward: bool, without_zone: bool },
}

impl Series {
    /// The next value as a literal, `None` past the last. A series may have
    /// no end: each value is a turn of its statement's.
    fn next_value(&mut self) -> Result<Option<String>, String> {
        use std::cmp::Ordering::{Greater, Less};
        turn(if matches!(self, Series::Times { .. }) { 4 * A_ROW } else { A_ROW })?;
        match self {
            Series::None => Ok(None),
            Series::Integers { next, stop, step } => {
                let Some(v) = *next else { return Ok(None) };
                if (*step > 0 && v > *stop) || (*step < 0 && v < *stop) {
                    return Ok(None);
                }
                *next = v.checked_add(*step);
                Ok(Some(v.to_string()))
            }
            Series::Numerics { next, stop, step, scale, up } => {
                let past = if *up { Greater } else { Less };
                if next.cmp_value(stop) == past {
                    return Ok(None);
                }
                let text = next.round_to(*scale).to_text();
                *next = next.add(step)?;
                Ok(Some(text))
            }
            Series::Times { next, stop, step, by, forward, without_zone } => {
                let order = crate::core::rql::expr::compare(next, stop).ok_or("timestamps could not be compared")?;
                let past = if *forward { Greater } else { Less };
                if order == past {
                    return Ok(None);
                }
                let Value::Data { bytes, .. } = &*next else { return Ok(None) };
                let us = i64::from_le_bytes(bytes.as_slice().try_into().map_err(|_| "a timestamp could not be read")?);
                let text = if *without_zone {
                    crate::core::value_codec::format_timestamp_us(us)
                } else {
                    crate::core::value_codec::show_timestamptz_us(us)
                };
                let zone = crate::core::session_zone::current();
                *next = if *without_zone || zone.is_utc() {
                    crate::core::rql::expr::arith(next, ArithOp::Add, step)?
                } else {
                    let us = crate::core::rql::zoned::add_interval(us, *by, zone)?;
                    Value::Data { bytes: us.to_le_bytes().to_vec(), db_type: DbType::DATETIME }
                };
                Ok(Some(format!("'{text}'")))
            }
        }
    }

    /// Whether more than `n` values are left.
    fn is_longer_than(&self, n: u64) -> Result<bool, String> {
        if let Series::Integers { next, stop, step } = self {
            let Some(next) = next else { return Ok(false) };
            let span = if *step > 0 { *stop as i128 - *next as i128 } else { *next as i128 - *stop as i128 };
            return Ok(span >= 0 && span / (*step as i128).abs() + 1 > n as i128);
        }
        let mut ahead = self.clone();
        for _ in 0..n {
            if ahead.next_value()?.is_none() {
                return Ok(false);
            }
        }
        Ok(ahead.next_value()?.is_some())
    }
}

/// An array argument's elements as literals, and the element SQL type.
fn array_argument(text: &str) -> Result<(Vec<Option<String>>, DbType, String), String> {
    let trimmed = text.trim();
    // `ARRAY[a, b, …]`, the whole argument: each element a constant.
    // (`ARRAY[1,2]::text[]` is a cast of one, read below as any array
    // value is; taken here, its `]` was the cast's.)
    if let Some(inner) = crate::core::rql::expr::array_constructor_body(trimmed) {
        // `ARRAY[ARRAY[1,2],ARRAY[3,4]]`: one multidimensional array, whose
        // elements are unnested flat, as PostgreSQL's `unnest` reads one.
        // Taken element by element, each inner array was one text element.
        if crate::core::sql_scan::split_top_level(inner, b',').iter().any(|e| {
            let e = e.trim();
            e.len() > 5 && e.as_bytes()[..5].eq_ignore_ascii_case(b"ARRAY") && e[5..].trim_start().starts_with('[')
        }) {
            let Value::Data { bytes, db_type: DbType::ARRAY } = constant(trimmed, "unnest")? else {
                return Err("unnest needs an array".to_string());
            };
            let ty = crate::core::value_codec::array_element_type(&bytes).unwrap_or(DbType::STRING);
            let (_, flat) = crate::core::value_codec::decode_array(&bytes).ok_or("unnest needs an array")?;
            let quoted = !matches!(ty, DbType::I16 | DbType::I32 | DbType::I64 | DbType::DECIMAL | DbType::F32 | DbType::F64 | DbType::BOOL);
            let elements = flat
                .into_iter()
                .map(|e| {
                    e.map(|b| {
                        let text = String::from_utf8_lossy(b).into_owned();
                        if quoted { crate::core::value_codec::quote_sql(&text) } else { text }
                    })
                })
                .collect();
            let sql = values_sql_type(&ty, None);
            let ty = if sql == "TEXT" { DbType::STRING } else { ty };
            return Ok((elements, ty, sql));
        }
        let mut elements = Vec::new();
        let mut types: Vec<DbType> = Vec::new();
        let mut nulls: Vec<DbType> = Vec::new();
        // A bare `'…'` has no type of its own: it takes the others', as in
        // `ARRAY[id, '…']` over a uuid, which was an array of text.
        let mut untyped: Vec<(usize, String)> = Vec::new();
        let mut scale = 0u32;
        let mut written: Vec<(&str, Value)> = Vec::new();
        for e in crate::core::sql_scan::split_top_level(inner, b',') {
            let e = e.trim();
            if !e.is_empty() {
                turn(A_ROW + e.len())?;
                written.push((e, evaluated(e, "unnest", true)?.0));
            }
        }
        one_kind_of_timestamp(written.iter_mut().map(|(_, v)| v));
        for (e, v) in written {
            let bare = e.starts_with('\'') && crate::core::sql_scan::string_literal_end(e.as_bytes(), 0, false) == e.len();
            if bare {
                untyped.push((elements.len(), crate::core::rql::expr::as_text(&v)));
            } else if let Some(t) = v.db_type().filter(|t| **t != DbType::NULL) {
                types.push(t.clone());
            } else {
                nulls.extend(null_type(e));
            }
            if let Value::Data { bytes, db_type: DbType::DECIMAL } = &v {
                scale = scale.max(crate::core::rql::expr::decimal_value_as_pgnum(bytes)?.s);
            }
            elements.push(match &v {
                Value::Null => None,
                _ => Some(literal_of(&v)?),
            });
        }
        let ty = unify_with_nulls(types, nulls);
        for (at, text) in untyped {
            if ty == DbType::DECIMAL
                && let Some((_, digits)) = text.trim().split_once('.')
            {
                scale = scale.max(digits.len().min(38) as u32);
            }
            if matches!(ty, DbType::I16 | DbType::I32 | DbType::I64) && text.trim().parse::<i64>().is_err() {
                let name = crate::core::value_codec::pg_input_type_name(&ty);
                return Err(format!("invalid input syntax for type {name}: \"{text}\""));
            }
            // Quoted whatever the type: nothing has read it as one yet, and
            // the column it goes into refuses what is not.
            elements[at] = Some(crate::core::value_codec::quote_sql(&text));
        }
        let sql = values_sql_type(&ty, Some(scale));
        // A type with no name there is a text column, and is told as one.
        let ty = if sql == "TEXT" { DbType::STRING } else { ty };
        return Ok((elements, ty, sql));
    }
    // An array value: `'{1,2}'::int[]`, `CAST(… AS float8[])`, a constant
    // expression. Its elements are of the type its cast gave it, which the
    // array's header carries; text when it has none.
    let value = constant(trimmed, "unnest")?;
    let told = || crate::core::rql::expr::parse(trimmed, &[]).ok().and_then(|e| crate::core::rql::expr::told_array_element(&e));
    let (text, ty) = match &value {
        // A typed NULL (`CAST(NULL AS smallint[])`, what a `LATERAL` item is
        // described with): no elements, of the type the cast names. As text
        // the item's columns were described text, and its real rows'
        // integers then compared as text with an integer column.
        Value::Null => (None, cast_array_element(trimmed).or_else(told).unwrap_or(DbType::STRING)),
        // An array with no elements carries no element type: the cast names
        // it (`'{}'::inet[]`). As text, `unnest('{}'::inet[]) AS x WHERE x <<=
        // net` was refused ("operator <<= does not apply to a STRING value"),
        // and so was a correlated `unnest(t.xs)` at the first row whose
        // array is empty.
        Value::Data { bytes, db_type: DbType::ARRAY } => (
            Some(crate::core::value_codec::format_array(bytes).unwrap_or_default()),
            crate::core::value_codec::array_element_type(bytes)
                .or_else(|| cast_array_element(trimmed))
                .or_else(told)
                .unwrap_or(DbType::STRING),
        ),
        other => (Some(crate::core::rql::expr::as_text(other)), told().unwrap_or(DbType::STRING)),
    };
    // `false`: a `timestamptz` element is one (`DATETIME`); a `timestamp`
    // one is its own type.
    let sql = values_sql_type(&ty, None);
    // A type `values_sql_type` has no name for is a text column, and its elements
    // text.
    let ty = if sql == "TEXT" { DbType::STRING } else { ty };
    let Some(text) = text else { return Ok((Vec::new(), ty, sql)) };
    let elements = crate::core::rql::pg_functions::array_elements_of(&text)?
        .into_iter()
        .map(|e| e.map(|v| element_literal(&ty, v)))
        .collect();
    Ok((elements, ty, sql))
}

/// The element type the cast an array value ends with names: `'{}'::inet[]`,
/// `CAST('{}' AS bigint[])`, `(NULL::int[])`. `None` for any other text.
fn cast_array_element(text: &str) -> Option<DbType> {
    let text = crate::core::sql_scan::without_outer_parentheses(text);
    let target = match text.rfind("::") {
        Some(at) if text.ends_with("[]") && !text[at..].contains(['\'', ')']) => &text[at + 2..],
        _ => {
            let inner = text
                .get(..4)
                .filter(|w| w.eq_ignore_ascii_case("CAST"))
                .and_then(|_| text[4..].trim_start().strip_prefix('('))?
                .strip_suffix(')')?;
            let at = crate::core::rql::join::find_keyword(inner, "AS", 0)?;
            &inner[at + 2..]
        }
    };
    let element = target.trim().strip_suffix("[]")?;
    let tokens: Vec<&str> = element.split_whitespace().collect();
    match crate::core::rql::lexer_alter::parse_column_type(&tokens).ok()? {
        (ty, used) if used == tokens.len() && !matches!(ty, DbType::ARRAY | DbType::ARRAYOF(_)) => Some(ty),
        _ => None,
    }
}

/// An element's text as the SQL constant its relation's row is written
/// with: a number bare, a boolean as `TRUE`/`FALSE`, anything else quoted.
fn element_literal(ty: &DbType, text: String) -> String {
    match ty {
        DbType::I16 | DbType::I32 | DbType::I64 | DbType::DECIMAL => text,
        DbType::F32 | DbType::F64 if text.parse::<f64>().is_ok_and(f64::is_finite) => text,
        DbType::BOOL => match text.to_ascii_lowercase().as_str() {
            "t" | "true" | "yes" | "on" | "1" => "TRUE".to_string(),
            "f" | "false" | "no" | "off" | "0" => "FALSE".to_string(),
            _ => crate::core::value_codec::quote_sql(&text),
        },
        _ => crate::core::value_codec::quote_sql(&text),
    }
}

/// The type PostgreSQL resolves a set of constants to: integers widen to
/// `bigint` and then `numeric`, a numeric among integers is `numeric`,
/// anything else alone keeps its type, text otherwise.
fn unify(types: &[DbType]) -> DbType {
    let distinct: Vec<&DbType> = types.iter().filter(|t| **t != DbType::NULL).collect();
    if distinct.is_empty() {
        return DbType::STRING;
    }
    if distinct.iter().all(|t| matches!(t, DbType::I16 | DbType::I32)) {
        return DbType::I32;
    }
    if distinct.iter().all(|t| matches!(t, DbType::I16 | DbType::I32 | DbType::I64)) {
        return DbType::I64;
    }
    if distinct.iter().all(|t| matches!(t, DbType::I16 | DbType::I32 | DbType::I64 | DbType::DECIMAL)) {
        return DbType::DECIMAL;
    }
    if distinct.iter().all(|t| matches!(t, DbType::I16 | DbType::I32 | DbType::I64 | DbType::DECIMAL | DbType::F32 | DbType::F64)) {
        return if distinct.contains(&&DbType::F64) { DbType::F64 } else { DbType::F32 };
    }
    if distinct.iter().all(|t| **t == *distinct[0]) {
        return distinct[0].clone();
    }
    DbType::STRING
}

/// [`unify`] over the values' types and those the NULLs' casts name. A
/// NULL's type may widen the values', and gives the type where no value has
/// one; it never makes them text: `now()` beside `NULL::date` is a timestamp.
fn unify_with_nulls(mut types: Vec<DbType>, nulls: Vec<DbType>) -> DbType {
    let of_values = unify(&types);
    types.extend(nulls);
    match unify(&types) {
        DbType::STRING => of_values,
        ty => ty,
    }
}

fn unnest(args: &[String]) -> Result<Computed, String> {
    if args.is_empty() {
        return Err("function unnest() does not exist".to_string());
    }
    let arrays: Vec<(Vec<Option<String>>, DbType, String)> = args.iter().map(|a| array_argument(a)).collect::<Result<_, _>>()?;
    let len = arrays.iter().map(|a| a.0.len()).max().unwrap_or(0);
    let _room = room_for(len)?;
    let columns = arrays.iter().map(|(_, t, s)| ("unnest".to_string(), t.clone(), s.clone())).collect();
    let rows = (0..len)
        .inspect(|_| must_turn(A_ROW * arrays.len()))
        .map(|i| arrays.iter().map(|a| a.0.get(i).cloned().flatten().unwrap_or_else(|| "NULL".into())).collect())
        .collect();
    Ok(Computed { columns, rows })
}

/// `regexp_matches(…)` and `jsonb_path_query(…)`.
fn found(f: Finder, args: &[String]) -> Result<Computed, String> {
    use crate::core::rql::pg_functions::more;
    let (name, most, ty, sql) = match f {
        Finder::RegexpMatches => ("regexp_matches", 3, DbType::ARRAY, "TEXT[]"),
        Finder::JsonbPathQuery => ("jsonb_path_query", 4, DbType::JSONB, "JSONB"),
    };
    if !(2..=most).contains(&args.len()) {
        return Err(format!("function {name} does not exist with {} arguments", args.len()));
    }
    let args: Vec<Value> = args.iter().map(|a| constant(a, name)).collect::<Result<_, _>>()?;
    let values: Vec<Value> = match f {
        Finder::RegexpMatches => more::regexp_matches(&args)?,
        Finder::JsonbPathQuery => {
            more::jsonb_path_query(&args)?.into_iter().map(|bytes| Value::Data { bytes, db_type: DbType::JSONB }).collect()
        }
    };
    let _room = room_for(values.len())?;
    let quoted = |v: &Value| {
        let text = crate::core::rql::pg_functions::text_of(v);
        must_turn(A_ROW + text.len());
        crate::core::value_codec::quote_sql(&text)
    };
    Ok(Computed { columns: vec![(name.to_string(), ty, sql.to_string())], rows: values.iter().map(|v| vec![quoted(v)]).collect() })
}

/// The functions' rows side by side, a shorter one's filled with NULLs.
fn together(items: &[Item]) -> Result<Computed, String> {
    let parts: Vec<Computed> = items.iter().map(compute).collect::<Result<_, _>>()?;
    let len = parts.iter().map(|p| p.rows.len()).max().unwrap_or(0);
    let rows = (0..len)
        .inspect(|_| must_turn(A_ROW * parts.len()))
        .map(|i| {
            parts
                .iter()
                .flat_map(|p| match p.rows.get(i) {
                    Some(row) => row.clone(),
                    None => vec!["NULL".to_string(); p.columns.len()],
                })
                .collect()
        })
        .collect();
    Ok(Computed { columns: parts.into_iter().flat_map(|p| p.columns).collect(), rows })
}

/// `JSON_TABLE`: a row per item its path finds, a column per definition.
fn json_table(args: &[String]) -> Result<Computed, String> {
    use crate::core::rql::more_syntax::{JsonColumn, json_table_columns};
    use crate::core::rql::pg_functions::more;
    let [doc, path, spec] = args else { return Err("JSON_TABLE needs a document, a path and COLUMNS".to_string()) };
    let spec = crate::core::rql::expr::as_text(&constant(spec, "json_table")?);
    let (definitions, strict) = json_table_columns(&spec).ok_or("this JSON_TABLE is not supported yet")?;
    let mut columns = Vec::new();
    for d in &definitions {
        let ty = d.ty();
        let db_type = match crate::core::rql::expr::db_type_of_cast(ty) {
            Some(t) => t,
            None if ty.eq_ignore_ascii_case("text") || ty.to_ascii_lowercase().starts_with("varchar") => DbType::STRING,
            None => return Err(format!("type \"{ty}\" in JSON_TABLE's columns is not supported yet")),
        };
        columns.push((d.name().to_string(), db_type, ty.to_string()));
    }
    let items = match more::jsonb_path_query(&[constant(doc, "json_table")?, constant(path, "json_table")?]) {
        Ok(items) => items,
        Err(e) if strict => return Err(e),
        Err(_) => Vec::new(),
    };
    let _room = room_for(items.len())?;
    let mut rows = Vec::with_capacity(items.len());
    for (n, item) in items.into_iter().enumerate() {
        let item = Value::Data { bytes: item, db_type: DbType::JSONB };
        let mut row = Vec::with_capacity(definitions.len());
        for d in &definitions {
            turn(4 * A_ROW)?;
            row.push(match d {
                JsonColumn::Ordinality { .. } => (n + 1).to_string(),
                JsonColumn::Read { ty, path, wanted, behaviour, .. } => {
                    let default = |(word, text): &(String, String)| {
                        if word == "DEFAULT" { constant(text, "json_table") } else { Ok(Value::Null) }
                    };
                    let value = more::json_table_cell(
                        &item,
                        path,
                        *wanted,
                        ty,
                        (&behaviour.on_empty.0, default(&behaviour.on_empty)?),
                        (&behaviour.on_error.0, default(&behaviour.on_error)?),
                        behaviour.wrapper,
                        behaviour.quotes,
                    )?;
                    match value {
                        Value::Null => "NULL".to_string(),
                        v => crate::core::value_codec::quote_sql(&crate::core::rql::pg_functions::text_of(&v)),
                    }
                }
            });
        }
        rows.push(row);
    }
    Ok(Computed { columns, rows })
}

/// A jsonb function's rows. The document is a constant (a column of
/// another relation is a lateral reference, refused by `constant` and run as
/// the implicit `LATERAL` item it is). An object's keys come in jsonb's
/// order, shorter first and then bytewise, as PostgreSQL stores them.
fn jsonb_rows(f: JsonbFn, args: &[String], definitions: &[String]) -> Result<Computed, String> {
    let name = JSONB_FUNCTIONS.iter().find(|(_, g)| *g == f).map(|(n, _)| n.to_ascii_lowercase()).unwrap_or_default();
    let [arg] = args else {
        return Err(format!("function {name} takes one argument here"));
    };
    let columns = jsonb_columns(f, definitions)?;
    let value = constant(arg, &name)?;
    if f.reads_text() {
        return json_rows(f, &name, &value, columns);
    }
    let doc = match &value {
        Value::Null => return Ok(Computed { columns, rows: Vec::new() }),
        Value::Data { bytes, db_type: DbType::JSONB } => crate::core::jsonb::decode(bytes)?,
        other => {
            let text = crate::core::rql::expr::as_text(other);
            crate::core::jsonb::decode(&crate::core::jsonb::encode_text(&text)?)?
        }
    };
    let quote = |t: &str| format!("'{}'", t.replace('\'', "''"));
    let rendered = |v: &serde_json::Value| -> Result<String, String> {
        let mut out = Vec::new();
        crate::core::jsonb::render_text_into(&crate::core::jsonb::encode(v), &mut out)?;
        turn(A_ROW + 4 * out.len())?;
        String::from_utf8(out).map_err(|e| e.to_string())
    };
    // A value as `->>` gives it: a string's own text, NULL for a JSON null.
    let as_text = |v: &serde_json::Value| -> Result<String, String> {
        Ok(match v {
            serde_json::Value::Null => "NULL".to_string(),
            serde_json::Value::String(s) => quote(s),
            other => quote(&rendered(other)?),
        })
    };
    let sorted_entries = |map: &serde_json::Map<String, serde_json::Value>| {
        let mut entries: Vec<(String, serde_json::Value)> = map.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        entries.sort_by(|a, b| {
            must_turn(A_ROW);
            a.0.len().cmp(&b.0.len()).then_with(|| a.0.as_bytes().cmp(b.0.as_bytes()))
        });
        entries
    };
    // PostgreSQL 17's words for what the document is.
    let kind_of = |v: &serde_json::Value| match v {
        serde_json::Value::Object(_) => "an object",
        serde_json::Value::Array(_) => "an array",
        _ => "a scalar",
    };
    let mut rows: Vec<Vec<String>> = Vec::new();
    match f {
        // Answered above (`json_rows`).
        JsonbFn::JsonEach
        | JsonbFn::JsonEachText
        | JsonbFn::JsonArrayElements
        | JsonbFn::JsonArrayElementsText
        | JsonbFn::JsonObjectKeys
        | JsonbFn::JsonToRecord
        | JsonbFn::JsonToRecordset => {}
        JsonbFn::Each | JsonbFn::EachText | JsonbFn::ObjectKeys => {
            let serde_json::Value::Object(map) = &doc else {
                return Err(if f == JsonbFn::ObjectKeys {
                    format!("cannot call {name} on {}", kind_of(&doc))
                } else {
                    format!("cannot call {name} on a non-object")
                });
            };
            for (key, v) in sorted_entries(map) {
                rows.push(match f {
                    JsonbFn::ObjectKeys => vec![quote(&key)],
                    JsonbFn::Each => vec![quote(&key), quote(&rendered(&v)?)],
                    _ => vec![quote(&key), as_text(&v)?],
                });
            }
        }
        JsonbFn::ArrayElements | JsonbFn::ArrayElementsText => {
            let serde_json::Value::Array(items) = &doc else {
                return Err(format!("cannot extract elements from {}", kind_of(&doc)));
            };
            for v in items {
                rows.push(vec![if f == JsonbFn::ArrayElements { quote(&rendered(v)?) } else { as_text(v)? }]);
            }
        }
        JsonbFn::ToRecord | JsonbFn::ToRecordset => {
            let records: Vec<&serde_json::Value> = match (&doc, f) {
                (serde_json::Value::Object(_), JsonbFn::ToRecord) => vec![&doc],
                (serde_json::Value::Array(items), JsonbFn::ToRecordset) => items.iter().collect(),
                (_, JsonbFn::ToRecord) => return Err(format!("cannot call populate_composite on {}", kind_of(&doc))),
                _ => return Err(format!("cannot call {name} on a non-array")),
            };
            for record in records {
                let serde_json::Value::Object(map) = record else {
                    return Err(format!("argument of {name} must be an array of objects"));
                };
                let mut row = Vec::new();
                for (column, _, sql_type) in &columns {
                    turn(A_ROW)?;
                    // The key is the name as it was written.
                    row.push(match map.get(&*crate::core::sql_scan::shown_spaces(column)) {
                        None | Some(serde_json::Value::Null) => "NULL".to_string(),
                        // A json or jsonb column takes the value as JSON; any
                        // other its text, as PostgreSQL's record functions
                        // read a field into a column of that type.
                        Some(v) if sql_type.eq_ignore_ascii_case("jsonb") || sql_type.eq_ignore_ascii_case("json") => quote(&rendered(v)?),
                        Some(v) => as_text(v)?,
                    });
                }
                rows.push(row);
            }
        }
    }
    Ok(Computed { columns, rows })
}

/// The `json` functions' rows: read from the document's text as stored, so
/// a value keeps its spelling and an object its members' order (and a key
/// written twice, both), as PostgreSQL's `json` does.
fn json_rows(f: JsonbFn, name: &str, value: &Value, columns: Vec<(String, DbType, String)>) -> Result<Computed, String> {
    use crate::core::json_text;
    let text = match value {
        Value::Null => return Ok(Computed { columns, rows: Vec::new() }),
        other => crate::core::rql::expr::as_text(other),
    };
    let quote = |t: &str| format!("'{}'", t.replace('\'', "''"));
    // A value as JSON, or as `->>` gives it.
    let cell = |span: json_text::Span, as_text: bool| -> Result<String, String> {
        turn(A_ROW + 4 * span.len())?;
        if !as_text {
            return Ok(quote(&text[span]));
        }
        Ok(match json_text::as_text(&text, span)? {
            Some(t) => quote(&t),
            None => "NULL".to_string(),
        })
    };
    // An object's fields as a record's columns: of a key written twice the last.
    let record = |members: Vec<(String, json_text::Span)>, object: &str| -> Result<Vec<String>, String> {
        let mut row = Vec::with_capacity(columns.len());
        for (column, _, sql_type) in &columns {
            row.push(match members.iter().rev().find(|(key, _)| key == column) {
                None => "NULL".to_string(),
                Some((_, span)) => {
                    let written = &object[span.clone()];
                    let json = sql_type.eq_ignore_ascii_case("json") || sql_type.eq_ignore_ascii_case("jsonb");
                    if json && written != "null" {
                        quote(written)
                    } else {
                        json_text::as_text(object, span.clone())?.map_or_else(|| "NULL".to_string(), |t| quote(&t))
                    }
                }
            });
        }
        Ok(row)
    };
    let mut rows: Vec<Vec<String>> = Vec::new();
    match f {
        JsonbFn::JsonToRecord => match json_text::object_members(&text)? {
            Ok(members) => rows.push(record(members, &text)?),
            Err(what) => return Err(format!("cannot call populate_composite on {what}")),
        },
        JsonbFn::JsonToRecordset => match json_text::array_elements(&text)? {
            Ok(spans) => {
                for span in spans {
                    let object = &text[span];
                    match json_text::object_members(object)? {
                        Ok(members) => rows.push(record(members, object)?),
                        Err(_) => return Err(format!("argument of {name} must be an array of objects")),
                    }
                }
            }
            Err(what) => return Err(format!("cannot call {name} on {what}")),
        },
        JsonbFn::JsonArrayElements | JsonbFn::JsonArrayElementsText => match json_text::array_elements(&text)? {
            Ok(spans) => {
                for span in spans {
                    rows.push(vec![cell(span, f == JsonbFn::JsonArrayElementsText)?]);
                }
            }
            Err("an object") => return Err(format!("cannot call {name} on a non-array")),
            Err(_) => return Err(format!("cannot call {name} on a scalar")),
        },
        _ => match json_text::object_members(&text)? {
            Ok(members) => {
                for (key, span) in members {
                    rows.push(match f {
                        JsonbFn::JsonObjectKeys => vec![quote(&key)],
                        _ => vec![quote(&key), cell(span, f == JsonbFn::JsonEachText)?],
                    });
                }
            }
            Err(what) if f == JsonbFn::JsonObjectKeys => return Err(format!("cannot call {name} on {what}")),
            Err("an array") => return Err("cannot deconstruct an array as an object".to_string()),
            Err(_) => return Err("cannot deconstruct a scalar".to_string()),
        },
    }
    Ok(Computed { columns, rows })
}

/// A jsonb function's columns: fixed for most, the definition list for the
/// record functions (which PostgreSQL requires of them).
fn jsonb_columns(f: JsonbFn, definitions: &[String]) -> Result<Vec<(String, DbType, String)>, String> {
    let col = |n: &str, t: DbType, s: &str| (n.to_string(), t, s.to_string());
    Ok(match f {
        JsonbFn::Each => vec![col("key", DbType::STRING, "TEXT"), col("value", DbType::JSONB, "JSONB")],
        JsonbFn::EachText => vec![col("key", DbType::STRING, "TEXT"), col("value", DbType::STRING, "TEXT")],
        JsonbFn::ArrayElements => vec![col("value", DbType::JSONB, "JSONB")],
        JsonbFn::ArrayElementsText => vec![col("value", DbType::STRING, "TEXT")],
        JsonbFn::ObjectKeys => vec![col("jsonb_object_keys", DbType::STRING, "TEXT")],
        JsonbFn::JsonEach => vec![col("key", DbType::STRING, "TEXT"), col("value", DbType::JSONTEXT, "JSON")],
        JsonbFn::JsonEachText => vec![col("key", DbType::STRING, "TEXT"), col("value", DbType::STRING, "TEXT")],
        JsonbFn::JsonArrayElements => vec![col("value", DbType::JSONTEXT, "JSON")],
        JsonbFn::JsonArrayElementsText => vec![col("value", DbType::STRING, "TEXT")],
        JsonbFn::JsonObjectKeys => vec![col("json_object_keys", DbType::STRING, "TEXT")],
        JsonbFn::ToRecord | JsonbFn::ToRecordset | JsonbFn::JsonToRecord | JsonbFn::JsonToRecordset => {
            if definitions.is_empty() {
                return Err("a column definition list is required for functions returning \"record\"".to_string());
            }
            let mut out = Vec::new();
            for definition in definitions {
                let Some((name, ty)) = definition.split_once(' ') else {
                    return Err(format!("the column definition '{definition}' needs a type"));
                };
                let ty = ty.trim();
                let db_type = match crate::core::rql::expr::db_type_of_cast(ty) {
                    Some(t) => t,
                    None if ty.eq_ignore_ascii_case("text") || ty.to_ascii_lowercase().starts_with("varchar") => DbType::STRING,
                    None => return Err(format!("type \"{ty}\" in a column definition list is not supported yet")),
                };
                out.push((name.to_string(), db_type, ty.to_string()));
            }
            out
        }
    })
}

/// One written value of a `VALUES` list.
struct Written {
    value: Value,
    /// A bare `'…'`, which takes its column's type.
    untyped: bool,
    /// The type the value gives its column, a cast NULL's too (not `text`,
    /// which any other type goes before).
    gives: Option<DbType>,
    /// The length of a `character(n)`, zero of one that has none.
    padded: Option<u32>,
}

fn written(text: &str) -> Result<Written, String> {
    let text = text.trim();
    turn(A_ROW + text.len())?;
    let untyped = text.starts_with('\'') && crate::core::sql_scan::string_literal_end(text.as_bytes(), 0, false) == text.len();
    let (value, expr) = match evaluated(text, "VALUES", true) {
        Ok(read) => read,
        // A condition (`a > b`, `x IS NULL`) is a boolean; one that cannot be
        // read as such either keeps the first refusal.
        Err(e) => {
            let condition = format!("CASE WHEN ({text}) THEN true WHEN NOT ({text}) THEN false END");
            return match evaluated(&condition, "VALUES", true) {
                Ok((value, _)) => Ok(Written { value, untyped: false, gives: Some(DbType::BOOL), padded: None }),
                Err(_) => Err(e),
            };
        }
    };
    let gives = match (&value, &expr) {
        _ if untyped => None,
        (Value::Data { bytes, db_type: DbType::ARRAY }, _) => Some(
            crate::core::value_codec::array_element_type(bytes)
                .or_else(|| cast_array_element(text))
                .map_or(DbType::ARRAY, |element| DbType::ARRAYOF(element.to_byte())),
        ),
        (Value::Data { db_type, .. }, _) => Some(db_type.clone()),
        (Value::Null, crate::core::rql::expr::Expr::Cast(_, to)) if !matches!(to, DbType::STRING | DbType::ARRAY | DbType::ARRAYOF(_)) => Some(to.clone()),
        (Value::Null, crate::core::rql::expr::Expr::NumericCast { .. }) => Some(DbType::DECIMAL),
        (Value::Null, _) => None,
    };
    let padded = if untyped { None } else { crate::core::rql::expr::bpchar_width(&expr) };
    Ok(Written { value, untyped, gives: gives.filter(|t| *t != DbType::NULL), padded })
}

/// The `character(n)` a text column of a `VALUES` list is: the first of its
/// typed values says so, and all of them the length, which is zero where they
/// differ or a string without a type is among them.
fn padded_column<'a>(column: impl Iterator<Item = &'a Written> + Clone) -> Option<u32> {
    let length = column.clone().find_map(|w| match (w.padded, &w.gives) {
        (Some(n), _) => Some(Some(n)),
        (None, Some(_)) => Some(None),
        (None, None) => None,
    })??;
    let same = column.clone().all(|w| w.padded == Some(length) || (!w.untyped && matches!(w.value, Value::Null)));
    Some(if same { length } else { 0 })
}

/// The type of a `VALUES` column whose typed values are of `types`, as
/// PostgreSQL resolves it; two that share none are refused. Types this engine
/// holds as text are not judged, and make a column of text.
fn common_type(types: &[DbType]) -> Result<DbType, String> {
    let family = |t: &DbType| match t {
        DbType::I16 | DbType::I32 | DbType::I64 | DbType::DECIMAL | DbType::F32 | DbType::F64 => Some(1u8),
        DbType::BOOL => Some(2),
        DbType::DATE | DbType::DATETIME | DbType::TIMESTAMP => Some(3),
        DbType::TIME | DbType::TIMETZ => Some(4),
        DbType::INTERVAL => Some(5),
        DbType::UUID => Some(6),
        DbType::INET | DbType::CIDR => Some(7),
        DbType::JSONB => Some(8),
        DbType::BYTEA => Some(9),
        _ => None,
    };
    if let Some((first, held)) = types.iter().find_map(|t| family(t).map(|f| (t, f)))
        && let Some(other) = types.iter().find(|t| family(t).is_some_and(|f| f != held))
    {
        let name = crate::core::rql::set_ops::type_display;
        return Err(format!("VALUES types {} and {} cannot be matched", name(first), name(other)));
    }
    let Some(first) = types.first() else { return Ok(DbType::STRING) };
    if types.iter().all(|t| t == first) {
        return Ok(first.clone());
    }
    Ok(match types.iter().map(family).collect::<Option<Vec<u8>>>().and_then(|f| f.first().copied()) {
        Some(3) if types.contains(&DbType::DATETIME) => DbType::DATETIME,
        Some(3) => DbType::TIMESTAMP,
        Some(7) => DbType::INET,
        _ => unify(types),
    })
}

/// The SQL type a `VALUES` column, or one of `unnest`, of `ty` is declared
/// with: [`sql_type`]'s, and the types it leaves to text.
pub(crate) fn values_sql_type(ty: &DbType, scale: Option<u32>) -> String {
    match ty {
        DbType::TIMETZ => "TIMETZ".into(),
        // `BIT` alone is one bit in a cast.
        DbType::BIT => "\"bit\"".into(),
        DbType::VARBIT => "VARBIT".into(),
        DbType::MACADDR => "MACADDR".into(),
        DbType::MACADDR8 => "MACADDR8".into(),
        DbType::JSONTEXT => "JSON".into(),
        DbType::TSVECTOR => "TSVECTOR".into(),
        DbType::RECORD => crate::core::rql::records::TYPE_NAME.into(),
        DbType::POINT => "POINT".into(),
        DbType::LINE => "LINE".into(),
        DbType::LSEG => "LSEG".into(),
        DbType::BOX => "BOX".into(),
        DbType::PATH => "PATH".into(),
        DbType::POLYGON => "POLYGON".into(),
        DbType::CIRCLE => "CIRCLE".into(),
        DbType::ARRAYOF(code) => format!("{}[]", values_sql_type(&DbType::from_byte(*code), None)),
        other => sql_type(other, scale, false),
    }
}

fn values(rows: &[Vec<String>]) -> Result<Computed, String> {
    let width = rows.first().map_or(0, Vec::len);
    if rows.iter().any(|r| r.len() != width) {
        return Err("VALUES lists must all be the same length".to_string());
    }
    // MySQL's and SQL Server's lists follow their own rules.
    if crate::core::statement_clock::front_end() {
        return values_of_front_end(rows, width);
    }
    let mut evaluated: Vec<Vec<Written>> =
        rows.iter().map(|r| r.iter().map(|v| written(v)).collect::<Result<Vec<_>, _>>()).collect::<Result<_, _>>()?;
    let mut columns = Vec::new();
    for c in 0..width {
        let types: Vec<DbType> = evaluated.iter().filter_map(|r| r[c].gives.clone()).collect();
        // A type with no name here is a text column.
        let ty = match common_type(&types)? {
            ty if values_sql_type(&ty, None) == "TEXT" => DbType::STRING,
            ty => ty,
        };
        for r in evaluated.iter_mut() {
            fit(&mut r[c], &ty)?;
        }
        let (ty, sql) = match padded_column(evaluated.iter().map(|r| &r[c])).filter(|_| ty == DbType::STRING) {
            Some(0) => (DbType::BPCHAR(0), "BPCHAR".to_string()),
            Some(n) => (DbType::bpchar(n), format!("CHAR({n})")),
            None => {
                let sql = values_sql_type(&ty, one_scale(evaluated.iter().map(|r| &r[c]))?);
                (ty, sql)
            }
        };
        columns.push((format!("column{}", c + 1), ty, sql));
    }
    let rows = evaluated
        .iter()
        .map(|r| r.iter().map(|w| literal_of(&w.value)).collect::<Result<Vec<_>, _>>())
        .collect::<Result<_, _>>()?;
    Ok(Computed { columns, rows })
}

/// Makes one value the `ty` its column has, where its literal would not be
/// read as that by the column it goes into.
fn fit(written: &mut Written, ty: &DbType) -> Result<(), String> {
    use crate::core::rql::expr::cast;
    let Some(from) = written.value.db_type().cloned() else { return Ok(()) };
    match ty {
        // An array's text is read by its column.
        DbType::STRING | DbType::ARRAY | DbType::ARRAYOF(_) => {}
        // Checked, and kept as written: its digits say its scale.
        DbType::DECIMAL if written.untyped => {
            cast(written.value.clone(), ty)?;
        }
        // A `real` is widened as a value: read back from its text, 0.1 was
        // 0.1 and not 0.10000000149011612. A `cidr`'s literal says it is one.
        _ if written.untyped
            || (from == DbType::F32 && *ty == DbType::F64)
            || (from == DbType::CIDR && *ty == DbType::INET)
            || (from == DbType::DATE && matches!(ty, DbType::DATETIME | DbType::TIMESTAMP)) =>
        {
            let mut value = cast(std::mem::replace(&mut written.value, Value::Null), ty)?;
            // The cast's value does not say that it is a wall clock.
            if let Value::Data { db_type, .. } = &mut value
                && *ty == DbType::TIMESTAMP
            {
                *db_type = DbType::TIMESTAMP;
            }
            written.value = value;
        }
        // A wall clock beside instants is the one it names in the session's
        // zone.
        DbType::DATETIME if from == DbType::TIMESTAMP => {
            if let Value::Data { bytes, db_type } = &mut written.value
                && let Ok(wall) = <[u8; 8]>::try_from(bytes.as_slice())
            {
                *bytes = crate::core::session_zone::current().to_utc(i64::from_le_bytes(wall)).to_le_bytes().to_vec();
                *db_type = DbType::DATETIME;
            }
        }
        _ => {}
    }
    Ok(())
}

/// The scale all of a column's numbers have; `None` when they differ, and
/// each is shown with its own (`1.50` over `2`).
fn one_scale<'a>(column: impl Iterator<Item = &'a Written>) -> Result<Option<u32>, String> {
    let mut held: Option<u32> = None;
    for written in column {
        let scale = match &written.value {
            Value::Data { bytes, db_type: DbType::DECIMAL } => crate::core::rql::expr::decimal_value_as_pgnum(bytes)?.s,
            Value::Data { db_type: DbType::I16 | DbType::I32 | DbType::I64, .. } => 0,
            Value::Null => continue,
            _ => return Ok(None),
        };
        if held.is_some_and(|h| h != scale) {
            return Ok(None);
        }
        held = Some(scale);
    }
    Ok(held)
}

/// [`values`] for the MySQL and SQL Server front ends.
fn values_of_front_end(rows: &[Vec<String>], width: usize) -> Result<Computed, String> {
    let mut evaluated: Vec<Vec<Value>> = rows
        .iter()
        .map(|r| r.iter().map(|v| constant(v, "VALUES")).collect::<Result<Vec<_>, _>>())
        .collect::<Result<_, _>>()?;
    let mut columns = Vec::new();
    for c in 0..width {
        one_kind_of_timestamp(evaluated.iter_mut().map(|r| &mut r[c]));
        let (mut types, mut nulls) = (Vec::new(), Vec::new());
        for (r, written) in evaluated.iter().zip(rows) {
            match r[c].db_type().filter(|t| **t != DbType::NULL) {
                Some(t) => types.push(t.clone()),
                None => nulls.extend(null_type(&written[c])),
            }
        }
        let ty = unify_with_nulls(types, nulls);
        // A `real` beside a `double precision` is widened as a value: read
        // back from its text, 0.1 was 0.1 and not 0.10000000149011612.
        if ty == DbType::F64 {
            for r in evaluated.iter_mut().filter(|r| r[c].db_type() == Some(&DbType::F32)) {
                r[c] = crate::core::rql::expr::cast(std::mem::replace(&mut r[c], Value::Null), &DbType::F64)?;
            }
        }
        let mut scale = 0u32;
        for r in &evaluated {
            if let Value::Data { bytes, db_type: DbType::DECIMAL } = &r[c] {
                scale = scale.max(crate::core::rql::expr::decimal_value_as_pgnum(bytes)?.s);
            }
        }
        // Under UTC a timestamp of either kind is declared `timestamp`, the
        // same number; in another zone its value says which it is.
        let timestamp = crate::core::session_zone::current().is_utc();
        columns.push((format!("column{}", c + 1), ty.clone(), sql_type(&ty, Some(scale), timestamp)));
    }
    let rows = evaluated.iter().inspect(|r| must_turn(A_ROW * r.len())).map(|r| r.iter().map(literal_of).collect::<Result<Vec<_>, _>>()).collect::<Result<_, _>>()?;
    Ok(Computed { columns, rows })
}

/// The item's columns, for a describe: computed as the rows would be (the
/// arguments are constants, so this has no side effect).
pub fn columns_of(item: &Item) -> Result<Vec<(String, DbType)>, String> {
    Ok(declared(item)?.into_iter().map(|(n, t, _)| (n, t)).collect())
}

/// `SELECT * FROM unnest(a, b)` with its columns written out: each is headed
/// `unnest`, as PostgreSQL heads it, though the second is `unnest_1` here
/// ([`finished`]). `None` for any other statement; the refusal is of the name
/// `unnest` alone, which is neither of them.
pub(crate) fn unnest_heads(sql: &str) -> Result<Option<String>, (&'static str, String)> {
    use crate::core::rql::join::find_keyword;
    use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, skip_quoted, split_top_level, starts_with_keyword};
    // (What this wrote names the second column.)
    if !contains_ignore_ascii_case(sql, b"unnest") || contains_ignore_ascii_case(sql, b"unnest_1") {
        return Ok(None);
    }
    let head = sql.trim_start();
    if !starts_with_keyword(head, "SELECT") && !starts_with_keyword(head, "CREATE") {
        return Ok(None);
    }
    let Some(select) = find_keyword(sql, "SELECT", 0) else { return Ok(None) };
    let Some(from) = find_keyword(sql, "FROM", select) else { return Ok(None) };
    let end = CLAUSE_ENDS.iter().chain(&["FETCH"]).filter_map(|k| find_keyword(sql, k, from + 4)).min().unwrap_or(sql.len());
    let Some(item) = next_item(&sql[select..]) else { return Ok(None) };
    // It alone, of two arrays or more, with no list of names.
    let alone = sql[from + 4..select + item.start].trim().is_empty() && sql[(select + item.end).min(end)..end].trim().trim_end_matches(';').is_empty();
    let arrays = match &item.kind {
        Kind::Unnest(arrays) if arrays.len() > 1 && item.columns.is_empty() && alone => arrays.len(),
        _ => return Ok(None),
    };
    let bytes = sql.as_bytes();
    let mut at = select;
    while at < bytes.len() {
        if at == select + item.start {
            at = select + item.end;
            continue;
        }
        if let Some(past) = skip_quoted(bytes, at) {
            at = past.max(at + 1);
            continue;
        }
        if !is_identifier_byte(bytes[at]) {
            at += 1;
            continue;
        }
        let past = at + bytes[at..].iter().take_while(|b| is_identifier_byte(**b)).count();
        let before = sql[select..at].trim_end();
        let word = before.rsplit(|c: char| !(c.is_alphanumeric() || c == '_')).next().unwrap_or("");
        let operand = match word {
            "" => !before.ends_with([')', '"', '\'']),
            word => ["SELECT", "DISTINCT", "ALL", "BY", "WHERE", "HAVING", "AND", "OR", "NOT", "WHEN", "THEN", "ELSE", "CASE", "IN", "LIKE", "BETWEEN"]
                .iter()
                .any(|k| word.eq_ignore_ascii_case(k)),
        };
        if operand && sql[at..past].eq_ignore_ascii_case("unnest") && !sql[past..].trim_start().starts_with('(') {
            let sorts = word.eq_ignore_ascii_case("BY") && before[..before.len() - 2].trim_end().to_ascii_uppercase().ends_with("ORDER");
            let said = if sorts { "ORDER BY \"unnest\" is ambiguous" } else { "column reference \"unnest\" is ambiguous" };
            return Err(("42702", said.to_string()));
        }
        at = past;
    }
    let mut columns: Vec<String> = (0..arrays).map(|n| if n == 0 { "unnest AS unnest".to_string() } else { format!("unnest_{n} AS unnest") }).collect();
    if item.ordinality {
        columns.push("ordinality".to_string());
    }
    let list = &sql[select + 6..from];
    let whole = |one: &str| match one.strip_suffix('*').map(str::trim_end) {
        Some("") => true,
        Some(of) => of.strip_suffix('.').is_some_and(|of| of.trim().trim_matches('"').eq_ignore_ascii_case(&item.alias)),
        None => false,
    };
    let items = split_top_level(list, b',');
    if !items.iter().any(|one| whole(one.trim())) {
        return Ok(None);
    }
    let columns = columns.join(", ");
    let items: Vec<&str> = items.into_iter().map(|one| if whole(one.trim()) { columns.as_str() } else { one.trim() }).collect();
    Ok(Some(format!("{} {} {}", &sql[..select + 6], items.join(", "), &sql[from..])))
}

/// `SELECT * FROM pg_try_advisory_lock(1)`, and `set_config` and `pg_notify`
/// alone in a `FROM`: the call as the select item it means. The session
/// answers these from the statement they are an item of.
pub(crate) fn session_call_alone(sql: &str) -> Option<String> {
    use super::whole_rows::{Kind, Text};
    let named = |name: &str| {
        ["pg_advisory_", "pg_try_advisory_"].iter().any(|start| name.starts_with(start)) || matches!(name, "set_config" | "pg_notify")
    };
    if !["advisory_", "set_config", "pg_notify"].iter().any(|w| crate::core::sql_scan::contains_ignore_ascii_case(sql, w.as_bytes())) {
        return None;
    }
    let t = Text::new(sql)?;
    let word = |i: usize| t.kind(i).filter(|k| matches!(k, Kind::Word | Kind::Quoted)).map(|_| t.text(i));
    if !t.is(0, "SELECT") {
        return None;
    }
    let from = (1..t.t.len()).find(|&i| t.is(i, "FROM"))?;
    let mut at = from + 1;
    if t.is(at, "pg_catalog") && t.kind(at + 1) == Some(Kind::Dot) {
        at += 2;
    }
    let name = t.text(at).trim_matches('"').to_ascii_lowercase();
    if !named(&name) || !t.paren(at + 1) {
        return None;
    }
    let close = t.t[at + 1].mate;
    let mut end = close + 1;
    let marked = t.is(end, "AS");
    end += usize::from(marked);
    let alias = match word(end) {
        Some(alias) => {
            end += 1;
            alias
        }
        None if marked => return None,
        None => name.as_str(),
    };
    let mut column = alias;
    if t.paren(end) {
        column = word(end + 1).filter(|_| t.t[end].mate == end + 2)?;
        end += 3;
    }
    if t.text(end) == ";" {
        end += 1;
    }
    let same = |i: usize, name: &str| word(i).is_some_and(|w| w.trim_matches('"').eq_ignore_ascii_case(name.trim_matches('"')));
    let whole = match from {
        2 => t.kind(1) == Some(Kind::Star) || same(1, column),
        4 => same(1, alias) && t.kind(2) == Some(Kind::Dot) && (t.kind(3) == Some(Kind::Star) || same(3, column)),
        _ => false,
    };
    (whole && end >= t.t.len()).then(|| format!("SELECT {name}{} AS {column}", t.span(at + 1, close + 1)))
}

/// `SELECT generate_series(…) [AS name]` or `SELECT unnest(…) [AS name]`,
/// alone in a select list with no `FROM`: the `FROM` form it means.
/// `None` for anything else.
pub fn select_list_form(sql: &str) -> Option<String> {
    select_list_form_as(sql, true)
}

/// [`select_list_form`]; with `named` false the one item carries no output
/// name, for a subquery read by its value (`x IN (SELECT f(…))`), where the
/// item becomes one side of a comparison.
pub fn select_list_form_as(sql: &str, named: bool) -> Option<String> {
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    let body = trimmed.get(..7).filter(|w| w.eq_ignore_ascii_case("SELECT "))?;
    let _ = body;
    let list = trimmed[7..].trim();
    if crate::core::rql::join::find_keyword(list, "FROM", 0).is_some() {
        return None;
    }
    let upper = list.to_ascii_uppercase();
    // The json functions of one column: `value`, or the keys under the
    // function's own name.
    const ELEMENTS: [&str; 4] = ["jsonb_array_elements_text", "jsonb_array_elements", "json_array_elements_text", "json_array_elements"];
    const KEYS: [&str; 2] = ["jsonb_object_keys", "json_object_keys"];
    let starts = |n: &str| upper.starts_with(&n.to_ascii_uppercase()) && !upper.as_bytes().get(n.len()).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_');
    let name = if upper.starts_with("GENERATE_SERIES") {
        "generate_series"
    } else if upper.starts_with("UNNEST") {
        "unnest"
    } else if starts("regexp_matches") {
        "regexp_matches"
    } else if starts("jsonb_path_query") {
        "jsonb_path_query"
    } else if let Some(n) = ELEMENTS.iter().chain(KEYS.iter()).find(|n| starts(n)) {
        *n
    } else {
        return None;
    };
    let open = list.find('(')?;
    if !list[name.len()..open].trim().is_empty() {
        return None;
    }
    let close = crate::core::sql_scan::matching_close(list, open)?;
    let call = &list[..=close];
    let rest = list[close + 1..].trim();
    let label = if rest.is_empty() {
        name.to_string()
    } else {
        let (as_kw, alias) = rest.split_once(char::is_whitespace).unwrap_or(("", rest));
        let alias = if as_kw.eq_ignore_ascii_case("AS") { alias.trim() } else { rest };
        if alias.contains(char::is_whitespace) || alias.is_empty() {
            return None;
        }
        alias.trim_matches('"').to_string()
    };
    if ELEMENTS.contains(&name) {
        // The relation under a name of its own: its column is `value`.
        return Some(if named {
            format!("SELECT __srf.value AS {label} FROM {call} AS __srf")
        } else {
            format!("SELECT __srf.value FROM {call} AS __srf")
        });
    }
    Some(format!("SELECT {label} FROM {call} AS {label}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_call_is_computed_with_the_arguments_its_reader_takes() {
        for call in [
            "unnest(ARRAY[1, 2])",
            "UNNEST (a, b)",
            "json_each('{}')",
            "generate_series(1)",
            "generate_subscripts(a, 1)",
            "json_table('[]', '$[*]' COLUMNS (a int PATH '$.a'))",
            "ts_stat('SELECT v FROM t')",
        ] {
            assert!(computes(call), "{call}");
        }
        for call in ["json_table()", "json_table(1)", "ts_stat()", "TS_STAT(1)", "generate_subscripts(1)", "unnest", "t(1)"] {
            assert!(!computes(call), "{call}");
        }
    }

    #[test]
    fn items_are_found_with_their_alias_and_columns() {
        let sql = "SELECT t.id, g FROM t, generate_series(1, 2) g ORDER BY 1";
        let item = next_item(sql).unwrap();
        assert_eq!((item.alias.as_str(), &sql[item.start..item.end]), ("g", "generate_series(1, 2) g"));
        let sql = "SELECT * FROM unnest(ARRAY[1, 2], ARRAY['x', 'y']) AS z(a, b) WHERE a > 1";
        let item = next_item(sql).unwrap();
        assert_eq!((item.alias.as_str(), item.columns.clone()), ("z", vec!["a".to_string(), "b".to_string()]));
        let sql = "SELECT * FROM generate_series(1, 3) WITH ORDINALITY";
        let item = next_item(sql).unwrap();
        assert!(item.ordinality && item.alias == "generate_series");
        let sql = "SELECT * FROM t CROSS JOIN (VALUES (10), (20)) v(x)";
        let item = next_item(sql).unwrap();
        assert_eq!((item.alias.as_str(), item.columns.clone()), ("v", vec!["x".to_string()]));
        assert!(next_item("SELECT generate_series(1, 3)").is_none());
        assert!(next_item("SELECT a FROM t WHERE b IN (1, 2)").is_none());
    }

    #[test]
    fn the_columns_of_several_arrays_are_headed_alike() {
        let of = |sql: &str| unnest_heads(sql).unwrap();
        assert_eq!(
            of("SELECT * FROM unnest(ARRAY[1], ARRAY[2]) WITH ORDINALITY ORDER BY 3").as_deref(),
            Some("SELECT unnest AS unnest, unnest_1 AS unnest, ordinality FROM unnest(ARRAY[1], ARRAY[2]) WITH ORDINALITY ORDER BY 3")
        );
        assert_eq!(
            of("SELECT z.*, 1 FROM unnest(ARRAY[1], ARRAY[2]) AS z").as_deref(),
            Some("SELECT unnest AS unnest, unnest_1 AS unnest, 1 FROM unnest(ARRAY[1], ARRAY[2]) AS z")
        );
        for other in [
            "SELECT * FROM unnest(ARRAY[1, 2])",
            "SELECT * FROM unnest(ARRAY[1], ARRAY[2]) AS z(a, b)",
            "SELECT * FROM unnest(ARRAY[1], ARRAY[2]), t",
            "SELECT * FROM t WHERE a = 'unnest(b, c)'",
            "SELECT unnest AS unnest, unnest_1 AS unnest FROM unnest(ARRAY[1], ARRAY[2])",
        ] {
            assert_eq!(of(other), None, "{other}");
        }
        assert_eq!(unnest_heads("SELECT unnest FROM unnest(ARRAY[1], ARRAY[2])").unwrap_err().0, "42702");
        assert_eq!(unnest_heads("SELECT * FROM unnest(ARRAY[1], ARRAY[2]) ORDER BY unnest").unwrap_err().0, "42702");
    }

    #[test]
    fn a_series_is_computed_as_postgresql_does() {
        let rows = |sql: &str| compute(&next_item(sql).unwrap()).unwrap().rows.into_iter().map(|r| r.join("|")).collect::<Vec<_>>();
        assert_eq!(rows("SELECT * FROM generate_series(5, 1, -2) g"), ["5", "3", "1"]);
        assert!(rows("SELECT * FROM generate_series(1, 0) g").is_empty());
        assert_eq!(rows("SELECT * FROM generate_series(1.5, 3, 0.5) g"), ["1.5", "2.0", "2.5", "3.0"]);
        assert_eq!(rows("SELECT * FROM generate_series(1, 3) WITH ORDINALITY AS g"), ["1|1", "2|2", "3|3"]);
        assert!(compute(&next_item("SELECT * FROM generate_series(1, 5, 0) g").unwrap()).is_err());
        assert!(compute(&next_item("SELECT * FROM generate_series(1, t.n) g").unwrap()).unwrap_err().contains("LATERAL"));
    }

    #[test]
    fn a_values_column_is_declared_as_its_typed_values() {
        let types = |sql: &str| compute(&next_item(sql).unwrap()).map(|c| c.columns.into_iter().map(|(_, _, sql)| sql).collect::<Vec<_>>().join("|"));
        let of = |list: &str| types(&format!("SELECT * FROM (VALUES {list}) v")).unwrap();
        assert_eq!(of("('2026-01-01 10:00+02'::timestamptz), ('2026-01-02 10:00')"), "TIMESTAMPTZ");
        assert_eq!(of("('2026-01-02 10:00'), ('2026-01-01 10:00'::timestamp)"), "TIMESTAMP");
        assert_eq!(of("('2026-01-01'::date, 1, 'x'), ('2026-01-01 10:00'::timestamp, '2', NULL)"), "TIMESTAMP|INTEGER|TEXT");
        assert_eq!(of("(1.50, 1.50, 1), (2.25, 2, 3000000000)"), "NUMERIC(38,2)|NUMERIC|BIGINT");
        assert_eq!(of("('{1,2}'::int[]), ('{3}')"), "INTEGER[]");
        assert_eq!(of("('a'::char(3), 'a'::char(3), 'a'::text), (NULL, 'b', 'b'::char(3))"), "CHAR(3)|BPCHAR|TEXT");
        assert!(types("SELECT * FROM (VALUES (1), (true)) v").unwrap_err().ends_with("cannot be matched"));
        assert!(types("SELECT * FROM (VALUES (1), (t.a)) v").unwrap_err().contains("LATERAL"));
    }

    /// The rows a function makes end with their statement's time.
    #[test]
    fn a_series_ends_with_its_statement() {
        use crate::core::cancel::{StatementCancel, on_thread};
        for sql in [
            "SELECT * FROM generate_series(1, 200000) g",
            "SELECT * FROM generate_series(1.5, 200000.5) g",
            "SELECT * FROM generate_series('2001-01-01'::timestamp, '2101-01-01'::timestamp, '1 hour'::interval) g",
        ] {
            let item = next_item(sql).unwrap();
            let past = std::sync::Arc::new(StatementCancel::new(Some(std::time::Instant::now())));
            let e = on_thread(Some(past), || compute(&item)).err().unwrap_or_else(|| panic!("{sql} went on"));
            assert!(e.contains("statement timeout"), "{sql}: {e}");
        }
    }

    #[test]
    fn a_null_of_another_type_does_not_make_the_values_text() {
        let ty = |from: &str| columns_of(&next_item(&format!("SELECT x FROM {from}")).unwrap()).unwrap().remove(0).1;
        for (items, want) in [
            (["now()", "NULL::date"], DbType::DATETIME),
            (["NULL::date", "now()"], DbType::DATETIME),
            (["'10.0.0.1'::inet", "NULL::cidr"], DbType::INET),
            // A NULL's type still widens the values', and stands alone.
            (["1", "NULL::bigint"], DbType::I64),
            (["NULL", "NULL::date"], DbType::DATE),
        ] {
            let [a, b] = items;
            assert_eq!(ty(&format!("(VALUES ({a}), ({b})) AS v(x)")), want, "VALUES {a}, {b}");
            assert_eq!(ty(&format!("unnest(ARRAY[{a}, {b}]) AS x")), want, "ARRAY {a}, {b}");
        }
    }
}
