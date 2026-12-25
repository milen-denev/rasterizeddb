//! Relations a `FROM` list computes rather than reads: `(VALUES (…), (…))
//! alias(cols)`, `generate_series(start, stop [, step])`, `unnest(array
//! [, …])` and the jsonb ones (`jsonb_each[_text]`,
//! `jsonb_array_elements[_text]`, `jsonb_object_keys`,
//! `jsonb_to_record[set]`), `regexp_matches`, `regexp_split_to_table`,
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

use crate::core::db_type::DbType;
use crate::core::rql::expr::{ArithOp, Value};
use crate::core::rql::pg_numeric::PgNum;

/// The most rows one item may compute. A statement temporary is held in
/// memory, so a series past this is refused rather than allowed to exhaust it.
pub const MAX_ROWS: usize = 1_000_000;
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
    pub columns: Vec<(String, DbType, String)>,
    pub rows: Vec<Vec<String>>,
}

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
    } else if let Some(name) = ["REGEXP_SPLIT_TO_TABLE", "REGEXP_MATCHES", "STRING_TO_TABLE", "JSONB_PATH_QUERY", "__RDB_ROWS_FROM", "__RDB_JSON_TABLE"]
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
                None if name == "__RDB_JSON_TABLE" => Kind::JsonTable(args),
                None if name == "__RDB_ROWS_FROM" => {
                    Kind::Together(args.iter().map(|a| item_at(a, 0, a.len())).collect::<Option<Vec<_>>>()?)
                }
                // `generate_subscripts(a, dim [, reverse])`: the subscripts
                // of that dimension, which for the one-based arrays this
                // engine holds are 1 to its length; none for a NULL or an
                // empty array. It was "relation 'generate_subscripts(…' does
                // not exist".
                None if name == "GENERATE_SUBSCRIPTS" => {
                    let (array, dimension) = match args.as_slice() {
                        [array, dimension] | [array, dimension, _] => (array, dimension),
                        _ => return None,
                    };
                    let length = format!("coalesce(array_length({array}, {dimension}), 0)");
                    let reverse = args.get(2).is_some_and(|r| r.eq_ignore_ascii_case("true"));
                    Kind::GenerateSeries(if reverse {
                        vec![length, "1".to_string(), "-1".to_string()]
                    } else {
                        vec!["1".to_string(), length]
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
fn constant(text: &str, what: &str) -> Result<Value, String> {
    let expr = crate::core::rql::expr::parse(text, &[]).map_err(|_| {
        format!("{what} over another relation's column ('{text}', a LATERAL reference) is not supported yet")
    })?;
    let value = crate::core::rql::expr::eval_aggregate_argument(&expr, &crate::core::row::row::Row::default(), &[])?;
    match crate::core::rql::expr::display_scale(&expr) {
        Some(scale) => Ok(crate::core::rql::pg_functions::shown_at(value, scale)),
        None => Ok(value),
    }
}

/// The type of an argument whose value is NULL, as it is written: `CAST(NULL
/// AS bigint)` is a bigint. `None` where nothing tells it, or it is text,
/// which a bare NULL is taken for too.
fn null_type(text: &str) -> Option<DbType> {
    let expr = crate::core::rql::expr::parse(text, &[]).ok()?;
    Some(crate::core::rql::expr::static_type(&expr)).filter(|t| !matches!(t, DbType::STRING | DbType::NULL))
}

fn literal_of(value: &Value) -> Result<String, String> {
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

/// The item's rows, computed from its constant arguments.
pub fn compute(item: &Item) -> Result<Computed, String> {
    let mut computed = match &item.kind {
        Kind::GenerateSeries(args) => generate_series(args, &item.alias)?,
        Kind::Unnest(args) => unnest(args)?,
        Kind::Values(rows) => values(rows)?,
        Kind::Jsonb(f, args) => jsonb_rows(*f, args, &item.columns)?,
        Kind::Found(f, args) => found(*f, args)?,
        Kind::Together(items) => together(items)?,
        Kind::JsonTable(args) => json_table(args)?,
    };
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
    if !matches!(item.kind, Kind::Jsonb(JsonbFn::ToRecord | JsonbFn::ToRecordset, _)) {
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

fn generate_series(args: &[String], alias: &str) -> Result<Computed, String> {
    if !(2..=3).contains(&args.len()) {
        return Err(format!("function generate_series({} arguments) does not exist", args.len()));
    }
    let values: Vec<Value> = args.iter().map(|a| constant(a, "generate_series")).collect::<Result<_, _>>()?;
    // `timestamp` written as such (or a date, which PostgreSQL widens to
    // `timestamptz`): what the column is declared as.
    let without_zone =
        |start: &DbType| !args[0].to_ascii_lowercase().contains("tz") && *start != DbType::DATE && !args[0].to_ascii_lowercase().contains("with time zone");
    // No rows, and the column the types of the arguments give it.
    if values.iter().any(Value::is_null) {
        let types: Vec<Option<DbType>> =
            values.iter().zip(args).map(|(v, a)| v.db_type().filter(|t| **t != DbType::NULL).cloned().or_else(|| null_type(a))).collect();
        let any = |t: DbType| types.contains(&Some(t));
        let (ty, sql) = if let Some(bound) =
            types[..2].iter().flatten().find(|t| matches!(t, DbType::DATETIME | DbType::TIMESTAMP | DbType::DATE))
        {
            (DbType::DATETIME, if without_zone(types[0].as_ref().unwrap_or(bound)) { "TIMESTAMP" } else { "TIMESTAMPTZ" })
        } else if any(DbType::DECIMAL) {
            (DbType::DECIMAL, "NUMERIC")
        } else if any(DbType::I64) {
            (DbType::I64, "BIGINT")
        } else {
            (DbType::I32, "INTEGER")
        };
        return Ok(Computed { columns: vec![(alias.to_string(), ty, sql.into())], rows: Vec::new() });
    }
    let ty = |v: &Value| v.db_type().cloned().unwrap_or(DbType::NULL);
    let integer = |t: &DbType| matches!(t, DbType::I16 | DbType::I32 | DbType::I64);
    let (start_t, stop_t) = (ty(&values[0]), ty(&values[1]));
    let too_many = || format!("generate_series producing more than {MAX_ROWS} rows is not supported");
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
        let mut rows = Vec::new();
        let mut room = crate::core::large_memory::Growth::default();
        let mut v = start;
        while (step > 0 && v <= stop) || (step < 0 && v >= stop) {
            if rows.len() == MAX_ROWS {
                return Err(too_many());
            }
            room.reach(rows.len() as u64 * ROW_BYTES)?;
            rows.push(vec![v.to_string()]);
            match v.checked_add(step) {
                Some(next) => v = next,
                None => break,
            }
        }
        let (t, s) = if wide { (DbType::I64, "BIGINT") } else { (DbType::I32, "INTEGER") };
        return Ok(Computed { columns: vec![(alias.to_string(), t, s.into())], rows });
    }
    // NUMERIC (an integer mixed in counts as one).
    let numeric = |t: &DbType| *t == DbType::DECIMAL || integer(t);
    if values.iter().all(|v| numeric(&ty(v))) {
        use crate::core::rql::wide_numeric::AnyNum;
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
        let mut rows = Vec::new();
        let mut room = crate::core::large_memory::Growth::default();
        let mut bytes = 0u64;
        let mut v = start;
        let mut wide = false;
        loop {
            let ord = v.cmp_value(&stop);
            if (up && ord == std::cmp::Ordering::Greater) || (!up && ord == std::cmp::Ordering::Less) {
                break;
            }
            if rows.len() == MAX_ROWS {
                return Err(too_many());
            }
            let shown = v.round_to(scale);
            wide |= matches!(shown, AnyNum::W(_));
            let text = shown.to_text();
            bytes += ROW_BYTES + text.len() as u64;
            room.reach(bytes)?;
            rows.push(vec![text]);
            v = v.add(&step)?;
        }
        if wide || scale > 38 {
            return Ok(Computed { columns: vec![(alias.to_string(), DbType::DECIMAL, "NUMERIC".into())], rows });
        }
        return Ok(Computed { columns: vec![(alias.to_string(), DbType::DECIMAL, format!("NUMERIC(38,{scale})"))], rows });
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
        let forward = iv.months > 0 || (iv.months == 0 && (iv.days > 0 || (iv.days == 0 && iv.micros > 0)));
        let midnight = |v: &Value| -> Result<Value, String> {
            match v {
                Value::Data { bytes, db_type: DbType::DATE } => {
                    let days = i32::from_be_bytes(bytes.as_slice().try_into().map_err(|_| "a date could not be read")?);
                    let us = (days as i64 + crate::core::pg_types::PG_EPOCH_DAYS as i64) * 86_400_000_000;
                    Ok(Value::Data { bytes: us.to_le_bytes().to_vec(), db_type: DbType::DATETIME })
                }
                other => Ok(other.clone()),
            }
        };
        let (mut v, stop) = (midnight(&values[0])?, midnight(&values[1])?);
        let without_zone = without_zone(&start_t);
        let mut rows = Vec::new();
        let mut room = crate::core::large_memory::Growth::default();
        loop {
            let ord = crate::core::rql::expr::compare(&v, &stop).ok_or("timestamps could not be compared")?;
            if (forward && ord == std::cmp::Ordering::Greater) || (!forward && ord == std::cmp::Ordering::Less) {
                break;
            }
            if rows.len() == MAX_ROWS {
                return Err(too_many());
            }
            let Value::Data { bytes, .. } = &v else { break };
            let us = i64::from_le_bytes(bytes.as_slice().try_into().map_err(|_| "a timestamp could not be read")?);
            let text = crate::core::value_codec::format_timestamp_us(us);
            room.reach(rows.len() as u64 * ROW_BYTES)?;
            rows.push(vec![format!("'{text}{}'", if without_zone { "" } else { "+00" })]);
            v = crate::core::rql::expr::arith(&v, ArithOp::Add, step)?;
        }
        let (t, s) = if without_zone { (DbType::DATETIME, "TIMESTAMP") } else { (DbType::DATETIME, "TIMESTAMPTZ") };
        return Ok(Computed { columns: vec![(alias.to_string(), t, s.into())], rows });
    }
    Err(format!(
        "function generate_series({}) does not exist",
        values.iter().map(|v| crate::core::value_codec::pg_input_type_name(&ty(v))).collect::<Vec<_>>().join(", ")
    ))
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
            let sql = sql_type(&ty, None, true);
            return Ok((elements, ty, sql));
        }
        let mut elements = Vec::new();
        let mut types: Vec<DbType> = Vec::new();
        let mut nulls: Vec<DbType> = Vec::new();
        // A bare `'…'` has no type of its own: it takes the others', as in
        // `ARRAY[id, '…']` over a uuid, which was an array of text.
        let mut untyped: Vec<(usize, String)> = Vec::new();
        let mut scale = 0u32;
        for e in crate::core::sql_scan::split_top_level(inner, b',') {
            let e = e.trim();
            if e.is_empty() {
                continue;
            }
            let v = constant(e, "unnest")?;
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
        let sql = sql_type(&ty, Some(scale), true);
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
        Value::Null => (None, null_array_element(trimmed).or_else(told).unwrap_or(DbType::STRING)),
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
    let sql = sql_type(&ty, None, false);
    // A type `sql_type` has no name for is a text column, and its elements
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
/// `CAST('{}' AS bigint[])`. `None` for any other text.
fn cast_array_element(text: &str) -> Option<DbType> {
    let text = text.trim();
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

/// The element type a NULL array cast names: `CAST(NULL AS int2[])`,
/// `NULL::bigint[]`. `None` for any other text.
fn null_array_element(text: &str) -> Option<DbType> {
    let text = text.trim();
    let target = if let Some(rest) = text.strip_prefix("NULL::").or_else(|| text.strip_prefix("null::")) {
        rest
    } else {
        let inner = text
            .get(..4)
            .filter(|w| w.eq_ignore_ascii_case("CAST"))
            .and_then(|_| text[4..].trim_start().strip_prefix('('))?
            .strip_suffix(')')?;
        let (null, target) = inner.trim().split_once(char::is_whitespace)?;
        if !null.eq_ignore_ascii_case("NULL") {
            return None;
        }
        let target = target.trim_start();
        target.get(..2).filter(|w| w.eq_ignore_ascii_case("AS"))?;
        &target[2..]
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
    if len > MAX_ROWS {
        return Err(format!("unnest producing more than {MAX_ROWS} rows is not supported"));
    }
    let columns = arrays.iter().map(|(_, t, s)| ("unnest".to_string(), t.clone(), s.clone())).collect();
    let rows = (0..len)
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
    if values.len() > MAX_ROWS {
        return Err(format!("{name} producing more than {MAX_ROWS} rows is not supported"));
    }
    let quoted = |v: &Value| crate::core::value_codec::quote_sql(&crate::core::rql::pg_functions::text_of(v));
    Ok(Computed { columns: vec![(name.to_string(), ty, sql.to_string())], rows: values.iter().map(|v| vec![quoted(v)]).collect() })
}

/// The functions' rows side by side, a shorter one's filled with NULLs.
fn together(items: &[Item]) -> Result<Computed, String> {
    let parts: Vec<Computed> = items.iter().map(compute).collect::<Result<_, _>>()?;
    let len = parts.iter().map(|p| p.rows.len()).max().unwrap_or(0);
    let rows = (0..len)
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
    if items.len() > MAX_ROWS {
        return Err(format!("json_table producing more than {MAX_ROWS} rows is not supported"));
    }
    let mut rows = Vec::with_capacity(items.len());
    for (n, item) in items.into_iter().enumerate() {
        let item = Value::Data { bytes: item, db_type: DbType::JSONB };
        let mut row = Vec::with_capacity(definitions.len());
        for d in &definitions {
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
    if matches!(f, JsonbFn::JsonEach | JsonbFn::JsonEachText | JsonbFn::JsonArrayElements | JsonbFn::JsonArrayElementsText | JsonbFn::JsonObjectKeys) {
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
        entries.sort_by(|a, b| a.0.len().cmp(&b.0.len()).then_with(|| a.0.as_bytes().cmp(b.0.as_bytes())));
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
        JsonbFn::JsonEach | JsonbFn::JsonEachText | JsonbFn::JsonArrayElements | JsonbFn::JsonArrayElementsText | JsonbFn::JsonObjectKeys => {}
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
                    row.push(match map.get(column) {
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
    if rows.len() > MAX_ROWS {
        return Err(format!("{name} producing more than {MAX_ROWS} rows is not supported"));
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
        if !as_text {
            return Ok(quote(&text[span]));
        }
        Ok(match json_text::as_text(&text, span)? {
            Some(t) => quote(&t),
            None => "NULL".to_string(),
        })
    };
    let mut rows: Vec<Vec<String>> = Vec::new();
    match f {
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
    if rows.len() > MAX_ROWS {
        return Err(format!("{name} producing more than {MAX_ROWS} rows is not supported"));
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
        JsonbFn::ToRecord | JsonbFn::ToRecordset => {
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

fn values(rows: &[Vec<String>]) -> Result<Computed, String> {
    let width = rows.first().map_or(0, Vec::len);
    if rows.iter().any(|r| r.len() != width) {
        return Err("VALUES lists must all be the same length".to_string());
    }
    let mut evaluated: Vec<Vec<Value>> = rows
        .iter()
        .map(|r| r.iter().map(|v| constant(v, "VALUES")).collect::<Result<Vec<_>, _>>())
        .collect::<Result<_, _>>()?;
    let mut columns = Vec::new();
    for c in 0..width {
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
        let timestamp = true;
        columns.push((format!("column{}", c + 1), ty.clone(), sql_type(&ty, Some(scale), timestamp)));
    }
    let rows = evaluated.iter().map(|r| r.iter().map(literal_of).collect::<Result<Vec<_>, _>>()).collect::<Result<_, _>>()?;
    Ok(Computed { columns, rows })
}

/// The item's columns, for a describe: computed as the rows would be (the
/// arguments are constants, so this has no side effect).
pub fn columns_of(item: &Item) -> Result<Vec<(String, DbType)>, String> {
    Ok(compute(item)?.columns.into_iter().map(|(n, t, _)| (n, t)).collect())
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
