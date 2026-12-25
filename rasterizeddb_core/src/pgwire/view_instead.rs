//! Writes that a view's `INSTEAD OF` triggers do.
//!
//! Such a view is written a row at a time, whatever its query is: the rows of
//! an `UPDATE` or a `DELETE` are read from the view, those of an `INSERT` from
//! the statement, and each fires the triggers in name order, the next over
//! what the last returned. A row for which one returns NULL is left out: it is
//! not counted and gives nothing to a `RETURNING`. Nothing else is written;
//! what the triggers' functions write is held to the rights of who runs them.
//! The statement comes here before the policies are put in it, so what it reads
//! is read as the session's own query is.

use super::*;
use crate::core::row::schema::SchemaField;
use crate::core::rql::cte::split_with;
use crate::core::rql::join::find_keyword;
use crate::core::rql::lexer_ir::returning_split;
use crate::core::rql::view_targets::Verb;
use crate::core::rql::views::{self, ViewDef, ViewKind};

/// A write of a view by its triggers.
pub(in crate::pgwire) struct Write<'a> {
    pub text: &'a str,
    pub verb: Verb,
    pub view: &'a str,
    /// The check options of the views it came through.
    pub through: Option<&'a view_writes::Through>,
}

/// Why `trigger` cannot be made on what it names.
pub(super) async fn unfit(database: &Arc<Database>, trigger: &TriggerDef, tx: Option<TxId>) -> Option<(&'static str, String)> {
    let name = &trigger.table;
    let refuse = |message: String| Some(("42809", message));
    let view = match views::lookup(database, name, tx).await {
        Ok(view) => view,
        Err(e) => return Some(("XX000", e)),
    };
    match view {
        Some(view) if view.kind != ViewKind::View => {
            refuse(format!("relation \"{name}\" cannot have triggers (DETAIL: This operation is not supported for materialized views.)"))
        }
        Some(_) if trigger.timing == Timing::Instead => None,
        Some(_) if trigger.row_level => {
            refuse(format!("\"{name}\" is a view (DETAIL: Views cannot have row-level BEFORE or AFTER triggers.)"))
        }
        Some(_) if trigger.events.contains(&Event::Truncate) => {
            refuse(format!("\"{name}\" is a view (DETAIL: Views cannot have TRUNCATE triggers.)"))
        }
        Some(_) => None,
        None if !database.has_table(name) => Some(("42P01", format!("relation \"{name}\" does not exist"))),
        None if trigger.timing == Timing::Instead => {
            refuse(format!("\"{name}\" is a table (DETAIL: Tables cannot have INSTEAD OF triggers.)"))
        }
        None => None,
    }
}

/// The columns of `view`, by the names a table would keep them by.
pub(in crate::pgwire) async fn fields_of(database: &Arc<Database>, view: &str) -> Result<Option<Vec<SchemaField>>, String> {
    let Some(def) = views::lookup(database, view, None).await? else { return Ok(None) };
    fields_of_view(database, &def, None).await
}

async fn fields_of_view(database: &Arc<Database>, def: &ViewDef, tx: Option<TxId>) -> Result<Option<Vec<SchemaField>>, String> {
    let query = format!("SELECT * FROM {}", quote_ident(&def.name));
    // One made in this transaction is not there for a description.
    let query = match tx {
        Some(_) => views::expand(database, &query, tx, Default::default()).await.map_err(|(_, e)| e)?.unwrap_or(query),
        None => query,
    };
    // (Its condition may read `current_user`, which no session is here to say.)
    let query = crate::pgwire::session_values::stand_ins(&query).unwrap_or(query);
    let Some((mut columns, _)) = describe_query(database, &query).await.map_err(|e| e.to_string())? else { return Ok(None) };
    if columns.len() != def.columns.len() {
        return Ok(None);
    }
    for (column, name) in columns.iter_mut().zip(&def.columns) {
        column.0 = privilege_statements::stored_name(name);
    }
    Ok(Some(scratch_fields(&columns).into_iter().collect()))
}

/// How a value is fitted to a column that has a length or a precision.
#[derive(Debug, PartialEq)]
enum Fit {
    /// A text's length in characters, and the type as a message names it. More
    /// of it than that is refused, but blanks.
    Characters(usize, String),
    /// Of a bit string: the one length it has, or the longest.
    Bits { length: usize, fixed: bool },
    /// Rounded to the type by a cast, which refuses what does not go in.
    Cast(String),
}

/// The [`Fit`] of a column whose type `pg_attribute` gives as `oid` with
/// `typmod`; `None` for one without a length or a precision.
fn fit_of(oid: i64, typmod: i64) -> Option<Fit> {
    let named = || crate::core::rql::catalog_model::format_type(oid, Some(typmod));
    match oid {
        1042 | 1043 if typmod >= 4 => Some(Fit::Characters(usize::try_from(typmod - 4).ok()?, named()?)),
        1560 | 1562 if typmod >= 0 => Some(Fit::Bits { length: usize::try_from(typmod).ok()?, fixed: oid == 1560 }),
        1700 if typmod >= 4 => named().map(Fit::Cast),
        1083 | 1114 | 1184 | 1186 if (0..6).contains(&typmod) => named().map(Fit::Cast),
        // (`CAST(… AS time(0) with time zone)` is read without its zone.)
        1266 if (0..6).contains(&typmod) => Some(Fit::Cast(format!("timetz({typmod})"))),
        _ => None,
    }
}

/// How the values of each column of the view `def` that has a length or a
/// precision are fitted, by the column's place: a trigger's `NEW` holds what
/// such a column would.
async fn fits_of(database: &Arc<Database>, def: &ViewDef, fields: &[SchemaField], tx: Option<TxId>) -> Result<Vec<(usize, Fit)>, String> {
    use crate::core::db_type::DbType;
    use crate::core::rql::catalog_model;
    // The views under it, which its columns may be those of, and whether any
    // table there has such a column.
    let mut defs: Vec<ViewDef> = vec![def.clone()];
    let mut any = false;
    let mut at = 0;
    while at < defs.len() {
        let read = crate::core::rql::lock_set::relation_references(&crate::core::sql_scan::fold_unquoted_identifiers(&defs[at].definition));
        at += 1;
        for name in read.into_iter().map(|r| r.name) {
            if defs.iter().any(|d| d.name == name) {
                continue;
            }
            any |= database
                .schema_view(&name)
                .is_some_and(|t| t.schema().fields.iter().any(|f| f.db_type == DbType::DECIMAL || f.text_typmod().is_some()));
            if let Some(under) = views::lookup(database, &name, tx).await? {
                defs.push(under);
            }
        }
    }
    if !any {
        return Ok(Vec::new());
    }
    let types = catalog_model::UserTypes::load(database, tx).await;
    let columns = catalog_model::view_columns_in(database, &defs, &types, tx).await;
    let own = columns.into_iter().find(|(name, _)| *name == def.name).map(|(_, columns)| columns).unwrap_or_default();
    if own.len() != fields.len() {
        return Ok(Vec::new());
    }
    Ok(own.iter().enumerate().filter_map(|(i, column)| Some((i, fit_of(column.type_oid, column.typmod)?))).collect())
}

impl Fit {
    /// `value` as the column holds it, or the refusal; `None` for a
    /// [`Fit::Cast`], which is run.
    fn text(&self, value: &str) -> Option<Result<String, Failure>> {
        let length = value.chars().count();
        match self {
            Fit::Characters(most, _) if length <= *most => Some(Ok(value.to_string())),
            Fit::Characters(most, _) if value.chars().skip(*most).all(|c| c == ' ') => Some(Ok(value.chars().take(*most).collect())),
            Fit::Characters(_, named) => Some(Err(("22001".into(), format!("value too long for type {named}")))),
            Fit::Bits { length: n, fixed: true } if length != *n => {
                Some(Err(("22026".into(), format!("bit string length {length} does not match type bit({n})"))))
            }
            Fit::Bits { length: n, fixed: false } if length > *n => {
                Some(Err(("22001".into(), format!("bit string too long for type bit varying({n})"))))
            }
            Fit::Bits { .. } => Some(Ok(value.to_string())),
            Fit::Cast(_) => None,
        }
    }
}

/// Fits the values of `new` in the columns `fits` names to them; of an
/// `UPDATE`, only those it assigns, `assigned`.
async fn fit(
    database: &Arc<Database>,
    state: &mut SessionState,
    fits: &[(usize, Fit)],
    assigned: Option<&[String]>,
    new: &mut Values,
) -> io::Result<Result<(), Failure>> {
    let (mut casts, mut places) = (Vec::new(), Vec::new());
    for (i, fit) in fits {
        let Some((column, cell)) = new.get_mut(*i) else { continue };
        if assigned.is_some_and(|names| !names.contains(column)) {
            continue;
        }
        let Some(value) = cell.as_deref() else { continue };
        match (fit.text(value), fit) {
            (Some(Ok(fitted)), _) => *cell = Some(fitted),
            (Some(Err(refusal)), _) => return Ok(Err(refusal)),
            (None, Fit::Cast(named)) => {
                casts.push(literal(cell, Some(named.as_str())));
                places.push(*i);
            }
            (None, _) => {}
        }
    }
    if casts.is_empty() {
        return Ok(Ok(()));
    }
    let rows = match Box::pin(query_as_caller(database, state, &format!("SELECT {}", casts.join(", ")), &[])).await? {
        Ok(rows) => rows.rows,
        Err(e) => return Ok(Err(failure(e))),
    };
    let row = rows.into_iter().next().unwrap_or_default();
    if row.len() != places.len() {
        return Ok(Err(("XX000".into(), "the values of a view's row could not be fitted to its columns".into())));
    }
    for (at, value) in places.into_iter().zip(row) {
        new[at].1 = value;
    }
    Ok(Ok(()))
}

/// `def` as the schema of a table without a key: what is asked of a relation's
/// columns alone.
pub(in crate::pgwire) async fn schema_of(
    database: &Arc<Database>,
    def: &ViewDef,
    tx: Option<TxId>,
) -> Result<crate::core::row::schema::TableSchema, String> {
    let fields = fields_of_view(database, def, tx).await?.ok_or_else(|| format!("the columns of view \"{}\" cannot be told", def.name))?;
    let mut schema = crate::core::row::schema::TableSchema::new(def.name.clone(), false);
    schema.fields = fields.into_iter().collect();
    Ok(schema)
}

/// The columns a `COPY view (named) FROM` fills, with their types: of a view
/// whose `INSTEAD OF INSERT` trigger takes the rows. `None` where `name` is no
/// view.
pub(in crate::pgwire) async fn copied(
    database: &Arc<Database>,
    state: &SessionState,
    name: &str,
    named: &[String],
) -> Result<Option<Vec<(String, i64)>>, (&'static str, String)> {
    let tx = state.current_tx();
    let engine = |e: String| ("XX000", e);
    let Some(def) = views::lookup(database, name, tx).await.map_err(engine)? else { return Ok(None) };
    if def.kind != ViewKind::View {
        return Err(("42809", format!("cannot copy to materialized view \"{name}\"")));
    }
    if !view_writes::done_instead(database, name, tx).await.map_err(engine)?.contains(&Event::Insert) {
        let hint = "To enable copying to a view, provide an INSTEAD OF INSERT trigger.";
        return Err(("42809", format!("cannot copy to view \"{name}\" (HINT: {hint})")));
    }
    let schema = schema_of(database, &def, tx).await.map_err(|e| ("0A000", e))?;
    let typed = |f: &SchemaField| (f.name.clone(), crate::core::rql::catalog_model::column_type_oid(f, &schema));
    let columns: Vec<(String, i64)> = if named.is_empty() {
        schema.fields.iter().map(typed).collect()
    } else {
        named
            .iter()
            .map(|n| {
                field(&schema.fields, n)
                    .map(typed)
                    .ok_or_else(|| ("42703", format!("column \"{n}\" of relation \"{name}\" does not exist")))
            })
            .collect::<Result<_, _>>()?
    };
    let list: Vec<String> = columns.iter().map(|(c, _)| quote_ident(c)).collect();
    let probe = format!("INSERT INTO {} ({}) VALUES ({})", quote_ident(name), list.join(", "), vec!["NULL"; list.len()].join(", "));
    match Box::pin(privilege_statements::check(database, state, &probe)).await {
        Some(refusal) => Err(refusal),
        None => Ok(Some(columns)),
    }
}

/// The `WITH` clause of `stmt`, a space after it, or "", and what follows it.
fn apart(stmt: &str) -> (String, String) {
    let stmt = crate::core::sql_scan::after_leading_comments(stmt).trim().trim_end_matches(';').trim_end();
    match split_with(stmt) {
        Ok(Some((defs, rest))) => {
            let recursive = if defs.iter().any(|d| d.recursive) { "RECURSIVE " } else { "" };
            let defs: Vec<String> = defs.iter().map(trigger_whole::definition).collect();
            (format!("WITH {recursive}{} ", defs.join(", ")), rest.trim().to_string())
        }
        _ => (String::new(), stmt.to_string()),
    }
}

/// The statement before its `RETURNING`, and that list.
fn headed(rest: &str) -> (&str, Option<&str>) {
    match returning_split(rest) {
        Some((head, list)) => (head.trim(), Some(list.trim())),
        None => (rest, None),
    }
}

/// What follows the target of an `INSERT`, whose name ends at byte `end`.
fn after_target(text: &str, end: usize) -> usize {
    let skip = |at: usize| at + (text[at..].len() - text[at..].trim_start().len());
    let mut at = skip(end);
    if crate::core::sql_scan::starts_with_keyword(&text[at..], "AS") {
        at = skip(at + "AS".len());
        let b = text.as_bytes();
        while at < b.len() && !b[at].is_ascii_whitespace() && b[at] != b'(' {
            at = if b[at] == b'"' { crate::core::sql_scan::quoted_end(b, at, b'"') } else { at + 1 };
        }
        at = skip(at.min(b.len()));
    }
    at
}

/// Whether the parenthesis `rest` begins with is a list of columns, not a
/// query.
fn lists_columns(rest: &str) -> bool {
    rest.strip_prefix('(').is_some_and(|inside| {
        let inside = inside.trim_start_matches(|c: char| c.is_whitespace() || c == '(');
        !["SELECT", "WITH", "VALUES", "TABLE"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(inside, w))
    })
}

/// The `INSERT` `text` into the view `name` with the view's columns listed;
/// `None` when they are, or there is nothing to list them for.
pub(in crate::pgwire) fn listed(text: &str, name: &str, columns: &[String]) -> Option<String> {
    let end = crate::core::rql::lock_set::relation_references(text).into_iter().find(|r| r.is_written() && r.name == name)?.span.end;
    let at = after_target(text, end);
    if lists_columns(&text[at..]) || crate::core::sql_scan::starts_with_keyword(&text[at..], "DEFAULT") {
        return None;
    }
    let columns: Vec<String> = columns.iter().map(|c| quote_ident(&privilege_statements::stored_name(c))).collect();
    Some(format!("{} ({}) {}", text[..at].trim_end(), columns.join(", "), &text[at..]))
}

/// The query that gives the columns of the `RETURNING` of `stmt`, a write of
/// `view` by its triggers.
pub(in crate::pgwire) async fn described(database: &Arc<Database>, stmt: &str, verb: Verb, view: &str) -> Option<String> {
    let (with, rest) = apart(stmt);
    let (head, list) = headed(&rest);
    let list = list?;
    let target = if verb == Verb::Insert { None } else { Some(crate::core::rql::policies::write_target(head)?) };
    if let Some((target, joined)) = target.as_ref().and_then(|t| Some((t, t.joined?))) {
        return Some(format!("{with}SELECT {list} FROM {}, {joined} WHERE FALSE", target.text));
    }
    let fields = fields_of(database, view).await.ok()??;
    let known_as = known_as(head, view);
    let row = ReturningRow { target: &known_as, event: view_writes::event_of(verb), old: None, new: None, beside: &[] };
    let read_in_list = ReadInReturning::of(database, &with, list, None).await;
    Some(format!("{with}SELECT {} WHERE FALSE", project(&read_in_list, list, &row, &fields).ok()?))
}

/// `value` as a value of the column `f`.
fn assigned_as(f: &SchemaField, value: &str) -> String {
    match cast_of(f) {
        Some(cast) => format!("CAST(({value}) AS {cast})"),
        None => format!("({value})"),
    }
}

/// The `INSERT` `head` without its `ON CONFLICT`. A view has no key a row
/// could conflict with: `DO NOTHING` asks nothing, and any other clause names
/// what is not there.
fn without_conflict(head: &str) -> Result<&str, Failure> {
    let Some(at) = find_keyword(head, "CONFLICT", 0) else { return Ok(head) };
    let before = head[..at].trim_end();
    let on = before.len().wrapping_sub(2);
    if !before.as_bytes().get(on..).is_some_and(|w| w.eq_ignore_ascii_case(b"ON")) {
        return Ok(head);
    }
    let words: Vec<String> = head[at + "CONFLICT".len()..].split_whitespace().take(3).map(str::to_ascii_uppercase).collect();
    match words.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["DO", "NOTHING"] => Ok(before[..on].trim_end()),
        ["DO", ..] => Err(("42601".into(), "ON CONFLICT DO UPDATE requires inference specification or constraint name".into())),
        _ => Err(("42P10".into(), "there is no unique or exclusion constraint matching the ON CONFLICT specification".into())),
    }
}

/// The `INSERT` `head` into `view` with its columns listed, each of which is
/// there once and has a value.
async fn insert_head(database: &Arc<Database>, head: &str, view: &str, fields: &[SchemaField], with: &str) -> Result<String, Failure> {
    use crate::core::sql_scan::{after_leading_comments, matching_close, split_top_level, starts_with_keyword};
    let head = match crate::core::rql::lexer_ir::split_overriding(without_conflict(head)?) {
        Ok((head, _)) => head,
        Err(e) => return Err(("42601".into(), e)),
    };
    let unread = || -> Failure { ("0A000".into(), format!("this INSERT into view \"{view}\" cannot be read")) };
    let end = crate::core::rql::lock_set::relation_references(&head).into_iter().find(|r| r.is_written()).ok_or_else(unread)?.span.end;
    let rest = &head[after_target(&head, end)..];
    let mut source = rest;
    let columns = if lists_columns(rest) {
        let close = matching_close(rest, 0).ok_or_else(unread)?;
        source = rest[close + 1..].trim_start();
        let mut columns: Vec<String> = Vec::new();
        for written in split_top_level(&rest[1..close], b',') {
            let written = written.trim();
            let name = if written.starts_with('"') { written.trim_matches('"').replace("\"\"", "\"") } else { written.to_ascii_lowercase() };
            let Some(f) = field(fields, &name) else {
                return Err(("42703".into(), format!("column \"{name}\" of relation \"{view}\" does not exist")));
            };
            if columns.contains(&f.name) {
                return Err(("42701".into(), format!("column \"{name}\" specified more than once")));
            }
            columns.push(f.name.clone());
        }
        Some(columns)
    } else {
        None
    };
    let source = after_leading_comments(source);
    if starts_with_keyword(source, "DEFAULT") {
        return Ok(format!("INSERT INTO {} DEFAULT VALUES", quote_ident(view)));
    }
    let wanted = columns.as_ref().map_or(fields.len(), Vec::len);
    let fits = |given: usize| match given.cmp(&wanted) {
        std::cmp::Ordering::Greater => Err(("42601".to_string(), "INSERT has more expressions than target columns".to_string())),
        std::cmp::Ordering::Less if columns.is_some() => {
            Err(("42601".to_string(), "INSERT has more target columns than expressions".to_string()))
        }
        _ => Ok(given),
    };
    let given = if starts_with_keyword(source, "VALUES") {
        let (mut at, mut width) = ("VALUES".len(), None);
        let b = source.as_bytes();
        while at < b.len() {
            if b[at] == b'(' {
                let close = matching_close(source, at).ok_or_else(unread)?;
                let given = split_top_level(&source[at + 1..close], b',').len();
                if width.is_some_and(|w| w != given) {
                    return Err(("42601".into(), "VALUES lists must all be the same length".into()));
                }
                width = Some(fits(given)?);
                at = close + 1;
            } else if b[at] == b',' || b[at].is_ascii_whitespace() {
                at += 1;
            } else {
                // `VALUES (1) LIMIT 1`, a comment.
                return Err(unread());
            }
        }
        width.ok_or_else(unread)?
    } else {
        let query = trigger_whole::with_before(with, source);
        match describe_query(database, &query).await {
            Ok(Some((given, _))) => fits(given.len())?,
            _ => return Err(("0A000".into(), format!("the columns of the query of this INSERT into view \"{view}\" cannot be told"))),
        }
    };
    let columns = columns.unwrap_or_else(|| fields.iter().take(given).map(|f| f.name.clone()).collect());
    let columns: Vec<String> = columns.iter().map(|c| quote_ident(c)).collect();
    Ok(format!("INSERT INTO {} ({}) {source}", quote_ident(view), columns.join(", ")))
}

/// Runs `write` and answers it, in one transaction.
pub(in crate::pgwire) async fn run<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    write: Write<'_>,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if state.transaction.as_ref().map_or(state.default_read_only, |t| t.read_only) {
        return fail_statement(state, stream, "25006", &read_only_message(write.verb.word())).await;
    }
    let own_block = state.transaction.is_none();
    if own_block && let Err(e) = super::super::view_statements::open_own_block(database, state).await? {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    // What the triggers raise is said with the answer: a `RETURNING` is a
    // statement for each row.
    let notices = crate::core::notice::hold();
    let mut out = HeldWire::new(database);
    let now = trigger_whole::returns_as_of_now(database, state, write.text).await;
    let opened = if now { None } else { trigger_whole::open_returning_mark(database, state, write.text, None) };
    let (mark, began) = opened.unzip();
    let fired = trigger_whole::StatementTriggers::of_statement().returning_under(began, now);
    // Its rights are asked: of what is read below, before it is.
    let was_internal = std::mem::replace(&mut state.partition_internal, true);
    let mut ran = Box::pin(write_rows(database, state, &mut out, &write, &fired, result_formats, omit_description)).await;
    state.partition_internal = was_internal;
    if let Some(mark) = mark {
        trigger_whole::close_mark(database, state, mark, matches!(ran, Ok(Ok(_))));
    }
    if matches!(ran, Ok(Ok(_))) {
        match Box::pin(fired.end(database, state)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => ran = Ok(Err(e)),
            Err(e) => ran = Err(e),
        }
    }
    drop(notices);
    answer_held(database, state, stream, own_block, out, ran?).await
}

/// One row on its way to the triggers.
struct Row {
    old: Option<Values>,
    new: Option<Values>,
    beside: Vec<Option<String>>,
}

/// The rows of `write` through the triggers; the command tag.
async fn write_rows(
    database: &Arc<Database>,
    state: &mut SessionState,
    out: &mut dyn Reply,
    write: &Write<'_>,
    fired: &trigger_whole::StatementTriggers,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<Result<String, Failure>> {
    let tx = state.current_tx();
    let view = write.view;
    let event = view_writes::event_of(write.verb);
    let def = match views::lookup(database, view, tx).await {
        Ok(Some(def)) => def,
        Ok(None) => return Ok(Err(("42P01".into(), format!("relation \"{view}\" does not exist")))),
        Err(e) => return Ok(Err(failure(e))),
    };
    let fields = match fields_of_view(database, &def, tx).await {
        Ok(Some(fields)) => fields,
        Ok(None) => return Ok(Err(("0A000".into(), format!("the columns of view \"{view}\" cannot be told")))),
        Err(e) => return Ok(Err(failure(e))),
    };
    let all = match triggers_for(database, tx, view, &[event]).await {
        Ok(all) => all,
        Err(e) => return Ok(Err(e)),
    };
    let instead: Vec<&(TriggerDef, PlBlock)> = all.iter().filter(|(t, _)| t.timing == Timing::Instead).collect();
    if instead.is_empty() {
        return Ok(Err(("55000".into(), format!("view \"{view}\" has no INSTEAD OF {} trigger", event.word()))));
    }
    let fits = if write.verb == Verb::Delete {
        Vec::new()
    } else {
        match Box::pin(fits_of(database, &def, &fields, tx)).await {
            Ok(fits) => fits,
            Err(e) => return Ok(Err(failure(e))),
        }
    };
    // The view's own default of a column, or NULL.
    let default_of = |f: &SchemaField| -> String {
        let own = def.settings.defaults.iter().find(|(c, _)| privilege_statements::stored_name(c) == f.name);
        assigned_as(f, own.map_or("NULL", |(_, value)| value.as_str()))
    };
    let (with, rest) = apart(write.text);
    let (head, list) = headed(&rest);
    let known_as = known_as(head, view);

    let mut work: std::collections::VecDeque<Row> = std::collections::VecDeque::new();
    let mut proposed = Tuples::ready(Vec::new());
    let mut assigned: Vec<String> = Vec::new();
    let mut beside: Vec<Beside> = Vec::new();
    let mut search = String::new();
    let mut set: Vec<(String, String)> = Vec::new();
    let mut insert = String::new();
    if write.verb == Verb::Insert {
        insert = match Box::pin(insert_head(database, head, view, &fields, &with)).await {
            Ok(insert) => insert,
            Err(e) => return Ok(Err(e)),
        };
    } else {
        let Some(target) = crate::core::rql::policies::write_target(head) else {
            return Ok(Err(("42601".into(), "this write's target could not be read".into())));
        };
        let condition = find_keyword(head, "WHERE", 0).map(|at| &head[at..]).unwrap_or_default();
        let words: Vec<&str> = condition.split_whitespace().skip(1).take(2).collect();
        if matches!(words.as_slice(), [a, b] if a.eq_ignore_ascii_case("CURRENT") && b.eq_ignore_ascii_case("OF")) {
            return Ok(Err(("0A000".into(), "WHERE CURRENT OF on a view is not implemented".into())));
        }
        if let Some((code, message)) = Box::pin(privilege_statements::view_read_refusal(database, state, &def)).await {
            return Ok(Err((code.to_string(), message)));
        }
        if write.verb == Verb::Update {
            let Some(assignments) = crate::core::rql::lexer_ur::assignments_of_update(&format!("UPDATE t SET {}", target.set)) else {
                return Ok(Err(("42601".into(), "this UPDATE's SET list could not be read".into())));
            };
            for (column, value) in assignments {
                let Some(f) = field(&fields, &column) else {
                    return Ok(Err(("42703".into(), format!("column \"{column}\" of relation \"{view}\" does not exist"))));
                };
                if assigned.contains(&f.name) {
                    return Ok(Err(("42601".into(), format!("multiple assignments to same column \"{column}\""))));
                }
                assigned.push(f.name.clone());
                let value = if value.trim().eq_ignore_ascii_case("DEFAULT") { default_of(f) } else { assigned_as(f, &value) };
                set.push((f.name.clone(), value));
            }
        }
        let from = match target.joined {
            Some(joined) => format!("{}, {joined}", target.text),
            None => target.text.clone(),
        };
        if let (Some(list), Some(joined)) = (list, target.joined) {
            match Box::pin(returned_beside(database, state, &with, &from, joined, list, &known_as, &fields)).await? {
                Ok(Some(read)) => beside = read,
                Ok(None) if !returns_another_relation(list, &known_as, joined) => {}
                Ok(None) => {
                    let message = format!(
                        "this RETURNING of a joined relation's columns is not supported in a write of view \"{view}\": name the \
                         relation's columns, each relation by an alias of its own"
                    );
                    return Ok(Err(("0A000".into(), message)));
                }
                Err(e) => return Ok(Err(e)),
            }
        }
        let mut items: Vec<String> = fields.iter().map(|f| format!("{}.{}", target.qualifier, quote_ident(&f.name))).collect();
        items.extend(set.iter().enumerate().map(|(i, (_, value))| format!("{value} AS __new_{i}")));
        let named = beside.iter().flat_map(|b| b.columns.iter().map(move |(c, _)| (&b.label, c)));
        items.extend(named.enumerate().map(|(i, (label, column))| format!("{}.{} AS __beside_{i}", quote_ident(label), quote_ident(column))));
        search = format!("{with}SELECT {} FROM {from} {condition}", items.join(", "));
    }

    let events = [(event, assigned.clone())];
    if let Err(e) = Box::pin(fired.begin(database, state, view, &events, &fields, &all)).await? {
        return Ok(Err(e));
    }
    if write.verb == Verb::Insert {
        proposed = match Box::pin(tuples_of_insert(database, state, &insert, &fields, &with, fired.began(), true)).await? {
            Ok(tuples) => tuples,
            Err(e) => return Ok(Err(e)),
        };
    } else {
        // (In a part of a `WITH`, as they were when that began.)
        let read = Box::pin(read_fresh_as_caller(database, state, &search));
        let read = match crate::core::rql::statement_snapshot::under(fired.began(), read).await? {
            Ok(read) => read,
            Err(e) => return Ok(Err(failure(e))),
        };
        for mut row in read.rows {
            let beside = row.split_off((fields.len() + set.len()).min(row.len()));
            let values = row.split_off(fields.len().min(row.len()));
            let old: Values = fields.iter().map(|f| f.name.clone()).zip(row).collect();
            let new = (write.verb == Verb::Update).then(|| {
                let mut new = old.clone();
                for ((column, _), value) in set.iter().zip(values) {
                    if let Some(cell) = new.iter_mut().find(|(c, _)| c == column) {
                        cell.1 = value;
                    }
                }
                new
            });
            if let Err(e) = charge_rows(Some(&old), new.as_ref()) {
                return Ok(Err(e));
            }
            work.push_back(Row { old: Some(old), new, beside });
        }
    }

    let read_in_list = ReadInReturning::of(database, &with, list.unwrap_or_default(), tx).await;
    let mut count = 0u64;
    let mut described = false;
    loop {
        if let Err(e) = crate::core::cancel::step().await {
            return Ok(Err(failure(e.to_string())));
        }
        let Row { old, mut new, beside: joined_row } = match work.pop_front() {
            Some(next) => next,
            None => {
                let tuple = match proposed.next() {
                    Ok(Some(tuple)) => tuple,
                    Ok(None) => break,
                    Err(e) => return Ok(Err(e)),
                };
                let mut new: Values = Vec::with_capacity(fields.len());
                for f in &fields {
                    let value = match tuple.iter().find(|(c, _)| c.eq_ignore_ascii_case(&f.name)) {
                        Some((_, value)) => value.clone(),
                        None if def.settings.defaults.is_empty() => None,
                        None => match Box::pin(value_of(database, state, &default_of(f))).await? {
                            Ok(value) => value,
                            Err(e) => return Ok(Err(e)),
                        },
                    };
                    new.push((f.name.clone(), value));
                }
                Row { old: None, new: Some(new), beside: Vec::new() }
            }
        };
        if !fits.is_empty()
            && let Some(new) = &mut new
            && let Err(e) = fit(database, state, &fits, (write.verb == Verb::Update).then_some(assigned.as_slice()), new).await?
        {
            return Ok(Err(e));
        }
        let made = match Box::pin(fire_before(database, state, &instead, event, &assigned, &fields, new, old.as_ref())).await? {
            Ok(Some(made)) => made,
            Ok(None) => continue,
            Err(e) => return Ok(Err(e)),
        };
        count += 1;
        if let Some(new) = &made {
            for held in write.through.iter().flat_map(|t| t.checks()) {
                match Box::pin(row_passes(database, state, &held.label, &fields, new, &held.condition, None, false)).await? {
                    Ok(true) => {}
                    Ok(false) => {
                        let message = format!("new row violates check option for view \"{}\"", held.view);
                        state.failing_row = Some(Box::new(crate::core::rql::failing_row::FailingRow {
                            message: message.clone(),
                            table: view.to_string(),
                            columns: new.clone(),
                            written: assigned.clone(),
                        }));
                        return Ok(Err(("44000".into(), message)));
                    }
                    Err(e) => return Ok(Err(e)),
                }
            }
        }
        let Some(list) = list else { continue };
        let row = ReturningRow { target: &known_as, event, old: old.as_ref(), new: made.as_ref(), beside: &beside };
        let projected = match project(&read_in_list, list, &row, &fields) {
            Ok(text) => text,
            Err(e) => return Ok(Err(e)),
        };
        let text = format!("{with}SELECT {projected}{}", beside_row(&beside, &joined_row));
        let read = Box::pin(query_resolved_as_caller(database, state, &text, result_formats));
        let rows = match crate::core::rql::statement_snapshot::under(fired.returns_under(), read).await? {
            Ok(rows) => rows,
            Err(e) => return Ok(Err(failure(e))),
        };
        let description = rows.description.as_ref().filter(|_| !described && !omit_description);
        described = true;
        for message in description.into_iter().chain(&rows.data) {
            if let Err(e) = out.put(message) {
                return Ok(Err(failure(e)));
            }
        }
    }
    fired.done(view, event, &fields, &all, &assigned);
    if let Some(list) = list.filter(|_| !described) {
        // No row: a list that names what is not there is refused all the
        // same, and any other described.
        let row = ReturningRow { target: &known_as, event, old: None, new: None, beside: &beside };
        let projected = match project(&read_in_list, list, &row, &fields) {
            Ok(text) => text,
            Err(e) => return Ok(Err(e)),
        };
        if !omit_description {
            let text = format!("{with}SELECT {projected}{} WHERE FALSE", beside_row(&beside, &[]));
            if let Ok(rows) = Box::pin(query_resolved_as_caller(database, state, &text, result_formats)).await?
                && let Some(description) = rows.description
                && let Err(e) = out.put(&description)
            {
                return Ok(Err(failure(e)));
            }
        }
    }
    Ok(Ok(match write.verb {
        Verb::Insert => format!("INSERT 0 {count}"),
        Verb::Update => format!("UPDATE {count}"),
        Verb::Delete => format!("DELETE {count}"),
    }))
}

#[cfg(test)]
mod tests {
    use super::{fit_of, listed, without_conflict, Fit};

    #[test]
    fn a_value_is_fitted_to_its_columns_length() {
        let of = |oid, typmod, value: &str| {
            let fitted = fit_of(oid, typmod).unwrap().text(value).unwrap();
            fitted.map_err(|(code, message)| format!("{code} {message}"))
        };
        assert_eq!(of(1043, 7, "abc   ").as_deref(), Ok("abc"));
        assert_eq!(of(1043, 7, "\u{e9}\u{e9}\u{e9}").as_deref(), Ok("\u{e9}\u{e9}\u{e9}"));
        assert_eq!(of(1043, 7, "abcd").unwrap_err(), "22001 value too long for type character varying(3)");
        assert_eq!(of(1042, 8, "abcde").unwrap_err(), "22001 value too long for type character(4)");
        assert_eq!(of(1560, 4, "101").unwrap_err(), "22026 bit string length 3 does not match type bit(4)");
        assert_eq!(of(1562, 2, "101").unwrap_err(), "22001 bit string too long for type bit varying(2)");
        assert_eq!(fit_of(1700, 327686), Some(Fit::Cast("numeric(5,2)".to_string())));
        assert_eq!(fit_of(1114, 0), Some(Fit::Cast("timestamp(0) without time zone".to_string())));
        assert_eq!(fit_of(1266, 0), Some(Fit::Cast("timetz(0)".to_string())));
        for (oid, typmod) in [(1043, -1), (1700, -1), (1114, -1), (23, -1), (1560, -1)] {
            assert_eq!(fit_of(oid, typmod), None);
        }
    }

    #[test]
    fn an_insert_is_given_the_columns_it_does_not_list() {
        let columns = ["a".to_string(), "b".to_string()];
        let of = |sql: &str| listed(sql, "v", &columns);
        assert_eq!(of("INSERT INTO v VALUES ($1, $2)").as_deref(), Some("INSERT INTO v (\"a\", \"b\") VALUES ($1, $2)"));
        assert!(of("INSERT INTO v SELECT 1").unwrap().starts_with("INSERT INTO v ("));
        assert!(of("INSERT INTO v AS x (SELECT 1)").unwrap().starts_with("INSERT INTO v AS x ("));
        assert_eq!(of("INSERT INTO v (a) VALUES (1)"), None);
        assert_eq!(of("INSERT INTO v DEFAULT VALUES"), None);
    }

    #[test]
    fn only_a_conflict_that_does_nothing_is_read_past() {
        assert_eq!(without_conflict("INSERT INTO v VALUES (1) ON CONFLICT DO NOTHING").unwrap(), "INSERT INTO v VALUES (1)");
        assert_eq!(without_conflict("INSERT INTO v VALUES (1)").unwrap(), "INSERT INTO v VALUES (1)");
        assert_eq!(without_conflict("INSERT INTO v VALUES (1) ON CONFLICT (a) DO NOTHING").unwrap_err().0, "42P10");
        assert_eq!(without_conflict("INSERT INTO v VALUES (1) ON CONFLICT DO UPDATE SET a = 1").unwrap_err().0, "42601");
    }
}
