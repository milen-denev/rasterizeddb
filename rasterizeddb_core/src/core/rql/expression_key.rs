//! A unique index on an expression: `CREATE UNIQUE INDEX i ON t (org, lower(name))`.
//!
//! It was refused ("a unique index on an expression is not supported"), and
//! a migration that stepped past it left the table accepting `Sales` beside
//! `sales`. There is no rewrite a client can make without a column of its
//! own to keep in step.
//!
//! The engine keeps that column for it. Each expression of the key becomes a
//! hidden stored generated column ([`PREFIX`], `rql::generated`), and the
//! index is the ordinary unique key over the plain columns and those. So
//! everything a key already does holds for it: rows there before the index
//! are checked when it is made, an `UPDATE` of an input recomputes the value
//! and is checked, a predicate (`WHERE deleted_at IS NULL`) still applies,
//! the key's B-tree serves it, and a block that rolls back takes the column
//! and the key with it.
//!
//! The column's name is the expression's hash, so two indexes over one
//! expression share one column, and making the index again adds nothing.
//! It stays out of `SELECT *` and of every catalogue (`nullable::is_hidden`);
//! where the key is shown (a duplicate's message, `pg_indexes`), the
//! expression stands in for it ([`shown`]).
//!
//! What it is not: an access path for `WHERE lower(name) = …`. The planner
//! does not match a query's expression to the column; only the uniqueness is
//! provided.

use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::rql::generated::GeneratedColumn;

/// What a hidden expression-key column's name begins with.
pub const PREFIX: &str = "__ux_";

/// True for the hidden column an expression of a unique index is kept in.
pub fn is_column(name: &str) -> bool {
    name.len() > PREFIX.len() && name.as_bytes()[..PREFIX.len()].eq_ignore_ascii_case(PREFIX.as_bytes())
}

/// `name` as a client should read it: the expression, for a hidden
/// expression-key column whose declaration is known; the name otherwise.
pub fn shown(name: &str, generated: &[GeneratedColumn]) -> String {
    if is_column(name)
        && let Some(expression) = crate::core::rql::generated::shown_for(name, generated)
    {
        return expression.into_owned();
    }
    name.to_string()
}

/// `expression` as an index's list of keys has it: a call bare, any other in
/// parentheses of its own, without which it is no key.
pub(crate) fn as_key(expression: &str) -> String {
    let own = crate::core::sql_scan::in_own_parentheses(expression);
    if own.starts_with('(') { format!("({own})") } else { own }
}

/// A message naming key columns, each expression's column as the expression
/// it holds.
pub fn shown_in(message: &str, generated: &[GeneratedColumn]) -> String {
    let mut out = message.to_string();
    for g in generated.iter().filter(|g| !g.is_deleted && is_column(&g.column)) {
        out = out.replace(&g.column, &g.shown());
    }
    out
}

/// The statements a `CREATE UNIQUE INDEX` over expressions runs as.
#[derive(Debug, PartialEq, Eq)]
pub struct Plan {
    /// One `ALTER TABLE … ADD COLUMN … GENERATED ALWAYS AS (…) STORED` per
    /// expression the table has no column for yet.
    pub adds: Vec<String>,
    /// The statement with each expression replaced by its column.
    pub statement: String,
}

/// The pieces of a `CREATE UNIQUE INDEX` statement.
struct Parts<'a> {
    /// Everything up to and including the list's `(`.
    head: &'a str,
    table: &'a str,
    items: Vec<&'a str>,
    /// From the list's `)` on.
    tail: &'a str,
}

fn parts(sql: &str) -> Option<Parts<'_>> {
    let trimmed = sql.trim().trim_end_matches(';');
    if !trimmed.get(..19).is_some_and(|h| h.eq_ignore_ascii_case("CREATE UNIQUE INDEX")) {
        return None;
    }
    let on_at = crate::core::rql::join::find_keyword(trimmed, "ON", 19)?;
    let mut rest_at = on_at + 2;
    let after_on = trimmed[rest_at..].trim_start();
    rest_at = trimmed.len() - after_on.len();
    if after_on.get(..5).is_some_and(|w| w.eq_ignore_ascii_case("ONLY ")) {
        let after_only = after_on[4..].trim_start();
        rest_at = trimmed.len() - after_only.len();
    }
    let rest = &trimmed[rest_at..];
    let open = rest.find('(')?;
    let mut head = rest[..open].trim();
    if let Some(using_at) = crate::core::rql::join::find_keyword(head, "USING", 0) {
        head = head[..using_at].trim();
    }
    // `public."user"`: the table is the last part (one namespace here).
    let last = match head.rfind('.') {
        Some(dot) if head[..dot].matches('"').count() % 2 == 0 => &head[dot + 1..],
        _ => head,
    };
    let table = last.trim().trim_matches('"');
    if table.is_empty() {
        return None;
    }
    let close = open + crate::core::rql::unique_key::list_close(&rest[open..])?;
    let items = crate::core::rql::unique_key::split_items(&rest[open + 1..close]);
    Some(Parts { head: &trimmed[..rest_at + open + 1], table, items, tail: &rest[close..] })
}

/// One item of the key's list without the words that order a B-tree
/// (`DESC`, `NULLS LAST`, `text_pattern_ops`), which change no equality.
fn without_modifiers(item: &str) -> &str {
    let mut text = item.trim();
    loop {
        let Some(space) = text.rfind(char::is_whitespace) else { return text };
        let word = &text[space + 1..];
        let upper = word.to_ascii_uppercase();
        let modifier = matches!(upper.as_str(), "ASC" | "DESC" | "NULLS" | "FIRST" | "LAST")
            || (upper.ends_with("_OPS") && word.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'));
        if !modifier {
            return text;
        }
        text = text[..space].trim_end();
    }
}

/// `text` without the parentheses that wrap all of it (`pg_dump` writes an
/// index expression as `(lower(email))`).
fn unwrapped(text: &str) -> &str {
    let mut text = text.trim();
    while text.starts_with('(') && crate::core::rql::unique_key::list_close(text) == Some(text.len() - 1) {
        text = text[1..text.len() - 1].trim();
    }
    text
}

/// Whether `item` is an expression, not a column with its modifiers.
pub(crate) fn is_expression(item: &str) -> bool {
    !item.trim().is_empty() && crate::core::rql::unique_key::key_column(item).is_err()
}

/// The expression `item` of a key's list is, without what surrounds it.
pub(crate) fn expression_of(item: &str) -> &str {
    unwrapped(without_modifiers(item))
}

/// Whether `text` is one call of a function and nothing around it.
pub(crate) fn is_call(text: &str) -> bool {
    let word = text.bytes().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_').count();
    word > 0
        && text[word..].starts_with('(')
        && crate::core::rql::unique_key::list_close(&text[word..]) == Some(text.len() - word - 1)
}

/// What `item` of a key's list is called in a name derived from it: its
/// column, the function it calls, or `expr`.
pub(crate) fn label(item: &str) -> String {
    match crate::core::rql::unique_key::key_column(item) {
        Ok(column) => column,
        Err(_) => {
            let text = expression_of(item);
            let word = text.bytes().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_').count();
            if is_call(text) { text[..word].to_ascii_lowercase() } else { "expr".to_string() }
        }
    }
}

/// Whether `sql` is a `CREATE UNIQUE INDEX` with an expression in its key:
/// a statement [`plan`] has something to do for. Reads only the text.
pub fn is_statement(sql: &str) -> bool {
    if !sql.trim_start().get(..19).is_some_and(|h| h.eq_ignore_ascii_case("CREATE UNIQUE INDEX")) {
        return false;
    }
    parts(sql).is_some_and(|p| p.items.iter().any(|i| is_expression(i)))
}

/// `CREATE UNIQUE INDEX ON t (a, lower(b))` with the name PostgreSQL gives
/// the index (`t_a_lower_idx`) written in; `None` for one that has a name
/// and for any other statement. Unnamed, it was answered `CREATE INDEX` and
/// enforced nothing.
pub fn named(sql: &str) -> Option<String> {
    let what = labels(sql)?;
    let parts = parts(sql)?;
    let on_at = crate::core::rql::join::find_keyword(parts.head, "ON", 19)?;
    let name = crate::core::rql::unique_key::name_with_label(&format!("{}_{}", parts.table, what.join("_")), "_idx");
    Some(format!(
        "{} \"{}\" {}{}{}",
        parts.head[..on_at].trim_end(),
        name.replace('"', "\"\""),
        &parts.head[on_at..],
        parts.items.join(","),
        parts.tail
    ))
}

/// What a `CREATE UNIQUE INDEX` without a name is named after, a word for
/// each of its keys; `None` for one that has a name and for any other
/// statement.
pub(crate) fn labels(sql: &str) -> Option<Vec<String>> {
    let parts = parts(sql)?;
    let on_at = crate::core::rql::join::find_keyword(parts.head, "ON", 19)?;
    let between = parts.head[19..on_at].trim();
    if !between.is_empty() && !between.eq_ignore_ascii_case("CONCURRENTLY") {
        return None;
    }
    Some(parts.items.iter().map(|item| label(item)).collect())
}

/// The hidden column `expression` is kept in: [`PREFIX`] and a hash of the
/// expression as written, letters outside quotes folded and blanks dropped,
/// so `lower(name)` and `LOWER( name )` are one column. FNV-1a, which must
/// never change: the name is how a later index finds the column.
pub fn column_name(expression: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut quote: Option<char> = None;
    for c in expression.chars() {
        let folded = match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
                c
            }
            None if c == '\'' || c == '"' => {
                quote = Some(c);
                c
            }
            None if c.is_whitespace() => continue,
            None => c.to_ascii_lowercase(),
        };
        let mut buffer = [0u8; 4];
        for byte in folded.encode_utf8(&mut buffer).bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    format!("{PREFIX}{hash:016x}")
}

/// The type the hidden column is declared with, or why there is none.
pub(crate) fn column_type(expr: &crate::core::rql::expr::Expr) -> Result<&'static str, String> {
    let db_type = crate::core::rql::expr::static_type(expr);
    Ok(match db_type {
        DbType::STRING | DbType::CHAR => "TEXT",
        DbType::I8 | DbType::I16 => "SMALLINT",
        DbType::I32 => "INTEGER",
        DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 => "BIGINT",
        DbType::BOOL => "BOOLEAN",
        DbType::F32 => "REAL",
        DbType::F64 => "DOUBLE PRECISION",
        DbType::UUID => "UUID",
        DbType::DATE => "DATE",
        DbType::TIMESTAMP => "TIMESTAMP",
        DbType::DATETIME if crate::core::rql::expr::yields_timestamp(expr) => "TIMESTAMP",
        DbType::DATETIME => "TIMESTAMPTZ",
        DbType::DECIMAL => "NUMERIC",
        other => {
            return Err(format!(
                "a unique index on an expression of type {other:?} is not supported: its values have no equality a key can keep"
            ))
        }
    })
}

/// `expression` of a key over `fields`, read with the functions it calls put
/// in. Refused where it may give another value at another time.
pub(crate) fn read(
    database: &Database,
    expression: &str,
    fields: &[crate::core::row::schema::SchemaField],
) -> Result<crate::core::rql::expr::Expr, String> {
    // The column keeps the client's text beside that (`stored_calls`), and is
    // named after it.
    let resolved = crate::core::rql::stored_calls::current(Some(database.id), expression, Some(expression))
        .map_err(|e| format!("cannot read the index expression {expression}: {e}"))?;
    // One whose function reads a table is read with a NULL in the place of
    // what it gives (`rql::asked`).
    let resolved: std::borrow::Cow<'_, str> = match crate::core::rql::asked::stand_ins_now(database, expression) {
        Ok(Some(text)) => text.into(),
        Ok(None) => resolved,
        Err(e) if e == crate::core::rql::asked::NOT_IMMUTABLE => {
            return Err("functions in index expression must be marked IMMUTABLE".to_string());
        }
        Err(e) => return Err(e.replace("a generated column", "a unique index")),
    };
    let volatile = |text: &str| {
        crate::core::rql::generated::is_volatile(text) || crate::core::rql::generated::moves_a_sequence(text)
    };
    if volatile(expression) || volatile(&resolved) {
        return Err("functions in index expression must be marked IMMUTABLE".to_string());
    }
    crate::core::rql::generated::parse_expression(&resolved, fields)
        .map_err(|e| format!("cannot read the index expression {expression}: {e}"))
}

/// What `sql` runs as, when it is a `CREATE UNIQUE INDEX` with an expression
/// in its key and its table exists: `Ok(None)` for any other statement, and
/// for a table that does not exist (the statement's own error says so).
pub fn plan(database: &Database, sql: &str) -> Result<Option<Plan>, String> {
    let Some(parts) = parts(sql) else { return Ok(None) };
    if !parts.items.iter().any(|i| is_expression(i)) {
        return Ok(None);
    }
    let Some(view) = database.schema_view(parts.table) else { return Ok(None) };
    let schema = view.schema();
    // Before it is given the hidden columns: it takes those, and no index.
    #[cfg(feature = "columnar")]
    if schema.special.is_column_only() {
        return Err(crate::core::columnar::refuse_unique_index(&schema.name));
    }
    let fields: Vec<crate::core::row::schema::SchemaField> = schema.fields.iter().filter(|f| !f.is_deleted).cloned().collect();
    let table = schema.name.clone();

    let mut adds: Vec<String> = Vec::new();
    let mut items: Vec<String> = Vec::with_capacity(parts.items.len());
    for item in &parts.items {
        if !is_expression(item) {
            items.push(item.trim().to_string());
            continue;
        }
        let expression = unwrapped(without_modifiers(item));
        let parsed = read(database, expression, &fields)?;
        let column = column_name(expression);
        if !items.iter().any(|i| i == &column) {
            let known = fields.iter().any(|f| f.name.eq_ignore_ascii_case(&column));
            let adding = adds.iter().any(|a| a.contains(&column));
            if !known && !adding {
                adds.push(format!(
                    "ALTER TABLE {} ADD COLUMN {} {} GENERATED ALWAYS AS ({}) STORED",
                    crate::core::rql::ctas::quote_ident(&table),
                    column,
                    column_type(&parsed)?,
                    expression
                ));
            }
        }
        items.push(column);
    }
    Ok(Some(Plan { adds, statement: format!("{}{}{}", parts.head, items.join(", "), parts.tail) }))
}

/// `sql`, a `CREATE UNIQUE INDEX`, with the calls of its expressions that the
/// types of the table's columns tell written as those of the functions they
/// mean ([`super::stored_calls`]); `None` where it has none.
pub(crate) async fn with_told_calls(
    database: &rclite::Arc<Database>,
    sql: &str,
    tx: crate::core::mvcc::TxId,
) -> Result<Option<String>, String> {
    use super::stored_calls::{self, Columns};
    let Some(parts) = parts(sql).filter(|p| p.items.iter().any(|i| is_expression(i)) && super::functions::has_functions(database)) else {
        return Ok(None);
    };
    let Some(columns) = database.schema_view(parts.table).map(|view| Columns::of_a_table(view.schema())) else { return Ok(None) };
    let mut items: Vec<String> = Vec::with_capacity(parts.items.len());
    let mut changed = false;
    for item in &parts.items {
        let expression = unwrapped(without_modifiers(item));
        let told = match is_expression(item) {
            true => Box::pin(stored_calls::declared(database, expression, &columns, tx)).await?,
            false => None,
        };
        match told.filter(|(kept, _)| kept != expression) {
            Some((kept, _)) => {
                items.push(item.replacen(expression, &kept, 1));
                changed = true;
            }
            None => items.push(item.to_string()),
        }
    }
    Ok(changed.then(|| format!("{}{}{}", parts.head, items.join(", "), parts.tail)))
}

/// `INSERT … ON CONFLICT (org, lower(name))` with each expression of the
/// target as the hidden column the index over it keeps it in, wherever in
/// `sql` the clause is. `None` when there is none, and for a target no
/// unique index of the table has: the statement's own check refuses that.
///
/// An expression is the index's when it is spelled as the index's is
/// ([`column_name`]), or reads as the same one (`lower("name")`).
pub fn conflict_target(database: &Database, sql: &str) -> Option<String> {
    let mut edits = Vec::new();
    for (table, list) in targeted(sql) {
        if let Some(columns) = target_columns(database, &table, &sql[list.open + 1..list.close], &sql[list.close + 1..], false) {
            edits.push((list.open + 1..list.close, columns));
        }
    }
    (!edits.is_empty()).then(|| crate::core::sql_scan::put_in(sql, edits))
}

/// [`conflict_target`] of the lists that call one of several functions of a
/// name: which is told by the types of the table's columns, and no index over
/// a call of another is meant.
pub(crate) async fn told_conflict_target(
    database: &rclite::Arc<Database>,
    sql: &str,
    tx: Option<crate::core::mvcc::TxId>,
) -> Result<Option<String>, (&'static str, String)> {
    use super::stored_calls::{self, Columns};
    let targets = targeted(sql);
    if targets.is_empty() {
        return Ok(None);
    }
    let as_seen = tx.unwrap_or(crate::core::mvcc::transaction::FROZEN_TX);
    if let Some(wait) = super::functions::ready(database, as_seen) {
        wait.await;
    }
    let mut edits = Vec::new();
    for (table, list) in targets {
        let columns = match database.schema_view(&table) {
            Some(view) => Columns::of_a_table(view.schema()),
            None => match database.partitioned_table(&table) {
                Some(parent) => Columns::of_a_table(&parent.shell().schema),
                None => continue,
            },
        };
        let mut items: Vec<String> = Vec::new();
        let mut told = false;
        for item in crate::core::rql::unique_key::split_items(&sql[list.open + 1..list.close]) {
            let expression = unwrapped(without_modifiers(item));
            let kept = match is_expression(item) {
                true => Box::pin(stored_calls::declared(database, expression, &columns, as_seen)).await,
                false => Ok(None),
            };
            match kept {
                Ok(Some((kept, _))) if kept != expression => {
                    items.push(format!("({kept})"));
                    told = true;
                }
                _ => items.push(item.to_string()),
            }
        }
        match target_columns(database, &table, &items.join(", "), &sql[list.close + 1..], true) {
            Some(columns) => edits.push((list.open + 1..list.close, columns)),
            None if !told => {}
            None => {
                let message = "there is no unique or exclusion constraint matching the ON CONFLICT specification";
                return Err(("42P10", message.to_string()));
            }
        }
    }
    Ok((!edits.is_empty()).then(|| crate::core::sql_scan::put_in(sql, edits)))
}

/// The `ON CONFLICT (…)` lists of `sql` with an expression in them, each with
/// the table its `INSERT` writes.
fn targeted(sql: &str) -> Vec<(String, TargetList)> {
    use crate::core::rql::lock_set::{is_kw, relation_span_at, tokens_spanned, Tok};
    let lists = expression_targets(sql);
    if lists.is_empty() {
        return Vec::new();
    }
    let (toks, spans) = tokens_spanned(sql);
    let mut out = Vec::new();
    for list in lists {
        // The word itself, which a literal may hold too.
        let Ok(at) = spans.binary_search_by_key(&list.word, |span| span.start) else { continue };
        if !is_kw(&toks[at], "CONFLICT") {
            continue;
        }
        // The `INSERT INTO` the clause ends, in the same parentheses.
        let mut depth = 0usize;
        let mut into = None;
        for i in (1..at).rev() {
            match &toks[i] {
                Tok::Punct(')') => depth += 1,
                Tok::Punct('(') if depth == 0 => break,
                Tok::Punct('(') => depth -= 1,
                Tok::Punct(';') if depth == 0 => break,
                t if depth == 0 && is_kw(t, "INTO") && is_kw(&toks[i - 1], "INSERT") => {
                    into = Some(i);
                    break;
                }
                _ => {}
            }
        }
        let Some((table, last, _)) = into.and_then(|i| relation_span_at(&toks, i + 1)) else { continue };
        let quoted = matches!(toks.get(last), Some(Tok::Word { quoted: true, .. }));
        let table = if quoted { table } else { table.to_ascii_lowercase() };
        out.push((table, list));
    }
    out
}

/// An `ON CONFLICT (…)` list: where its `CONFLICT`, its `(` and its `)` are.
struct TargetList {
    word: usize,
    open: usize,
    close: usize,
}

/// The `ON CONFLICT (…)` lists of `sql` that hold an expression. Reads only
/// the text, and little of it: every `INSERT` asks.
fn expression_targets(sql: &str) -> Vec<TargetList> {
    const WORD: &[u8] = b"conflict";
    let bytes = sql.as_bytes();
    let mut lists = Vec::new();
    // What the lists' ends were looked for in. A text of many words like a
    // clause's, each left open, is not read again for every one of them.
    let mut read = 0usize;
    for at in memchr::memchr2_iter(b'c', b'C', bytes) {
        if !bytes.get(at..at + WORD.len()).is_some_and(|w| w.eq_ignore_ascii_case(WORD)) {
            continue;
        }
        let before = bytes[..at].trim_ascii_end();
        if before.len() == at || !before.get(before.len().saturating_sub(2)..).is_some_and(|w| w.eq_ignore_ascii_case(b"on")) {
            continue;
        }
        let mut open = at + WORD.len();
        while bytes.get(open).is_some_and(u8::is_ascii_whitespace) {
            open += 1;
        }
        if bytes.get(open) != Some(&b'(') {
            continue;
        }
        if read > sql.len().saturating_mul(16) {
            break;
        }
        let close = crate::core::rql::unique_key::list_close(&sql[open..]).map(|c| open + c);
        read += close.unwrap_or(sql.len()) - open;
        let Some(close) = close else { continue };
        if crate::core::rql::unique_key::split_items(&sql[open + 1..close]).iter().any(|i| is_expression(i)) {
            lists.push(TargetList { word: at, open, close });
        }
    }
    lists
}

/// The key columns of `table` that `list`, a conflict target with an
/// expression, stands for; `after` is what follows it. `None` when no unique
/// index has them, or only a partial one and the clause has no predicate; nor,
/// but where `told`, for a call that [`told_conflict_target`] reads.
fn target_columns(database: &Database, table: &str, list: &str, after: &str, told: bool) -> Option<String> {
    let schema = match database.schema_view(table) {
        Some(view) => view.schema().clone(),
        None => database.partitioned_table(table)?.shell().schema.clone(),
    };
    let fields: Vec<crate::core::row::schema::SchemaField> = schema.fields.iter().filter(|f| !f.is_deleted).cloned().collect();
    // What an expression reads as, with the functions it calls put in.
    let read = |text: &str| {
        crate::core::rql::generated::parse_expression(text, &fields).ok().map(|expr| format!("{expr:?}"))
    };
    let mut names: Vec<String> = Vec::new();
    let mut shown: Vec<String> = Vec::new();
    for item in crate::core::rql::unique_key::split_items(list) {
        if !is_expression(item) {
            names.push(crate::core::rql::unique_key::key_column(item).ok()?.to_ascii_lowercase());
            shown.push(item.trim().to_string());
            continue;
        }
        let expression = unwrapped(without_modifiers(item));
        if !told
            && super::functions::has_functions(database)
            && super::functions::called_routines(database, expression).iter().any(|name| super::functions::may_be_told_by_type(database, name))
        {
            return None;
        }
        let mut kept = schema.generated.iter().filter(|g| !g.is_deleted && is_column(&g.column));
        let hashed = column_name(expression);
        // One that says which of several functions it calls, as one kept since
        // there was but the one says it now.
        let several = super::stored_calls::one_of_several(expression);
        let as_kept = |g: &GeneratedColumn| super::stored_calls::as_kept(database.id, g.written.as_deref().unwrap_or(&g.expression));
        let plain = |text: &str| column_name(&super::stored_calls::without_given_casts(text));
        let same_name = |g: &&GeneratedColumn| match several.is_empty() {
            true => g.column.eq_ignore_ascii_case(&hashed),
            false => plain(&as_kept(g)) == plain(expression),
        };
        let column = match kept.clone().find(same_name) {
            Some(g) => g.column.clone(),
            None => {
                let resolved = crate::core::rql::stored_calls::current(Some(database.id), expression, Some(expression)).ok()?;
                let wanted = read(&resolved)?;
                kept.find(|g| {
                    if !several.is_empty() && super::stored_calls::one_of_several(&as_kept(g)) != several {
                        return false;
                    }
                    g.current(Some(database.id)).ok().and_then(|text| read(&text)).is_some_and(|have| have == wanted)
                })?
                .column
                .clone()
            }
        };
        names.push(column.to_ascii_lowercase());
        shown.push(column);
    }
    names.sort();
    names.dedup();
    let predicate = crate::core::sql_scan::starts_with_keyword(after.trim_start(), "WHERE");
    let found = schema.unique_keys.iter().filter(|k| !k.is_deleted && k.exclusion.is_none() && (predicate || k.predicate.is_none())).any(|k| {
        // A key on a collation's companion is a key on its column.
        let mut columns: Vec<String> = k
            .columns
            .iter()
            .map(|c| crate::core::rql::collation::companion_of(c).map_or(c.as_str(), |(base, _)| base).to_ascii_lowercase())
            .collect();
        columns.sort();
        columns.dedup();
        columns == names
    });
    found.then(|| shown.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_conflict_target_with_an_expression_is_found() {
        let found = |sql: &str| {
            expression_targets(sql).iter().map(|l| sql[l.open + 1..l.close].to_string()).collect::<Vec<String>>()
        };
        assert_eq!(found("INSERT INTO t VALUES (1) ON CONFLICT (org, lower(name)) DO NOTHING"), ["org, lower(name)"]);
        assert_eq!(found("insert into t values (1) on\nconflict((a + 1))where a > 0 do nothing"), ["(a + 1)"]);
        assert!(found("INSERT INTO t VALUES (1) ON CONFLICT (org, name DESC) DO NOTHING").is_empty());
        assert!(found("INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING").is_empty());
        assert!(found("SELECT conflict (lower(a)) FROM t").is_empty());
        assert!(found("SELECT 'on conflict (").is_empty());
        // Many left open are not each read to the end.
        assert!(found(&"on conflict (".repeat(20_000)).is_empty());
    }

    #[test]
    fn an_expression_in_the_key_is_told_from_a_column() {
        assert!(is_statement("CREATE UNIQUE INDEX i ON t (org, lower(name))"));
        assert!(is_statement("create unique index if not exists i on public.\"t\" using btree (org, (lower(name)))"));
        assert!(is_statement("CREATE UNIQUE INDEX i ON t (lower(name) text_pattern_ops) WHERE deleted_at IS NULL"));
        assert!(!is_statement("CREATE UNIQUE INDEX i ON t (org, name DESC NULLS LAST)"));
        assert!(!is_statement("CREATE UNIQUE INDEX i ON t (\"lower(name)\")"));
        assert!(!is_statement("CREATE INDEX i ON t (lower(name))"));
        // A predicate's call is not the key's.
        assert!(!is_statement("CREATE UNIQUE INDEX i ON t (name) WHERE lower(name) <> ''"));
    }

    #[test]
    fn one_expression_is_one_column_however_it_is_spelled() {
        let name = column_name("lower(name)");
        assert!(is_column(&name), "{name}");
        assert_eq!(name, column_name("LOWER( name )"));
        assert_eq!(name, column_name(unwrapped(without_modifiers("(lower(name)) DESC NULLS LAST"))));
        assert_ne!(name, column_name("upper(name)"));
        // A literal keeps its case and its blanks.
        assert_ne!(column_name("coalesce(a, 'X y')"), column_name("coalesce(a, 'x y')"));
        assert_ne!(column_name("coalesce(a, 'X y')"), column_name("coalesce(a, 'Xy')"));
        // Fixed: a later build has to find the column an earlier one made.
        assert_eq!(column_name("lower(name)"), "__ux_14ad19158b51b6b4");
    }

    #[test]
    fn the_statement_is_split_around_its_list() {
        let p = parts("CREATE UNIQUE INDEX IF NOT EXISTS i ON ONLY public.t USING btree (org, lower(name)) WHERE (a IS NULL);").unwrap();
        assert_eq!(p.table, "t");
        assert_eq!(p.items, vec!["org", " lower(name)"]);
        assert_eq!(p.head, "CREATE UNIQUE INDEX IF NOT EXISTS i ON ONLY public.t USING btree (");
        assert_eq!(p.tail, ") WHERE (a IS NULL)");
    }

    #[test]
    fn a_hidden_column_is_shown_as_its_expression() {
        let column = column_name("lower(name)");
        let generated = vec![GeneratedColumn { column: column.clone(), expression: "lower(name)".to_string(), written: None, is_deleted: false }];
        assert_eq!(shown(&column, &generated), "lower(name)");
        // One that calls a function, as its client wrote it.
        let calling = column_name("f(name)");
        let generated = vec![
            generated[0].clone(),
            GeneratedColumn {
                column: calling.clone(),
                expression: "CAST((name || '!') AS text)".to_string(),
                written: Some("f(name)".to_string()),
                is_deleted: false,
            },
        ];
        assert_eq!(shown(&calling, &generated), "f(name)");
        assert_eq!(shown_in(&format!("key ({calling})"), &generated), "key (f(name))");
        assert_eq!(shown("org", &generated), "org");
        assert_eq!(shown(&column, &[]), column);
    }
}
