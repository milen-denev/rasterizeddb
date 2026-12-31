//! `INSERT … ON CONFLICT` on a table with row triggers, a row at a time.
//!
//! Each row is inserted `ON CONFLICT … DO NOTHING`, with its `INSERT`
//! triggers; one that was not inserted conflicts. `DO UPDATE` then finds the
//! row it conflicts with, computes the `SET` list over it, and `fire_write`
//! writes that as an `UPDATE` of one row, with its `UPDATE` triggers.

use super::*;
use crate::core::row::schema::{SchemaField, TableSchema};
use crate::core::rql::join::find_keyword;

/// The rows a row there is joined to: an `INSERT` has none.
const ALONE: (&[Beside], &[Option<String>]) = (&[], &[]);

/// An `INSERT`'s `ON CONFLICT` clause.
pub(super) struct Upsert<'a> {
    /// What each row's own `INSERT` ends with: `DO NOTHING` under the
    /// clause's target.
    pub(super) clause: String,
    pub(super) update: Option<DoUpdate<'a>>,
}

/// Its `DO UPDATE`.
pub(super) struct DoUpdate<'a> {
    pub(super) list: SetList<'a>,
    /// The keys the row may have conflicted on, each with a partial index's
    /// predicate.
    arbiters: Vec<(Vec<String>, Option<String>)>,
    condition: Option<String>,
    /// What was taken out of both until the row's turn ([`LaterCalls`]).
    then: Vec<(String, String)>,
    asked_then: Vec<String>,
    /// The `SET` list and the condition as written, for the columns they
    /// name.
    text: String,
}

/// The events whose triggers the write `stmt` fires, in the order their
/// `BEFORE` statement triggers do: `ON CONFLICT … DO UPDATE` fires the
/// `UPDATE` ones too, whether or not a row conflicts.
pub(super) fn events_of(event: Event, stmt: &str) -> Vec<Event> {
    match event {
        Event::Insert if trigger_whole::conflict_set(stmt).is_some() => vec![Event::Insert, Event::Update],
        _ => vec![event],
    }
}

/// The `INSERT` `head`, which has no `RETURNING`, without its `ON CONFLICT`
/// clause, and the clause; `None` when it has none.
pub(super) fn read<'a>(
    head: &str,
    table: &str,
    schema: &TableSchema,
    fields: &'a [SchemaField],
) -> Result<Option<(String, Upsert<'a>)>, Failure> {
    let Some(at) = find_keyword(head, "CONFLICT", 0) else { return Ok(None) };
    let (insert, nothing, update, target) = crate::core::rql::lexer_s1::split_on_conflict(head);
    if !nothing && update.is_none() {
        // The word may be a column's.
        let before = head[..at].trim_end();
        let clause = before.get(before.len().saturating_sub(2)..).is_some_and(|w| w.eq_ignore_ascii_case("ON"));
        return if clause { Err(("42601".into(), "this INSERT's ON CONFLICT clause could not be read".into())) } else { Ok(None) };
    }
    let (columns, constraint, predicate) = match &update {
        Some(update) => (&update.arbiter, &update.constraint, &update.predicate),
        None => (&target.columns, &target.constraint, &target.predicate),
    };
    // Which partial index is meant (`rql::conflict_arbiter`).
    let predicate = predicate.as_ref().map_or_else(String::new, |p| format!(" WHERE {p}"));
    let kept = |c: &String| field(fields, c).map_or_else(|| quote_ident(c), |f| quote_ident(&f.name));
    let named = match constraint {
        Some(name) => format!(" ON CONSTRAINT {}", quote_ident(name)),
        None if columns.is_empty() => String::new(),
        None => format!(" ({}){predicate}", columns.iter().map(kept).collect::<Vec<_>>().join(", ")),
    };
    let clause = format!(" ON CONFLICT{named} DO NOTHING");
    let update = match update {
        None => None,
        Some(update) => {
            // The rows are inserted with `DO NOTHING`, which any index of
            // several may stop; the row to update is looked up by one.
            use crate::core::rql::conflict_arbiter::{full_key, partial_keys};
            if !full_key(schema, &update.arbiter)
                && partial_keys(schema, &update.arbiter, update.predicate.as_deref()).map_err(failure)?.len() > 1
            {
                let refused = "ON CONFLICT DO UPDATE with a WHERE that names several partial indexes is not supported";
                return Err(("0A000".into(), refused.into()));
            }
            if update.constraint.as_deref().is_some_and(|name| crate::core::rql::exclusion::named(schema, name).is_some()) {
                return Err(("42809".into(), crate::core::rql::exclusion::NO_UPDATE.into()));
            }
            // `SET (a, b) = (…)` as one assignment for each column.
            let whole = format!("UPDATE t SET {}", update.assignments);
            let whole = crate::core::sql_scan::row_assignments(&whole).map_err(failure)?.unwrap_or(whole);
            let list = read_set(schema, fields, table, &whole)?;
            let text = format!("{} {}", update.assignments, update.where_clause.as_deref().unwrap_or(""));
            let arbiters = crate::core::rql::executor::conflict_arbiters(
                schema,
                table,
                &update.arbiter,
                update.constraint.as_deref(),
                update.predicate.as_deref(),
            );
            Some(DoUpdate { list, arbiters, condition: update.where_clause, then: Vec::new(), asked_then: Vec::new(), text })
        }
    };
    Ok(Some((insert, Upsert { clause, update })))
}

/// A cell as the column `f` stores it, for an expression to read: a NUMERIC
/// at its scale, as `1.254` conflicts as 1.25 in a `NUMERIC(10,2)`.
pub(super) fn stored(f: &SchemaField, value: &Option<String>) -> String {
    let numeric = match value {
        Some(_) if f.db_type == crate::core::db_type::DbType::DECIMAL => {
            crate::core::rql::executor::stored_numeric_literal(&literal(value, None), f)
        }
        _ => None,
    };
    // In parentheses: a minus before it would make a comment of its own.
    numeric.map_or_else(|| literal(value, read_cast_of(f)), |n| format!("({n})"))
}

/// `text` with the qualifier `excluded` written as `row`, in its queries too,
/// but for one that reads a relation of that name.
fn with_row_named(text: &str, row: &str) -> String {
    let text = crate::core::sql_scan::respell_qualifier(text, "excluded", row);
    let mut out = String::with_capacity(text.len());
    let mut copied = 0usize;
    for query in super::super::declared_partition_statements::queries_within(&text) {
        // (One inside another is read with that.)
        if query.start < copied {
            continue;
        }
        let inner = &text[query.clone()];
        out.push_str(&text[copied..query.start]);
        copied = query.end;
        let own = crate::core::rql::join_write::own_relations(inner).iter().any(|name| name.eq_ignore_ascii_case("excluded"));
        match own || !crate::core::sql_scan::contains_ignore_ascii_case(inner, b"excluded") {
            true => out.push_str(inner),
            false => out.push_str(&with_row_named(inner, row)),
        }
    }
    out.push_str(&text[copied..]);
    out
}

/// `text` with each `excluded.<column>` as the value `of` gives it. `written`
/// counts the bytes of those, up to `most`: a long value may be named often.
fn with_excluded(text: &str, of: &dyn Fn(&str) -> Option<String>, most: usize, written: &mut usize) -> Result<String, Failure> {
    // One spelling, which no statement has.
    const ROW: &str = "\u{1}excluded";
    let text = with_row_named(text, ROW);
    let mut out = String::with_capacity(text.len());
    let mut rest = text.as_str();
    while let Some(at) = rest.find(ROW) {
        out.push_str(&rest[..at]);
        let after = rest[at + ROW.len()..].strip_prefix('.').unwrap_or("");
        let bytes = after.as_bytes();
        let end = match bytes.first() {
            Some(b'"') => crate::core::sql_scan::quoted_end(bytes, 0, b'"'),
            _ => bytes.iter().position(|b| !crate::core::sql_scan::is_identifier_byte(*b)).unwrap_or(bytes.len()),
        };
        let column = match after[..end].strip_prefix('"') {
            Some(name) => name.strip_suffix('"').unwrap_or(name).replace("\"\"", "\""),
            None => after[..end].to_ascii_lowercase(),
        };
        let Some(value) = of(&column) else {
            return Err(("42703".into(), format!("column excluded.{column} does not exist")));
        };
        *written = written.saturating_add(value.len());
        crate::core::stack_limit::fits_text(most, *written).map_err(|(code, message)| (code.to_string(), message))?;
        out.push_str(&value);
        rest = &after[end..];
    }
    out.push_str(rest);
    Ok(out)
}

/// The row `row`, proposed for insertion, with each generated column that
/// `read` names: the row was not stored, so it has no value of one.
pub(super) async fn with_generated(
    database: &Arc<Database>,
    state: &mut SessionState,
    schema: &TableSchema,
    fields: &[SchemaField],
    mut row: Values,
    read: &str,
) -> io::Result<Result<Values, Failure>> {
    for g in schema.generated.iter().filter(|g| !g.is_deleted) {
        let Some(f) = field(fields, &g.column) else { continue };
        if !crate::core::sql_scan::contains_ignore_ascii_case(read, g.column.to_ascii_lowercase().as_bytes()) {
            continue;
        }
        let value = match generated_value(database, state, g, f, fields, &row).await? {
            Ok(value) => value,
            Err(e) => return Ok(Err(e)),
        };
        if let Some(cell) = row.iter_mut().find(|(c, _)| *c == f.name) {
            cell.1 = value;
        }
    }
    Ok(Ok(row))
}

/// What the generated column `g`, declared as `f`, is of `row`.
async fn generated_value(
    database: &Arc<Database>,
    state: &mut SessionState,
    g: &crate::core::rql::generated::GeneratedColumn,
    f: &SchemaField,
    fields: &[SchemaField],
    row: &Values,
) -> io::Result<Result<Option<String>, Failure>> {
    let expression = match g.current(Some(database.id)) {
        Ok(expression) if crate::core::session_zone::current().is_utc() => expression.into_owned(),
        // The engine computes the column under UTC; this query runs
        // in the session's zone, so its bare constants say theirs.
        Ok(expression) => crate::core::session_zone::in_utc(|| {
            let instant = |name: &str| crate::core::rql::check::is_instant(fields, name);
            crate::core::sql_scan::literals_as_instants(&expression, &instant).into_owned()
        }),
        Err(e) => return Ok(Err(failure(e))),
    };
    let expression = match cast_of(f) {
        Some(cast) => format!("CAST(({expression}) AS {cast})"),
        None => expression,
    };
    let expression = if crate::core::session_zone::current().is_utc() {
        expression
    } else {
        format!("__rdb_in_zone({expression}, 'UTC')")
    };
    let cells: Vec<String> = row
        .iter()
        .filter_map(|(c, v)| Some(format!("{} AS {}", stored(field(fields, c)?, v), quote_ident(c))))
        .collect();
    let sql = format!("SELECT {expression} FROM (SELECT {}) AS rdb_proposed", cells.join(", "));
    Ok(match query_resolved(database, state, &sql).await? {
        Ok(rows) => Ok(rows.rows.into_iter().next().and_then(|r| r.into_iter().next()).flatten()),
        Err(e) => Err(failure(e)),
    })
}

impl DoUpdate<'_> {
    /// Has what was taken out of the clause worked out for each row it is of.
    pub(super) fn wait_for(&mut self, later: &LaterCalls) {
        for (_, value) in &later.conflict_set {
            self.text.push_str(&format!(" {value}"));
        }
        for term in &later.conflict_condition {
            self.text.push_str(&format!(" {term}"));
        }
        self.then.clone_from(&later.conflict_set);
        self.asked_then.clone_from(&later.conflict_condition);
    }

    /// `text`, part of the clause, over the row `proposed`.
    fn over(&self, text: &str, fields: &[SchemaField], proposed: &Values) -> Result<String, Failure> {
        let of = |column: &str| {
            let (c, value) = proposed.iter().find(|(c, _)| same_column(c, column))?;
            field(fields, c).map(|f| stored(f, value))
        };
        let row: usize = proposed.iter().map(|(_, v)| v.as_ref().map_or(0, String::len)).sum();
        with_excluded(text, &of, crate::core::stack_limit::most_text(self.text.len() + row), &mut 0)
    }

    /// Whether the row `old` meets the clause's `WHERE`, some of which waits
    /// for it: asked once it meets the rest.
    #[allow(clippy::too_many_arguments)]
    async fn meets(
        &self,
        database: &Arc<Database>,
        state: &mut SessionState,
        from: &str,
        schema: &TableSchema,
        fields: &[SchemaField],
        with: &str,
        known_as: &str,
        proposed: &Values,
        old: &Values,
        began: Option<crate::core::mvcc::Visibility>,
    ) -> io::Result<Result<bool, Failure>> {
        if let Some(condition) = &self.condition {
            let condition = match self.over(condition, fields, proposed) {
                Ok(condition) => condition,
                Err(e) => return Ok(Err(e)),
            };
            let sql = format!("{with}SELECT 1 FROM {from} WHERE ({}) AND ({condition})", key_match(schema, fields, old));
            let read = match began {
                Some(began) => {
                    let read = Box::pin(query_resolved(database, state, &sql));
                    crate::core::rql::statement_snapshot::under(Some(began), read).await?
                }
                None => read_fresh(database, state, &sql).await?,
            };
            match read {
                Ok(rows) if rows.rows.is_empty() => return Ok(Ok(false)),
                Ok(_) => {}
                Err(e) => return Ok(Err(failure(e))),
            }
        }
        for term in &self.asked_then {
            let term = match self.over(term, fields, proposed) {
                Ok(term) => term,
                Err(e) => return Ok(Err(e)),
            };
            let own = later_calls::Own::new(database, state, with, "", &term, true).await;
            let mut given = later_calls::RowsGiven::new();
            match Box::pin(own.value(database, state, with, known_as, old, fields, ALONE, None, &mut given)).await? {
                Ok((_, met)) if met.as_deref() == Some("t") => {}
                Ok(_) => return Ok(Ok(false)),
                Err(e) => return Ok(Err(e)),
            }
        }
        Ok(Ok(true))
    }

    /// The row proposed for insertion with its generated columns, which the
    /// row not stored has no value of, computed where the clause reads one.
    pub(super) async fn proposed(
        &self,
        database: &Arc<Database>,
        state: &mut SessionState,
        schema: &TableSchema,
        fields: &[SchemaField],
        row: Values,
    ) -> io::Result<Result<Values, Failure>> {
        let mut read = self.text.clone();
        for column in self.arbiters.iter().flat_map(|(key, _)| key) {
            read.push(' ');
            read.push_str(column);
        }
        with_generated(database, state, schema, fields, row, &read).await
    }

    /// The row `proposed` conflicts with, locked where it can be;
    /// `None` when it is there no more.
    pub(super) async fn conflicting(
        &self,
        database: &Arc<Database>,
        state: &mut SessionState,
        quoted: &str,
        schema: &TableSchema,
        fields: &[SchemaField],
        proposed: &Values,
    ) -> io::Result<Result<Option<Values>, Failure>> {
        // (A column-only table's rows are locked by their values: the row
        // read here is written by all of them.)
        let lockable = key_columns(schema).is_some() || schema.special.is_column_only();
        let lock = if lockable { " FOR UPDATE" } else { "" };
        let columns = fields.iter().map(|f| quote_ident(&f.name)).collect::<Vec<_>>().join(", ");
        for (key, predicate) in &self.arbiters {
            // An index over an expression keeps it in a column no client
            // sees: computed over the proposed row.
            let mut kept: Vec<(&SchemaField, Option<String>)> = Vec::new();
            for column in key.iter().filter(|c| field(fields, c).is_none()) {
                let of = |name: &str| name.eq_ignore_ascii_case(column);
                let declared = schema.generated.iter().find(|g| !g.is_deleted && of(&g.column));
                let (Some(g), Some(f)) = (declared, schema.fields.iter().find(|f| !f.is_deleted && of(&f.name))) else { continue };
                match generated_value(database, state, g, f, fields, proposed).await? {
                    Ok(value) => kept.push((f, value)),
                    Err(e) => return Ok(Err(e)),
                }
            }
            // A NULL in a key conflicts with nothing, unless the key's NULLs
            // are equal.
            let nulls_meet = crate::core::rql::unique_key::nulls_meet(schema, key);
            let holds: Option<Vec<String>> = key
                .iter()
                .map(|column| {
                    if let Some((f, value)) = kept.iter().find(|(f, _)| f.name.eq_ignore_ascii_case(column)) {
                        return match value {
                            None => nulls_meet.then(|| format!("{} IS NULL", quote_ident(&f.name))),
                            Some(_) => Some(format!("{} = {}", quote_ident(&f.name), stored(f, value))),
                        };
                    }
                    let f = field(fields, column)?;
                    match proposed.iter().find(|(c, _)| *c == f.name).map(|(_, v)| v)? {
                        None => nulls_meet.then(|| format!("{} IS NULL", quote_ident(&f.name))),
                        value => Some(format!("{} = {}", quote_ident(&f.name), stored(f, value))),
                    }
                })
                .collect();
            let Some(mut holds) = holds else { continue };
            holds.extend(predicate.iter().map(|p| format!("({p})")));
            let sql = format!("SELECT {columns} FROM {quoted} WHERE {}{lock}", holds.join(" AND "));
            let found = match read_fresh(database, state, &sql).await? {
                Ok(rows) => rows.rows.into_iter().next(),
                Err(e) => return Ok(Err(failure(e))),
            };
            if let Some(row) = found {
                return Ok(Ok(Some(fields.iter().map(|f| f.name.clone()).zip(row).collect())));
            }
        }
        Ok(Ok(None))
    }

    /// What the `SET` list makes of the row `old`; `None` when the clause's
    /// `WHERE` is not true of it. `from` is the table as the statement knows
    /// it, by the name `known_as`, `with` the clause its queries read, and
    /// `began` the snapshot they read under; `from` is then the row itself, as
    /// the table's is another there.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn updated(
        &self,
        database: &Arc<Database>,
        state: &mut SessionState,
        from: &str,
        schema: &TableSchema,
        fields: &[SchemaField],
        with: &str,
        known_as: &str,
        proposed: &Values,
        old: &Values,
        began: Option<crate::core::mvcc::Visibility>,
    ) -> io::Result<Result<Option<Values>, Failure>> {
        let asked = !self.asked_then.is_empty();
        if asked {
            let met = self.meets(database, state, from, schema, fields, with, known_as, proposed, old, began.clone());
            match Box::pin(met).await? {
                Ok(true) => {}
                Ok(false) => return Ok(Ok(None)),
                Err(e) => return Ok(Err(e)),
            }
        }
        let sql = {
            let of = |column: &str| {
                let (c, value) = proposed.iter().find(|(c, _)| same_column(c, column))?;
                field(fields, c).map(|f| stored(f, value))
            };
            let condition = self.condition.as_ref().filter(|_| !asked).map_or_else(|| "1 = 1".to_string(), |c| format!("({c})"));
            let row: usize = proposed.iter().map(|(_, v)| v.as_ref().map_or(0, String::len)).sum();
            let most = crate::core::stack_limit::most_text(self.text.len() + row);
            let mut written = 0usize;
            let mut whole = |expr: &String| with_excluded(expr, &of, most, &mut written).map(|text| format!("({text})"));
            let items = match self.list.set.iter().map(|(_, expr)| whole(expr)).collect::<Result<Vec<String>, Failure>>() {
                Ok(items) => items,
                Err(e) => return Ok(Err(e)),
            };
            let condition = match with_excluded(&condition, &of, most, &mut written) {
                Ok(condition) => condition,
                Err(e) => return Ok(Err(e)),
            };
            let items: String = items.iter().enumerate().map(|(i, item)| format!("{item} AS __new_{i}, ")).collect();
            format!(
                "{with}SELECT {items}CASE WHEN {condition} THEN 1 ELSE 0 END AS __met FROM {from} WHERE {}",
                key_match(schema, fields, old)
            )
        };
        let read = match began {
            Some(began) => {
                let read = Box::pin(query_resolved(database, state, &sql));
                crate::core::rql::statement_snapshot::under(Some(began), read).await?
            }
            None => read_fresh(database, state, &sql).await?,
        };
        let (types, row) = match read {
            Ok(rows) => (rows.types, rows.rows.into_iter().next()),
            Err(e) => return Ok(Err(failure(e))),
        };
        // Only a row that was not locked can have changed.
        let Some(row) = row else {
            return Ok(Err(("40001".into(), "could not serialize access due to concurrent update".into())));
        };
        if row.last().is_none_or(|met| met.as_deref() != Some("1")) {
            return Ok(Ok(None));
        }
        let mut new = old.clone();
        for (i, ((column, _), value)) in self.list.set.iter().zip(row).enumerate() {
            let Some(f) = field(fields, column) else { continue };
            let value = match as_assigned(database, state, f, types.get(i).copied().unwrap_or(0), value).await? {
                Ok(value) => value,
                Err(e) => return Ok(Err(e)),
            };
            if let Some(cell) = new.iter_mut().find(|(c, _)| c == column) {
                cell.1 = value;
            }
        }
        let mut given = later_calls::RowsGiven::new();
        for (column, value) in &self.then {
            let Some(f) = field(fields, column) else { continue };
            let value = match self.over(value, fields, proposed) {
                Ok(value) => value,
                Err(e) => return Ok(Err(e)),
            };
            let own = later_calls::Own::new(database, state, with, column, &value, true).await;
            let made = Box::pin(own.value(database, state, with, known_as, old, fields, ALONE, None, &mut given));
            let (oid, value) = match made.await? {
                Ok(made) => made,
                Err(e) => return Ok(Err(e)),
            };
            let value = match as_assigned(database, state, f, oid, value).await? {
                Ok(value) => value,
                Err(e) => return Ok(Err(e)),
            };
            if let Some(cell) = new.iter_mut().find(|(c, _)| *c == f.name) {
                cell.1 = value;
            }
        }
        if let Err(e) = Box::pin(set_defaults(database, state, schema, &self.list.defaulted, &mut new)).await? {
            return Ok(Err(e));
        }
        Ok(Ok(Some(new)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn excluded_is_the_proposed_row() {
        let of = |column: &str| match column {
            "v" => Some("'x'".to_string()),
            "My C" => Some("(-1)".to_string()),
            _ => None,
        };
        let read = |text: &str| with_excluded(text, &of, 1 << 10, &mut 0);
        assert_eq!(read("excluded.v || t.v").unwrap(), "'x' || t.v");
        assert_eq!(read("t.n - EXCLUDED.\"My C\"").unwrap(), "t.n - (-1)");
        assert_eq!(read("\"excluded\".\"v\"").unwrap(), "'x'");
        assert_eq!(read("'excluded.v' || v").unwrap(), "'excluded.v' || v");
        assert_eq!(read("excluded.nosuch").unwrap_err().0, "42703");
        // In a query of the clause too, and in one of that.
        assert_eq!(read("(SELECT c FROM u WHERE u.k = excluded.v)").unwrap(), "(SELECT c FROM u WHERE u.k = 'x')");
        assert_eq!(
            read("1 + (SELECT c FROM u WHERE k IN (SELECT excluded.v || a.k FROM a)) + excluded.\"My C\"").unwrap(),
            "1 + (SELECT c FROM u WHERE k IN (SELECT 'x' || a.k FROM a)) + (-1)"
        );
        assert_eq!(read("(SELECT excluded.c FROM u excluded)").unwrap(), "(SELECT excluded.c FROM u excluded)");
    }

    #[test]
    fn a_long_value_named_often_is_refused() {
        let of = |_: &str| Some("x".repeat(100));
        let mut written = 0;
        assert!(with_excluded("excluded.v || excluded.v", &of, 250, &mut written).is_ok());
        // The next item of the list adds to the same text.
        assert_eq!(with_excluded("excluded.v", &of, 250, &mut written).unwrap_err().0, "54000");
    }

    #[test]
    fn an_upsert_fires_both_events() {
        let of = |sql: &str| events_of(Event::Insert, sql);
        assert_eq!(of("INSERT INTO t VALUES (1)"), [Event::Insert]);
        assert_eq!(of("INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING"), [Event::Insert]);
        assert_eq!(of("INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET n = 1"), [Event::Insert, Event::Update]);
        assert_eq!(events_of(Event::Update, "UPDATE t SET n = 1"), [Event::Update]);
    }
}
