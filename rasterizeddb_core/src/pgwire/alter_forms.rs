//! What an `ALTER TABLE`, `ALTER INDEX` or `ALTER MATERIALIZED VIEW` names and
//! asks for where the engine has nothing to change: an index that is not
//! there, a storage that no type has, a rule. They were taken with no look at
//! any of it. Those that say more than the engine's own actions do are
//! written as the statements that do it (`ALTER CONSTRAINT`, `RESTART`).

use super::*;
use crate::core::row::schema::TableSchema;
use crate::core::rql::catalog_model::{column_type_oid, format_type};
use crate::core::rql::lock_set::{self, Tok};
use crate::core::rql::triggers::{name_of, words};
use crate::core::rql::views::{self, quote_ident};
use crate::core::sql_scan::{shown_spaces, starts_with_keyword};

type Failure = (&'static str, String);

/// What a statement comes to.
pub(super) enum Meant {
    /// Nothing to change; answered with this tag.
    Done(&'static str),
    /// These statements, all or none.
    Instead(Vec<String>, &'static str),
}

/// `stmt` as one of this module's; `None` for one that runs as written.
pub(super) async fn read(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Option<Result<Meant, Failure>> {
    let text = crate::core::sql_scan::after_leading_comments(stmt).trim().trim_end_matches(';').trim_end();
    let alters = starts_with_keyword(text, "ALTER");
    if !alters && !starts_with_keyword(text, "CREATE") {
        return None;
    }
    if [&b"enforced"[..], b"valid"].iter().any(|w| crate::core::sql_scan::contains_ignore_ascii_case(text, w))
        && let Some(refusal) = unmarkable(text)
    {
        return Some(Err(refusal));
    }
    if !alters && let Some(message) = crate::core::rql::lexer_alter::misplaced_in_index(text) {
        return Some(Err(("42601", message)));
    }
    if !alters {
        return numbered_table(database, text);
    }
    let object = text["ALTER".len()..].trim_start();
    if starts_with_keyword(object, "TABLE") {
        return of_a_table(database, state, text).await;
    }
    let done = if starts_with_keyword(object, "INDEX") {
        of_an_index(database, state, &words(text)).await?
    } else if starts_with_keyword(object, "MATERIALIZED") {
        of_a_materialized_view(database, state, &words(text)).await?
    } else {
        return None;
    };
    Some(done)
}

/// Runs what [`read`] gave.
pub(super) async fn run<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S, meant: Result<Meant, Failure>) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (statements, tag) = match meant {
        Ok(Meant::Done(tag)) => (Vec::new(), tag),
        Ok(Meant::Instead(statements, tag)) => (statements, tag),
        Err((code, message)) => return fail_statement(state, stream, code, &message).await,
    };
    if state.transaction.as_ref().map(|t| t.read_only).unwrap_or(state.default_read_only) {
        return fail_statement(state, stream, "25006", &read_only_message(tag)).await;
    }
    let own_block = state.transaction.is_none() && statements.len() > 1;
    if own_block && let Err(e) = view_statements::open_own_block(database, state).await? {
        return fail_statement(state, stream, sqlstate_for(&e), &e).await;
    }
    let mut ran = Ok(());
    for sql in &statements {
        if let Err(e) = view_statements::run_ddl_as_caller(database, state, sql).await? {
            // (Its words alone do not tell every code.)
            ran = Err(super::trigger_exec::failed(state, e));
            break;
        }
    }
    if own_block {
        let ended = end_own_block(database, state, ran.is_ok()).await;
        ran = ran.and(ended.map_err(|(code, message)| (code.to_string(), message)));
    }
    match ran {
        Ok(()) => send_command_complete(stream, tag).await,
        Err((code, message)) => fail_statement(state, stream, &code, &message).await,
    }
}

/// The refusal of a constraint of the `CREATE TABLE` or `ALTER TABLE` `text`
/// marked `[NOT] ENFORCED` or `NOT VALID` where its kind takes no such mark:
/// PostgreSQL's, and this engine's for a `CHECK` or a `FOREIGN KEY` that is not
/// enforced. (A column of that name may be negated in a condition.)
fn unmarkable(text: &str) -> Option<Failure> {
    let (toks, _) = lock_set::tokens_spanned(text);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !(1..5).any(|i| kw(i, "TABLE")) {
        return None;
    }
    (2..toks.len()).find_map(|i| {
        let enforced = kw(i, "ENFORCED");
        let negated = kw(i - 1, "NOT");
        if !enforced && !(negated && kw(i, "VALID")) {
            return None;
        }
        // The last word before the mark. (A name after `CONSTRAINT` or
        // `REFERENCES` is no mark.)
        let last = if negated { i - 2 } else { i - 1 };
        let marks = !kw(last, "CONSTRAINT")
            && !kw(last, "REFERENCES")
            && (!negated
                || match &toks[last] {
                    Tok::Punct(p) => *p == ')',
                    // (`CREATE TABLE … AS SELECT … WHERE NOT valid` among them.)
                    before => !["AND", "OR", "NOT", "WHEN", "THEN", "ELSE", "IS", "CASE", "IN", "LIKE", "WHERE", "SELECT", "ALL", "DISTINCT", "ON", "HAVING", "BY"].iter().any(|w| lock_set::is_kw(before, w)),
                });
        if !marks {
            return None;
        }
        // Back to where this constraint or column begins, and the last kind
        // of constraint named on the way.
        let mut kind: Option<(usize, &'static str)> = None;
        let mut depth = 0usize;
        let mut first = 0;
        for k in (0..=last).rev() {
            match &toks[k] {
                Tok::Punct(')') => depth += 1,
                Tok::Punct('(') if depth > 0 => depth -= 1,
                Tok::Punct('(' | ',') if depth == 0 => {
                    first = k + 1;
                    break;
                }
                _ if depth == 0 && kw(k, "ADD") => {
                    first = k + 1;
                    break;
                }
                _ if depth == 0 && kind.is_none() => {
                    let at = |w: &'static str| kw(k, w).then_some((k, w));
                    kind = at("CHECK")
                        .or_else(|| at("REFERENCES"))
                        .or_else(|| at("UNIQUE"))
                        .or_else(|| at("EXCLUDE"))
                        .or_else(|| (kw(k, "PRIMARY") && kw(k + 1, "KEY")).then_some((k, "PRIMARY KEY")))
                        .or_else(|| (kw(k, "NOT") && kw(k + 1, "NULL")).then_some((k, "NOT NULL")));
                }
                _ => {}
            }
        }
        // (`ALTER CONSTRAINT`: [`constraint_changed`].)
        if (first + 1..i).any(|k| kw(k, "CONSTRAINT") && kw(k - 1, "ALTER")) {
            return None;
        }
        if kw(first, "CONSTRAINT") {
            first += 2;
        }
        let mark = match (enforced, negated) {
            (true, true) => "NOT ENFORCED",
            (true, false) => "ENFORCED",
            _ => "NOT VALID",
        };
        match kind {
            Some((_, "CHECK" | "REFERENCES")) | None => {
                (enforced && negated).then(|| ("0A000", "NOT ENFORCED constraints are not supported".to_string()))
            }
            Some((at, "NOT NULL")) if !enforced && at == first => None,
            Some((at, kind)) if at == first => Some(("0A000", format!("{kind} constraints cannot be marked {mark}"))),
            Some(_) => enforced.then(|| ("42601", format!("misplaced {mark} clause"))),
        }
    })
}

fn near(word: Option<&String>) -> Failure {
    match word {
        Some(word) => ("42601", format!("syntax error at or near \"{}\"", shown_spaces(word))),
        None => ("42601", "syntax error at end of input".to_string()),
    }
}

/// The refusal of a tablespace that is not there: `pg_default` is the one.
fn tablespace(name: Option<&String>) -> Option<Failure> {
    let Some(word) = name else { return Some(near(None)) };
    match name_of(word).as_str() {
        "pg_default" => None,
        "pg_global" => Some(("22023", "only shared relations can be placed in pg_global tablespace".to_string())),
        other => Some(("42704", format!("tablespace \"{}\" does not exist", shown_spaces(other)))),
    }
}

/// The options of the group `( … )`, each name with its value.
fn options(group: &str) -> Vec<(String, Option<String>)> {
    let inner = group.trim().trim_start_matches('(').trim_end_matches(')');
    crate::core::rql::lexer_ct::split_definitions(inner)
        .iter()
        .map(|option| match option.split_once('=') {
            Some((key, value)) => (key.trim().trim_matches('"').to_ascii_lowercase(), Some(value.trim().to_string())),
            None => (option.trim().trim_matches('"').to_ascii_lowercase(), None),
        })
        .collect()
}

fn unknown_option(name: &str) -> Failure {
    ("22023", format!("unrecognized parameter \"{name}\""))
}

/// Whether the index called `word` is one of `table`.
async fn has_index(database: &Arc<Database>, state: &SessionState, table: &str, word: &str) -> bool {
    let name = name_of(word);
    // (One of a temporary table is stored under a name of its own.)
    let name = index_statements::of_a_temporary(database, state, &name).await.unwrap_or(name);
    alter_objects::table_of_index(database, &name).is_some_and(|of| of.eq_ignore_ascii_case(table))
        || crate::core::rql::declared_indexes::load(database, state.current_tx())
            .await
            .iter()
            .any(|d| d.name == name && d.table.eq_ignore_ascii_case(table))
}

/// The refusal of `ALTER [COLUMN] column` followed by `rest`, one of the
/// column's settings, or of a `DROP NOT NULL` it cannot take. `rekeyed`: the
/// statement drops a constraint too, which may be the key.
fn of_a_column(table: &str, schema: &TableSchema, column: &str, rest: &[String], rekeyed: bool) -> Option<Failure> {
    let field = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))?;
    let shown = shown_spaces(column);
    let upper: Vec<String> = rest.iter().map(|w| w.to_ascii_uppercase()).collect();
    match upper.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["DROP", "NOT", "NULL"] => {
            if crate::core::rql::column_default::identity_of(column, &schema.defaults).is_some() {
                return Some(("42601", format!("column \"{shown}\" of relation \"{}\" is an identity column", shown_spaces(table))));
            }
            let keyed = crate::core::rql::unique_key::primary_key_of_named(schema, table)
                .is_some_and(|k| k.columns.iter().any(|c| crate::core::rql::collation::base_of_key(c).eq_ignore_ascii_case(column)));
            if keyed && !rekeyed {
                return Some(("42P16", format!("column \"{shown}\" is in a primary key")));
            }
            let of_identity = crate::core::rql::replica_identity::index_columns(&schema.type_modifiers);
            of_identity
                .iter()
                .any(|c| c.eq_ignore_ascii_case(column))
                .then(|| ("42P16", format!("column \"{shown}\" is in index used as replica identity")))
        }
        ["SET", "STORAGE", kind] => {
            if !["PLAIN", "EXTERNAL", "EXTENDED", "MAIN", "DEFAULT"].contains(&kind.trim_matches('\'')) {
                return Some(("22023", format!("invalid storage type \"{}\"", rest[2].trim_matches('\''))));
            }
            let oid = column_type_oid(field, schema);
            let fixed = matches!(oid, 16 | 18 | 20 | 21 | 23 | 26 | 700 | 701 | 1082 | 1083 | 1114 | 1184 | 1186 | 1266 | 2950);
            (fixed && !["PLAIN", "DEFAULT"].contains(&kind.trim_matches('\''))).then(|| {
                let of = format_type(oid, None).unwrap_or_default();
                ("0A000", format!("column data type {of} can only have storage PLAIN"))
            })
        }
        ["SET" | "RESET", group] if group.starts_with('(') => {
            options(&rest[1]).into_iter().find(|(name, _)| !matches!(name.as_str(), "n_distinct" | "n_distinct_inherited")).map(|(name, _)| unknown_option(&name))
        }
        _ => None,
    }
}

/// A foreign key with the times of checking that `rest` gives it, as the
/// statements that put it in the place of what it is.
fn constraint_changed(head: &str, table: &str, schema: &TableSchema, words: &[String]) -> Result<Vec<String>, Failure> {
    let Some(word) = words.first() else { return Err(near(None)) };
    let name = name_of(word);
    let has = |of: &[&str]| words[1..].windows(of.len()).any(|w| w.iter().zip(of).all(|(a, b)| a.eq_ignore_ascii_case(b)));
    let shown = (shown_spaces(&name).into_owned(), shown_spaces(table).into_owned());
    let Some(fk) = schema.foreign_keys.iter().find(|k| !k.is_deleted && k.name.eq_ignore_ascii_case(&name)) else {
        let other = schema.checks.iter().any(|c| !c.is_deleted && c.name.eq_ignore_ascii_case(&name))
            || schema.unique_keys.iter().any(|k| !k.is_deleted && !k.is_index() && k.name.eq_ignore_ascii_case(&name))
            || crate::core::rql::unique_key::primary_key_of_named(schema, table).is_some_and(|k| k.name.eq_ignore_ascii_case(&name));
        return Err(match other {
            true if has(&["ENFORCED"]) => ("42809", format!("cannot alter enforceability of constraint \"{}\" of relation \"{}\"", shown.0, shown.1)),
            true => ("42809", format!("constraint \"{}\" of relation \"{}\" is not a foreign key constraint", shown.0, shown.1)),
            false => ("42704", format!("constraint \"{}\" of relation \"{}\" does not exist", shown.0, shown.1)),
        });
    };
    if has(&["NOT", "ENFORCED"]) {
        return Err(("0A000", "NOT ENFORCED constraints are not supported".to_string()));
    }
    if has(&["INHERIT"]) {
        return Err(("0A000", "ALTER CONSTRAINT … INHERIT is not supported: RasterizedDB has no table inheritance".to_string()));
    }
    if let Some(odd) = words[1..].iter().find(|w| {
        !["NOT", "DEFERRABLE", "INITIALLY", "DEFERRED", "IMMEDIATE", "ENFORCED"].iter().any(|k| w.eq_ignore_ascii_case(k))
    }) {
        return Err(near(Some(odd)));
    }
    if !has(&["DEFERRABLE"]) && !has(&["INITIALLY"]) {
        return match has(&["ENFORCED"]) {
            true => Ok(Vec::new()),
            false => Err(near(None)),
        };
    }
    let (never, late) = (has(&["NOT", "DEFERRABLE"]), has(&["INITIALLY", "DEFERRED"]));
    if never && late {
        return Err(("42601", "constraint declared INITIALLY DEFERRED must be DEFERRABLE".to_string()));
    }
    let when = match (late, has(&["DEFERRABLE"]) && !never) {
        (true, _) => " DEFERRABLE INITIALLY DEFERRED",
        (_, true) => " DEFERRABLE",
        _ => "",
    };
    let list = |columns: &[String]| {
        columns.iter().map(|c| quote_ident(&crate::core::rql::collation::base_of_key(c))).collect::<Vec<_>>().join(", ")
    };
    let set = match fk.on_delete_columns.as_slice() {
        [] => String::new(),
        columns => format!(" ({})", list(columns)),
    };
    let quoted = quote_ident(&fk.name);
    Ok(vec![
        format!("{head} DROP CONSTRAINT {quoted}"),
        format!(
            "{head} ADD CONSTRAINT {quoted} FOREIGN KEY ({}) REFERENCES {} ({}){} ON DELETE {}{set} ON UPDATE {}{when}{}",
            list(&fk.columns),
            quote_ident(&fk.parent_table),
            list(&fk.parent_columns),
            if fk.match_full { " MATCH FULL" } else { "" },
            fk.on_delete.sql(),
            fk.on_update.sql(),
            if fk.not_valid { " NOT VALID" } else { "" },
        ),
    ])
}

async fn of_a_table(database: &Arc<Database>, state: &SessionState, text: &str) -> Option<Result<Meant, Failure>> {
    let w = words(text);
    let is = |i: usize, k: &str| w.get(i).is_some_and(|x| x.eq_ignore_ascii_case(k));
    let mut at = 2;
    at += if is(at, "IF") && is(at + 1, "EXISTS") { 2 } else { 0 };
    let from = at;
    at += if is(at, "ONLY") { 1 } else { 0 };
    let table = name_of(w.get(at)?);
    at += 1;
    // `t *`: the table and what inherits from it, which is nothing.
    if is(at, "*") {
        if text.contains("--") {
            return Some(Err(("0A000", "a comment in an ALTER TABLE t * is not supported".to_string())));
        }
        return Some(Ok(Meant::Instead(vec![format!("{} {}", w[..at].join(" "), w[at + 1..].join(" "))], "ALTER TABLE")));
    }
    let table = database.resolve_key(&table)?;
    let head = format!("ALTER TABLE {}", w[from..at].join(" "));
    let actions: Vec<&[String]> = w[at..].split(|x| x == ",").collect();
    let word = |action: &[String], i: usize, k: &str| action.get(i).is_some_and(|x| x.eq_ignore_ascii_case(k));
    let rekeyed = actions.iter().any(|a| word(a, 0, "DROP") && word(a, 1, "CONSTRAINT"));
    for action in &actions {
        if word(action, 0, "CLUSTER") && word(action, 1, "ON") {
            let Some(index) = action.get(2) else { return Some(Err(near(None))) };
            if !has_index(database, state, &table, index).await {
                let message = format!("index \"{}\" for table \"{}\" does not exist", shown_spaces(&name_of(index)), shown_spaces(&table));
                return Some(Err(("42704", message)));
            }
        }
    }
    let view = database.schema_view(&table)?;
    let schema = view.schema();
    let mut statements: Vec<Vec<String>> = Vec::with_capacity(actions.len());
    let mut rewritten = false;
    for action in &actions {
        let shown = shown_spaces(&table);
        match not_null_changed(state, &head, &table, schema, action, rekeyed, &mut statements) {
            Ok(true) => {
                rewritten = true;
                continue;
            }
            Ok(false) => {}
            Err(e) => return Some(Err(e)),
        }
        let refusal = match action.first().map(|w| w.to_ascii_uppercase()).as_deref() {
            Some("SET") if word(action, 1, "TABLESPACE") => tablespace(action.get(2)),
            Some("ENABLE" | "DISABLE") => {
                let rule = if word(action, 1, "ALWAYS") || word(action, 1, "REPLICA") { 3 } else { 2 };
                word(action, rule - 1, "RULE").then(|| match action.get(rule) {
                    Some(name) => ("42704", format!("rule \"{}\" for relation \"{shown}\" does not exist", shown_spaces(&name_of(name)))),
                    None => near(None),
                })
            }
            Some("NO") if word(action, 1, "INHERIT") => match action.get(2).map(|p| name_of(p)) {
                Some(parent) if !database.has_table(&parent) => Some(("42P01", format!("relation \"{}\" does not exist", shown_spaces(&parent)))),
                Some(parent) => Some(("42P01", format!("relation \"{}\" is not a parent of relation \"{shown}\"", shown_spaces(&parent)))),
                None => Some(near(None)),
            },
            Some("ALTER") if word(action, 1, "CONSTRAINT") => match constraint_changed(&head, &table, schema, &action[2..]) {
                Ok(changed) => {
                    rewritten = true;
                    statements.push(changed);
                    continue;
                }
                Err(e) => Some(e),
            },
            Some("ALTER") => {
                let name = if word(action, 1, "COLUMN") { 2 } else { 1 };
                let column = action.get(name).map(|c| name_of(c)).unwrap_or_default();
                let rest = action.get(name + 1..).unwrap_or_default();
                if word(rest, 0, "RESTART")
                    && let Some(sequence) = identity_sequence(schema, &column)
                {
                    rewritten = true;
                    statements.push(vec![format!("ALTER SEQUENCE {} {}", quote_ident(&sequence), rest.join(" "))]);
                    continue;
                }
                match identity_changed(database, state, &head, &table, schema, &column, rest).await {
                    Ok(None) => {}
                    Ok(Some(instead)) => {
                        rewritten = true;
                        statements.push(instead);
                        continue;
                    }
                    Err(e) => return Some(Err(e)),
                }
                of_a_column(&table, schema, &column, rest, rekeyed)
            }
            _ => None,
        };
        if let Some(refusal) = refusal {
            return Some(Err(refusal));
        }
        statements.push(vec![format!("{head} {}", action.join(" "))]);
    }
    rewritten.then(|| Ok(Meant::Instead(statements.concat(), "ALTER TABLE")))
}

/// Writes an action on a `NOT NULL` constraint that has a name into
/// `statements` as the actions that do it: the engine keeps the constraint
/// with its column, and the name beside it.
fn not_null_changed(
    state: &SessionState,
    head: &str,
    table: &str,
    schema: &TableSchema,
    action: &[String],
    rekeyed: bool,
    statements: &mut Vec<Vec<String>>,
) -> Result<bool, Failure> {
    use crate::core::rql::not_null_names::{all, column_of, derived, is_given, written};
    let word = |i: usize, k: &str| action.get(i).is_some_and(|w| w.eq_ignore_ascii_case(k));
    // (A temporary table's own names are not the client's: only the column
    // changes there.)
    let temporary = state.temp_tables.iter().any(|t| t.real == table);
    let renamed = |from: &str, to: &str| {
        (!temporary && !from.eq_ignore_ascii_case(to))
            .then(|| format!("{head} RENAME CONSTRAINT {} TO {}", quote_ident(from), quote_ident(to)))
    };
    let shown = shown_spaces(table);
    let column = |name: &str| schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name)).map(|f| f.name.clone());
    let kept = |column: &str| all(schema, table).into_iter().find(|(c, _)| c.eq_ignore_ascii_case(column)).map(|(_, name)| name);
    // `ADD CONSTRAINT name NOT NULL column`.
    if word(0, "ADD") && word(1, "CONSTRAINT") && word(3, "NOT") && word(4, "NULL") && action.len() == 6 {
        let Some(column) = column(&name_of(&action[5])) else { return Ok(false) };
        let name = name_of(&action[2]);
        match kept(&column) {
            Some(own) if own.eq_ignore_ascii_case(&name) => statements.push(Vec::new()),
            Some(own) => {
                let message = format!(
                    "cannot create not-null constraint \"{}\" on column \"{}\" of table \"{shown}\"",
                    shown_spaces(&name),
                    shown_spaces(&column)
                );
                return Err(("55000", format!("{message} (DETAIL: A not-null constraint named \"{}\" already exists for this column.)", shown_spaces(&own))));
            }
            None => {
                let mut to_run = vec![format!("{head} ALTER COLUMN {} SET NOT NULL", quote_ident(&column))];
                to_run.extend(renamed(&derived(schema, table, &column), &name));
                statements.push(to_run);
            }
        }
        return Ok(true);
    }
    // `ADD [COLUMN] c type … CONSTRAINT name NOT NULL`.
    if word(0, "ADD")
        && !["CONSTRAINT", "PRIMARY", "UNIQUE", "FOREIGN", "CHECK", "EXCLUDE", "NOT"].iter().any(|k| word(1, k))
        && let Some((at, name)) = written(action)
    {
        let mut of = if word(1, "COLUMN") { 2 } else { 1 };
        of += if word(of, "IF") { 3 } else { 0 };
        let Some(added) = action.get(of).map(|w| name_of(w)) else { return Ok(false) };
        if of >= at || column(&added).is_some() {
            return Ok(false);
        }
        let without: Vec<&str> = action[..at].iter().chain(&action[at + 2..]).map(String::as_str).collect();
        let mut to_run = vec![format!("{head} {}", without.join(" "))];
        to_run.extend(renamed(&derived(schema, table, &added), &name));
        statements.push(to_run);
        return Ok(true);
    }
    let named = |at: usize| {
        let name = name_of(action.get(at)?);
        let shown = crate::core::rql::temp_views::shown_name(table);
        // A key or a check of the name is the one meant.
        let column = column_of(schema, table, &name).or_else(|| shown.and_then(|shown| column_of(schema, &shown, &name)))?;
        let other = crate::core::rql::unique_key::primary_key_of_named(schema, table).is_some_and(|k| k.name.eq_ignore_ascii_case(&name));
        (!other).then_some((column, name))
    };
    if word(0, "ALTER") && word(1, "CONSTRAINT") {
        // There is no table to inherit from this one.
        let inherits = word(3, "INHERIT") && action.len() == 4 || word(3, "NO") && word(4, "INHERIT") && action.len() == 5;
        if !inherits || named(2).is_none() {
            return Ok(false);
        }
        statements.push(Vec::new());
        return Ok(true);
    }
    let (column, name) = if word(0, "DROP") && word(1, "CONSTRAINT") {
        let at = if word(2, "IF") { 4 } else { 2 };
        let Some(found) = named(at) else { return Ok(false) };
        found
    } else {
        let at = if word(1, "COLUMN") { 2 } else { 1 };
        let drops = word(0, "ALTER") && word(at + 1, "DROP") && word(at + 2, "NOT") && word(at + 3, "NULL") && action.len() == at + 4;
        let of = action.get(at).filter(|_| drops).and_then(|w| column(&name_of(w)));
        let Some((column, name)) = of.and_then(|c| kept(&c).map(|name| (c, name))) else { return Ok(false) };
        // With no name of its own, it is dropped as written.
        if temporary || !is_given(schema, &name) {
            return Ok(false);
        }
        (column, name)
    };
    let drop = ["DROP", "NOT", "NULL"].map(String::from);
    if let Some((code, message)) = of_a_column(table, schema, &column, &drop, rekeyed) {
        // (Told of the constraint, the state is another.)
        let code = if word(0, "DROP") && code == "42601" { "55000" } else { code };
        return Err((code, message));
    }
    let mut to_run: Vec<String> = match column_of(schema, table, &name) {
        Some(_) => renamed(&name, &derived(schema, table, &column)).into_iter().collect(),
        None => Vec::new(),
    };
    to_run.push(format!("{head} ALTER COLUMN {} DROP NOT NULL", quote_ident(&column)));
    statements.push(to_run);
    Ok(true)
}

/// The sequence that numbers the identity column `column`.
fn identity_sequence(schema: &TableSchema, column: &str) -> Option<String> {
    let default = schema.defaults.iter().find(|d| !d.is_deleted && d.column.eq_ignore_ascii_case(column))?;
    default.identity?;
    crate::core::rql::sequence::parse_nextval(&default.expression)
}

/// What `rest`, behind `ALTER COLUMN column`, does to an identity column's
/// sequence, as statements; `None` where the engine reads it itself.
async fn identity_changed(
    database: &Arc<Database>,
    state: &SessionState,
    head: &str,
    table: &str,
    schema: &TableSchema,
    column: &str,
    rest: &[String],
) -> Result<Option<Vec<String>>, Failure> {
    use crate::core::rql::sequence_catalog;
    let word = |i: usize, k: &str| rest.get(i).is_some_and(|x| x.eq_ignore_ascii_case(k));
    let quoted = quote_ident(column);
    if word(0, "ADD") && word(1, "GENERATED") {
        let Some((options, clause)) = rest.split_last().filter(|(options, _)| options.starts_with('(')) else { return Ok(None) };
        let name = crate::core::rql::sequence::sequence_name(table, column);
        return Ok(counted_by(&name, options)?.map(|sequence| vec![format!("{head} ALTER COLUMN {quoted} {}", clause.join(" ")), sequence]));
    }
    let Some(sequence) = identity_sequence(schema, column) else { return Ok(None) };
    let quoted_sequence = quote_ident(&sequence);
    if word(0, "DROP") && word(1, "IDENTITY") {
        // One with a row of its own (`sequence_statements::with_a_row`) goes
        // with the column's identity.
        let found = sequence_catalog::load(database, Some(std::slice::from_ref(&sequence)), state.current_tx()).await;
        let own = found.map_err(|e| (sqlstate_for(&e), e))?.into_iter().any(|def| {
            def.owned_by.rsplit_once('.').is_some_and(|(t, c)| sequence_catalog::same_table(t, table) && sequence_catalog::same_table(c, column))
        });
        return Ok(own.then(|| {
            vec![
                format!("ALTER SEQUENCE {quoted_sequence} OWNED BY NONE"),
                format!("{head} ALTER COLUMN {quoted} DROP IDENTITY"),
                format!("DROP SEQUENCE {quoted_sequence}"),
            ]
        }));
    }
    let mut kind: Option<String> = None;
    let mut options: Vec<&str> = Vec::new();
    let mut i = 0;
    while i < rest.len() {
        let sets = word(i, "SET");
        if !sets && !word(i, "RESTART") {
            return Ok(None);
        }
        let from = if sets { i + 1 } else { i };
        let to = (from + 1..rest.len()).find(|&j| word(j, "SET") || word(j, "RESTART")).unwrap_or(rest.len());
        let clause = &rest[from.min(to)..to];
        match clause.first().map(|w| w.to_ascii_uppercase()).as_deref() {
            Some("GENERATED") if !clause.iter().any(|w| w.eq_ignore_ascii_case("SEQUENCE")) => {
                if kind.replace(clause.join(" ")).is_some() {
                    return Err(("42601", "conflicting or redundant options".to_string()));
                }
            }
            Some("INCREMENT" | "START" | "MINVALUE" | "MAXVALUE" | "NO" | "CACHE" | "CYCLE") => options.extend(clause.iter().map(String::as_str)),
            Some("RESTART") if !sets => options.extend(clause.iter().map(String::as_str)),
            Some("RESTART") => return Err(("42601", "sequence option \"restart\" not supported here".to_string())),
            Some("AS") => return Err(("42601", "sequence option \"as\" not supported here".to_string())),
            Some("OWNED") => return Err(("42601", "sequence option \"owned_by\" not supported here".to_string())),
            Some("SEQUENCE") => return Err(("42601", "invalid sequence option SEQUENCE NAME".to_string())),
            _ => return Ok(None),
        }
        i = to;
    }
    if options.is_empty() {
        return Ok(None);
    }
    // The counter is one of 64 bits, and the column may be narrower.
    let field = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column));
    let of = match field.map(|f| f.literal_type()) {
        Some(DbType::I16) => Some(("smallint", i64::from(i16::MIN), i64::from(i16::MAX))),
        Some(DbType::I32) => Some(("integer", i64::from(i32::MIN), i64::from(i32::MAX))),
        _ => None,
    };
    if let Some((ty, least, most)) = of {
        for pair in options.windows(2) {
            let bound = pair[0].to_ascii_uppercase();
            if let ("MINVALUE" | "MAXVALUE", Ok(n)) = (bound.as_str(), pair[1].parse::<i64>())
                && !(least..=most).contains(&n)
            {
                return Err(("22023", format!("{bound} ({n}) is out of range for sequence data type {ty}")));
            }
        }
    }
    let kind = kind.map(|kind| format!("{head} ALTER COLUMN {quoted} SET {kind}"));
    Ok(Some(kind.into_iter().chain([format!("ALTER SEQUENCE {quoted_sequence} {}", options.join(" "))]).collect()))
}

/// The statement that gives the identity column's sequence `name` the options
/// of the group `( … )`; `None` where they are what it has anyway, or name
/// another sequence, which the engine refuses.
pub(super) fn counted_by(name: &str, group: &str) -> Result<Option<String>, Failure> {
    use crate::core::rql::sequence_catalog::{SequenceOptions, SequenceStatement, beyond_a_counter, parse_sequence_statement};
    let mut options = words(group.trim().trim_start_matches('(').trim_end_matches(')'));
    if let Some(at) = options.windows(2).position(|w| w[0].eq_ignore_ascii_case("SEQUENCE") && w[1].eq_ignore_ascii_case("NAME")) {
        if options.get(at + 2).map(|named| crate::core::rql::sequence::sequence_name_of(named)).as_deref() != Some(name) {
            return Ok(None);
        }
        options.drain(at..at + 3);
    }
    // Its type is the column's, and so it is its column's own.
    if options.iter().any(|w| w.eq_ignore_ascii_case("AS")) {
        return Err(("42601", "conflicting or redundant options".to_string()));
    }
    if let Some(at) = options.windows(3).position(|w| w.join(" ").eq_ignore_ascii_case("OWNED BY NONE")) {
        options.drain(at..at + 3);
    }
    let sql = format!("ALTER SEQUENCE {} {}", quote_ident(name), options.join(" "));
    match parse_sequence_statement(&sql) {
        Some(Ok(SequenceStatement::Alter { options, .. })) if beyond_a_counter(&options) != SequenceOptions::default() => {
            // What a new sequence has where nothing is said, which an
            // `ALTER` would leave as it was.
            let down = options.increment.is_some_and(|by| by < 0);
            let bound = |given: &Option<Option<i64>>, or: i64| given.flatten().unwrap_or(or);
            let start = options.start.unwrap_or_else(|| if down { bound(&options.max, -1) } else { bound(&options.min, 1) });
            Ok(Some(format!(
                "{sql}{}{}{} RESTART",
                if options.min.is_none() { " NO MINVALUE" } else { "" },
                if options.max.is_none() { " NO MAXVALUE" } else { "" },
                if options.start.is_none() { format!(" START WITH {start}") } else { String::new() },
            )))
        }
        // (Nothing in the parentheses is told where the column is read.)
        Some(Err(e)) if !options.is_empty() => Err(e),
        _ => Ok(None),
    }
}

/// A `CREATE TABLE` with an identity column whose sequence starts, steps or
/// ends another way, as the table and then its sequences.
fn numbered_table(database: &Arc<Database>, text: &str) -> Option<Result<Meant, Failure>> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(text, b"identity") || lock_set::made_in_pg_temp(text) {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(text);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let mut at = if kw(1, "UNLOGGED") { 2 } else { 1 };
    if !kw(at, "TABLE") {
        return None;
    }
    at += 1;
    let if_not_exists = kw(at, "IF") && kw(at + 1, "NOT") && kw(at + 2, "EXISTS");
    at += if if_not_exists { 3 } else { 0 };
    let (_, name_at, open) = lock_set::relation_span_at(&toks, at)?;
    if toks.get(open) != Some(&Tok::Punct('(')) {
        return None;
    }
    let table = name_of(&text[spans[name_at].start..spans[open - 1].end]);
    if if_not_exists && database.has_table(&table) {
        return None;
    }
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    let mut sequences = Vec::new();
    let (mut item, mut depth) = (open + 1, 0usize);
    for i in open..toks.len() {
        match toks[i] {
            Tok::Punct('(') if depth == 1 && kw(i - 1, "IDENTITY") && kw(i - 2, "AS") => {
                let past = lock_set::past_parens(&toks, i);
                let column = name_of(&text[spans[item].clone()]);
                let group = &text[spans[i].start..spans[past - 1].end];
                match counted_by(&crate::core::rql::sequence::sequence_name(&table, &column), group) {
                    Ok(None) => {}
                    Ok(Some(sequence)) => {
                        out.push_str(&text[copied..spans[i].start]);
                        copied = spans[past - 1].end;
                        sequences.push(sequence);
                    }
                    Err(e) => return Some(Err(e)),
                }
                depth += 1;
            }
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    break;
                }
            }
            Tok::Punct(',') if depth == 1 => item = i + 1,
            _ => {}
        }
    }
    if sequences.is_empty() {
        return None;
    }
    out.push_str(&text[copied..]);
    sequences.insert(0, out);
    Some(Ok(Meant::Instead(sequences, "CREATE TABLE")))
}

/// Whether the session's role may alter the relation `name`.
async fn owned(database: &Arc<Database>, state: &SessionState, name: &str, noun: &str) -> Result<(), Failure> {
    let rows = crate::core::rql::privileges::load_shared(database, state.current_tx()).await.map_err(|e| (sqlstate_for(&e), e))?;
    if state.temp_tables.iter().any(|t| t.real == name) || alter_objects::owns(state, &rows, name) {
        return Ok(());
    }
    Err(("42501", format!("must be owner of {noun} {}", shown_spaces(name))))
}

async fn of_an_index(database: &Arc<Database>, state: &SessionState, w: &[String]) -> Option<Result<Meant, Failure>> {
    const TAG: &str = "ALTER INDEX";
    let is = |i: usize, k: &str| w.get(i).is_some_and(|x| x.eq_ignore_ascii_case(k));
    let if_exists = is(2, "IF") && is(3, "EXISTS");
    let at = if if_exists { 4 } else { 2 };
    // `ALL IN TABLESPACE`, and what is read elsewhere.
    if is(at, "ALL") && is(at + 1, "IN") || is(at + 1, "RENAME") || is(at + 1, "ATTACH") || is(at + 1, "OWNER") {
        return None;
    }
    let name = name_of(w.get(at)?);
    let shown = shown_spaces(&name).into_owned();
    if !index_statements::is_there(database, state, &name).await {
        if if_exists {
            crate::core::notice::push("NOTICE", "00000", format!("relation \"{shown}\" does not exist, skipping"));
            return Some(Ok(Meant::Done(TAG)));
        }
        return Some(Err(match database.has_table(&name) {
            true => ("42809", format!("\"{shown}\" is not an index")),
            false => ("42P01", format!("relation \"{shown}\" does not exist")),
        }));
    }
    if let Some(table) = alter_objects::table_of_index(database, &name)
        && let Err(e) = owned(database, state, &table, "table").await
    {
        return Some(Err(e));
    }
    let refusal = match w.get(at + 1).map(|w| w.to_ascii_uppercase()).as_deref() {
        Some("SET" | "RESET") if w.get(at + 2).is_some_and(|g| g.starts_with('(')) && w.len() == at + 3 => options(&w[at + 2]).into_iter().find_map(|(option, value)| {
            const KNOWN: [&str; 7] =
                ["fillfactor", "deduplicate_items", "fastupdate", "gin_pending_list_limit", "buffering", "pages_per_range", "autosummarize"];
            if !KNOWN.contains(&option.as_str()) {
                return Some(unknown_option(&option));
            }
            crate::core::compression::option_in_bounds(&option, value.as_deref()).err().map(|e| (sqlstate_for(&e), e))
        }),
        Some("SET") if is(at + 2, "TABLESPACE") => tablespace(w.get(at + 3)),
        Some("ALTER") => Some(("0A000", "ALTER INDEX … ALTER COLUMN … SET STATISTICS is not supported here".to_string())),
        Some("DEPENDS" | "NO") => Some(("0A000", "ALTER INDEX … DEPENDS ON EXTENSION is not supported: RasterizedDB has no extension mechanism".to_string())),
        _ => Some(near(w.get(at + 1))),
    };
    Some(refusal.map_or(Ok(Meant::Done(TAG)), Err))
}

async fn of_a_materialized_view(database: &Arc<Database>, state: &SessionState, w: &[String]) -> Option<Result<Meant, Failure>> {
    const TAG: &str = "ALTER MATERIALIZED VIEW";
    let is = |i: usize, k: &str| w.get(i).is_some_and(|x| x.eq_ignore_ascii_case(k));
    let at = if is(3, "IF") && is(4, "EXISTS") { 5 } else { 3 };
    // Its names and its owner are changed elsewhere, and what is not there is
    // told there too.
    let elsewhere = ["RENAME", "OWNER"].iter().any(|k| is(at + 1, k));
    if !is(2, "VIEW") || elsewhere || w.get(at + 1).is_none() {
        return None;
    }
    let name = name_of(w.get(at)?);
    let tx = state.current_tx();
    let shown = shown_spaces(&name).into_owned();
    match views::lookup(database, &name, tx).await {
        Ok(Some(view)) if view.kind == views::ViewKind::Materialized => {}
        Ok(None) if !database.has_table(&name) && at == 5 => {
            crate::core::notice::push("NOTICE", "00000", format!("relation \"{shown}\" does not exist, skipping"));
            return Some(Ok(Meant::Done(TAG)));
        }
        Ok(None) if !database.has_table(&name) => return Some(Err(("42P01", format!("relation \"{shown}\" does not exist")))),
        _ => return Some(Err(("42809", format!("\"{shown}\" is not a materialized view")))),
    }
    if let Err(e) = owned(database, state, &name, "materialized view").await {
        return Some(Err(e));
    }
    for action in w[at + 1..].split(|x| x == ",") {
        let word = |i: usize, k: &str| action.get(i).is_some_and(|x| x.eq_ignore_ascii_case(k));
        let group = action.get(1).filter(|g| g.starts_with('('));
        let refusal = match (action.first().map(|w| w.to_ascii_uppercase()).as_deref(), group) {
            (Some("SET" | "RESET"), Some(group)) => {
                match crate::core::compression::row_compression_option(group.trim_start_matches('(').trim_end_matches(')')) {
                    Ok(None) => None,
                    Ok(Some(_)) => Some(("0A000", "row_compression of a materialized view is not supported".to_string())),
                    Err(e) => Some((sqlstate_for(&e), e)),
                }
            }
            (Some("SET"), _) if word(1, "TABLESPACE") => tablespace(action.get(2)),
            (Some("SET"), _) if word(1, "SCHEMA") && action.len() == 3 || word(1, "WITHOUT") && word(2, "CLUSTER") => None,
            (Some("SET"), _) if word(1, "ACCESS") && word(2, "METHOD") => (!word(3, "heap") && !word(3, "DEFAULT"))
                .then(|| ("0A000", "the access method of a materialized view cannot be changed".to_string())),
            (Some("CLUSTER"), _) if word(1, "ON") => {
                let there = match action.get(2) {
                    Some(index) => has_index(database, state, &name, index).await,
                    None => return Some(Err(near(None))),
                };
                let index = action.get(2).map(|i| name_of(i)).unwrap_or_default();
                (!there).then(|| ("42704", format!("index \"{}\" for table \"{shown}\" does not exist", shown_spaces(&index))))
            }
            (Some("ALTER"), _) => {
                let at = if word(1, "COLUMN") { 2 } else { 1 };
                let column = action.get(at).map(|c| name_of(c)).unwrap_or_default();
                let rest = action.get(at + 1..).unwrap_or_default();
                let setting = rest.first().is_some_and(|w| ["SET", "RESET"].iter().any(|k| w.eq_ignore_ascii_case(k)))
                    && rest.get(1).is_some_and(|w| w.starts_with('(') || ["STATISTICS", "STORAGE", "COMPRESSION"].iter().any(|k| w.eq_ignore_ascii_case(k)));
                match database.schema_view(&name) {
                    _ if !setting => Some(("0A000", "ALTER MATERIALIZED VIEW changes only the settings of a column".to_string())),
                    Some(view) if !view.schema().fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&column)) => {
                        Some(("42703", format!("column \"{}\" of relation \"{shown}\" does not exist", shown_spaces(&column))))
                    }
                    Some(view) => of_a_column(&name, view.schema(), &column, rest, false),
                    None => None,
                }
            }
            _ => Some(near(action.first())),
        };
        if let Some(refusal) = refusal {
            return Some(Err(refusal));
        }
    }
    Some(Ok(Meant::Done(TAG)))
}

/// PostgreSQL's refusal of the action of `stmt`, an `ALTER` of a view, a
/// sequence or an index, that such a relation has none of; `None` for an
/// action that one does have.
pub(super) fn not_on_a(noun: &str, name: &str, stmt: &str) -> Option<Failure> {
    let (toks, _) = lock_set::tokens_spanned(crate::core::sql_scan::after_leading_comments(stmt));
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let any = |i: usize, words: &[&str]| words.iter().any(|w| kw(i, w));
    let mut at = match () {
        () if !kw(0, "ALTER") => return None,
        () if kw(1, "MATERIALIZED") => 3,
        () => 2,
    };
    if kw(at, "IF") && kw(at + 1, "EXISTS") {
        at += 2;
    }
    let (_, _, mut at) = lock_set::relation_span_at(&toks, at)?;
    if toks.get(at) == Some(&Tok::Punct('*')) {
        at += 1;
    }
    let next = at + 1;
    let columns = matches!(noun, "materialized view" | "index");
    let action = match () {
        () if kw(at, "ADD") => match any(next, &["CONSTRAINT", "CHECK", "UNIQUE", "PRIMARY", "FOREIGN", "EXCLUDE"]) {
            true => "ADD CONSTRAINT",
            false => "ADD COLUMN",
        },
        () if kw(at, "DROP") => if kw(next, "CONSTRAINT") { "DROP CONSTRAINT" } else { "DROP COLUMN" },
        () if kw(at, "ALTER") => {
            let past = if kw(next, "COLUMN") { next + 2 } else { next + 1 };
            match () {
                () if kw(past, "TYPE") || kw(past, "SET") && kw(past + 1, "DATA") => "ALTER COLUMN ... SET DATA TYPE",
                () if kw(past, "SET") && kw(past + 1, "NOT") => "ALTER COLUMN ... SET NOT NULL",
                () if kw(past, "DROP") && kw(past + 1, "NOT") => "ALTER COLUMN ... DROP NOT NULL",
                () if any(past, &["SET", "DROP"]) && kw(past + 1, "DEFAULT") && noun != "view" => match kw(past, "SET") {
                    true => "ALTER COLUMN ... SET DEFAULT",
                    false => "ALTER COLUMN ... DROP DEFAULT",
                },
                () if kw(past, "DROP") && kw(past + 1, "EXPRESSION") => "ALTER COLUMN ... DROP EXPRESSION",
                () if columns => return None,
                () if kw(past, "SET") && kw(past + 1, "STATISTICS") => "ALTER COLUMN ... SET STATISTICS",
                () if kw(past, "SET") && kw(past + 1, "STORAGE") => "ALTER COLUMN ... SET STORAGE",
                () if kw(past, "SET") && kw(past + 1, "COMPRESSION") => "ALTER COLUMN ... SET COMPRESSION",
                () => return None,
            }
        }
        () if any(at, &["ENABLE", "DISABLE", "FORCE"]) && kw(next, "ROW") || kw(at, "NO") && kw(next, "FORCE") => match () {
            () if kw(at, "ENABLE") => "ENABLE ROW SECURITY",
            () if kw(at, "DISABLE") => "DISABLE ROW SECURITY",
            () if kw(at, "FORCE") => "FORCE ROW SECURITY",
            () => "NO FORCE ROW SECURITY",
        },
        () if any(at, &["ENABLE", "DISABLE"]) && kw(next, "TRIGGER") => match (kw(at, "ENABLE"), kw(next + 1, "ALL"), kw(next + 1, "USER")) {
            (true, true, _) => "ENABLE TRIGGER ALL",
            (true, _, true) => "ENABLE TRIGGER USER",
            (true, ..) => "ENABLE TRIGGER",
            (_, true, _) => "DISABLE TRIGGER ALL",
            (_, _, true) => "DISABLE TRIGGER USER",
            _ => "DISABLE TRIGGER",
        },
        () if kw(at, "INHERIT") => "INHERIT",
        () if kw(at, "NO") && kw(next, "INHERIT") => "NO INHERIT",
        () if kw(at, "REPLICA") => "REPLICA IDENTITY",
        () if kw(at, "VALIDATE") => "VALIDATE CONSTRAINT",
        () if kw(at, "SET") && any(next, &["LOGGED", "UNLOGGED"]) && noun != "sequence" => match kw(next, "LOGGED") {
            true => "SET LOGGED",
            false => "SET UNLOGGED",
        },
        () if columns => return None,
        () if kw(at, "CLUSTER") => "CLUSTER ON",
        () if kw(at, "SET") && kw(next, "TABLESPACE") => "SET TABLESPACE",
        () => return None,
    };
    let kinds = if noun == "index" { "indexes".to_string() } else { format!("{noun}s") };
    Some((
        "42809",
        format!(
            "ALTER action {action} cannot be performed on relation \"{}\" (DETAIL: This operation is not supported for {kinds}.)",
            shown_spaces(name)
        ),
    ))
}

/// `refusal` of the statement `stmt`, in PostgreSQL's words when it is an
/// `ALTER [MATERIALIZED] VIEW` of an action no view has.
pub(super) async fn told_of_a_view(database: &Arc<Database>, state: &SessionState, stmt: &str, refusal: Failure) -> Failure {
    let (toks, _) = lock_set::tokens_spanned(crate::core::sql_scan::after_leading_comments(stmt));
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    if !kw(0, "ALTER") {
        return refusal;
    }
    let mut at = if kw(1, "MATERIALIZED") { 3 } else { 2 };
    if kw(at, "IF") && kw(at + 1, "EXISTS") {
        at += 2;
    }
    let Some((name, ..)) = lock_set::relation_span_at(&toks, at) else { return refusal };
    match views::lookup(database, &name, state.current_tx()).await {
        Ok(Some(view)) => not_on_a(view.kind.noun(), &name, stmt).unwrap_or(refusal),
        _ => refusal,
    }
}
