//! A schema change's text with the constants it declares written out as this
//! session reads them.
//!
//! `DEFAULT 'now'`, `CHECK (d >= 'today')` and `DEFAULT '2026-01-01 09:00'`
//! are read once, where the column or the constraint is declared: by the
//! clock and in the zone of its session. A node that makes the change again
//! from the text has a clock of its own, so the statement runs with the
//! constants in it, here as there, and what each node keeps is the same text.

use super::*;
use crate::core::date_input::freeze_words;
use crate::core::db_type::DbType;
use crate::core::rql::executor::{check_in_this_zone, default_in_this_zone, field_kinds};
use crate::core::rql::lexer_alter::parse_column_type;
use crate::core::rql::{column_default, generated};

/// The columns whose names an expression may use, each with its type.
type Kinds = [(String, DbType)];

/// `sql`, a `CREATE TABLE`, `ALTER TABLE` or `CREATE INDEX`, so written;
/// `None` when it has nothing to write out, or is not read.
pub(super) fn resolved(sql: &str, database: &crate::core::database::Database) -> Option<String> {
    use crate::core::statement_clock::{StatementClock, current, on_thread};
    let words = crate::core::date_input::may_say_today(sql);
    if !words && (crate::core::session_zone::current().is_utc() || !sql.contains('\'')) {
        return None;
    }
    let t = sql.trim().trim_end_matches(';').trim_end();
    let read = || create_table(t).or_else(|| alter_table(t, database)).or_else(|| create_index(t, database));
    // The words are not read in a text that is sent on; here they are
    // replaced before it is.
    match current() {
        Some(clock) => on_thread(Some(StatementClock { shipped: false, ..clock }), read),
        None => read(),
    }
}

fn past_words<'a>(text: &'a str, words: &[&str]) -> Option<&'a str> {
    words.iter().try_fold(text, |rest, word| strip_word(rest, word))
}

fn is_constraint(item: &str) -> bool {
    ["CONSTRAINT", "PRIMARY", "UNIQUE", "FOREIGN", "CHECK", "EXCLUDE", "NOT"].iter().any(|k| strip_word(item, k).is_some())
}

/// The name and type a column's definition begins with.
fn column_of(definition: &str) -> Option<(String, DbType)> {
    if is_constraint(definition) {
        return None;
    }
    let (name, rest) = take_identifier(definition)?;
    let words: Vec<&str> = rest.split_whitespace().collect();
    Some((stored_name(name), parse_column_type(&words).ok()?.0))
}

/// `text`, which has expressions over the columns `kinds` in it.
fn expressions(text: &str, kinds: &Kinds) -> String {
    let kind = |name: &str| kinds.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)).map(|(_, t)| t.clone());
    let frozen = freeze_words(text, None, &kind).unwrap_or_else(|| text.to_string());
    // (A generated column is computed in UTC, whoever declares it.)
    if generated::split_clause(text).1.is_some() || crate::core::rql::join::find_keyword(text, "EXPRESSION", 0).is_some() {
        return frozen;
    }
    check_in_this_zone(&frozen, kinds)
}

/// The expression of a `DEFAULT` of a column of type `own`.
fn default(text: &str, own: Option<&DbType>) -> String {
    let frozen = freeze_words(text, own, &|_| None).filter(|e| e.len() <= column_default::MAX_EXPRESSION_LEN);
    default_in_this_zone(frozen.as_deref().unwrap_or(text), own == Some(&DbType::DATETIME))
}

/// A column's definition; `None` when nothing in it changes.
fn column(definition: &str, kinds: &Kinds) -> Option<String> {
    let own = column_of(definition).map(|(_, t)| t);
    let (rest, expression) = column_default::split_clause(definition);
    let said = expressions(&rest, kinds);
    let given = expression.as_deref().map(|e| default(e, own.as_ref()));
    if said == rest && given == expression {
        return None;
    }
    Some(match given {
        Some(given) => format!("{} DEFAULT {given}", said.trim()),
        None => said,
    })
}

fn changed(text: &str, kinds: &Kinds) -> Option<String> {
    Some(expressions(text, kinds)).filter(|said| said != text)
}

fn create_table(t: &str) -> Option<String> {
    let rest = strip_word(t, "CREATE")?;
    let rest = strip_word(strip_word(rest, "LEDGER").unwrap_or(rest), "TABLE")?;
    let rest = past_words(rest, &["IF", "NOT", "EXISTS"]).unwrap_or(rest);
    let list = take_identifier(rest)?.1.trim_start();
    if !list.starts_with('(') {
        return None;
    }
    let close = matching_paren(list.as_bytes(), 0)?;
    let tail = &list[close + 1..];
    // `CREATE TABLE t (a, b) AS …` declares nothing.
    if top_level_keyword(tail, "AS").is_some() {
        return None;
    }
    let items = split_top_commas(&list[1..close]);
    let kinds: Vec<(String, DbType)> = items.iter().filter_map(|item| column_of(item)).collect();
    let mut any = false;
    let items: Vec<String> = items
        .into_iter()
        .map(|item| {
            let new = if is_constraint(item) { changed(item, &kinds) } else { column(item, &kinds) };
            any |= new.is_some();
            new.unwrap_or_else(|| item.to_string())
        })
        .collect();
    any.then(|| format!("{}({}){tail}", &t[..t.len() - list.len()], items.join(", ")))
}

fn alter_table(t: &str, database: &crate::core::database::Database) -> Option<String> {
    let rest = past_words(t, &["ALTER", "TABLE"])?;
    let rest = past_words(rest, &["IF", "EXISTS"]).unwrap_or(rest);
    let rest = strip_word(rest, "ONLY").unwrap_or(rest);
    let (table, actions_text) = take_identifier(rest)?;
    let mut kinds = field_kinds(&database.schema_view(&stored_name(table))?.schema().fields);
    let actions = split_top_commas(actions_text);
    // A column's definition behind `ADD [COLUMN] [IF NOT EXISTS]`, and those
    // words.
    let added = |action: &'_ str| -> Option<(usize, String)> {
        let after = strip_word(action, "ADD")?;
        let after = strip_word(after, "COLUMN").unwrap_or(after);
        let after = past_words(after, &["IF", "NOT", "EXISTS"]).unwrap_or(after);
        (!is_constraint(after)).then(|| (action.len() - after.len(), after.to_string()))
    };
    kinds.extend(actions.iter().filter_map(|action| column_of(&added(action)?.1)));
    let mut any = false;
    let actions: Vec<String> = actions
        .into_iter()
        .map(|action| {
            let new = if let Some((at, definition)) = added(action) {
                column(&definition, &kinds).map(|new| format!("{}{new}", &action[..at]))
            } else if let Some((at, own)) = set_default(action, &kinds) {
                let given = default(&action[at..], own.as_ref());
                (given != action[at..]).then(|| format!("{}{given}", &action[..at]))
            } else if strip_word(action, "ADD").is_some() || strip_word(action, "ALTER").is_some() {
                changed(action, &kinds)
            } else {
                None
            };
            any |= new.is_some();
            new.unwrap_or_else(|| action.to_string())
        })
        .collect();
    any.then(|| format!("{} {}", &t[..t.len() - actions_text.len()], actions.join(", ")))
}

/// Where the expression of an `ALTER [COLUMN] c SET DEFAULT` begins, and the
/// type of `c`.
fn set_default(action: &str, kinds: &Kinds) -> Option<(usize, Option<DbType>)> {
    let after = strip_word(action, "ALTER")?;
    let after = strip_word(after, "COLUMN").unwrap_or(after);
    let (name, rest) = take_identifier(after)?;
    let expression = past_words(rest, &["SET", "DEFAULT"])?;
    let name = stored_name(name);
    let own = kinds.iter().find(|(n, _)| n.eq_ignore_ascii_case(&name)).map(|(_, t)| t.clone());
    Some((action.len() - expression.len(), own))
}

/// The condition of a partial index.
fn create_index(t: &str, database: &crate::core::database::Database) -> Option<String> {
    let rest = strip_word(t, "CREATE")?;
    strip_word(strip_word(rest, "UNIQUE").unwrap_or(rest), "INDEX")?;
    let rest = &t[top_level_keyword(t, "ON")? + "ON".len()..];
    let (table, _) = take_identifier(strip_word(rest, "ONLY").unwrap_or(rest))?;
    let kinds = field_kinds(&database.schema_view(&stored_name(table))?.schema().fields);
    changed(t, &kinds)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::statement_clock::{StatementClock, scope};

    /// Breaks when a constant a schema change declares is left for each node
    /// to read by itself, or when a text that is none is changed.
    #[tokio::test]
    async fn what_is_declared_is_written_out() {
        let db = crate::replication::test_support::in_memory_database().await;
        let zone = crate::core::session_zone::parse("Asia/Tokyo").unwrap().0;
        // 2023-11-14 22:13:20.123456 UTC, the next day in Tokyo. A text that
        // is sent on is resolved all the same.
        let clock = StatementClock { transaction_us: 1_700_000_000_123_456, zone, shipped: true, ..Default::default() };
        scope(clock, async {
            let made = resolved(
                "CREATE TABLE t (a INT, at TIMESTAMPTZ NOT NULL DEFAULT 'now', d DATE DEFAULT 'today', s TEXT DEFAULT 'today', \
                 z TIMESTAMPTZ DEFAULT '2026-01-01 09:00', CHECK (d > 'yesterday' AND s <> 'now'))",
                &db,
            )
            .expect("resolved");
            for said in ["DEFAULT '2023-11-14 22:13:20.123456+00'", "DEFAULT '2023-11-15'", "s TEXT DEFAULT 'today'", "d > '2023-11-14'", "s <> 'now'"] {
                assert!(made.contains(said), "{said}: {made}");
            }
            assert!(!made.contains("09:00'"), "{made}");
            let run = crate::core::rql::lexer_s1::recognize_query_purpose(&made).expect("parses");
            let out = crate::core::rql::executor::execute(run, db.clone()).await;
            assert_ne!(out.first(), Some(&3), "{}", String::from_utf8_lossy(&out[1..]));
            // Resolved once, there is nothing left to do.
            assert_eq!(resolved(&made, &db), None, "{made}");

            for (sql, said) in [
                ("ALTER TABLE t ADD COLUMN IF NOT EXISTS e DATE DEFAULT 'tomorrow', ADD k INT", "ALTER TABLE t ADD COLUMN IF NOT EXISTS e DATE DEFAULT '2023-11-16', ADD k INT"),
                ("ALTER TABLE t ALTER COLUMN d SET DEFAULT 'today'", "ALTER TABLE t ALTER COLUMN d SET DEFAULT '2023-11-15'"),
                ("ALTER TABLE t ADD CONSTRAINT c CHECK (d < 'today')", "ALTER TABLE t ADD CONSTRAINT c CHECK (d < '2023-11-15')"),
                ("CREATE INDEX i ON t (a) WHERE d < 'today'", "CREATE INDEX i ON t (a) WHERE d < '2023-11-15'"),
            ] {
                assert_eq!(resolved(sql, &db).as_deref(), Some(said));
            }
            for sql in ["ALTER TABLE t ALTER COLUMN s SET DEFAULT 'today'", "ALTER TABLE t ADD COLUMN u TEXT DEFAULT 'a, now'", "CREATE TABLE u AS SELECT 'now' AS a"] {
                assert_eq!(resolved(sql, &db), None, "{sql}");
            }
        })
        .await;
    }
}
