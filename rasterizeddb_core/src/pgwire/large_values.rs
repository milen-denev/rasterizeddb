//! Which bound values a statement may leave out of its text
//! (`core::set_aside`): the large `bytea` ones a plain keyed write stores as
//! they are. `INSERT INTO t (k, v) VALUES ($1, $2) [ON CONFLICT (k) DO NOTHING
//! | DO UPDATE SET v = EXCLUDED.v, …]` and `UPDATE t SET v = $1 WHERE k = $2`,
//! over a plain table, where nothing but the column's own encoding reads the
//! value: no key or index over the column, no `CHECK`, generated column,
//! trigger or policy, no encrypted column, and no `RETURNING`.

use std::sync::Arc;

use super::learned_write::{Token, tokens};
use super::{SessionState, trigger_exec};
use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::set_aside::{SetAside, enabled};
use crate::pg_params::{BoundParam, OID_BYTEA, inline_params};

/// Below this a value's text costs little.
const LARGE: usize = 256 * 1024;

fn is_large(p: &BoundParam) -> bool {
    p.oid == OID_BYTEA && p.format == 1 && p.value.as_ref().is_some_and(|v| v.len() >= LARGE)
}

/// Whether [`set_aside`] is worth asking.
pub(super) fn any(params: &[BoundParam]) -> bool {
    params.iter().any(is_large)
}

/// `sql` with its values written in, the large ones as stand-ins that hold
/// for as long as the second part lives, and the parameters as they then
/// are; `None` when the statement has no such value.
pub(super) async fn set_aside(
    database: &rclite::Arc<Database>,
    state: &SessionState,
    sql: &str,
    params: &Arc<[BoundParam]>,
) -> Option<(String, Vec<SetAside>, Arc<[BoundParam]>)> {
    let large = is_large;
    // A peer is sent the statement's text, where a stand-in means nothing.
    if !enabled() || !state.temp_tables.is_empty() || database.replication.is_active() {
        return None;
    }
    let (table, stored) = stored_params(sql)?;
    {
        let view = database.schema_view(&table)?;
        let schema = view.schema();
        if schema.special != Default::default()
            || !schema.checks.is_empty()
            || !schema.generated.is_empty()
            || !schema.json_columns.is_empty()
        {
            return None;
        }
        for (at, _) in params.iter().enumerate().filter(|(_, p)| large(p)) {
            let mut columns = stored.iter().filter(|(n, _)| *n == at + 1);
            let (Some((_, column)), None) = (columns.next(), columns.next()) else { return None };
            let field = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))?;
            let keyed = field.is_unique
                || schema.primary_key.as_ref().is_some_and(|k| k.eq_ignore_ascii_case(column))
                || schema.unique_keys.iter().any(|k| !k.is_deleted && k.columns.iter().any(|c| c.eq_ignore_ascii_case(column)))
                || schema.secondary_indexes.iter().any(|i| !i.is_deleted)
                || schema.foreign_keys.iter().any(|f| f.columns.iter().any(|c| c.eq_ignore_ascii_case(column)));
            if field.db_type != DbType::BYTEA || keyed {
                return None;
            }
        }
    }
    let mut held = Vec::new();
    let mut replaced: Vec<BoundParam> = Vec::with_capacity(params.len());
    for (at, param) in params.iter().enumerate() {
        replaced.push(if large(param) {
            let (guard, stand_in) = SetAside::new(params, at);
            held.push(guard);
            BoundParam { value: Some(stand_in), ..*param }
        } else {
            param.clone()
        });
    }
    let text = inline_params(sql, &replaced).ok()?;
    if crate::core::column_crypto::touches(database, &text)
        || trigger_exec::triggered_write(database, state, &text).await.is_some()
        || (!state.principal.may_administer()
            && !matches!(
                crate::core::rql::policies::context(
                    database,
                    &text,
                    &crate::core::rql::policies::Actor { role: &state.principal.name, superuser: false },
                    state.current_tx(),
                )
                .await,
                Ok(None)
            ))
    {
        return None;
    }
    crate::core::set_aside::USED.fetch_add(held.len() as u64, std::sync::atomic::Ordering::Relaxed);
    Some((text, held, Arc::from(replaced)))
}

/// The table a plain write names, and the parameters it stores as they are,
/// each with its column; `None` for a statement of any other shape.
fn stored_params(sql: &str) -> Option<(String, Vec<(usize, String)>)> {
    // Quoted names are read unquoted: nothing else is quoted in this shape,
    // and a name that does not match a column is refused later.
    if sql.contains('\'') {
        return None;
    }
    let unquoted = sql.replace('"', "");
    let tokens = tokens(&unquoted)?;
    let mut r = Reader { tokens: &tokens, at: 0 };
    let mut stored = Vec::new();
    let table;
    if r.word("INSERT") {
        (r.word("INTO")).then_some(())?;
        table = r.name()?;
        let columns = r.names()?;
        (r.word("VALUES") && r.punct(b'(')).then_some(())?;
        for (i, column) in columns.iter().enumerate() {
            (i == 0 || r.punct(b',')).then_some(())?;
            stored.push((r.param()?, column.clone()));
        }
        r.punct(b')').then_some(())?;
        if r.word("ON") {
            r.word("CONFLICT").then_some(())?;
            if r.peek_punct(b'(') {
                r.names()?;
            }
            r.word("DO").then_some(())?;
            if !r.word("NOTHING") {
                (r.word("UPDATE") && r.word("SET")).then_some(())?;
                loop {
                    let to = r.name()?;
                    (r.punct(b'=') && r.word("EXCLUDED") && r.punct(b'.')).then_some(())?;
                    r.name()?.eq_ignore_ascii_case(&to).then_some(())?;
                    if !r.punct(b',') {
                        break;
                    }
                }
            }
        }
    } else {
        r.word("UPDATE").then_some(())?;
        table = r.name()?;
        r.word("SET").then_some(())?;
        loop {
            let column = r.name()?;
            r.punct(b'=').then_some(())?;
            stored.push((r.param()?, column));
            if !r.punct(b',') {
                break;
            }
        }
        r.word("WHERE").then_some(())?;
        loop {
            r.name()?;
            r.punct(b'=').then_some(())?;
            // Compared, not stored: a large value here is refused by not
            // being the one parameter of one column.
            let compared = r.param()?;
            stored.push((compared, String::new()));
            if !r.word("AND") {
                break;
            }
        }
    }
    r.punct(b';');
    (r.at == tokens.len()).then_some((table, stored))
}

struct Reader<'a> {
    tokens: &'a [Token<'a>],
    at: usize,
}

impl Reader<'_> {
    fn word(&mut self, word: &str) -> bool {
        let is = matches!(self.tokens.get(self.at), Some(Token::Word(w)) if w.eq_ignore_ascii_case(word));
        self.at += is as usize;
        is
    }

    fn peek_punct(&self, c: u8) -> bool {
        self.tokens.get(self.at) == Some(&Token::Punct(c))
    }

    fn punct(&mut self, c: u8) -> bool {
        let is = self.peek_punct(c);
        self.at += is as usize;
        is
    }

    fn name(&mut self) -> Option<String> {
        let Some(Token::Word(w)) = self.tokens.get(self.at) else { return None };
        self.at += 1;
        Some(w.to_string())
    }

    fn names(&mut self) -> Option<Vec<String>> {
        self.punct(b'(').then_some(())?;
        let mut names = vec![self.name()?];
        while self.punct(b',') {
            names.push(self.name()?);
        }
        self.punct(b')').then_some(names)
    }

    fn param(&mut self) -> Option<usize> {
        let Some(Token::Param(n)) = self.tokens.get(self.at) else { return None };
        self.at += 1;
        Some(*n)
    }
}

#[cfg(test)]
mod tests {
    use super::stored_params;

    #[test]
    fn only_a_write_that_hands_its_values_on_unread() {
        let read = |sql: &str| {
            stored_params(sql).map(|(t, s)| (t, s.into_iter().map(|(n, c)| format!("{n}{c}")).collect::<Vec<_>>().join(" ")))
        };
        let plain = Some(("t".to_string(), "1k 2v".to_string()));
        assert_eq!(read("INSERT INTO t (k, v) VALUES ($1, $2)"), plain);
        assert_eq!(read("INSERT INTO t (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v"), plain);
        assert_eq!(read("insert into \"t\" (\"k\", \"v\") values ($1, $2) on conflict do nothing;"), plain);
        assert_eq!(read("UPDATE t SET v = $2 WHERE k = $1"), Some(("t".to_string(), "2v 1".to_string())));
        for other in [
            "INSERT INTO t VALUES ($1, $2)",
            "INSERT INTO t (k, v) VALUES ($1, $2) RETURNING v",
            "INSERT INTO t (k, v) VALUES ($1, $2), ($3, $4)",
            "INSERT INTO t (k, v) VALUES ($1, sha256($2))",
            "INSERT INTO t (k, v) VALUES ($1, $2::text)",
            "INSERT INTO t (k, v) SELECT $1, $2",
            "INSERT INTO t (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET w = EXCLUDED.v",
            "INSERT INTO t (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v WHERE t.v <> EXCLUDED.v",
            "UPDATE t SET v = v + $1 WHERE k = $2",
            "UPDATE t SET v = $1 WHERE k > $2",
            "SELECT $1",
        ] {
            assert_eq!(read(other), None, "{other}");
        }
    }
}
