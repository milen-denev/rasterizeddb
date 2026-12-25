//! What an index is declared with that it is not built from: the columns of
//! its `INCLUDE`, which are read from the row here, and the predicate of a
//! unique one as it was written, where it calls a function, for the key keeps
//! the text it is evaluated by. A dump and `\d` left the first out, and showed
//! the function's body in the place of the second.
//!
//! Kept with the comments, as `comments::Target::IndexForm`: the columns, a
//! [`BETWEEN`] and the predicate. A table made by `LIKE` has none of its own.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::rql::catalog_views::pg_ident;
use crate::core::rql::collations::past;
use crate::core::rql::comments;
use crate::core::rql::domains::name_at;
use crate::core::sql_scan::{contains_ignore_ascii_case, matching_close, split_top_level};

const BETWEEN: char = '\u{1}';

/// What is kept of one index.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Kept {
    pub table: String,
    pub name: String,
    pub included: Vec<String>,
    pub predicate: Option<String>,
}

impl Kept {
    fn read(table: String, name: String, body: &str) -> Kept {
        let (included, predicate) = body.split_once(BETWEEN).unwrap_or((body, ""));
        Kept { table, name, included: names(included), predicate: (!predicate.is_empty()).then(|| predicate.to_string()) }
    }

    /// `definition`, a `CREATE INDEX` or a key's clause, with this in it;
    /// `has` says whether the table still has a column.
    pub(crate) fn applied(&self, definition: &str, has: &dyn Fn(&str) -> bool) -> String {
        let using = definition.find(" USING ").unwrap_or(0);
        let close = definition[using..].find('(').and_then(|open| matching_close(definition, using + open));
        let Some(close) = close else { return definition.to_string() };
        let (list, mut rest) = definition.split_at(close + 1);
        let there: Vec<String> = self.included.iter().filter(|c| has(c)).map(|c| pg_ident(c)).collect();
        let include = if there.is_empty() { String::new() } else { format!(" INCLUDE ({})", there.join(", ")) };
        let mut predicate = String::new();
        if let Some(written) = &self.predicate
            && let Some(at) = crate::core::rql::join::find_keyword(rest, "WHERE", 0)
        {
            rest = rest[..at].trim_end();
            predicate = format!(" WHERE {}", crate::core::sql_scan::in_own_parentheses(written));
        }
        format!("{list}{include}{rest}{predicate}")
    }
}

/// The names in `list`, `a, "B c"`.
fn names(list: &str) -> Vec<String> {
    split_top_level(list, b',').into_iter().filter_map(|item| name_at(item).map(|(name, _)| name)).collect()
}

/// Every one of an index that `tx` sees.
pub(crate) async fn load(database: &Arc<Database>, tx: Option<TxId>) -> Vec<Kept> {
    let stored = comments::forms(database, tx).await.unwrap_or_default();
    stored
        .into_iter()
        .filter_map(|s| match s.target {
            comments::Target::IndexForm { table, name } => Some(Kept::read(table, name, &s.body)),
            _ => None,
        })
        .collect()
}

/// What a statement says of the indexes it makes.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Given {
    table: String,
    forms: Vec<Form>,
    /// The table's indexes before it.
    before: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
struct Form {
    name: Option<String>,
    /// Its keys as written.
    keys: Vec<String>,
    included: Vec<String>,
    /// Of an index, not of a constraint.
    predicate: Option<String>,
}

/// The cheap first test of [`given`]: every statement passes it.
pub(crate) fn may_give(sql: &str) -> bool {
    let text = crate::core::sql_scan::after_leading_comments(sql);
    if past(text, "CREATE").is_none() && past(text, "ALTER").is_none() {
        return false;
    }
    contains_ignore_ascii_case(text, b"include") || contains_ignore_ascii_case(text, b"unique") && contains_ignore_ascii_case(text, b"where")
}

/// What `sql`, as the client wrote it, says of the indexes it is about to
/// make; `None` when there is nothing to keep.
pub(crate) async fn given(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Option<Given> {
    let mut given = given_by(sql)?;
    let calls = |text: &str| {
        !crate::core::rql::functions::outermost_or_nested_calls(text, &|n: &str| database.functions.names.contains_key(n)).is_empty()
    };
    for form in &mut given.forms {
        form.predicate = form.predicate.take().filter(|p| calls(p));
    }
    given.forms.retain(|f| !f.included.is_empty() || f.predicate.is_some());
    if given.forms.is_empty() {
        return None;
    }
    given.before = indexes_of(database, &given.table, tx).await.into_iter().map(|(name, _)| name).collect();
    Some(given)
}

/// The indexes of `table`, each with the names of the columns it is over.
async fn indexes_of(database: &Arc<Database>, table: &str, tx: Option<TxId>) -> Vec<(String, Vec<String>)> {
    let Some(stored) = database.schema_view(table).map(|v| v.schema().name.clone()) else { return Vec::new() };
    let mut out = Vec::new();
    if let Some((columns, indexes, _)) = crate::core::rql::catalog_model::table_parts(database, &stored) {
        for index in indexes {
            let keys = index.keys.iter().filter_map(|k| columns.iter().find(|c| c.attnum == *k)).map(|c| c.name.clone()).collect();
            out.push((index.name, keys));
        }
    }
    let declared = Box::pin(crate::core::rql::declared_indexes::load(database, tx)).await;
    out.extend(declared.into_iter().filter(|d| d.table == stored).map(|d| (d.name, names(&d.items))));
    out
}

fn given_by(sql: &str) -> Option<Given> {
    let text = crate::core::sql_scan::after_leading_comments(sql).trim_end().trim_end_matches(';');
    let there = |t| past(t, "IF").and_then(|t| past(t, "NOT")).and_then(|t| past(t, "EXISTS")).unwrap_or(t);
    let mut given = Given::default();
    if let Some(rest) = past(text, "CREATE") {
        let unique = past(rest, "UNIQUE");
        if let Some(rest) = past(unique.unwrap_or(rest), "INDEX") {
            let mut rest = there(past(rest, "CONCURRENTLY").unwrap_or(rest));
            let mut name = None;
            if past(rest, "ON").is_none() {
                let (own, after) = name_at(rest)?;
                (name, rest) = (Some(own), after);
            }
            let rest = past(rest, "ON")?;
            let (table, rest) = name_at(past(rest, "ONLY").unwrap_or(rest))?;
            given.table = table;
            given.forms.extend(form(name, rest, unique.is_some()));
            return Some(given);
        }
        let mut rest = rest;
        while let Some(after) = ["UNLOGGED", "TEMPORARY", "TEMP", "GLOBAL", "LOCAL"].iter().find_map(|word| past(rest, word)) {
            rest = after;
        }
        let (table, rest) = name_at(there(past(rest, "TABLE")?))?;
        let list = rest.trim_start();
        if !list.starts_with('(') {
            return None;
        }
        let close = matching_close(list, 0)?;
        given.table = table;
        given.forms.extend(split_top_level(&list[1..close], b',').into_iter().filter_map(constraint));
        return Some(given);
    }
    let rest = past(past(text, "ALTER")?, "TABLE")?;
    let rest = past(rest, "IF").and_then(|t| past(t, "EXISTS")).unwrap_or(rest);
    let (table, rest) = name_at(past(rest, "ONLY").unwrap_or(rest))?;
    let rest = rest.trim_start();
    given.table = table;
    let actions = split_top_level(rest.strip_prefix('*').unwrap_or(rest), b',');
    given.forms.extend(actions.into_iter().filter_map(|action| constraint(past(action, "ADD")?)));
    Some(given)
}

/// The form of a table's constraint that has an index.
fn constraint(item: &str) -> Option<Form> {
    let (name, rest) = match past(item, "CONSTRAINT") {
        Some(rest) => name_at(rest).map(|(name, rest)| (Some(name), rest))?,
        None => (None, item),
    };
    let rest = past(rest, "PRIMARY")
        .and_then(|t| past(t, "KEY"))
        .or_else(|| past(rest, "UNIQUE").map(|t| past(t, "NULLS").and_then(|t| past(past(t, "NOT").unwrap_or(t), "DISTINCT")).unwrap_or(t)))
        .or_else(|| past(rest, "EXCLUDE"))?;
    form(name, rest, false)
}

/// The form of the index `name` whose method and list of keys `text` begins
/// with; `with_predicate` for one whose `WHERE` is to be kept.
fn form(name: Option<String>, text: &str, with_predicate: bool) -> Option<Form> {
    let text = match past(text, "USING") {
        Some(rest) => name_at(rest)?.1.trim_start(),
        None => text.trim_start(),
    };
    if !text.starts_with('(') {
        return None;
    }
    let close = matching_close(text, 0)?;
    let keys = split_top_level(&text[1..close], b',').into_iter().map(|k| k.trim().to_string()).collect();
    let mut rest = &text[close + 1..];
    let mut included = Vec::new();
    if let Some(list) = past(rest, "INCLUDE").map(str::trim_start).filter(|list| list.starts_with('(')) {
        let close = matching_close(list, 0)?;
        included = names(&list[1..close]);
        rest = &list[close + 1..];
    }
    let at = if with_predicate { crate::core::rql::join::find_keyword(rest, "WHERE", 0) } else { None };
    let predicate = at.map(|at| rest[at + "WHERE".len()..].trim().to_string());
    Some(Form { name, keys, included, predicate })
}

/// Keeps what a statement that has run gave its indexes.
pub(crate) async fn note(database: &Arc<Database>, given: Given, tx: Option<TxId>) -> Result<(), String> {
    let mut new = indexes_of(database, &given.table, tx).await;
    new.retain(|(name, _)| !given.before.contains(name));
    for form in given.forms {
        let named = |wanted: &String| new.iter().position(|(name, _)| name == wanted);
        let at = match &form.name {
            // (`IF NOT EXISTS` may have made none.)
            Some(name) => named(name),
            None => {
                let keys = names(&form.keys.join(","));
                new.iter().position(|(_, columns)| *columns == keys).or(if new.len() == 1 { Some(0) } else { None })
            }
        };
        let Some(at) = at else { continue };
        let (name, _) = new.swap_remove(at);
        let included: Vec<String> = form.included.iter().map(|c| pg_ident(c)).collect();
        let body = format!("{}{BETWEEN}{}", included.join(", "), form.predicate.unwrap_or_default());
        comments::note(database, comments::Target::IndexForm { table: given.table.clone(), name }, Some(&body), tx).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_a_statement_says_of_its_indexes() {
        let of = |sql: &str| -> Option<String> {
            let given = given_by(sql)?;
            let forms = given.forms.iter().map(|f| {
                format!(
                    "{}[{}]+[{}]{}",
                    f.name.as_deref().unwrap_or("-"),
                    f.keys.join("|"),
                    f.included.join("|"),
                    f.predicate.as_deref().unwrap_or_default()
                )
            });
            Some(format!("{}: {}", given.table, forms.collect::<Vec<_>>().join(" ")))
        };
        for (sql, want) in [
            ("CREATE INDEX i ON public.t USING btree (lower(a), b DESC) INCLUDE (c, \"D d\") WITH (fillfactor = 70)", "t: i[lower(a)|b DESC]+[c|D d]"),
            ("create unique index concurrently if not exists on only t(a) include (b) nulls not distinct where ok(a);", "t: -[a]+[b]ok(a)"),
            ("ALTER TABLE ONLY t ADD CONSTRAINT k PRIMARY KEY (a) INCLUDE (b), ADD c int, ADD UNIQUE NULLS NOT DISTINCT (c) INCLUDE (d)", "t: k[a]+[b] -[c]+[d]"),
            ("CREATE TABLE t (a int, b int, UNIQUE (a) INCLUDE (b), CHECK (a > 0))", "t: -[a]+[b]"),
            ("ALTER TABLE t ADD CONSTRAINT k UNIQUE USING INDEX i", "t: "),
        ] {
            assert_eq!(of(sql).as_deref(), Some(want), "{sql}");
        }
        assert_eq!(of("CREATE TABLE t AS SELECT 1"), None);
    }

    #[test]
    fn a_definition_is_told_with_what_is_kept() {
        let kept = Kept::read("t".into(), "i".into(), "b, \"C c\", gone\u{1}is_ok(a)");
        let has = |c: &str| c != "gone";
        assert_eq!(
            kept.applied("CREATE UNIQUE INDEX i ON public.t USING btree (a) NULLS NOT DISTINCT WHERE (a > 0)", &has),
            "CREATE UNIQUE INDEX i ON public.t USING btree (a) INCLUDE (b, \"C c\") NULLS NOT DISTINCT WHERE is_ok(a)"
        );
        assert_eq!(kept.applied("UNIQUE (a) DEFERRABLE", &has), "UNIQUE (a) INCLUDE (b, \"C c\") DEFERRABLE");
        let kept = Kept::read("t".into(), "i".into(), "b\u{1}");
        assert_eq!(kept.applied("CREATE INDEX i ON public.t USING btree (lower(a)) WHERE (a > 0)", &has), "CREATE INDEX i ON public.t USING btree (lower(a)) INCLUDE (b) WHERE (a > 0)");
    }
}
