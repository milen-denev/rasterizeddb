//! `CHECK (…) NOT ENFORCED` and `FOREIGN KEY … NOT ENFORCED` (PostgreSQL 18):
//! constraints that are declared, listed and dumped, and hold no row to
//! anything.
//!
//! Kept with the comments, as `comments::Target::Unenforced`: the definition
//! `pg_get_constraintdef` prints, with its [`MARK`]. A partition has those of
//! its parent, told from the parent's rows ([`load`]).

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::rql::collations::past;
use crate::core::rql::comments;
use crate::core::rql::domains::name_at;
use crate::core::rql::join::find_keyword;
use crate::core::sql_scan::{is_identifier_byte, matching_close, split_top_level};

/// What the definition of such a constraint ends with.
pub(crate) const MARK: &str = " NOT ENFORCED";

/// One such constraint.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Kept {
    pub name: String,
    pub definition: String,
    /// A partition's, of its parent.
    pub inherited: bool,
}

impl Kept {
    /// Its definition without the mark.
    pub(crate) fn body(&self) -> &str {
        self.definition.strip_suffix(MARK).unwrap_or(&self.definition)
    }

    pub(crate) fn is_check(&self) -> bool {
        self.definition.starts_with("CHECK ")
    }

    /// The table a foreign key refers to.
    pub(crate) fn parent(&self) -> Option<String> {
        let at = find_keyword(&self.definition, "REFERENCES", 0).filter(|_| !self.is_check())?;
        Some(name_at(self.definition.get(at + "REFERENCES ".len()..)?)?.0)
    }

    /// Whether it is over the column `column` of its table.
    pub(crate) fn reads(&self, column: &str) -> bool {
        let own = if self.is_check() { self.body() } else { self.body().split(" REFERENCES ").next().unwrap_or_default() };
        !crate::core::rql::check::columns_read(own, &[column.to_string()]).is_empty()
    }
}

/// Every one that `tx` sees, with its table.
pub(crate) async fn load(database: &Arc<Database>, tx: Option<TxId>) -> Vec<(String, Kept)> {
    let stored = comments::forms(database, tx).await.unwrap_or_default();
    let mut all: Vec<(String, Kept)> = stored
        .into_iter()
        .filter_map(|s| match s.target {
            comments::Target::Unenforced { table, name } => Some((table, Kept { name, definition: s.body, inherited: false })),
            _ => None,
        })
        .collect();
    let mut tables: Vec<String> = all.iter().map(|(table, _)| table.clone()).collect();
    tables.sort_unstable();
    tables.dedup();
    for parent in tables {
        let partitions = partitions_of(database, &parent, tx).await;
        if partitions.is_empty() {
            continue;
        }
        let own: Vec<Kept> = all.iter().filter(|(table, _)| *table == parent).map(|(_, kept)| kept.clone()).collect();
        for partition in partitions {
            for kept in &own {
                // (It may have been one of its own when it was attached.)
                match all.iter_mut().find(|(table, k)| *table == partition && k.name == kept.name) {
                    Some((_, k)) => k.inherited = true,
                    None => all.push((partition.clone(), Kept { inherited: true, ..kept.clone() })),
                }
            }
        }
    }
    all
}

/// What the table `child`, with the constraints `own` of any kind (name and
/// definition), lacks to be a partition of `parent`, if it does: PostgreSQL
/// asks for each check, enforced or not. (A foreign key it adds.)
pub(crate) async fn not_attachable(
    database: &Arc<Database>,
    parent: &str,
    child: &str,
    own: &[(String, String)],
    tx: Option<TxId>,
) -> Option<(&'static str, String)> {
    let mut all = load(database, tx).await;
    all.retain(|(table, kept)| table == parent && kept.is_check() || table == child);
    let says = |definition: &str| {
        let plain = [MARK, " NOT VALID"].iter().find_map(|mark| definition.strip_suffix(mark)).unwrap_or(definition);
        plain.chars().filter(|c| !c.is_whitespace()).collect::<String>()
    };
    for (_, kept) in all.iter().filter(|(table, _)| table == parent) {
        let theirs = own.iter().find(|(name, _)| *name == kept.name).map(|(_, definition)| definition);
        let theirs = theirs.or_else(|| all.iter().find(|(table, k)| table == child && k.name == kept.name).map(|(_, k)| &k.definition));
        match theirs {
            None => return Some(("42804", format!("child table is missing constraint \"{}\"", kept.name))),
            Some(theirs) if says(theirs) != says(&kept.definition) => {
                return Some(("42804", format!("child table \"{child}\" has different definition for check constraint \"{}\"", kept.name)));
            }
            _ => {}
        }
    }
    None
}

/// The partitions of `table`, by their stored names.
pub(crate) async fn partitions_of(database: &Arc<Database>, table: &str, tx: Option<TxId>) -> Vec<String> {
    let names = Box::pin(crate::core::rql::declared_partitions::partition_names(database, table, tx)).await.unwrap_or_default();
    names.into_iter().map(|name| database.schema_view(&name).map(|v| v.schema().name.clone()).unwrap_or(name)).collect()
}

/// Those of `table`.
pub(crate) async fn of_table(database: &Arc<Database>, table: &str, tx: Option<TxId>) -> Vec<Kept> {
    load(database, tx).await.into_iter().filter(|(of, _)| of == table).map(|(_, kept)| kept).collect()
}

/// A statement without the constraints it marks, and those.
#[derive(Debug, PartialEq)]
pub(crate) struct Taken {
    /// `ALTER TABLE …` up to the table's name, which each is added with.
    pub head: String,
    pub table: String,
    /// `CREATE TABLE IF NOT EXISTS`.
    pub unless_there: bool,
    pub statement: Option<String>,
    pub adds: Vec<Add>,
}

#[derive(Debug, PartialEq)]
pub(crate) struct Add {
    /// `[CONSTRAINT name] CHECK (…)` or `… FOREIGN KEY (…) REFERENCES …`.
    pub constraint: String,
    /// The column it is declared with by `ADD COLUMN IF NOT EXISTS`.
    pub unless: Option<String>,
}

fn unless_there(text: &str) -> Option<&str> {
    past(text, "IF").and_then(|t| past(t, "NOT")).and_then(|t| past(t, "EXISTS"))
}

/// Where `item` says `NOT <word>` outside its parentheses.
fn marked(item: &str, word: &str) -> Option<std::ops::Range<usize>> {
    let mut from = 0;
    loop {
        let at = find_keyword(item, word, from)?;
        from = at + word.len();
        let before = item[..at].trim_end();
        let Some(not) = before.len().checked_sub(3) else { continue };
        let apart = not.checked_sub(1).is_none_or(|p| !is_identifier_byte(before.as_bytes()[p]));
        if apart && before.get(not..).is_some_and(|w| w.eq_ignore_ascii_case("NOT")) {
            return Some(not..from);
        }
    }
}

/// `item`, a table's constraint, without its marks; `None` for a column.
fn of_a_table(item: &str) -> Option<String> {
    let rest = match past(item, "CONSTRAINT") {
        Some(rest) => name_at(rest)?.1,
        None => item,
    };
    if past(rest, "CHECK").is_none() && past(rest, "FOREIGN").is_none() {
        return None;
    }
    let mut text = item.trim().to_string();
    for word in ["ENFORCED", "VALID"] {
        if let Some(at) = marked(&text, word) {
            text = format!("{} {}", text[..at.start].trim_end(), text[at.end..].trim_start()).trim_end().to_string();
        }
    }
    Some(text)
}

/// A column's definition without the constraints it marks, each as the
/// table's; `None` where a mark follows no constraint that takes it.
fn of_a_column(definition: &str) -> Option<(String, Vec<String>)> {
    let mut definition = definition.trim().to_string();
    let (_, after) = name_at(&definition)?;
    let column = definition[..definition.len() - after.len()].trim().to_string();
    let mut out: Vec<String> = Vec::new();
    while let Some(mark) = marked(&definition, "ENFORCED") {
        let last = |word: &str| {
            let (mut found, mut from) = (None, 0);
            while let Some(at) = find_keyword(&definition, word, from).filter(|at| *at < mark.start) {
                (found, from) = (Some(at), at + word.len());
            }
            found
        };
        let (check, references) = (last("CHECK"), last("REFERENCES"));
        let start = check.max(references)?;
        // (Its name, when it is the constraint's own.)
        let named = last("CONSTRAINT").filter(|at| {
            *at < start && name_at(&definition[at + "CONSTRAINT".len()..start]).is_some_and(|(_, rest)| rest.trim().is_empty())
        });
        let lead = named.map_or("", |at| &definition[at..start]);
        let own = definition[start..mark.start].trim_end();
        out.push(match check == Some(start) {
            true => format!("{lead}{own}"),
            false => format!("{lead}FOREIGN KEY ({column}) {own}"),
        });
        // (`DEFERRABLE INITIALLY DEFERRED`, the key's too.)
        let mut after = definition[mark.end..].trim_start();
        while let Some(rest) = past(after, "DEFERRABLE")
            .or_else(|| past(past(after, "NOT")?, "DEFERRABLE"))
            .or_else(|| past(after, "INITIALLY").and_then(|t| past(t, "DEFERRED").or_else(|| past(t, "IMMEDIATE"))))
            .filter(|_| check != Some(start))
        {
            if let Some(added) = out.last_mut() {
                added.push_str(&format!(" {}", after[..after.len() - rest.len()].trim()));
            }
            after = rest.trim_start();
        }
        let rest = format!("{} {after}", definition[..named.unwrap_or(start)].trim_end());
        definition = rest.trim_end().to_string();
    }
    Some((definition, out))
}

/// What `text`, a `CREATE TABLE` or an `ALTER TABLE`, comes to without the
/// constraints it marks; `None` where it marks none, or one that takes no mark.
pub(crate) fn taken(text: &str) -> Option<Taken> {
    if let Some(rest) = past(text, "CREATE") {
        let rest = past(past(rest, "UNLOGGED").unwrap_or(rest), "TABLE")?;
        let there = unless_there(rest);
        let rest = there.unwrap_or(rest);
        let (table, after) = name_at(rest)?;
        let head = format!("ALTER TABLE {}", rest[..rest.len() - after.len()].trim());
        let list = after.trim_start();
        if !list.starts_with('(') {
            return None;
        }
        let close = matching_close(list, 0)?;
        let (mut kept, mut adds) = (Vec::new(), Vec::new());
        for item in split_top_level(&list[1..close], b',') {
            if marked(item, "ENFORCED").is_none() {
                kept.push(item.trim().to_string());
            } else if let Some(constraint) = of_a_table(item) {
                adds.push(Add { constraint, unless: None });
            } else {
                let (definition, own) = of_a_column(item)?;
                kept.push(definition);
                adds.extend(own.into_iter().map(|constraint| Add { constraint, unless: None }));
            }
        }
        let statement = format!("{}({}){}", &text[..text.len() - list.len()], kept.join(", "), &list[close + 1..]);
        return (!adds.is_empty()).then_some(Taken { head, table, unless_there: there.is_some(), statement: Some(statement), adds });
    }
    let (head, table, actions) = actions(text)?;
    let (mut kept, mut adds) = (Vec::new(), Vec::new());
    for action in actions {
        let Some(added) = past(action, "ADD").filter(|_| marked(action, "ENFORCED").is_some()) else {
            kept.push(action.trim().to_string());
            continue;
        };
        if let Some(constraint) = of_a_table(added) {
            adds.push(Add { constraint, unless: None });
            continue;
        }
        let body = past(added, "COLUMN").unwrap_or(added);
        let there = unless_there(body);
        let (definition, own) = of_a_column(there.unwrap_or(body))?;
        let unless = there.and_then(name_at).map(|(column, _)| column);
        kept.push(format!("ADD COLUMN {}{definition}", if there.is_some() { "IF NOT EXISTS " } else { "" }));
        adds.extend(own.into_iter().map(|constraint| Add { constraint, unless: unless.clone() }));
    }
    let statement = (!kept.is_empty()).then(|| format!("{head} {}", kept.join(", ")));
    (!adds.is_empty()).then_some(Taken { head, table, unless_there: false, statement, adds })
}

/// An `ALTER TABLE` up to its table's name, the name and the actions.
pub(crate) fn actions(text: &str) -> Option<(String, String, Vec<&str>)> {
    let rest = past(past(text, "ALTER")?, "TABLE")?;
    let rest = past(rest, "IF").and_then(|t| past(t, "EXISTS")).unwrap_or(rest);
    let (table, rest) = name_at(past(rest, "ONLY").unwrap_or(rest))?;
    let head = text[..text.len() - rest.len()].trim_end().to_string();
    let rest = rest.trim_start();
    Some((head, table, split_top_level(rest.strip_prefix('*').unwrap_or(rest), b',')))
}

/// `definition`, of a foreign key, once the table it refers to, `from`, is
/// called `to`; `None` for any other.
pub(crate) fn with_parent(definition: &str, from: &str, to: &str) -> Option<String> {
    let at = find_keyword(definition, "REFERENCES", 0).filter(|_| !definition.starts_with("CHECK "))? + "REFERENCES ".len();
    let (parent, rest) = name_at(definition.get(at..)?)?;
    (parent == from).then(|| format!("{}{}{rest}", &definition[..at], crate::core::rql::catalog_views::pg_ident(to)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_marked_constraint_is_taken_out_of_its_statement() {
        let of = |sql: &str| {
            taken(sql).map(|t| {
                let adds: Vec<&str> = t.adds.iter().map(|a| a.constraint.as_str()).collect();
                format!("{} / {} / {}", t.statement.as_deref().unwrap_or("-"), t.head, adds.join(" & "))
            })
        };
        for (sql, want) in [
            (
                "CREATE TABLE public.t (a int CHECK (a > 0) NOT ENFORCED DEFAULT 1, \"B b\" int CONSTRAINT f REFERENCES p(id) ON DELETE CASCADE not enforced, CHECK (a > 1)) WITH (fillfactor = 70)",
                "CREATE TABLE public.t (a int DEFAULT 1, \"B b\" int, CHECK (a > 1)) WITH (fillfactor = 70) / ALTER TABLE public.t / CHECK (a > 0) & CONSTRAINT f FOREIGN KEY (\"B b\") REFERENCES p(id) ON DELETE CASCADE",
            ),
            (
                "CREATE TABLE t (CONSTRAINT k CHECK (a > 0) NOT ENFORCED, a int CHECK (a < 9), FOREIGN KEY (a) REFERENCES p NOT ENFORCED DEFERRABLE)",
                "CREATE TABLE t (a int CHECK (a < 9)) / ALTER TABLE t / CONSTRAINT k CHECK (a > 0) & FOREIGN KEY (a) REFERENCES p DEFERRABLE",
            ),
            (
                "ALTER TABLE ONLY t ADD CONSTRAINT k CHECK (a > 0) NOT VALID NOT ENFORCED, ADD c int CHECK (c > 0) NOT ENFORCED",
                "ALTER TABLE ONLY t ADD COLUMN c int / ALTER TABLE ONLY t / CONSTRAINT k CHECK (a > 0) & CHECK (c > 0)",
            ),
            ("ALTER TABLE t ADD CHECK (a > 0) NOT ENFORCED", "- / ALTER TABLE t / CHECK (a > 0)"),
            (
                "ALTER TABLE t ADD c int REFERENCES p NOT ENFORCED DEFERRABLE INITIALLY DEFERRED UNIQUE",
                "ALTER TABLE t ADD COLUMN c int UNIQUE / ALTER TABLE t / FOREIGN KEY (c) REFERENCES p DEFERRABLE INITIALLY DEFERRED",
            ),
        ] {
            assert_eq!(of(sql).as_deref(), Some(want), "{sql}");
        }
        for sql in [
            "CREATE TABLE t (a int NOT ENFORCED)",
            "CREATE TABLE t (a int CHECK (a > 0), enforced bool)",
            "CREATE TABLE t AS SELECT 1 WHERE NOT enforced",
            "ALTER TABLE t ADD CHECK (NOT enforced)",
        ] {
            assert_eq!(of(sql), None, "{sql}");
        }
    }

    #[test]
    fn what_a_kept_constraint_is_over() {
        let kept = |definition: &str| Kept { name: "k".to_string(), definition: definition.to_string(), inherited: false };
        assert!(kept("CHECK ((a > b)) NOT ENFORCED").reads("b"));
        let key = kept("FOREIGN KEY (a) REFERENCES p(id) NOT ENFORCED");
        assert!(key.reads("a") && !key.reads("id") && !key.is_check());
        assert_eq!(key.parent().as_deref(), Some("p"));
        assert_eq!(kept("CHECK ((a > b)) NOT ENFORCED").parent(), None);
        assert_eq!(key.body(), "FOREIGN KEY (a) REFERENCES p(id)");
        assert_eq!(with_parent(&key.definition, "p", "P 2").as_deref(), Some("FOREIGN KEY (a) REFERENCES \"P 2\"(id) NOT ENFORCED"));
        assert_eq!(with_parent(&key.definition, "a", "b"), None);
    }
}
