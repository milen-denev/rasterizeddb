//! Publications: named sets of tables a logical replication consumer
//! subscribes to (docs/logical-replication.md).
//!
//! `CREATE PUBLICATION name [FOR ALL TABLES | FOR TABLE a, b]`,
//! `ALTER PUBLICATION name ADD | DROP | SET TABLE …`, `ALTER PUBLICATION
//! name RENAME TO …`, `DROP PUBLICATION [IF EXISTS] name, …`. A `WITH (…)`
//! clause is read and not kept: every publication carries inserts, updates
//! and deletes. Row filters and column lists are refused, not ignored.
//!
//! Kept in a catalogue table, one row per publication.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::rql::declared_partitions::{rows, run};
use crate::core::rql::lock_set::{Tok, tokens_spanned};

pub const PUB_TABLE: &str = "__rdb_publications";
const PUB_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_publications (name TEXT PRIMARY KEY, all_tables BOOL, tables TEXT)";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    pub name: String,
    pub all_tables: bool,
    /// Lower-cased table names, sorted; empty under `all_tables`.
    pub tables: Vec<String>,
}

impl Publication {
    pub fn carries(&self, table: &str) -> bool {
        self.all_tables || self.tables.iter().any(|t| t.eq_ignore_ascii_case(table))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableChange {
    Add,
    Drop,
    Set,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Statement {
    Create { name: String, all_tables: bool, tables: Vec<String> },
    AlterTables { name: String, change: TableChange, tables: Vec<String> },
    Rename { name: String, to: String },
    /// `ALTER PUBLICATION … SET (…)` and `OWNER TO`: accepted, nothing kept.
    Nothing { name: String },
    Drop { names: Vec<String>, if_exists: bool },
}

/// Whether `sql` may be a publication statement: its first two words.
pub fn may_be(sql: &str) -> bool {
    let mut words = sql.split_whitespace();
    let (Some(a), Some(b)) = (words.next(), words.next()) else { return false };
    (a.eq_ignore_ascii_case("CREATE") || a.eq_ignore_ascii_case("ALTER") || a.eq_ignore_ascii_case("DROP"))
        && b.eq_ignore_ascii_case("PUBLICATION")
}

struct Words<'a> {
    toks: Vec<Tok<'a>>,
    at: usize,
}

impl<'a> Words<'a> {
    fn keyword(&mut self, word: &str) -> bool {
        match self.toks.get(self.at) {
            Some(Tok::Word { text, quoted: false }) if text.eq_ignore_ascii_case(word) => {
                self.at += 1;
                true
            }
            _ => false,
        }
    }
    fn punct(&mut self, c: char) -> bool {
        match self.toks.get(self.at) {
            Some(Tok::Punct(p)) if *p == c => {
                self.at += 1;
                true
            }
            _ => false,
        }
    }
    fn name(&mut self) -> Option<String> {
        match self.toks.get(self.at) {
            Some(Tok::Word { text, quoted }) => {
                self.at += 1;
                Some(if *quoted { text.to_string() } else { text.to_ascii_lowercase() })
            }
            _ => None,
        }
    }
    fn done(&self) -> bool {
        self.at >= self.toks.len()
    }
    /// Skips a parenthesised group at the cursor.
    fn skip_group(&mut self) -> bool {
        if !self.punct('(') {
            return false;
        }
        let mut depth = 1;
        while depth > 0 {
            match self.toks.get(self.at) {
                Some(Tok::Punct('(')) => depth += 1,
                Some(Tok::Punct(')')) => depth -= 1,
                Some(_) => {}
                None => return false,
            }
            self.at += 1;
        }
        true
    }
    /// `[TABLE] [ONLY] [schema.]name [, …]`, the schema dropped.
    fn tables(&mut self) -> Result<Vec<String>, String> {
        let mut out = Vec::new();
        loop {
            self.keyword("TABLE");
            self.keyword("ONLY");
            let mut name = self.name().ok_or("a table name is expected in the publication's list")?;
            if self.punct('.') {
                name = self.name().ok_or("a table name is expected after the schema")?;
            }
            self.punct('*');
            if matches!(self.toks.get(self.at), Some(Tok::Punct('('))) {
                return Err("a publication's column list is not supported: publish the whole table".into());
            }
            if self.keyword("WHERE") {
                return Err("a publication's row filter is not supported: publish the whole table".into());
            }
            out.push(name.to_ascii_lowercase());
            if !self.punct(',') {
                break;
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }
    fn options(&mut self) -> Result<(), String> {
        if self.keyword("WITH") && !self.skip_group() {
            return Err("WITH is followed by its options in parentheses".into());
        }
        if self.done() { Ok(()) } else { Err("syntax error at the end of the publication statement".into()) }
    }
}

/// Reads a publication statement. `None` when `sql` is not one.
pub fn parse(sql: &str) -> Option<Result<Statement, String>> {
    if !may_be(sql) {
        return None;
    }
    let sql = sql.trim().trim_end_matches(';').trim_end();
    let mut w = Words { toks: tokens_spanned(sql).0, at: 0 };
    Some((|| {
        if w.keyword("CREATE") {
            w.keyword("PUBLICATION");
            let name = w.name().ok_or("a publication name is expected")?;
            let mut all_tables = false;
            let mut tables = Vec::new();
            if w.keyword("FOR") {
                if w.keyword("ALL") {
                    if !w.keyword("TABLES") {
                        return Err("FOR ALL is followed by TABLES".to_string());
                    }
                    all_tables = true;
                } else if w.keyword("TABLES") {
                    return Err("FOR TABLES IN SCHEMA is not supported: use FOR ALL TABLES or name the tables".to_string());
                } else {
                    tables = w.tables()?;
                }
            }
            w.options()?;
            return Ok(Statement::Create { name, all_tables, tables });
        }
        if w.keyword("DROP") {
            w.keyword("PUBLICATION");
            let if_exists = w.keyword("IF") && w.keyword("EXISTS");
            let mut names = Vec::new();
            loop {
                names.push(w.name().ok_or("a publication name is expected")?);
                if !w.punct(',') {
                    break;
                }
            }
            let _ = w.keyword("CASCADE") || w.keyword("RESTRICT");
            if !w.done() {
                return Err("syntax error at the end of DROP PUBLICATION".to_string());
            }
            return Ok(Statement::Drop { names, if_exists });
        }
        w.keyword("ALTER");
        w.keyword("PUBLICATION");
        let name = w.name().ok_or("a publication name is expected")?;
        if w.keyword("RENAME") {
            if !w.keyword("TO") {
                return Err("RENAME is followed by TO".to_string());
            }
            let to = w.name().ok_or("a publication name is expected after RENAME TO")?;
            return if w.done() { Ok(Statement::Rename { name, to }) } else { Err("syntax error after the new name".to_string()) };
        }
        if w.keyword("OWNER") {
            return Ok(Statement::Nothing { name });
        }
        let change = if w.keyword("ADD") {
            TableChange::Add
        } else if w.keyword("DROP") {
            TableChange::Drop
        } else if w.keyword("SET") {
            if matches!(w.toks.get(w.at), Some(Tok::Punct('('))) {
                return if w.skip_group() && w.done() {
                    Ok(Statement::Nothing { name })
                } else {
                    Err("syntax error in the publication's options".to_string())
                };
            }
            TableChange::Set
        } else {
            return Err("ALTER PUBLICATION is followed by ADD, DROP, SET, RENAME TO or OWNER TO".to_string());
        };
        if w.keyword("TABLES") {
            return Err("TABLES IN SCHEMA is not supported: name the tables".to_string());
        }
        let tables = w.tables()?;
        if !w.done() {
            return Err("syntax error at the end of the publication's table list".to_string());
        }
        Ok(Statement::AlterTables { name, change, tables })
    })())
}

fn decode(row: Vec<String>) -> Publication {
    let mut cells = row.into_iter();
    let name = cells.next().unwrap_or_default();
    let all_tables = cells.next().is_some_and(|c| c.as_bytes().first().is_some_and(|b| *b != 0 && *b != b'f' && *b != b'0'));
    let tables = cells.next().unwrap_or_default().split(',').filter(|t| !t.is_empty()).map(str::to_string).collect();
    Publication { name, all_tables, tables }
}

/// Every publication of the database, by name.
pub async fn load(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<Publication>, String> {
    if !database.has_table(PUB_TABLE) {
        return Ok(Vec::new());
    }
    let mut all: Vec<Publication> = rows(database, &format!("SELECT name, all_tables, tables FROM {PUB_TABLE}"), tx)
        .await?
        .into_iter()
        .map(decode)
        .collect();
    all.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(all)
}

async fn store(database: &Arc<Database>, p: &Publication, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    run(database, &format!("DELETE FROM {PUB_TABLE} WHERE name = {}", quote(&p.name)), tx).await?;
    run(
        database,
        &format!(
            "INSERT INTO {PUB_TABLE} (name, all_tables, tables) VALUES ({}, {}, {})",
            quote(&p.name),
            if p.all_tables { "TRUE" } else { "FALSE" },
            quote(&p.tables.join(","))
        ),
        tx,
    )
    .await?;
    Ok(())
}

/// Runs a publication statement; its command tag. An error is `(SQLSTATE,
/// message)`.
pub async fn apply(database: &Arc<Database>, statement: Statement, tx: Option<TxId>) -> Result<&'static str, (&'static str, String)> {
    use crate::auth::quote;
    let internal = |e: String| ("XX000", e);
    if !database.has_table(PUB_TABLE) {
        if let Statement::Drop { if_exists: true, .. } = statement {
            return Ok("DROP PUBLICATION");
        }
        crate::core::rql::user_types::there_now(database, PUB_TABLE, run(database, PUB_TABLE_DDL, None).await).map_err(internal)?;
    }
    let existing = load(database, tx).await.map_err(internal)?;
    let find = |name: &str| existing.iter().find(|p| p.name == name).cloned();
    let missing = |name: &str| ("42704", format!("publication \"{name}\" does not exist"));
    let known = |tables: &[String]| match tables.iter().find(|t| !database.has_table(t)) {
        Some(t) => Err(("42P01", format!("relation \"{t}\" does not exist"))),
        None => Ok(()),
    };
    match statement {
        Statement::Create { name, all_tables, tables } => {
            if find(&name).is_some() {
                return Err(("42710", format!("publication \"{name}\" already exists")));
            }
            known(&tables)?;
            store(database, &Publication { name, all_tables, tables }, tx).await.map_err(internal)?;
            Ok("CREATE PUBLICATION")
        }
        Statement::AlterTables { name, change, tables } => {
            let mut p = find(&name).ok_or_else(|| missing(&name))?;
            if p.all_tables {
                return Err((
                    "55000",
                    format!("publication \"{name}\" is defined as FOR ALL TABLES: tables cannot be added to or dropped from it"),
                ));
            }
            match change {
                TableChange::Add => {
                    known(&tables)?;
                    if let Some(t) = tables.iter().find(|t| p.tables.contains(t)) {
                        return Err(("42710", format!("relation \"{t}\" is already member of publication \"{name}\"")));
                    }
                    p.tables.extend(tables);
                }
                TableChange::Drop => {
                    if let Some(t) = tables.iter().find(|t| !p.tables.contains(t)) {
                        return Err(("42704", format!("relation \"{t}\" is not part of the publication")));
                    }
                    p.tables.retain(|t| !tables.contains(t));
                }
                TableChange::Set => {
                    known(&tables)?;
                    p.tables = tables;
                }
            }
            p.tables.sort();
            p.tables.dedup();
            store(database, &p, tx).await.map_err(internal)?;
            Ok("ALTER PUBLICATION")
        }
        Statement::Rename { name, to } => {
            let mut p = find(&name).ok_or_else(|| missing(&name))?;
            if find(&to).is_some() {
                return Err(("42710", format!("publication \"{to}\" already exists")));
            }
            run(database, &format!("DELETE FROM {PUB_TABLE} WHERE name = {}", quote(&name)), tx).await.map_err(internal)?;
            p.name = to;
            store(database, &p, tx).await.map_err(internal)?;
            Ok("ALTER PUBLICATION")
        }
        Statement::Nothing { name } => {
            find(&name).ok_or_else(|| missing(&name))?;
            Ok("ALTER PUBLICATION")
        }
        Statement::Drop { names, if_exists } => {
            for name in &names {
                if find(name).is_none() {
                    if if_exists {
                        continue;
                    }
                    return Err(missing(name));
                }
                run(database, &format!("DELETE FROM {PUB_TABLE} WHERE name = {}", quote(name)), tx).await.map_err(internal)?;
            }
            Ok("DROP PUBLICATION")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(sql: &str) -> Statement {
        parse(sql).expect("a publication statement").expect("parses")
    }

    #[test]
    fn statements_are_read() {
        assert_eq!(ok("CREATE PUBLICATION p"), Statement::Create { name: "p".into(), all_tables: false, tables: vec![] });
        assert_eq!(
            ok("create publication dbz_publication for all tables with (publish = 'insert, update')"),
            Statement::Create { name: "dbz_publication".into(), all_tables: true, tables: vec![] }
        );
        assert_eq!(
            ok("CREATE PUBLICATION p FOR TABLE public.Orders, ONLY items, TABLE \"Odd\";"),
            Statement::Create { name: "p".into(), all_tables: false, tables: vec!["items".into(), "odd".into(), "orders".into()] }
        );
        assert_eq!(
            ok("ALTER PUBLICATION p ADD TABLE a, b"),
            Statement::AlterTables { name: "p".into(), change: TableChange::Add, tables: vec!["a".into(), "b".into()] }
        );
        assert_eq!(
            ok("ALTER PUBLICATION p SET TABLE a"),
            Statement::AlterTables { name: "p".into(), change: TableChange::Set, tables: vec!["a".into()] }
        );
        assert_eq!(ok("ALTER PUBLICATION p SET (publish = 'insert')"), Statement::Nothing { name: "p".into() });
        assert_eq!(ok("ALTER PUBLICATION p RENAME TO q"), Statement::Rename { name: "p".into(), to: "q".into() });
        assert_eq!(
            ok("DROP PUBLICATION IF EXISTS p, q CASCADE"),
            Statement::Drop { names: vec!["p".into(), "q".into()], if_exists: true }
        );
    }

    #[test]
    fn what_is_not_kept_is_refused() {
        assert!(parse("CREATE PUBLICATION p FOR TABLE t (a, b)").unwrap().is_err());
        assert!(parse("CREATE PUBLICATION p FOR TABLE t WHERE (a > 1)").unwrap().is_err());
        assert!(parse("CREATE PUBLICATION p FOR TABLES IN SCHEMA public").unwrap().is_err());
        assert!(parse("CREATE TABLE publication (a int)").is_none());
        assert!(parse("SELECT 1").is_none());
    }
}
