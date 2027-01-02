//! Indexes accepted without being built: a partial index that is not unique
//! (`CREATE INDEX i ON t (c) WHERE …`) and an index over an expression
//! (`CREATE INDEX i ON t (name, substr(value, 1, 255))`). The engine keeps
//! its own access paths, so neither changes an answer; but they were
//! accepted and then forgotten, so the catalogue did not list them, a second
//! `CREATE INDEX` of the name succeeded, and every schema-diff tool
//! (Liquibase's indexExists, TypeORM, Keycloak's index checker) created them
//! again on each start, or failed to find one to drop.
//!
//! They are rows of [`DECL_TABLE`]: listed by `pg_class`, `pg_index` and
//! `pg_indexes`, their name taken (42P07), and dropped by `DROP INDEX`. They
//! go with their table and with a column they are over, and follow a rename
//! of either ([`after_table_ddl`], [`rename_column`]). A declaration whose
//! table or column is gone is not read, and is deleted before a new table
//! can take it for its own ([`sweep`]).

use rclite::Arc;

use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::mvcc::transaction::TxId;
use crate::core::row::schema::SchemaField;
use crate::core::rql::overloads;

pub const DECL_TABLE: &str = "__rdb_index_decl";

const DECL_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_index_decl (\
     name TEXT NOT NULL, \
     tbl TEXT NOT NULL, \
     items TEXT NOT NULL, \
     predicate TEXT)";

/// One declared index.
#[derive(Debug, Clone, PartialEq)]
pub struct Declared {
    /// Empty as parsed for an index written without one ([`default_name`]).
    pub name: String,
    pub table: String,
    /// The key list as written, without its parentheses.
    pub items: String,
    pub predicate: Option<String>,
    pub if_not_exists: bool,
}

/// A name as PostgreSQL folds it: quoted as written, bare lowercase.
fn folded(word: &str) -> String {
    let w = word.rsplit('.').next().unwrap_or(word).trim();
    match w.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
        Some(q) => q.replace("\"\"", "\""),
        None => w.to_ascii_lowercase(),
    }
}

/// `CREATE INDEX [CONCURRENTLY] [IF NOT EXISTS] name ON [ONLY] t [USING m]
/// (items) [WHERE predicate]` that the engine does not build: `None` for any
/// other statement (a plain-column index is built, `index::ddl`), and for a
/// unique one (a unique partial index is a constraint, `unique_key`).
pub fn parse_create(sql: &str) -> Option<Declared> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    if !crate::core::sql_scan::starts_with_keyword(text, "CREATE") {
        return None;
    }
    let words: Vec<&str> = text.split_whitespace().collect();
    let is = |i: usize, w: &str| words.get(i).is_some_and(|x| x.eq_ignore_ascii_case(w));
    if !(is(0, "CREATE") && is(1, "INDEX")) {
        return None;
    }
    let mut i = 2;
    if is(i, "CONCURRENTLY") {
        i += 1;
    }
    let mut if_not_exists = false;
    if is(i, "IF") && is(i + 1, "NOT") && is(i + 2, "EXISTS") {
        if_not_exists = true;
        i += 3;
    }
    // `CREATE INDEX ON t (…)`: PostgreSQL makes the name up, and so does
    // [`store`]. Not read, it was accepted and listed nowhere.
    let unnamed = is(i, "ON");
    let name = if unnamed { String::new() } else { folded(words.get(i)?) };
    if !unnamed && !is(i + 1, "ON") {
        return None;
    }
    let mut t = if unnamed { i + 1 } else { i + 2 };
    if is(t, "ONLY") {
        t += 1;
    }
    let table = folded(words.get(t)?.split('(').next()?);
    let open = text.find('(')?;
    let close = crate::core::sql_scan::matching_close(text, open)?;
    let items = text[open + 1..close].trim().to_string();
    let rest = text[close + 1..].trim();
    let predicate = match crate::core::rql::join::find_keyword(rest, "WHERE", 0) {
        Some(at) => Some(crate::core::rql::column_default::peel_enclosing_parens(&rest[at + 5..]).to_string()),
        None => None,
    };
    let expression = items.contains('(');
    if predicate.is_none() && !expression {
        return None;
    }
    Some(Declared { name, table, items, predicate, if_not_exists })
}

/// `DROP INDEX [CONCURRENTLY] [IF EXISTS] name [, …] [CASCADE | RESTRICT]`:
/// the names, folded, and whether `IF EXISTS` was written.
pub fn parse_drop(sql: &str) -> Option<(Vec<String>, bool)> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    if !crate::core::sql_scan::starts_with_keyword(text, "DROP") {
        return None;
    }
    let words: Vec<&str> = text.split_whitespace().collect();
    let is = |i: usize, w: &str| words.get(i).is_some_and(|x| x.eq_ignore_ascii_case(w));
    if !(is(0, "DROP") && is(1, "INDEX")) {
        return None;
    }
    let mut i = 2;
    if is(i, "CONCURRENTLY") {
        i += 1;
    }
    let mut if_exists = false;
    if is(i, "IF") && is(i + 1, "EXISTS") {
        if_exists = true;
        i += 2;
    }
    let names: Vec<String> = words[i..]
        .join(" ")
        .split(',')
        .map(|n| n.trim())
        .map(|n| n.trim_end_matches(" CASCADE").trim_end_matches(" RESTRICT").trim_end_matches(" cascade").trim_end_matches(" restrict"))
        .filter(|n| !n.is_empty())
        .map(folded)
        .collect();
    (!names.is_empty()).then_some((names, if_exists))
}

/// `predicate` with the parentheses it lacks at its ends: `(a > 5) AND
/// (b < 3)` and `a IN (1, 2)` were kept without their first and last ones.
fn balanced(predicate: String) -> String {
    use crate::core::sql_scan::{skip_comment, skip_quoted};
    let bytes = predicate.as_bytes();
    let (mut depth, mut lowest) = (0i32, 0i32);
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => depth -= 1,
            _ => {}
        }
        lowest = lowest.min(depth);
        i += 1;
    }
    if (depth, lowest) == (0, 0) {
        return predicate;
    }
    format!("{}{predicate}{}", "(".repeat(-lowest as usize), ")".repeat((depth - lowest) as usize))
}

/// A word of an index's key list or predicate that may name a column: where
/// it is, its name, and whether it is quoted.
struct Word {
    span: std::ops::Range<usize>,
    name: String,
    quoted: bool,
}

impl Word {
    fn is(&self, name: &str) -> bool {
        let name = crate::core::sql_scan::shown_spaces(name);
        let own = crate::core::sql_scan::shown_spaces(&self.name);
        if self.quoted { own == name } else { own.eq_ignore_ascii_case(&name) }
    }
}

/// The names in `text`, those of functions, types and collations left out;
/// `qualifiers` for the ones before a point instead (`t` in `t.a`).
fn words(text: &str, qualifiers: bool) -> Vec<Word> {
    use crate::core::sql_scan::{is_identifier_byte, skip_comment, skip_quoted};
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut before = "";
    let mut i = 0;
    while i < bytes.len() {
        let end = if bytes[i] == b'"' || !is_identifier_byte(bytes[i]) {
            match skip_comment(bytes, i).or_else(|| skip_quoted(bytes, i)) {
                Some(end) if bytes[i] == b'"' => end,
                Some(end) => {
                    before = "";
                    i = end.max(i + 1);
                    continue;
                }
                None => {
                    i += 1;
                    continue;
                }
            }
        } else {
            i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count()
        };
        let word = &text[i..end];
        let next = text[end..].trim_start();
        let type_name = text[..i].trim_end().ends_with("::") || ["COLLATE", "AS"].iter().any(|w| before.eq_ignore_ascii_case(w));
        let qualifier = next.starts_with('.');
        // (`E'…'` is a string, `date '…'` a constant, `1e5` a number.)
        let name = !bytes[i].is_ascii_digit() && !next.starts_with('(') && !next.starts_with('\'');
        if name && !type_name && qualifier == qualifiers {
            let quoted = bytes[i] == b'"';
            let name = if quoted { word.trim_matches('"').replace("\"\"", "\"") } else { word.to_string() };
            out.push(Word { span: i..end, name, quoted });
        }
        before = word;
        i = end;
    }
    out
}

/// `text` with the column `from` called `to`; `None` when it does not name it.
pub(crate) fn with_column(text: &str, from: &str, to: &str) -> Option<String> {
    replaced(text, words(text, false), from, to)
}

fn replaced(text: &str, words: Vec<Word>, from: &str, to: &str) -> Option<String> {
    let mut out = text.to_string();
    let mut found = false;
    for word in words.iter().rev().filter(|w| w.is(from)) {
        out.replace_range(word.span.clone(), &crate::core::rql::catalog_views::pg_ident(to));
        found = true;
    }
    found.then_some(out)
}

impl Declared {
    /// The columns it is over, as far as its text says: a key that is a
    /// column, and those an expression or the predicate reads. `known` are
    /// the columns its table has.
    fn columns(&self, known: &[SchemaField]) -> Vec<String> {
        use crate::core::rql::expr;
        // Names an expression reads as a column that are none.
        const NO_COLUMNS: [&str; 7] = ["ctid", "xmin", "tableoid", "localtime", "localtimestamp", "user", "session_user"];
        // What a column that is gone may have been: an expression is read
        // only over types its operators take.
        const TYPES: [DbType; 6] = [DbType::STRING, DbType::I64, DbType::DATETIME, DbType::DATE, DbType::JSONB, DbType::BOOL];
        let mut out: Vec<String> = Vec::new();
        // A column is a name the text writes, too: `year` of `extract(year
        // FROM at)` and the like are left out by one reading or the other.
        let mut read = |text: String| {
            // (`date '…'`, which the parser reads as a cast alone.)
            let text = crate::core::sql_scan::typed_literals_as_casts(&text).unwrap_or(text);
            let written = words(&text, false);
            // No name is a column to the parser but those it is given. Read
            // as one type a comparison may be a constant (`made > date '…'`
            // over a text), so every type is asked until each name is found.
            for db_type in &TYPES {
                let mut fields: Vec<SchemaField> = known.iter().filter(|f| !f.is_deleted).cloned().collect();
                for word in &written {
                    if !fields.iter().any(|f| word.is(&f.name)) {
                        fields.push(SchemaField::new(word.name.clone(), db_type.clone(), 0, 0, fields.len() as u64, false));
                    }
                }
                let Ok(parsed) = expr::parse(&text, &fields) else { continue };
                for field in expr::columns_of(&parsed) {
                    let name = field.name.trim_matches('"');
                    if !name.is_empty()
                        && name.bytes().all(crate::core::sql_scan::is_identifier_byte)
                        && !name.to_ascii_lowercase().starts_with("current_")
                        && !NO_COLUMNS.iter().any(|w| w.eq_ignore_ascii_case(name))
                        && written.iter().any(|w| w.is(name))
                        && !out.iter().any(|o| o == name)
                    {
                        out.push(name.to_string());
                    }
                }
                if written.iter().all(|w| out.iter().any(|o| w.is(o))) {
                    break;
                }
            }
        };
        let mut keys: Vec<String> = Vec::new();
        for item in crate::core::sql_scan::split_top_level(&self.items, b',') {
            if item.starts_with('(') {
                if let Some(close) = crate::core::sql_scan::matching_close(item, 0) {
                    read(item[..close + 1].to_string());
                }
            } else {
                let first = words(item, false).into_iter().next().filter(|w| w.span.start == 0);
                match first {
                    Some(word) => keys.push(word.name),
                    // `lower(t) text_pattern_ops`: the call.
                    None => {
                        if let Some(close) = item.find('(').and_then(|open| crate::core::sql_scan::matching_close(item, open)) {
                            read(item[..close + 1].to_string());
                        }
                    }
                }
            }
        }
        if let Some(predicate) = &self.predicate {
            read(format!("({predicate})"));
        }
        out.extend(keys);
        out
    }

    /// Whether its table, or a column it is over, is not there.
    fn is_gone(&self, database: &Database) -> bool {
        let Some(view) = database.has_table(&self.table).then(|| database.schema_view(&self.table)).flatten() else {
            return !database.has_table(&self.table);
        };
        let shown = crate::core::sql_scan::shown_spaces;
        self.columns(&view.schema().fields).iter().any(|column| {
            // (`to_jsonb(t)`: the row.)
            !column.eq_ignore_ascii_case(&self.table)
                && !view.schema().fields.iter().any(|f| !f.is_deleted && shown(&f.name).eq_ignore_ascii_case(&shown(column)))
        })
    }
}

/// A future of a known shape: what the DDL hooks below run goes through the
/// statement path that calls them.
type Boxed<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// Whether [`sweep`] has anything to look at for `sql`. Costs a statement
/// that makes nothing its first byte.
pub(crate) fn may_sweep(database: &Database, sql: &str, tx: Option<TxId>) -> bool {
    let head = sql.trim_start();
    matches!(head.as_bytes().first(), Some(b'c' | b'C' | b'a' | b'A'))
        && ["CREATE", "ALTER"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(head, w))
        && database.has_table(DECL_TABLE)
        // A table another block has dropped may still come back.
        && !database.other_block_ddl_open(tx.map(|tx| database.transactions.top_level(tx)))
}

/// Deletes the declarations whose table or column is gone, before `sql` can
/// make a table or a column of that name (`comments::sweep`): one a database
/// has held since a build that did not drop them, or that a path other than
/// the wire's `DROP TABLE` left.
pub(crate) fn sweep<'a>(database: &'a Arc<Database>, sql: &'a str, tx: Option<TxId>) -> Boxed<'a, ()> {
    Box::pin(async move {
        let gone: Vec<Declared> =
            all(database, tx).await.unwrap_or_default().into_iter().filter(|d| d.is_gone(database)).collect();
        if gone.is_empty() {
            return;
        }
        // A follower of a Raft group refuses the statement, and must not
        // write this alone (`comments::delete_gone`).
        #[cfg(feature = "sharding_raft")]
        if crate::core::shard::raft_apply::statement_barrier(sql).await.is_err() {
            return;
        }
        let _ = sql;
        for d in &gone {
            if let Err(e) = delete(database, d, tx).await {
                log::debug!("the record of index {} of a table that is gone was not deleted: {e}", d.name);
            }
        }
    })
}

async fn delete(database: &Arc<Database>, d: &Declared, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    let sql = format!("DELETE FROM {DECL_TABLE} WHERE name = {} AND tbl = {}", quote(&d.name), quote(&d.table));
    run(database, &sql, tx).await.map(|_| ())
}

/// `d` with the calls in it kept as those of the functions they mean now;
/// with `of`, those of that name among these functions. `None` where that
/// changes nothing.
async fn with_calls_kept(
    database: &Arc<Database>,
    d: &Declared,
    of: Option<(&str, &[super::functions::Routine])>,
    tx: Option<TxId>,
) -> Option<Declared> {
    let from = super::views::quote_ident(&d.table);
    let items = overloads::kept_over(database, &d.items, &from, of, tx).await;
    let predicate = match &d.predicate {
        Some(predicate) => overloads::kept_over(database, predicate, &from, of, tx).await,
        None => None,
    };
    if items.is_none() && predicate.is_none() {
        return None;
    }
    let mut kept = d.clone();
    kept.items = items.unwrap_or(kept.items);
    kept.predicate = predicate.or(kept.predicate);
    Some(kept)
}

/// Keeps the calls of `name` in every declared index as those of the one of
/// `found` they mean: another function of the name is about to be made.
pub(crate) async fn pin(database: &Arc<Database>, name: &str, found: &[super::functions::Routine], tx: Option<TxId>) -> Result<(), String> {
    for d in try_load_kept(database, tx).await? {
        if let Some(kept) = with_calls_kept(database, &d, Some((name, found)), tx).await {
            may_keep(database, &kept)?;
            replace(database, &d, &kept, tx).await?;
        }
    }
    Ok(())
}

fn may_keep(database: &Database, d: &Declared) -> Result<(), String> {
    database.may_keep_calls(&d.items)?;
    d.predicate.as_deref().map_or(Ok(()), |predicate| database.may_keep_calls(predicate))
}

/// Writes `new` over `old`.
async fn replace(database: &Arc<Database>, old: &Declared, new: &Declared, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    let sql = format!(
        "UPDATE {DECL_TABLE} SET name = {}, tbl = {}, items = {}, predicate = {} WHERE name = {} AND tbl = {}",
        quote(&new.name),
        quote(&new.table),
        quote(&new.items),
        new.predicate.as_deref().map_or("NULL".to_string(), quote),
        quote(&old.name),
        quote(&old.table),
    );
    run(database, &sql, tx).await.map(|_| ())
}

/// After a table DDL statement ran: the declared indexes of a dropped table
/// and of a dropped column go, a renamed table's follow it.
pub(crate) fn after_table_ddl<'a>(
    database: &'a Arc<Database>,
    tx: Option<TxId>,
    ddl: &'a crate::core::rql::views::TableDdl,
) -> Boxed<'a, Result<(), String>> {
    use crate::core::rql::views::TableDdl;
    Box::pin(async move {
        if matches!(ddl, TableDdl::Create { .. }) || !database.has_table(DECL_TABLE) {
            return Ok(());
        }
        let root = tx.map(|tx| database.transactions.top_level(tx));
        let others = database.other_block_ddl_open(root);
        // A block's dropped table is there until its COMMIT.
        let pending = root.map(|root| database.block_drops_pending(root)).unwrap_or_default();
        for d in all(database, tx).await? {
            let is = |name: &str| d.table.eq_ignore_ascii_case(name);
            match ddl {
                // A dropped parent's partitions are not named by it; a table
                // another block has dropped may still come back.
                TableDdl::Drop { names, .. }
                    if pending.iter().any(|t| is(t)) || (!others || names.iter().any(|n| is(n))) && !database.has_table(&d.table) =>
                {
                    delete(database, &d, tx).await?;
                }
                TableDdl::Alter { name, rename_to: Some(to) } if is(name) && !database.has_table(&d.table) => {
                    let Some(now) = stored_table(database, to) else { continue };
                    let old = d.table.clone();
                    let mut moved = d.clone();
                    // (`t.a`, a column under its table's name.)
                    let own = |text: &str| replaced(text, words(text, true), &old, &now);
                    if let Some(items) = own(&moved.items) {
                        moved.items = items;
                    }
                    if let Some(predicate) = moved.predicate.as_deref().and_then(own) {
                        moved.predicate = Some(predicate);
                    }
                    moved.table = now.clone();
                    replace(database, &d, &moved, tx).await?;
                    // (A column of `regclass` holds its oid.)
                    let oid = |table: &str| crate::core::rql::catalog_model::index_oid(table, &d.name);
                    crate::core::rql::reg_columns::swap(database, "regclass", &[(oid(&old), oid(&now))], tx).await?;
                }
                TableDdl::Alter { name, rename_to: None } if is(name) && database.has_table(&d.table) && d.is_gone(database) => {
                    delete(database, &d, tx).await?;
                }
                _ => {}
            }
        }
        Ok(())
    })
}

/// The declared indexes over column `from` of `table`, once it is called `to`.
pub(crate) fn rename_column<'a>(
    database: &'a Arc<Database>,
    table: &'a str,
    from: &'a str,
    to: &'a str,
    tx: Option<TxId>,
) -> Boxed<'a, Result<(), String>> {
    Box::pin(async move {
        if !database.has_table(DECL_TABLE) {
            return Ok(());
        }
        for d in all(database, tx).await?.into_iter().filter(|d| d.table.eq_ignore_ascii_case(table)) {
            let items = with_column(&d.items, from, to);
            let predicate = d.predicate.as_deref().and_then(|p| with_column(p, from, to));
            if items.is_none() && predicate.is_none() {
                continue;
            }
            let mut renamed = d.clone();
            renamed.items = items.unwrap_or(renamed.items);
            renamed.predicate = predicate.or(renamed.predicate);
            replace(database, &d, &renamed, tx).await?;
        }
        Ok(())
    })
}

/// `ALTER INDEX from RENAME TO to` of the declared index `d`: 42P07 for a
/// name taken.
pub(crate) async fn rename(database: &Arc<Database>, d: &Declared, to: &str, tx: Option<TxId>) -> Result<(), (&'static str, String)> {
    if stored_table(database, to).is_some() || name_taken(database, to, tx).await {
        return Err(("42P07", format!("relation \"{}\" already exists", crate::core::sql_scan::shown_spaces(to))));
    }
    // (`d` is as it is shown.)
    let kept = try_load_kept(database, tx).await.map_err(|e| ("XX000", e))?;
    let d = kept.iter().find(|k| k.name == d.name && k.table == d.table).unwrap_or(d);
    let renamed = Declared { name: to.to_string(), ..d.clone() };
    replace(database, d, &renamed, tx).await.map_err(|e| ("XX000", e))
}

pub(crate) async fn run(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Vec<u8>, String> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let purpose = recognize_query_purpose(sql).ok_or_else(|| format!("could not parse: {sql}"))?;
    let response = match tx {
        Some(tx) => crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, executor::execute_in_txn(purpose, database.clone(), tx)).await,
        None => crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database.clone())).await,
    };
    if response.first() == Some(&3) {
        return Err(String::from_utf8_lossy(&response[1..]).to_string());
    }
    Ok(response)
}

/// The stored name of `name`'s table, case-insensitively when there is no
/// exact match.
fn stored_table(database: &Arc<Database>, name: &str) -> Option<String> {
    let names = database.table_names();
    names.iter().find(|t| *t == name).or_else(|| names.iter().find(|t| t.eq_ignore_ascii_case(name))).cloned()
}

/// The declarations `tx` sees, of tables and columns that still exist.
pub async fn load(database: &Arc<Database>, tx: Option<TxId>) -> Vec<Declared> {
    try_load(database, tx).await.unwrap_or_default()
}

/// [`load`], saying when they could not be read.
pub(crate) async fn try_load(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<Declared>, String> {
    let mut found = try_load_kept(database, tx).await?;
    for d in &mut found {
        if d.items.contains(overloads::OF) {
            d.items = overloads::uncoded(&d.items).into_owned();
        }
        if d.predicate.as_deref().is_some_and(|p| p.contains(overloads::OF)) {
            d.predicate = d.predicate.as_deref().map(|p| overloads::uncoded(p).into_owned());
        }
    }
    Ok(found)
}

/// [`try_load`], each call of one function of several by the name it is kept
/// under (`overloads`).
pub(crate) async fn try_load_kept(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<Declared>, String> {
    let mut found = all(database, tx).await?;
    found.retain(|d| !d.is_gone(database));
    Ok(found)
}

/// Every declaration `tx` sees, its table there or not.
async fn all(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<Declared>, String> {
    if !database.has_table(DECL_TABLE) {
        return Ok(Vec::new());
    }
    let response = run(database, &format!("SELECT name, tbl, items, predicate FROM {DECL_TABLE}"), tx).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let text = |i: usize| {
                row.columns.get(i).and_then(|c| {
                    (c.column_type != crate::core::db_type::DbType::NULL).then(|| String::from_utf8_lossy(c.data.into_slice()).into_owned())
                })
            };
            // Kept to be shown again, so a call of a JavaScript function, and
            // a space in a name, are shown as the client wrote them.
            let shown = |t: String| crate::core::sql_scan::shown_spaces(&super::stored_calls::as_written(&t)).into_owned();
            Some(Declared {
                name: text(0).unwrap_or_default(),
                table: text(1)?,
                items: text(2).map(shown).unwrap_or_default(),
                predicate: text(3).map(shown).map(balanced),
                if_not_exists: false,
            })
        })
        .collect())
}

/// Whether an index of that name exists: a declared one, or one the
/// catalogue lists.
async fn name_taken(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> bool {
    if load(database, tx).await.iter().any(|d| d.name == name) {
        return true;
    }
    match crate::core::rql::catalog_model::index_names(database, tx).await {
        Some(names) => names.iter().any(|n| n == name),
        None => false,
    }
}

/// The name PostgreSQL gives an index written without one: the table, each
/// key's column, function or `expr`, and `idx` (`ji_expr_idx`,
/// `t_lower_b_idx`), a second key of one name numbered (`t_expr_expr1_idx`).
fn default_name(table: &str, items: &str) -> String {
    crate::core::rql::unique_key::name_with_label(&format!("{table}_{}", key_names(items).join("_")), "_idx")
}

/// What each of the keys `items` is called in [`default_name`].
pub(crate) fn key_names(items: &str) -> Vec<String> {
    let mut parts: Vec<String> = Vec::new();
    for item in crate::core::sql_scan::split_top_level(items, b',') {
        let item = item.trim();
        let word: String = match item.strip_prefix('"').and_then(|q| q.split_once('"')) {
            Some((quoted, _)) => quoted.to_string(),
            None => item.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect::<String>().to_lowercase(),
        };
        let word = if word.is_empty() || word == "cast" { "expr".to_string() } else { word };
        let mut unique = word.clone();
        let mut n = 0;
        while parts.contains(&unique) {
            n += 1;
            unique = format!("{word}{n}");
        }
        parts.push(unique);
    }
    parts
}

/// PostgreSQL's refusal of `predicate`, over a row of `table`, where its type
/// is certain and no boolean.
pub(crate) fn not_boolean(database: &Database, table: &str, predicate: &str) -> Option<(&'static str, String)> {
    use crate::core::rql::{assignment, catalog_model, expr};
    let predicate = predicate.trim();
    if expr::is_one_literal(predicate) {
        let text = crate::core::value_codec::unquote_sql(predicate);
        let word = text.trim().to_ascii_lowercase();
        let read = !word.is_empty()
            && (word == "1" || word == "0" || word == "on" || word == "off" || word == "of"
                || ["true", "false", "yes", "no"].iter().any(|w| w.starts_with(&word)));
        return (!read).then(|| ("22P02", format!("invalid input syntax for type boolean: \"{text}\"")));
    }
    let named = |oid: i64| (oid != 16).then(|| catalog_model::format_type(oid, None)).flatten();
    let from = crate::core::rql::views::quote_ident(table);
    let said = match assignment::known_type(database, Some(&from), predicate).filter(|oid| *oid > 0) {
        Some(oid) => named(oid),
        None => {
            // A calculation: what it is read as. (A comparison is read as
            // something else, and is a boolean.)
            let view = database.schema_view(table)?;
            let fields: Vec<SchemaField> = view.schema().fields.iter().filter(|f| !f.is_deleted).cloned().collect();
            let read = expr::parse(predicate, &fields).ok()?;
            let oid = match expr::static_type(&read) {
                DbType::I16 => 21,
                DbType::I32 => 23,
                DbType::I64 => 20,
                DbType::F32 => 700,
                DbType::F64 => 701,
                DbType::DECIMAL => 1700,
                _ => return None,
            };
            named(oid)
        }
    }?;
    Some(("42804", format!("argument of WHERE must be type boolean, not type {said}")))
}

/// Records `declared`. `Ok(false)` for `IF NOT EXISTS` over a name taken;
/// `Err((code, message))`: 42P01 for a table that is not there, 42P07 for a
/// name taken.
pub async fn store(database: &Arc<Database>, declared: &Declared, tx: Option<TxId>) -> Result<bool, (&'static str, String)> {
    use crate::auth::quote;
    let Some(table) = stored_table(database, &declared.table) else {
        return Err(("42P01", format!("relation \"{}\" does not exist", declared.table)));
    };
    let mut name = declared.name.clone();
    if name.is_empty() {
        // `…_idx1`, `…_idx2` past a name taken, as PostgreSQL counts.
        let base = default_name(&table, &declared.items);
        name = base.clone();
        let mut n = 0;
        while name_taken(database, &name, tx).await {
            n += 1;
            name = format!("{base}{n}");
        }
    } else if name_taken(database, &name, tx).await {
        if declared.if_not_exists {
            return Ok(false);
        }
        return Err(("42P07", format!("relation \"{name}\" already exists")));
    }
    let internal = |e: String| ("XX000", e);
    let of_the_table = Declared { table: table.clone(), ..declared.clone() };
    let kept = Box::pin(with_calls_kept(database, &of_the_table, None, tx)).await;
    let declared = kept.as_ref().unwrap_or(declared);
    may_keep(database, declared).map_err(internal)?;
    if !database.has_table(DECL_TABLE) {
        crate::core::rql::user_types::there_now(database, DECL_TABLE, run(database, DECL_TABLE_DDL, None).await).map_err(internal)?;
    }
    let sql = format!(
        "INSERT INTO {DECL_TABLE} (name, tbl, items, predicate) VALUES ({}, {}, {}, {})",
        quote(&name),
        quote(&table),
        quote(&declared.items),
        declared.predicate.as_deref().map_or("NULL".to_string(), quote)
    );
    run(database, &sql, tx).await.map_err(internal)?;
    Ok(true)
}

/// The declared index `name` names: by its spelling, else by the one
/// declared name it matches in any case (a qualified `"public"."IDX_x"`
/// reaches the drop folded, as the engine's own index drop reads it).
pub fn resolve<'a>(declared: &'a [Declared], name: &str) -> Option<&'a Declared> {
    declared.iter().find(|d| d.name == name).or_else(|| {
        let mut matches = declared.iter().filter(|d| d.name.eq_ignore_ascii_case(name));
        let first = matches.next()?;
        matches.next().is_none().then_some(first)
    })
}

/// Drops the declared indexes among `names`; the names it did not hold.
pub async fn drop(database: &Arc<Database>, names: &[String], tx: Option<TxId>) -> Result<Vec<String>, String> {
    use crate::auth::quote;
    let declared = load(database, tx).await;
    let mut others = Vec::new();
    for name in names {
        match resolve(&declared, name) {
            Some(d) => {
                run(database, &format!("DELETE FROM {DECL_TABLE} WHERE name = {}", quote(&d.name)), tx).await?;
            }
            None => others.push(name.clone()),
        }
    }
    Ok(others)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An index written without a name is read, and named as PostgreSQL
    /// names it. Passed over, it was accepted and listed nowhere.
    #[test]
    fn an_index_without_a_name_is_read_and_named() {
        let d = parse_create("CREATE INDEX ON ji ((doc->>'n'))").unwrap();
        assert_eq!((d.name.as_str(), d.table.as_str(), d.items.as_str()), ("", "ji", "(doc->>'n')"));
        assert_eq!(default_name("ji", "(doc->>'n')"), "ji_expr_idx");
        assert_eq!(default_name("t", "lower(b), a, (a + 1), (b || 'x')"), "t_lower_a_expr_expr1_idx");
        assert_eq!(default_name("t", "\"Big\""), "t_Big_idx");
        assert_eq!(parse_create("CREATE INDEX ON ONLY t (a) WHERE b > 0").unwrap().table, "t");
        assert_eq!(parse_create("CREATE INDEX ON t (a, b)"), None);
    }

    /// The columns an index is over, and its text once one is renamed: a
    /// function, a type and a string of the same letters are not the column.
    #[test]
    fn an_index_knows_its_columns_and_follows_a_rename() {
        let d = |items: &str, predicate: Option<&str>| Declared {
            name: "i".into(),
            table: "t".into(),
            items: items.into(),
            predicate: predicate.map(str::to_string),
            if_not_exists: false,
        };
        let columns = |items: &str, predicate: Option<&str>| {
            let mut found = d(items, predicate).columns(&[]);
            found.sort();
            found.dedup();
            found
        };
        assert_eq!(columns("q DESC, lower(t) text_pattern_ops", None), ["q", "t"]);
        assert_eq!(columns("\"Big\"", Some("q > 5")), ["Big", "q"]);
        assert_eq!(columns("(a + b)", None), ["a", "b"]);
        assert_eq!(columns("a", Some("length(b) > 3 AND c IS NOT NULL")), ["a", "b", "c"]);
        assert_eq!(columns("a", Some("made > date '2020-01-01'")), ["a", "made"]);
        assert_eq!(with_column("q DESC, lower(q), q(x), x::q, 'q'", "q", "n").unwrap(), "n DESC, lower(n), q(x), x::q, 'q'");
        assert_eq!(with_column("t.q > 5 AND \"Q\" < 3", "q", "a b").unwrap(), "t.\"a b\" > 5 AND \"Q\" < 3");
        assert_eq!(with_column("x > 5", "q", "n"), None);
        assert!(!columns("a", Some("extract(year FROM made) > 2000 AND kind = 'x'")).iter().any(|c| ["year", "x", "FROM"].contains(&c.as_str())));
        assert_eq!(replaced("t.q > 5", words("t.q > 5", true), "t", "u").unwrap(), "u.q > 5");
    }

    /// Only the parentheses around the whole predicate are left out, and one
    /// kept without its ends is whole again.
    #[test]
    fn a_predicate_keeps_its_parentheses() {
        let predicate = |sql: &str| parse_create(sql).unwrap().predicate.unwrap();
        assert_eq!(predicate("CREATE INDEX i ON t (a) WHERE (a > 5)"), "a > 5");
        assert_eq!(predicate("CREATE INDEX i ON t (a) WHERE (a > 5) AND (b < 3)"), "(a > 5) AND (b < 3)");
        assert_eq!(predicate("CREATE INDEX i ON t (a) WHERE a IN (1, 2)"), "a IN (1, 2)");
        for (kept, whole) in [
            ("a > 5) AND (b < 3", "(a > 5) AND (b < 3)"),
            ("a IN (1, 2", "a IN (1, 2)"),
            ("a OR b) AND c", "(a OR b) AND c"),
            ("a = '(' AND b", "a = '(' AND b"),
        ] {
            assert_eq!(balanced(kept.to_string()), whole);
        }
    }

    #[test]
    fn what_is_declared_and_what_is_built() {
        let d = parse_create("CREATE INDEX \"IDX_job_t\" ON \"job\" (\"timeoutAt\") WHERE \"status\" = 'running'").unwrap();
        assert_eq!((d.name.as_str(), d.table.as_str(), d.items.as_str(), d.predicate.as_deref()), ("IDX_job_t", "job", "\"timeoutAt\"", Some("\"status\" = 'running'")));
        let e = parse_create("CREATE INDEX IF NOT EXISTS ed_ex_sub ON ed_ex (name, substr(value,1,255))").unwrap();
        assert!(e.if_not_exists && e.predicate.is_none() && e.items == "name, substr(value,1,255)");
        assert_eq!(parse_create("CREATE INDEX i ON t (a, b)"), None);
        assert_eq!(parse_create("CREATE UNIQUE INDEX i ON t (a) WHERE b"), None);
        assert_eq!(parse_drop("DROP INDEX IF EXISTS \"A\", b CASCADE"), Some((vec!["A".to_string(), "b".to_string()], true)));
    }
}
