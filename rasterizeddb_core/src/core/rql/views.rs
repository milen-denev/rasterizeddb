//! Views and materialized views.
//!
//! # Storage
//!
//! A view is a row of the per-database system table [`VIEW_TABLE`]: its name,
//! kind, query text (as the statement wrote it, after comments are stripped
//! and unquoted names folded), the names of its columns, and the relations
//! its query names. The row is written and deleted with ordinary SQL in the
//! statement's transaction, as the role catalogue is (`auth`), so a `CREATE
//! VIEW` or `DROP VIEW` inside a block is undone by its `ROLLBACK` and is
//! invisible to other sessions until it commits.
//!
//! # Reading
//!
//! A view is expanded where it is read: each reference in a `FROM`, `JOIN` or
//! `USING` list becomes the derived table `(<query>) AS <name>`, recursively,
//! before anything else plans the statement ([`expand`]). Every pass after
//! that already knows derived tables, so a view works wherever a subquery in
//! `FROM` does. A view is never stored expanded: replacing an inner view
//! changes every view built on it, as PostgreSQL's do.
//!
//! [`ViewRegistry`] keeps the names of every view this process has seen, a
//! superset of those any snapshot can see, so a statement that names none of
//! them costs a few substring checks and no read.
//!
//! # Materialized views
//!
//! A materialized view is a real table under its own name, filled by its
//! query (`CREATE TABLE … AS`), plus its row here. Reads go to the table.
//! Writes to it are refused (42809) except by `REFRESH MATERIALIZED VIEW`.
//!
//! A session's `CREATE TEMP VIEW` is no row of the table: it is held in memory
//! (`rql::temp_views`), and known here by the name the engine gave it.

use std::sync::atomic::{AtomicU64, Ordering};

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::rql::lock_set::RelationRef;
use crate::core::rql::view_settings::{CheckOption, ViewOptions, ViewSettings};

pub mod columns;

/// The system table views are kept in. The `__` prefix keeps it out of the
/// catalogue relations a client lists (`catalog_views::is_internal`).
pub const VIEW_TABLE: &str = "__rdb_views";

const VIEW_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_views (name TEXT PRIMARY KEY, kind TEXT NOT NULL, \
     definition TEXT NOT NULL, columns TEXT NOT NULL, deps TEXT NOT NULL)";

/// The `kind` of a view `WITH (security_invoker = true)`. A version that does
/// not know it reads its first letter, a view's.
const INVOKER: &str = "vi";

/// How deep views may be nested in one another before expansion stops: a
/// cycle (which `CREATE` refuses, but a rename could make) ends here rather
/// than looping.
const MAX_DEPTH: usize = 32;

/// What a name in the registry is of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Known {
    View,
    /// A materialized view, which has a table under its own name.
    WithRows,
    /// A view once, whose name a table has taken since.
    Table,
}

/// The view names a database's statements are checked for.
#[derive(Default)]
pub struct ViewRegistry {
    /// A dropped view's name stays, for the snapshots that still see it.
    names: dashmap::DashMap<String, Known>,
    /// When the names were last read from the catalogue table, in
    /// milliseconds since the Unix epoch; 0 before the first read.
    loaded_at: AtomicU64,
    /// What the stores of the continuous rollups hold (`rollups::reading`).
    pub rollups: crate::core::rql::rollups::Known,
    /// The sessions' temporary views.
    pub(crate) temporary: std::sync::Arc<crate::core::rql::temp_views::TemporaryViews>,
}

/// How long the names read from the catalogue table are trusted. A view this
/// process creates is noted at once (`store`); one that arrives otherwise (a
/// replicated row from another node) is seen within this long.
const RELOAD_AFTER_MS: u64 = 2_000;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

impl Database {
    /// Whether `name` is a view's: one known to this process whose name no
    /// table has taken since. (A table made in a block that is undone gives
    /// the name back.)
    pub(crate) fn names_a_view(&self, name: &str) -> bool {
        let taken = self.views.names.get(name).is_some_and(|known| *known == Known::Table);
        self.views.contains(name) && !(taken && (self.has_table(name) || self.is_partitioned(name)))
    }
}

impl ViewRegistry {
    /// Whether a view of that name is known to this process.
    pub(crate) fn contains(&self, name: &str) -> bool {
        self.names.contains_key(name) || self.temporary.holds(name)
    }

    fn note(&self, name: &str, known: Known) {
        self.names.insert(name.to_string(), known);
    }

    /// Notes that a table takes the name `name` (`Database::claim_name`).
    pub(crate) fn taken_by_a_table(&self, name: &str) {
        if let Some(mut known) = self.names.get_mut(name)
            && *known == Known::View
        {
            *known = Known::Table;
        }
    }

    /// Whether `sql` may name a view: one of the names appears in it.
    fn mentioned_in(&self, sql: &str) -> bool {
        self.temporary.mentioned_in(sql) || self.names
            .iter()
            .any(|entry| crate::core::sql_scan::contains_ignore_ascii_case(sql, entry.key().as_bytes()))
    }
}

/// A view or a materialized view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewKind {
    View,
    Materialized,
    /// A materialized view kept current by the engine (`rql::rollups`): read
    /// as a view is, and to everyone else a materialized one.
    Rollup,
}

impl ViewKind {
    fn code(self) -> &'static str {
        match self {
            ViewKind::View => "v",
            ViewKind::Materialized => "m",
            ViewKind::Rollup => "c",
        }
    }

    fn from_code(code: &str) -> Self {
        match code.as_bytes().first() {
            Some(b'm') => ViewKind::Materialized,
            Some(b'c') => ViewKind::Rollup,
            _ => ViewKind::View,
        }
    }

    fn known(self) -> Known {
        match self {
            ViewKind::View => Known::View,
            ViewKind::Materialized | ViewKind::Rollup => Known::WithRows,
        }
    }

    /// The word PostgreSQL's messages use.
    pub fn noun(self) -> &'static str {
        match self {
            ViewKind::View => "view",
            ViewKind::Materialized | ViewKind::Rollup => "materialized view",
        }
    }

    /// Whether a statement for a `said` view is for one of this kind.
    pub fn is(self, said: ViewKind) -> bool {
        (self == ViewKind::View) == (said == ViewKind::View)
    }
}

/// A stored view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewDef {
    pub name: String,
    pub kind: ViewKind,
    /// The query, as stored: a column list given at `CREATE` is already
    /// applied by an outer select over it.
    pub definition: String,
    pub columns: Vec<String>,
    /// The relations the query names (views among them), lowercased.
    pub deps: Vec<String>,
    /// What a [`ViewKind::Rollup`] keeps and how it is read.
    pub rollup: Option<Box<crate::core::rql::rollups::Rollup>>,
    /// `WITH (security_invoker = true)`: what it reads is read with its
    /// reader's rights and policies, not its owner's.
    pub invoker: bool,
    /// Its other options, and its columns' defaults.
    pub settings: ViewSettings,
}

/// A view statement, parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ViewStatement {
    Create {
        name: String,
        columns: Option<Vec<String>>,
        query: String,
        or_replace: bool,
        kind: ViewKind,
        if_not_exists: bool,
        /// `WITH NO DATA` on a materialized view: created empty.
        with_data: bool,
        /// How often a [`ViewKind::Rollup`] is refreshed, when it was said.
        every: Option<String>,
        /// `WITH (security_invoker = true)`.
        invoker: bool,
        /// The other options, `WITH CHECK OPTION` among them.
        settings: ViewSettings,
    },
    /// `ALTER [MATERIALIZED] VIEW v RENAME [COLUMN] a TO b`.
    RenameColumn { view: String, from: String, to: String, if_exists: bool, materialized: bool },
    /// `ALTER VIEW v SET (security_invoker = …)`, or `RESET`.
    Options { name: String, if_exists: bool, options: ViewOptions },
    /// `ALTER VIEW v ALTER [COLUMN] c SET DEFAULT …`, or `DROP DEFAULT`.
    ColumnDefault { view: String, column: String, value: Option<String>, if_exists: bool },
    Drop {
        names: Vec<String>,
        kind: ViewKind,
        if_exists: bool,
        cascade: bool,
    },
    Refresh {
        name: String,
        with_data: bool,
    },
    Rename {
        from: String,
        to: String,
        kind: ViewKind,
        if_exists: bool,
    },
}

/// A view statement's refusal: its SQLSTATE and message.
pub type Refusal = (&'static str, String);

fn refusal(code: &'static str, message: impl Into<String>) -> Refusal {
    (code, message.into())
}

/// A double-quoted identifier, so the name reads back exactly, case and all.
pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Reads keywords and names off the front of a statement.
struct Cursor<'a> {
    text: &'a str,
    at: usize,
}

impl<'a> Cursor<'a> {
    fn new(text: &'a str) -> Self {
        Cursor { text, at: 0 }
    }

    fn rest(&self) -> &'a str {
        &self.text[self.at..]
    }

    fn skip_ws(&mut self) {
        let rest = self.rest();
        self.at += rest.len() - rest.trim_start().len();
    }

    fn eat(&mut self, word: &str) -> bool {
        self.skip_ws();
        let rest = self.rest().as_bytes();
        let fits = rest.len() >= word.len() && rest[..word.len()].eq_ignore_ascii_case(word.as_bytes());
        let bounded = rest.get(word.len()).is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'));
        if fits && bounded {
            self.at += word.len();
            true
        } else {
            false
        }
    }

    fn eat_all(&mut self, words: &[&str]) -> bool {
        let saved = self.at;
        if words.iter().all(|w| self.eat(w)) {
            true
        } else {
            self.at = saved;
            false
        }
    }

    /// One identifier: `"quoted"` (its `""` read as `"`) or a bare word,
    /// folded as [`crate::core::sql_scan::fold_unquoted_identifiers`] folds
    /// it: `CREATE VIEW Mv` made a view no query found, and a table's DDL was
    /// asked about under a name the table is not kept by.
    fn identifier(&mut self) -> Option<String> {
        let bytes = self.rest().as_bytes();
        if bytes.first() == Some(&b'"') {
            let end = crate::core::sql_scan::quoted_end(bytes, 0, b'"');
            if end < 2 || bytes.get(end - 1) != Some(&b'"') {
                return None;
            }
            let name = self.rest()[1..end - 1].replace("\"\"", "\"");
            self.at += end;
            return Some(name);
        }
        let len = bytes
            .iter()
            .position(|b| !(b.is_ascii_alphanumeric() || *b == b'_' || *b == b'$' || *b >= 0x80))
            .unwrap_or(bytes.len());
        if len == 0 || bytes[0].is_ascii_digit() {
            return None;
        }
        let name = self.rest()[..len].to_ascii_lowercase();
        self.at += len;
        Some(name)
    }

    /// A possibly qualified name: its last segment, unquoted.
    fn name(&mut self) -> Option<String> {
        self.skip_ws();
        let mut name = self.identifier()?;
        while self.rest().starts_with('.') {
            self.at += 1;
            name = self.identifier()?;
        }
        (!name.is_empty()).then_some(name)
    }

    fn punct(&mut self, c: char) -> bool {
        self.skip_ws();
        if self.rest().starts_with(c) {
            self.at += c.len_utf8();
            true
        } else {
            false
        }
    }
}

/// Parses `CREATE [OR REPLACE] [MATERIALIZED] VIEW …`, `DROP [MATERIALIZED]
/// VIEW …`, `REFRESH MATERIALIZED VIEW …` and `ALTER [MATERIALIZED] VIEW …
/// RENAME TO …`; `None` for any other statement.
pub fn parse_view_statement(sql: &str) -> Option<Result<ViewStatement, Refusal>> {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    let mut c = Cursor::new(sql);
    if c.eat("CREATE") {
        let or_replace = c.eat_all(&["OR", "REPLACE"]);
        let scoped = |c: &mut Cursor<'_>, word: &str| c.eat_all(&["LOCAL", word]) || c.eat_all(&["GLOBAL", word]);
        let temporary =
            c.eat("TEMP") || c.eat("TEMPORARY") || scoped(&mut c, "TEMP") || scoped(&mut c, "TEMPORARY");
        let unlogged = c.eat("UNLOGGED");
        let recursive = c.eat("RECURSIVE");
        let materialized = c.eat("MATERIALIZED");
        if !c.eat("VIEW") {
            return None;
        }
        if unlogged {
            return Some(Err(match materialized {
                true => refusal("0A000", "materialized views cannot be unlogged"),
                false => refusal("42601", "views cannot be unlogged because they do not have storage"),
            }));
        }
        return Some(parse_create(c, or_replace, temporary, recursive, materialized));
    }
    if c.eat("DROP") {
        let materialized = c.eat("MATERIALIZED");
        if !c.eat("VIEW") {
            return None;
        }
        let kind = if materialized { ViewKind::Materialized } else { ViewKind::View };
        let if_exists = c.eat_all(&["IF", "EXISTS"]);
        let mut names = Vec::new();
        loop {
            let Some(name) = c.name() else {
                return Some(Err(refusal("42601", "syntax error in DROP VIEW: expected a view name")));
            };
            names.push(name);
            if !c.punct(',') {
                break;
            }
        }
        let cascade = c.eat("CASCADE");
        if !cascade {
            c.eat("RESTRICT");
        }
        c.skip_ws();
        if !c.rest().is_empty() {
            return Some(Err(refusal("42601", format!("syntax error at or near \"{}\"", c.rest()))));
        }
        return Some(Ok(ViewStatement::Drop { names, kind, if_exists, cascade }));
    }
    if c.eat("REFRESH") {
        if !c.eat_all(&["MATERIALIZED", "VIEW"]) {
            return None;
        }
        if c.eat("CONCURRENTLY") {
            return Some(Err(refusal(
                "0A000",
                "REFRESH MATERIALIZED VIEW CONCURRENTLY is not supported; REFRESH without it replaces the rows \
                 atomically",
            )));
        }
        let Some(name) = c.name() else {
            return Some(Err(refusal("42601", "syntax error in REFRESH MATERIALIZED VIEW: expected a name")));
        };
        let with_data = if c.eat_all(&["WITH", "NO", "DATA"]) {
            false
        } else {
            c.eat_all(&["WITH", "DATA"]);
            true
        };
        c.skip_ws();
        if !c.rest().is_empty() {
            return Some(Err(refusal("42601", format!("syntax error at or near \"{}\"", c.rest()))));
        }
        return Some(Ok(ViewStatement::Refresh { name, with_data }));
    }
    if c.eat("ALTER") {
        let materialized = c.eat("MATERIALIZED");
        if !c.eat("VIEW") {
            return None;
        }
        let kind = if materialized { ViewKind::Materialized } else { ViewKind::View };
        let if_exists = c.eat_all(&["IF", "EXISTS"]);
        let Some(from) = c.name() else {
            return Some(Err(refusal("42601", "syntax error in ALTER VIEW: expected a view name")));
        };
        if c.eat_all(&["RENAME", "TO"]) {
            let Some(to) = c.name() else {
                return Some(Err(refusal("42601", "syntax error in ALTER VIEW: expected the new name")));
            };
            return Some(Ok(ViewStatement::Rename { from, to, kind, if_exists }));
        }
        if c.eat("RENAME") {
            let verb = if materialized { "ALTER MATERIALIZED VIEW" } else { "ALTER VIEW" };
            return Some(renamed_view_column(&mut c, verb, from, if_exists));
        }
        let sets = kind == ViewKind::View && c.eat("SET");
        if sets || kind == ViewKind::View && c.eat("RESET") {
            c.skip_ws();
            if c.rest().starts_with('(') {
                return Some(view_options(&mut c, "ALTER VIEW", !sets).map(|options| ViewStatement::Options { name: from, if_exists, options }));
            }
        }
        if kind == ViewKind::View && c.eat("ALTER") {
            return Some(view_column_default(&mut c, "ALTER VIEW", from, if_exists));
        }
        return Some(Err(refusal(
            "0A000",
            format!(
                "ALTER {} supports only RENAME TO{} here",
                kind.noun().to_ascii_uppercase(),
                if materialized { " and RENAME COLUMN" } else { ", RENAME COLUMN, ALTER COLUMN … DEFAULT and SET (…) of its options" }
            ),
        )));
    }
    None
}

/// What is left of a view's `ALTER [COLUMN] c SET DEFAULT …` or `DROP
/// DEFAULT` after the second `ALTER`.
fn view_column_default(c: &mut Cursor<'_>, verb: &str, view: String, if_exists: bool) -> Result<ViewStatement, Refusal> {
    c.eat("COLUMN");
    let column = c.name().ok_or_else(|| refusal("42601", format!("syntax error in {verb}: expected a column name")))?;
    let value = if c.eat_all(&["SET", "DEFAULT"]) {
        let value = c.rest().trim();
        if value.is_empty() {
            return Err(refusal("42601", "syntax error at end of input"));
        }
        if crate::core::rql::lock_set::unclosed(value, true).is_some() || crate::core::sql_scan::split_top_level(value, b',').len() > 1 {
            return Err(refusal("0A000", format!("{verb} of a view supports one action at a time here")));
        }
        Some(value.to_string())
    } else if c.eat_all(&["DROP", "DEFAULT"]) {
        c.skip_ws();
        if !c.rest().is_empty() {
            return Err(refusal("0A000", format!("{verb} of a view supports one action at a time here")));
        }
        None
    } else {
        let message = format!("ALTER action ALTER COLUMN cannot be performed on relation \"{view}\" (DETAIL: This operation is not supported for views.)");
        return Err(refusal("42809", message));
    };
    Ok(ViewStatement::ColumnDefault { view, column, value, if_exists })
}

/// What is left of a view's `RENAME [COLUMN] a TO b` after `RENAME`.
fn renamed_view_column(c: &mut Cursor<'_>, verb: &str, view: String, if_exists: bool) -> Result<ViewStatement, Refusal> {
    c.eat("COLUMN");
    let names = c.name().and_then(|from| if c.eat("TO") { Some((from, c.name()?)) } else { None });
    c.skip_ws();
    match names {
        Some((from, to)) if c.rest().is_empty() => Ok(ViewStatement::RenameColumn { view, from, to, if_exists, materialized: verb == "ALTER MATERIALIZED VIEW" }),
        Some(_) => Err(refusal("42601", format!("syntax error at or near \"{}\"", c.rest()))),
        None => Err(refusal("42601", format!("syntax error in {verb}: expected RENAME COLUMN name TO name"))),
    }
}

/// `query`, which shows the columns `shown`, with `names` as the aliases of
/// its own list; `None` where it is anything but one plain `SELECT … FROM …
/// WHERE …`. PostgreSQL writes through such a view and through none over a
/// query in its `FROM`: the dump of one `WITH CHECK OPTION` was refused there.
pub fn named_in_place(query: &str, shown: &[String], names: &[String]) -> Option<String> {
    use super::whole_rows::{Kind, Text};
    const OTHERS: &[&str] =
        &["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "INTO"];
    let text = Text::new(query)?;
    let end = text.t.len();
    if !text.is(0, "SELECT") || text.is_any(1, &["DISTINCT", "ALL"]) || text.find(1, end, OTHERS).is_some() {
        return None;
    }
    let from = text.find(1, end, &["FROM"])?;
    let items = text.split(1, from);
    if items.len() != shown.len() || items.len() != names.len() {
        return None;
    }
    let mut list = Vec::with_capacity(items.len());
    for ((lo, hi), (old, new)) in items.into_iter().zip(shown.iter().zip(names)) {
        if lo >= hi || text.kind(hi - 1) == Some(Kind::Star) {
            return None;
        }
        let (item, alias) = super::lexer_query::split_alias(text.span(lo, hi));
        // (Read otherwise than the query itself was: left whole.)
        let called = alias.unwrap_or_else(|| super::join::pg_column_name(item));
        if !crate::core::sql_scan::shown_capitals(&called).eq_ignore_ascii_case(super::cte::unnumbered(old)) {
            return None;
        }
        list.push(format!("{} AS {}", item.trim(), quote_ident(new)));
    }
    Some(format!("SELECT {} {}", list.join(", "), text.span(from, end)))
}

/// `definition`, a view's query with the columns `shown`, with its columns
/// called `names`: in its own list ([`named_in_place`]), or by an outer select
/// over it, as `CREATE VIEW v (names)` writes one, or the names of the one it
/// has already.
pub fn with_columns_named(definition: &str, shown: &[String], names: &[String]) -> String {
    let written = || -> Option<String> {
        const HEAD: &str = "SELECT __v.";
        if !definition.starts_with(HEAD) || !definition.ends_with(") AS __v") {
            return None;
        }
        let from = crate::core::rql::join::find_keyword(definition, "FROM", 0)?;
        let query = definition[from..].strip_prefix("FROM (")?;
        // (Another query may stand in front of the last ` AS __v`.)
        if crate::core::sql_scan::matching_close(definition, from + 5)? + ") AS __v".len() != definition.len() {
            return None;
        }
        let items = crate::core::sql_scan::split_top_level(&definition["SELECT ".len()..from], b',');
        if items.len() != shown.len() {
            return None;
        }
        let items: Option<Vec<String>> = items
            .iter()
            .zip(shown.iter().zip(names))
            .map(|(item, (old, new))| Some(format!("{} AS {}", item.trim().strip_suffix(&format!(" AS {}", quote_ident(old)))?, quote_ident(new))))
            .collect();
        Some(format!("SELECT {} FROM ({query}", items?.join(", ")))
    };
    written().or_else(|| named_in_place(definition, shown, names)).unwrap_or_else(|| {
        let items: Vec<String> =
            shown.iter().zip(names).map(|(old, new)| format!("__v.{} AS {}", quote_ident(old), quote_ident(new))).collect();
        super::item_names::with_unnamed(format!("SELECT {} FROM ({definition}) AS __v", items.join(", ")))
    })
}

/// `ALTER TABLE v SET (…)` or `RESET (…)` of the options of a view `v`, or
/// `RENAME COLUMN` of one of its columns, which PostgreSQL takes as `ALTER
/// VIEW`'s; `None` for any other statement. Only for a name known to be a
/// view's: a table has options of its own.
pub fn altered_options(sql: &str) -> Option<Result<ViewStatement, Refusal>> {
    let sql = crate::core::sql_scan::after_leading_comments(sql);
    let mut c = Cursor::new(sql.trim().trim_end_matches(';').trim_end());
    if !c.eat_all(&["ALTER", "TABLE"]) {
        return None;
    }
    let if_exists = c.eat_all(&["IF", "EXISTS"]);
    c.eat("ONLY");
    let name = c.name()?;
    if c.eat("RENAME") {
        return Some(renamed_view_column(&mut c, "ALTER TABLE", name, if_exists));
    }
    if c.eat("ALTER") {
        return Some(view_column_default(&mut c, "ALTER TABLE", name, if_exists));
    }
    let sets = c.eat("SET");
    if !sets && !c.eat("RESET") {
        return None;
    }
    c.skip_ws();
    if !c.rest().starts_with('(') {
        return None;
    }
    let options = match view_options(&mut c, "ALTER TABLE", !sets) {
        Ok(options) => options,
        Err(refusal) => return Some(Err(refusal)),
    };
    c.skip_ws();
    if !c.rest().is_empty() {
        return Some(Err(refusal("0A000", "ALTER TABLE of a view supports one SET or RESET of its options here")));
    }
    Some(Ok(ViewStatement::Options { name, if_exists, options }))
}

fn parse_create(
    mut c: Cursor<'_>,
    or_replace: bool,
    temporary: bool,
    recursive: bool,
    materialized: bool,
) -> Result<ViewStatement, Refusal> {
    let mut kind = if materialized { ViewKind::Materialized } else { ViewKind::View };
    if temporary {
        return Err(refusal("0A000", "CREATE TEMPORARY VIEW is not supported here"));
    }
    if recursive && materialized {
        return Err(refusal("42601", "syntax error at or near \"MATERIALIZED\""));
    }
    if materialized && or_replace {
        return Err(refusal("42601", "syntax error at or near \"MATERIALIZED\": OR REPLACE is not allowed here"));
    }
    let if_not_exists = c.eat_all(&["IF", "NOT", "EXISTS"]);
    if if_not_exists && !materialized {
        return Err(refusal("42601", "syntax error at or near \"NOT\": CREATE VIEW has no IF NOT EXISTS"));
    }
    let name = c.name().ok_or_else(|| refusal("42601", "syntax error in CREATE VIEW: expected a name"))?;
    let mut columns = None;
    if c.punct('(') {
        let mut list = Vec::new();
        loop {
            let column = c.name().ok_or_else(|| refusal("42601", "syntax error in the view's column list"))?;
            list.push(column);
            if c.punct(',') {
                continue;
            }
            if c.punct(')') {
                break;
            }
            return Err(refusal("42601", "syntax error in the view's column list"));
        }
        columns = Some(list);
    }
    let mut every = None;
    if materialized && c.eat("WITH") {
        c.skip_ws();
        let open = c.at;
        let close = (c.rest().starts_with('(')).then(|| crate::core::sql_scan::matching_close(c.text, open)).flatten();
        let Some(close) = close else {
            return Err(refusal("42601", "syntax error in CREATE MATERIALIZED VIEW: expected (…) after WITH"));
        };
        if let Some(said) = crate::core::rql::rollups::settings(&c.text[open + 1..close])? {
            (kind, every) = (ViewKind::Rollup, said);
        }
        c.at = close + 1;
    }
    let mut options = ViewOptions::default();
    if c.eat("WITH") {
        if materialized {
            return Err(refusal("0A000", format!("{} options (WITH (…)) are not supported", kind.noun())));
        }
        options = view_options(&mut c, "CREATE VIEW", false)?;
    }
    if c.eat("USING") || c.eat("TABLESPACE") {
        return Err(refusal("0A000", format!("{} storage clauses are not supported", kind.noun())));
    }
    if !c.eat("AS") {
        return Err(refusal("42601", "syntax error in CREATE VIEW: expected AS"));
    }
    if recursive && columns.is_none() {
        return Err(refusal("42601", "syntax error at or near \"AS\""));
    }
    let mut query = c.rest().trim();
    let mut with_data = true;
    if materialized {
        if let Some(rest) = strip_trailing_words(query, &["WITH", "NO", "DATA"]) {
            query = rest;
            with_data = false;
        } else if let Some(rest) = strip_trailing_words(query, &["WITH", "DATA"]) {
            query = rest;
        }
    } else {
        for (words, check) in [
            (&["WITH", "CHECK", "OPTION"][..], CheckOption::Cascaded),
            (&["WITH", "CASCADED", "CHECK", "OPTION"], CheckOption::Cascaded),
            (&["WITH", "LOCAL", "CHECK", "OPTION"], CheckOption::Local),
        ] {
            let Some(rest) = strip_trailing_words(query, words) else { continue };
            query = rest;
            if options.check.replace(Some(check)).is_some() {
                return Err(refusal("22023", "parameter \"check_option\" specified more than once"));
            }
            break;
        }
    }
    // `CREATE RECURSIVE VIEW v (a) AS q` is `WITH RECURSIVE v (a) AS (q)
    // SELECT a FROM v`, under the name the view was written with.
    let recursive_query;
    if let Some(columns) = columns.as_ref().filter(|_| recursive) {
        if options.check.is_some() {
            return Err(refusal("0A000", "WITH CHECK OPTION not supported on recursive views"));
        }
        let list = columns.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", ");
        let own = quote_ident(crate::core::rql::temp_views::shown_name(&name).unwrap_or(&name));
        recursive_query = format!("WITH RECURSIVE {own} ({list}) AS ({query}) SELECT {list} FROM {own}");
        query = &recursive_query;
    }
    let query = query.trim();
    let head = query.trim_start().as_bytes();
    let starts = |w: &str| head.len() >= w.len() && head[..w.len()].eq_ignore_ascii_case(w.as_bytes());
    if crate::core::rql::cte::writes_in_a_with(query) {
        let said = match kind {
            ViewKind::View => "views must not contain data-modifying statements in WITH",
            _ => "materialized views must not use data-modifying statements in WITH",
        };
        return Err(refusal("0A000", said));
    }
    if query.is_empty() || !(starts("SELECT") || starts("WITH") || starts("VALUES") || starts("TABLE") || starts("(")) {
        return Err(refusal("42601", "syntax error in CREATE VIEW: expected a query after AS"));
    }
    if kind == ViewKind::View && starts("SELECT") && super::join::find_keyword(query, "INTO", 0).is_some() {
        return Err(refusal("0A000", "views must not contain SELECT INTO"));
    }
    // A view whose query has its own `WITH` is not read back here (a
    // derived table holding a `WITH` is not): refused at CREATE rather than
    // made and then failing every read. A materialized view runs its query
    // once, which a `WITH` does.
    // One whose definitions can stand in the FROM list is kept in that form.
    let over_derived = match starts("WITH") && kind == ViewKind::View {
        true => Some(crate::core::sql_scan::with_over_derived_tables(query).ok_or_else(|| {
            refusal(
                "0A000",
                "a view whose query begins with this WITH is not supported yet; write the CTE as a derived table in the view's FROM",
            )
        })?),
        false => None,
    };
    let query = over_derived.as_deref().unwrap_or(query);
    let query = crate::core::rql::ctas::table_as_select(query).unwrap_or_else(|| query.to_string());
    let (invoker, mut settings) = (options.invoker.unwrap_or(false), ViewSettings::default().with(&options));
    settings.had_with = over_derived.is_some();
    Ok(ViewStatement::Create { name, columns, query, or_replace, kind, if_not_exists, with_data, every, invoker, settings })
}

/// The options in parentheses after `WITH`, `SET` or `RESET`.
fn view_options(c: &mut Cursor<'_>, verb: &str, names_only: bool) -> Result<ViewOptions, Refusal> {
    c.skip_ws();
    let open = c.at;
    let close = (c.rest().starts_with('(')).then(|| crate::core::sql_scan::matching_close(c.text, open)).flatten();
    let Some(close) = close else {
        return Err(refusal("42601", format!("syntax error in {verb}: expected the options in parentheses")));
    };
    let options = super::view_settings::options(&c.text[open + 1..close], names_only)?;
    c.at = close + 1;
    Ok(options)
}

/// `text` without the trailing whitespace-separated `words`, ignoring case;
/// `None` when it does not end with them.
fn strip_trailing_words<'t>(text: &'t str, words: &[&str]) -> Option<&'t str> {
    let mut rest = text.trim_end();
    for word in words.iter().rev() {
        let at = rest.len().checked_sub(word.len())?;
        if !rest.is_char_boundary(at) || !rest[at..].eq_ignore_ascii_case(word) {
            return None;
        }
        let before = rest[..at].as_bytes().last().copied();
        if before.is_some_and(|b| !b.is_ascii_whitespace()) {
            return None;
        }
        rest = rest[..at].trim_end();
    }
    Some(rest)
}

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------

/// Runs `sql` as transaction `tx` (a block's) or as a statement of its own.
///
/// A statement of its own runs on a task of its own. Run inline it would
/// open and end an owner scope inside the statement that asked (the one
/// reading a view), and that statement's CTE pass then adopted the ended
/// transaction: its temporaries were invisible and it returned no rows.
pub(crate) fn run(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>> {
    // Boxed as `dyn … + Send`: the executor reaches this module again (a
    // describe of a view's query expands it), so the future would otherwise
    // contain itself and its `Send` could not be proven.
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let database = database.clone();
    let sql = sql.to_string();
    Box::pin(async move {
        let purpose = recognize_query_purpose(&sql).ok_or_else(|| format!("could not parse: {sql}"))?;
        let response = match tx {
            Some(tx) => crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, executor::execute_in_txn(purpose, database, tx)).await,
            None => {
                let work = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Statement, purpose, database);
                tokio::spawn(crate::core::statement_clock::as_the_session(work))
                    .await
                    .map_err(|e| format!("the view catalogue statement did not finish: {e}"))?
            }
        };
        if response.first() == Some(&3) {
            return Err(String::from_utf8_lossy(&response[1..]).to_string());
        }
        Ok(response)
    })
}

fn lines(text: &str) -> Vec<String> {
    text.split('\n').filter(|l| !l.is_empty()).map(str::to_string).collect()
}

/// Whether `database` has a view of any kind, a session's temporary one too.
pub(crate) fn has_any(database: &Database) -> bool {
    database.has_table(VIEW_TABLE) || database.views.temporary.any()
}

/// [`load`] of every view, with the temporary ones of every session: what a
/// change of a relation has to look at. They are shown to nobody by it.
pub(crate) async fn load_every(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<ViewDef>, String> {
    let mut all = load(database, None, tx).await?;
    all.extend(database.views.temporary.all(database, tx));
    Ok(all)
}

/// [`load`] of every view the running statement's session is shown: its own
/// temporary ones besides, under their real names.
pub(crate) async fn load_listed(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<ViewDef>, String> {
    let mut all = load(database, None, tx).await?;
    if database.views.temporary.any()
        && let Some(own) = crate::core::rql::own_temporaries::all()
    {
        let names: Vec<String> = own.iter().map(|(_, real)| real.clone()).collect();
        all.extend(database.views.temporary.among(database, &names, tx));
    }
    Ok(all)
}

/// The views `tx` sees whose names are in `names`, or all of them for `None`,
/// which leaves out the temporary ones ([`load_every`], [`load_listed`]).
pub async fn load(
    database: &Arc<Database>,
    names: Option<&[String]>,
    tx: Option<TxId>,
) -> Result<Vec<ViewDef>, String> {
    let temporary = match names {
        Some(names) => database.views.temporary.among(database, names, tx),
        None => Vec::new(),
    };
    if temporary.is_empty() {
        return load_kept(database, names, tx).await;
    }
    let kept: Vec<String> = names.unwrap_or_default().iter().filter(|n| !temporary.iter().any(|v| v.name == **n)).cloned().collect();
    let mut found = load_kept(database, Some(&kept), tx).await?;
    found.extend(temporary);
    Ok(found)
}

/// [`load`] of the catalogue table.
async fn load_kept(
    database: &Arc<Database>,
    names: Option<&[String]>,
    tx: Option<TxId>,
) -> Result<Vec<ViewDef>, String> {
    if !database.has_table(VIEW_TABLE) {
        return Ok(Vec::new());
    }
    let filter = match names {
        Some([]) => return Ok(Vec::new()),
        Some(names) => format!(
            " WHERE name IN ({})",
            names.iter().map(|n| crate::auth::quote(n)).collect::<Vec<_>>().join(", ")
        ),
        None => String::new(),
    };
    let sql = format!("SELECT name, kind, definition, columns, deps FROM {VIEW_TABLE}{filter}");
    let response = crate::core::rql::privileges::as_of_now(database, tx, run(database, &sql, tx)).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let text = |i: usize| -> String {
            row.columns
                .get(i)
                .filter(|c| c.column_type != crate::core::db_type::DbType::NULL)
                .map(|c| String::from_utf8_lossy(c.data.into_slice()).into_owned())
                .unwrap_or_default()
        };
        let code = text(1);
        let rollup = code.strip_prefix('c').and_then(crate::core::rql::rollups::Rollup::decode).map(Box::new);
        // One this version cannot read is its query.
        let kind = match ViewKind::from_code(&code) {
            ViewKind::Rollup if rollup.is_none() => ViewKind::View,
            kind => kind,
        };
        let mut deps = lines(&text(4));
        out.push(ViewDef {
            name: text(0),
            kind,
            invoker: kind == ViewKind::View && code == INVOKER,
            rollup,
            definition: text(2),
            columns: lines(&text(3)),
            settings: ViewSettings::taken_from(&mut deps),
            deps,
        });
    }
    Ok(out)
}

/// The view `name`, as `tx` sees it.
pub async fn lookup(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Option<ViewDef>, String> {
    Ok(load(database, Some(&[name.to_string()]), tx).await?.into_iter().next())
}

/// `sql` with each `pg_get_viewdef(view[, pretty])` written as the text it
/// answers; `Ok(None)` when it calls none. A view is its stored query, as
/// `pg_views.definition` shows it: the query as it was written, where
/// PostgreSQL prints its own layout of it. The view is an oid (`'v'::regclass`
/// has become one by now), a name in quotes, or an expression, which is then
/// compared with every view's oid (`pg_get_viewdef(c.oid) FROM pg_class c`).
/// Anything that is no view is NULL, as in PostgreSQL; a name no relation has
/// is its 42P01.
pub async fn viewdef_calls(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    use crate::core::sql_scan::{is_identifier_byte, matching_close, skip_comment, skip_quoted, split_top_level};
    const WORD: &[u8] = b"pg_get_viewdef";
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, WORD) {
        return Ok(None);
    }
    let bytes = sql.as_bytes();
    // The calls first: the catalogue is read only for a statement with one.
    let mut calls: Vec<(usize, usize)> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let word = bytes.len() >= i + WORD.len()
            && bytes[i..i + WORD.len()].eq_ignore_ascii_case(WORD)
            && (i == 0 || !is_identifier_byte(bytes[i - 1]));
        if word {
            let open = i + WORD.len() + (sql[i + WORD.len()..].len() - sql[i + WORD.len()..].trim_start().len());
            if bytes.get(open) == Some(&b'(')
                && let Some(close) = matching_close(sql, open)
            {
                calls.push((i, close));
                i = close + 1;
                continue;
            }
        }
        i += 1;
    }
    if calls.is_empty() {
        return Ok(None);
    }
    let own = crate::core::rql::own_temporaries::all();
    let mut views = load_listed(database, tx).await.map_err(|e| refusal("XX000", e))?;
    for view in views.iter_mut().filter(|_| own.as_ref().is_some_and(|own| !own.is_empty())) {
        view.definition = crate::core::rql::own_temporaries::as_written_by(&view.definition, own.as_deref().unwrap_or_default());
    }
    let literal = |text: &str| format!("'{}'", crate::core::sql_scan::shown_sql(text).replace('\'', "''"));
    let mut out = String::with_capacity(sql.len() + 64);
    let mut copied = 0usize;
    for (start, close) in calls {
        let open = start + sql[start..close].find('(').unwrap_or(0);
        let args = split_top_level(&sql[open + 1..close], b',');
        let Some(view) = args.first().map(|a| a.trim()).filter(|a| !a.is_empty() && args.len() <= 2) else {
            continue;
        };
        // A schema in front of the call (`pg_catalog.pg_get_viewdef`).
        let before = sql[copied..start].trim_end();
        let call_start = match before.strip_suffix('.') {
            Some(head) if head.to_ascii_lowercase().ends_with("pg_catalog") => copied + head.len() - "pg_catalog".len(),
            _ => start,
        };
        let name_form = view.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')).filter(|v| !v.contains('\''));
        let value = if let Ok(oid) = view.parse::<i64>() {
            views
                .iter()
                .find(|v| crate::core::rql::catalog_model::oid_of(&v.name) == oid)
                .map_or_else(|| "NULL".to_string(), |v| literal(&v.definition))
        } else if let Some(name) = name_form {
            let bare = name.rsplit('.').next().unwrap_or(name).trim();
            let folded = match bare.strip_prefix('"').and_then(|b| b.strip_suffix('"')) {
                Some(quoted) => database.stored_name_of(&quoted.replace("\"\"", "\"")),
                None => bare.to_ascii_lowercase(),
            };
            let folded = match own.as_ref().and_then(|own| own.iter().find(|(name, _)| *name == folded)) {
                Some((_, real)) => real.clone(),
                None => folded,
            };
            match views.iter().find(|v| v.name == folded) {
                Some(v) => literal(&v.definition),
                None if database.schema_view(&folded).is_some() || database.is_partitioned(&folded) => "NULL".to_string(),
                None => return Err(refusal("42P01", format!("relation \"{name}\" does not exist"))),
            }
        } else if views.is_empty() {
            "NULL".to_string()
        } else {
            let arms: String = views
                .iter()
                .map(|v| format!(" WHEN {} THEN {}", crate::core::rql::catalog_model::oid_of(&v.name), literal(&v.definition)))
                .collect();
            format!("CASE {view}{arms} END")
        };
        let alias = if crate::core::sql_scan::whole_select_item(sql, call_start, close + 1) { " AS pg_get_viewdef" } else { "" };
        out.push_str(&sql[copied..call_start]);
        out.push_str(&value);
        out.push_str(alias);
        copied = close + 1;
    }
    if copied == 0 {
        return Ok(None);
    }
    out.push_str(&sql[copied..]);
    Ok(Some(out))
}

/// Every view `tx` sees whose query names `relation`, any session's temporary
/// one too.
pub async fn dependents(database: &Arc<Database>, relation: &str, tx: Option<TxId>) -> Result<Vec<ViewDef>, String> {
    let lower = relation.to_ascii_lowercase();
    Ok(load_every(database, tx).await?.into_iter().filter(|v| v.deps.iter().any(|d| *d == lower)).collect())
}

/// Whether `query` names the column `column` of `table`: by its name, by a
/// `*`, by the whole row, or in a way its text does not tell apart, which
/// counts as naming it. `has` says whether a relation has a column.
///
/// PostgreSQL's views know a column by its number. These are kept as text,
/// and read whatever has the name when they are used.
pub fn names_column(query: &str, table: &str, column: &str, has: &dyn Fn(&str, &str) -> bool) -> bool {
    use crate::core::rql::lock_set::{Tok, column_key, is_kw, label_of, query_around, relation_references, tokens_spanned};
    /// A relation the query reads: the tokens of the query it is read in,
    /// the name its columns go by, its own.
    struct Read {
        within: std::ops::Range<usize>,
        label: String,
        name: String,
    }
    let (toks, spans) = tokens_spanned(query);
    let mut reads: Vec<Read> = Vec::new();
    // The tokens that write a relation's name or its alias.
    let mut writes = vec![false; toks.len()];
    for r in relation_references(query) {
        let Ok(at) = spans.binary_search_by_key(&r.span.start, |s| s.start) else { return true };
        let next = spans.partition_point(|s| s.start < r.span.end);
        let alias = if toks.get(next).is_some_and(|t| is_kw(t, "AS")) { next + 1 } else { next };
        for (i, w) in writes.iter_mut().enumerate() {
            *w |= (at..next).contains(&i) || r.aliased && i == alias;
        }
        reads.push(Read { within: query_around(&toks, at), label: label_of(&toks, next, &r.name), name: r.name });
    }
    if !reads.iter().any(|r| r.name.eq_ignore_ascii_case(table)) {
        return false;
    }
    if toks.iter().any(|t| is_kw(t, "NATURAL")) {
        return true;
    }
    // Of the relations read around token `i` that `wanted` takes, whether
    // the table is among the innermost query's.
    let nearest = |i: usize, wanted: &dyn Fn(&Read) -> bool| -> bool {
        let around: Vec<&Read> = reads.iter().filter(|r| r.within.contains(&i) && wanted(r)).collect();
        let Some(inner) = around.iter().map(|r| r.within.len()).min() else { return false };
        around.iter().any(|r| r.within.len() == inner && r.name.eq_ignore_ascii_case(table))
    };
    // The one a name before a `.` stands for; `(row).column` may be any.
    let qualified = |i: usize| -> bool {
        match i.checked_sub(2).map(|p| &toks[p]) {
            Some(Tok::Word { text, quoted }) => {
                let label = column_key(text, *quoted);
                nearest(i, &|r| r.label.eq_ignore_ascii_case(&label))
            }
            _ => true,
        }
    };
    let labels = columns::labels(query);
    for (i, t) in toks.iter().enumerate() {
        if writes[i] {
            continue;
        }
        let before = i.checked_sub(1).map(|p| &toks[p]);
        let after = toks.get(i + 1);
        let named = match t {
            Tok::Punct('*') if before == Some(&Tok::Punct('.')) => qualified(i),
            // An item of the select list: neither `count(*)` nor a product.
            Tok::Punct('*') => {
                before != Some(&Tok::Punct('('))
                    && after.is_none_or(|a| matches!(a, Tok::Punct(',' | ')')) || is_kw(a, "FROM"))
                    && nearest(i, &|_| true)
            }
            Tok::Word { text, quoted } => {
                let key = column_key(text, *quoted);
                if matches!(after, Some(Tok::Punct('.' | '('))) || before == Some(&Tok::Punct(':')) {
                    false
                } else if before == Some(&Tok::Punct('.')) {
                    key.eq_ignore_ascii_case(column) && qualified(i)
                } else if labels.shown[i] {
                    // `count(*) t`: a name given here, no column and no row.
                    false
                } else {
                    let as_column = key.eq_ignore_ascii_case(column)
                        && !before.is_some_and(|b| is_kw(b, "AS"))
                        && nearest(i, &|r| has(&r.name, column));
                    // `SELECT t FROM t`: the row.
                    as_column || !labels.grouped[i] && nearest(i, &|r| r.label.eq_ignore_ascii_case(&key) && !has(&r.name, &key))
                }
            }
            _ => false,
        };
        if named {
            return true;
        }
    }
    false
}

/// The views that read one of `tables`, each as it reads once their column
/// `from` is named `to` (`columns::rename_in_query`), the changed ones alone;
/// not the view `except`. Refused (0A000) where a query names the column in a
/// way its text does not tell apart. Nothing is stored: [`store`] is called
/// for each once the column has its new name.
pub async fn rename_column(
    database: &Arc<Database>,
    tables: &[&str],
    from: &str,
    to: &str,
    except: Option<&str>,
    tx: Option<TxId>,
) -> Result<Vec<ViewDef>, Refusal> {
    let all = load_every(database, tx).await.map_err(|e| refusal("XX000", e))?;
    let shown = |relation: &str| -> Option<Vec<String>> {
        if let Some(view) = all.iter().find(|v| v.name.eq_ignore_ascii_case(relation)) {
            // (One over a `*` shows what its tables have by now; the one whose
            // column is renamed is written out with those it was made with.)
            let ours = tables.iter().any(|t| t.eq_ignore_ascii_case(relation));
            return (ours || !view.definition.contains('*')).then(|| view.columns.clone());
        }
        let view = database.schema_view(relation)?;
        let mut fields: Vec<_> =
            view.schema().fields.iter().filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name)).collect();
        fields.sort_by_key(|f| f.write_order);
        Some(fields.into_iter().map(|f| f.name.clone()).collect())
    };
    let rename = columns::Rename { tables, from, to, columns: &shown };
    let mut out = Vec::new();
    for view in &all {
        let reads = tables.iter().any(|t| view.deps.contains(&t.to_ascii_lowercase()));
        if !reads || except.is_some_and(|e| view.name.eq_ignore_ascii_case(e)) {
            continue;
        }
        let untold = |_| {
            refusal(
                "0A000",
                format!(
                    "cannot rename column \"{from}\" of table \"{}\": the query of {} \"{}\" names it in a way this cannot follow; drop \
                     the {} first and create it again",
                    tables.first().unwrap_or(&""),
                    view.kind.noun(),
                    view.name,
                    view.kind.noun(),
                ),
            )
        };
        let mut changed = view.clone();
        let mut touched = false;
        if let Some(query) = columns::rename_in_query(&view.definition, &rename).map_err(untold)? {
            changed.definition = query;
            touched = true;
        }
        if let Some(rollup) = changed.rollup.as_mut().filter(|r| tables.iter().any(|t| r.source.eq_ignore_ascii_case(t))) {
            // What it keeps is computed by expressions of its own.
            let (source, alias) = (rollup.source.clone(), rollup.alias.clone());
            let apart = rollup.distinct.iter_mut().flat_map(|d| std::iter::once(&mut d.value).chain(&mut d.filter));
            for expression in rollup.filter.iter_mut().chain(&mut rollup.keys).chain(&mut rollup.partials).chain(apart) {
                if let Some(renamed) = columns::rename_in_expression(expression, &source, &alias, &rename).map_err(untold)? {
                    *expression = renamed;
                    touched = true;
                }
            }
            if rollup.time.eq_ignore_ascii_case(from) {
                rollup.time = to.to_string();
                touched = true;
            }
        }
        if touched {
            out.push(changed);
        }
    }
    Ok(out)
}

/// Whether `name` is one the engine gives a session's temporary relation: a
/// view of it is never written to the catalogue table.
pub(crate) fn is_temporary(name: &str) -> bool {
    crate::core::rql::temp_views::shown_name(name).is_some()
}

/// Writes `view` (a new row, or the one under its name replaced).
pub async fn store(database: &Arc<Database>, view: &ViewDef, replace: bool, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    if is_temporary(&view.name) {
        return database.views.temporary.store(database, view, tx);
    }
    database.may_keep_calls(&view.definition)?;
    if !database.has_table(VIEW_TABLE) {
        // A statement of its own: an empty table outliving a rolled-back
        // block holds nothing.
        crate::core::rql::user_types::there_now(database, VIEW_TABLE, run(database, VIEW_TABLE_DDL, None).await)?;
    }
    let columns = view.columns.join("\n");
    let code = match &view.rollup {
        Some(r) => format!("{}{}", view.kind.code(), r.encode()),
        None if view.invoker => INVOKER.to_string(),
        None => view.kind.code().to_string(),
    };
    let deps = view.deps.iter().cloned().chain(view.settings.lines()).collect::<Vec<_>>().join("\n");
    let sql = if replace {
        format!(
            "UPDATE {VIEW_TABLE} SET kind = {}, definition = {}, columns = {}, deps = {} WHERE name = {}",
            quote(&code),
            quote(&view.definition),
            quote(&columns),
            quote(&deps),
            quote(&view.name)
        )
    } else {
        format!(
            "INSERT INTO {VIEW_TABLE} (name, kind, definition, columns, deps) VALUES ({}, {}, {}, {}, {})",
            quote(&view.name),
            quote(&code),
            quote(&view.definition),
            quote(&columns),
            quote(&deps)
        )
    };
    run(database, &sql, tx).await?;
    database.views.note(&view.name, view.kind.known());
    Ok(())
}

/// Deletes the view `name`'s row.
pub async fn remove(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), String> {
    if is_temporary(name) {
        return database.views.temporary.remove(database, name, tx);
    }
    let sql = format!("DELETE FROM {VIEW_TABLE} WHERE name = {}", crate::auth::quote(name));
    run(database, &sql, tx).await?;
    // The next table of this name is no longer its own.
    if let Some(mut known) = database.views.names.get_mut(name) {
        *known = Known::View;
    }
    // Its triggers go with it.
    if super::triggers::may_have_triggers(database, name).await {
        super::triggers::remove_table(database, name, tx).await?;
    }
    Ok(())
}

/// Renames the view `from` to `to`, and points every view that names it at
/// the new name.
pub async fn rename(database: &Arc<Database>, from: &str, to: &str, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    if is_temporary(from) {
        database.views.temporary.rename(database, from, to, tx)?;
        return retarget_dependents(database, from, to, tx).await;
    }
    let sql = format!("UPDATE {VIEW_TABLE} SET name = {} WHERE name = {}", quote(to), quote(from));
    run(database, &sql, tx).await?;
    let known = database.views.names.get(from).map_or(Known::View, |known| *known);
    database.views.note(to, known);
    super::triggers::rename_table(database, from, to, tx).await?;
    retarget_dependents(database, from, to, tx).await
}

/// Points every view whose query names the relation `from` at `to`: after a
/// table or a view is renamed, as PostgreSQL's views follow a relation they
/// hold by OID.
pub async fn retarget_dependents(database: &Arc<Database>, from: &str, to: &str, tx: Option<TxId>) -> Result<(), String> {
    for mut view in dependents(database, from, tx).await? {
        view.definition = retarget(&view.definition, from, to);
        let lower_from = from.to_ascii_lowercase();
        if let Some(rollup) = view.rollup.as_mut().filter(|r| r.source.eq_ignore_ascii_case(from)) {
            rollup.source = to.to_string();
        }
        for dep in view.deps.iter_mut() {
            if *dep == lower_from {
                *dep = to.to_ascii_lowercase();
            }
        }
        store(database, &view, true, tx).await?;
    }
    Ok(())
}

/// `sql` with every reference to the relation `from` written as `to`; an
/// unaliased one keeps `from` as its alias, so a column qualified by the old
/// name still reads.
fn retarget(sql: &str, from: &str, to: &str) -> String {
    let mut refs: Vec<RelationRef> = crate::core::rql::lock_set::relation_references(sql)
        .into_iter()
        .filter(|r| r.name.eq_ignore_ascii_case(from))
        .collect();
    refs.sort_by_key(|r| std::cmp::Reverse(r.span.start));
    let mut out = sql.to_string();
    for r in refs {
        let replacement = if r.aliased {
            quote_ident(to)
        } else {
            format!("{} AS {}", quote_ident(to), quote_ident(&r.name))
        };
        out.replace_range(r.span.clone(), &replacement);
    }
    out
}

/// The relations `query` names, lowercased, once each; the names its own
/// CTEs define are not relations.
pub fn query_deps(query: &str) -> Vec<String> {
    let ctes = cte_names(query);
    let mut out: Vec<String> = Vec::new();
    for r in crate::core::rql::lock_set::relations_meant(query) {
        let lower = r.name.to_ascii_lowercase();
        if !ctes.contains(&lower) && !out.contains(&lower) {
            out.push(lower);
        }
    }
    out
}

/// A view's query with each bare constant it reads as a `timestamptz` given
/// its offset in the current zone, as PostgreSQL reads it when the view is
/// made: `w >= '2026-07-01'` found other rows for each reader's zone. The
/// kinds are those of the tables it reads, through other views too; a name
/// two of them give two kinds is left as written, as is one the query gives a
/// value of its own ([`names_defined`]). With `utc` the constants
/// are UTC's, those of a view a UTC session made.
pub async fn constants_with_offsets(database: &Arc<Database>, query: &str, utc: bool, tx: Option<TxId>) -> Result<String, String> {
    if !query.contains('\'') {
        return Ok(query.to_string());
    }
    let kinds = column_kinds(database, query_deps(query), tx).await?;
    let defined = names_defined(query);
    let instant = |name: &str, at: usize| kind_at(&kinds, &defined, name, at) == Some(crate::core::db_type::DbType::DATETIME);
    let read = || crate::core::sql_scan::literals_as_instants_at(query, &instant).into_owned();
    Ok(if utc { crate::core::session_zone::in_utc(read) } else { read() })
}

/// `stmt`, a `CREATE`, an `ALTER` or a `PREPARE`, with each date or timestamp
/// constant in it that says `now`, `today`, `tomorrow` or `yesterday` written
/// as the value it has now, as PostgreSQL reads it when a view, a policy or
/// a trigger's `WHEN` is made: a view of `d = 'today'` answered for another
/// day tomorrow. A constant's type is the one it is cast to, or that of the
/// column it is compared with. The text of a function's body is left, which
/// is read as it runs. `None` when there is nothing to change.
///
/// Boxed and its type hidden: every statement's future holds it.
pub fn words_as_constants<'a>(
    database: &'a Arc<Database>,
    stmt: &'a str,
    tx: Option<TxId>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Option<String>, String>> + Send + 'a>> {
    Box::pin(async move {
        use crate::core::rql::lock_set::{Tok, tokens_spanned, word_text};
        let (names, query) = {
            let (toks, spans) = tokens_spanned(stmt);
            let is = |k: usize, word: &str| {
                matches!(toks.get(k), Some(Tok::Word { text, quoted: false }) if text.eq_ignore_ascii_case(word))
            };
            let punct = |k: usize, c: char| matches!(toks.get(k), Some(Tok::Punct(p)) if *p == c);
            // A policy and a trigger are made on a table, and hold a query
            // in parentheses at most: their `FOR UPDATE` is none.
            let on_table = (1..5).any(|k| is(k, "TRIGGER") || is(k, "POLICY"));
            let query = (1..toks.len()).find(|&k| {
                if on_table {
                    return is(k, "SELECT") && punct(k - 1, '(');
                }
                ["SELECT", "VALUES", "INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| is(k, w)) || (is(k, "WITH") && !punct(k + 1, '('))
            });
            let query = query.map(|k| spans[k].start);
            let mut names = query.map(|from| query_deps(&stmt[from..])).unwrap_or_default();
            if let Some(on) = (1..toks.len()).find(|&k| on_table && is(k, "ON")) {
                let mut at = on + 1;
                while punct(at + 1, '.') {
                    at += 2;
                }
                if let Some(Tok::Word { text, quoted }) = toks.get(at) {
                    let name = word_text(text, *quoted).to_ascii_lowercase();
                    if !names.contains(&name) {
                        names.push(name);
                    }
                }
            }
            (names, query)
        };
        let kinds = column_kinds(database, names, tx).await?;
        let defined: Vec<_> = query.map_or_else(Vec::new, |from| {
            names_defined(&stmt[from..]).into_iter().map(|(name, unseen)| (name, unseen.start + from..unseen.end.saturating_add(from))).collect()
        });
        Ok(crate::core::date_input::freeze_words_at(stmt, None, &|name, at| kind_at(&kinds, &defined, name, at)))
    })
}

/// The type `kinds` ([`column_kinds`]) gives the column `name` that stands
/// at `at` in a query whose own names are `defined` ([`names_defined`]).
fn kind_at(
    kinds: &std::collections::HashMap<String, Option<crate::core::db_type::DbType>>,
    defined: &[(String, std::ops::Range<usize>)],
    name: &str,
    at: usize,
) -> Option<crate::core::db_type::DbType> {
    let name = name.to_ascii_lowercase();
    if defined.iter().any(|(own, unseen)| *own == name && !unseen.contains(&at)) {
        return None;
    }
    kinds.get(&name).cloned().flatten()
}

/// The type of each column, by its name in lower case, of the relations
/// `left` names, through the views among them. `None` for a name two of them
/// give two types, or one a view gives a value of its own.
async fn column_kinds(
    database: &Arc<Database>,
    mut left: Vec<String>,
    tx: Option<TxId>,
) -> Result<std::collections::HashMap<String, Option<crate::core::db_type::DbType>>, String> {
    use crate::core::db_type::DbType;
    let mut seen: Vec<String> = Vec::new();
    let mut kinds: std::collections::HashMap<String, Option<DbType>> = std::collections::HashMap::new();
    while let Some(name) = left.pop() {
        if seen.contains(&name) {
            continue;
        }
        let columns: Option<Vec<(String, DbType)>> = database.schema_view(&name).map(|table| {
            let live = table.schema().fields.iter().filter(|f| !f.is_deleted);
            live.map(|f| (f.name.to_ascii_lowercase(), f.literal_type())).collect()
        });
        match columns {
            Some(columns) => {
                for (column, own) in columns {
                    let known = kinds.entry(column).or_insert_with(|| Some(own.clone()));
                    if known.as_ref() != Some(&own) {
                        *known = None;
                    }
                }
            }
            None => {
                if let Some(view) = lookup(database, &name, tx).await? {
                    // What the view itself names is not its tables' column.
                    for (defined, _) in names_defined(&view.definition) {
                        kinds.insert(defined, None);
                    }
                    left.extend(view.deps);
                }
            }
        }
        seen.push(name);
    }
    Ok(kinds)
}

/// The names `query` gives to values of its own, lowercased, each with the
/// part of the text that does not see it: a select item's alias, or the name
/// it has without one (`w::date` is `w`), which the query it is an item of
/// reads as its tables' column still; and the columns a list or an alias
/// names (`x(a, b)`, `unnest(…) AS a`), seen everywhere. An item that is just
/// a column under its own name defines nothing. Where the text could be read
/// two ways a name too many is given, never one too few.
fn names_defined(query: &str) -> Vec<(String, std::ops::Range<usize>)> {
    use crate::core::rql::lock_set::{Tok, tokens_spanned, word_text};
    /// Words that are neither an alias written without `AS` nor the end of a
    /// value.
    const KEYWORDS: &[&str] = &[
        "SELECT", "DISTINCT", "ALL", "ANY", "SOME", "FROM", "WHERE", "GROUP", "HAVING", "ORDER", "BY", "LIMIT", "OFFSET",
        "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "INTO", "WITH", "RECURSIVE", "MATERIALIZED", "VALUES",
        "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL", "OUTER", "LATERAL", "ON", "USING", "ONLY", "AS",
        "AND", "OR", "NOT", "IS", "IN", "LIKE", "ILIKE", "SIMILAR", "ESCAPE", "BETWEEN", "SYMMETRIC", "EXISTS", "CASE",
        "WHEN", "THEN", "ELSE", "OVER", "FILTER", "WITHIN", "COLLATE", "ARRAY", "TABLESAMPLE",
    ];
    const ENDS_ITEMS: &[&str] = &[
        "FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT",
        "WINDOW", "INTO",
    ];
    /// What a parenthesis holds: where its select item being read began, and
    /// which of the names found are its select list's.
    struct Level {
        open: usize,
        item: Option<usize>,
        cast: bool,
        named: Vec<usize>,
    }

    let (toks, spans) = tokens_spanned(query);
    let word = |k: usize| match toks.get(k) {
        Some(Tok::Word { text, quoted }) => Some(word_text(text, *quoted).to_ascii_lowercase()),
        _ => None,
    };
    let is = |k: usize, keyword: &str| {
        matches!(toks.get(k), Some(Tok::Word { text, quoted: false }) if text.eq_ignore_ascii_case(keyword))
    };
    let punct = |k: usize, c: char| matches!(toks.get(k), Some(Tok::Punct(p)) if *p == c);
    let name = |k: usize| word(k).filter(|_| !KEYWORDS.iter().any(|keyword| is(k, keyword)));
    let ends_value = |k: usize| matches!(toks.get(k), Some(Tok::Other)) || punct(k, ')') || punct(k, ']') || name(k).is_some();
    let close_of = |open: usize| {
        let mut depth = 0usize;
        for k in open..toks.len() {
            if punct(k, '(') {
                depth += 1;
            } else if punct(k, ')') {
                depth -= 1;
                if depth == 0 {
                    return k;
                }
            }
        }
        toks.len()
    };
    // The column the tokens `from..to` are, when they are no more than one.
    let column = |mut from: usize, mut to: usize| {
        while to > from + 2 && punct(from, '(') && punct(to - 1, ')') {
            from += 1;
            to -= 1;
        }
        let parts = to.saturating_sub(from);
        let plain = parts % 2 == 1
            && (0..parts).all(|at| if at % 2 == 0 { word(from + at).is_some() } else { punct(from + at, '.') });
        if plain { word(to - 1) } else { None }
    };
    let item_names = |from: usize, to: usize| -> Vec<String> {
        if to < from + 2 || column(from, to).is_some() {
            return Vec::new();
        }
        if to > from + 2 && is(to - 2, "AS") {
            return word(to - 1).filter(|alias| column(from, to - 2).as_ref() != Some(alias)).into_iter().collect();
        }
        let mut names = Vec::new();
        if let Some(alias) = name(to - 1).filter(|_| ends_value(to - 2)) {
            if column(from, to - 1).as_ref() == Some(&alias) {
                return names;
            }
            names.push(alias);
        }
        // Without an alias: a cast is named as what it casts, a call as its
        // function.
        let unnamed = names.is_empty();
        let mut depth = 0i32;
        let cast = (from..to).find(|&k| {
            if punct(k, '(') || punct(k, '[') {
                depth += 1;
            } else if punct(k, ')') || punct(k, ']') {
                depth -= 1;
            }
            depth == 0 && punct(k, ':') && punct(k + 1, ':')
        });
        names.extend(match cast {
            Some(at) => column(from, at),
            None if !unnamed => None,
            None if is(from, "CAST") => (from + 2..to).find(|&k| is(k, "AS")).and_then(|at| column(from + 2, at)),
            None if punct(from + 1, '(') => word(from),
            None => None,
        });
        names
    };

    // A recursive query reads its own names.
    let recursive = (0..toks.len()).any(|k| is(k, "RECURSIVE"));
    let mut out: Vec<(String, std::ops::Range<usize>)> = Vec::new();
    // The `)` last read, when it ends a function's call.
    let mut call_end = None;
    let mut levels = vec![Level { open: 0, item: None, cast: false, named: Vec::new() }];
    for k in 0..=toks.len() {
        let ended = k == toks.len();
        let nested = levels.len() > 1;
        let Some(level) = levels.last_mut() else { break };
        let comma = punct(k, ',');
        let clause = ENDS_ITEMS.iter().any(|keyword| is(k, keyword))
            && !(k > 0 && (is(k - 1, "DISTINCT") || is(k - 1, "WITHIN")));
        if ended || comma || clause || punct(k, ')') {
            if let Some(from) = level.item.take() {
                for own in item_names(from, k) {
                    level.named.push(out.len());
                    out.push((own, 0..0));
                }
                level.item = comma.then_some(k + 1);
            }
        }
        if ended {
            break;
        }
        if punct(k, ')') {
            if !nested {
                continue;
            }
            let Some(closed) = levels.pop() else { break };
            if !recursive {
                for at in closed.named {
                    out[at].1 = spans[closed.open].start..spans[k].end;
                }
            }
            call_end = (closed.open > 0 && name(closed.open - 1).is_some()).then_some(k);
            // `DISTINCT ON (…)`: the first item is after it.
            let distinct_on = closed.open > 1 && is(closed.open - 1, "ON") && is(closed.open - 2, "DISTINCT");
            if let Some(level) = levels.last_mut().filter(|level| distinct_on && level.item.is_some()) {
                level.item = Some(k + 1);
            }
            continue;
        }
        if is(k, "SELECT") || (level.item == Some(k) && (is(k, "DISTINCT") || is(k, "ALL"))) {
            level.item = Some(k + 1);
        }
        // Outside a select list: a relation's alias and its columns.
        if level.item.is_none() && !level.cast && k > 0 && name(k).is_some() {
            let alias = is(k - 1, "AS") || ends_value(k - 1);
            if punct(k + 1, '(') {
                let close = close_of(k + 1);
                let cte = (is(k - 1, "WITH") || is(k - 1, "RECURSIVE") || punct(k - 1, ','))
                    && is(close + 1, "AS")
                    && (punct(close + 2, '(') || is(close + 2, "MATERIALIZED") || is(close + 2, "NOT"));
                if alias || cte {
                    let firsts = (k + 2..close).filter(|&at| at == k + 2 || punct(at - 1, ','));
                    out.extend(firsts.filter_map(|at| word(at)).map(|own| (own, 0..0)));
                }
            } else if call_end.is_some_and(|end| end + 1 == k || (end + 2 == k && is(k - 1, "AS"))) {
                // A function's alias is its column's name too.
                out.extend(word(k).map(|own| (own, 0..0)));
            }
        }
        if punct(k, '(') {
            let cast = k > 0 && (is(k - 1, "CAST") || is(k - 1, "TRY_CAST"));
            levels.push(Level { open: k, item: None, cast, named: Vec::new() });
        }
    }
    // What is still open is the statement itself.
    if !recursive {
        for level in levels {
            for at in level.named {
                out[at].1 = 0..query.len();
            }
        }
    }
    out
}

/// The names the statement's own `WITH` clauses define, lowercased (every
/// depth, read off the text: a CTE shadows a view of the same name).
pub(crate) fn cte_names(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(Some((defs, _))) = crate::core::rql::cte::split_with(sql) {
        out.extend(defs.into_iter().map(|d| d.name.to_ascii_lowercase()));
    }
    // A WITH inside a subquery (`( WITH x AS (…)`), found by the word; a
    // match inside a literal is a body `split_with` does not read, or a name
    // that only keeps a view of that name from being expanded there.
    let bytes = sql.as_bytes();
    let mut at = 1;
    while at + 4 <= bytes.len() {
        let word = bytes[at..at + 4].eq_ignore_ascii_case(b"WITH")
            && !(bytes[at - 1].is_ascii_alphanumeric() || bytes[at - 1] == b'_')
            && bytes.get(at + 4).is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'));
        if word && let Ok(Some((defs, _))) = crate::core::rql::cte::split_with(&sql[at..]) {
            out.extend(defs.into_iter().map(|d| d.name.to_ascii_lowercase()));
        }
        at += 1;
    }
    out
}

// ---------------------------------------------------------------------------
// Expansion
// ---------------------------------------------------------------------------

/// Whether `sql` may name a view of `database`: the cheap check that keeps
/// [`expand`] off every statement that names none.
pub async fn may_name_a_view(database: &Arc<Database>, sql: &str) -> bool {
    if !database.has_table(VIEW_TABLE) {
        return database.views.temporary.mentioned_in(sql);
    }
    let loaded_at = database.views.loaded_at.load(Ordering::Acquire);
    let now = now_ms();
    // Before the first read every statement reads (none may go on with no
    // names); after it, one statement per interval does.
    let first = loaded_at == 0;
    if first
        || now.saturating_sub(loaded_at) >= RELOAD_AFTER_MS
            && database.views.loaded_at.compare_exchange(loaded_at, now, Ordering::AcqRel, Ordering::Acquire).is_ok()
    {
        // Every committed view, added to the names (never taken from them:
        // the set only has to hold every view some snapshot may see). One
        // statement reads it; the others go on with the names as they are.
        if add_names(database, None).await.is_ok() && first {
            database.views.loaded_at.store(now, Ordering::Release);
        }
    }
    database.views.mentioned_in(sql)
}

/// Adds the views `tx` sees to the names statements are checked for
/// (`rql::applied_names`).
pub(crate) async fn add_names(database: &Arc<Database>, tx: Option<TxId>) -> Result<(), String> {
    for view in load(database, None, tx).await? {
        // (A name a table has taken in a block still open stays taken.)
        let known = view.kind.known();
        database.views.names.entry(view.name).or_insert(known);
    }
    Ok(())
}

/// [`may_name_a_view`] for a caller that cannot read the catalogue or wait
/// (`core::rql::express`): `true` only when `sql` certainly names no view,
/// by names read within the reload interval. When the names are due to be
/// read again it is `false`, and the statement that then runs in its place
/// reads them.
pub fn names_no_view(database: &Database, sql: &str) -> bool {
    if !database.has_table(VIEW_TABLE) {
        return !database.views.temporary.mentioned_in(sql);
    }
    let loaded_at = database.views.loaded_at.load(Ordering::Acquire);
    loaded_at != 0 && now_ms().saturating_sub(loaded_at) < RELOAD_AFTER_MS && !database.views.mentioned_in(sql)
}

/// Whether `sql` reads or writes a relation this process knows as a view,
/// without reading the catalogue: for the native protocol, which cannot
/// read one yet.
pub fn names_a_known_view(database: &Database, sql: &str) -> bool {
    has_any(database)
        && database.views.mentioned_in(sql)
        && crate::core::rql::lock_set::relation_references(sql)
            .iter()
            .any(|r| database.names_a_view(&r.name))
}

/// What expansion was allowed to leave as a write: `REFRESH` filling its
/// own materialized view.
#[derive(Debug, Clone, Copy, Default)]
pub struct ExpandOptions<'a> {
    /// The materialized view a `REFRESH` is writing.
    pub writing_materialized: Option<&'a str>,
    /// Where to mark the tables with row-level security that the views read
    /// (`rql::view_marks`): for a text that is held to its policies next.
    pub marks: Option<&'a crate::core::rql::view_marks::Marks>,
    /// Who `current_user` is in that text, if not the statement's role.
    pub user: Option<&'a crate::core::rql::view_marks::Who>,
    /// The statement's role, where the text is the statement's own
    /// ([`Reads::bare_for`]).
    pub bare_for: Option<&'a crate::core::rql::view_marks::Who>,
    /// Who a view that is read as its reader is read as, where the text
    /// around it is read as somebody else.
    pub invokers: Option<&'a crate::core::rql::view_marks::Who>,
}

/// Whose policies hold what a query reads ([`with_marks`]).
pub(crate) struct Reads<'a> {
    pub owner: &'a crate::core::rql::view_marks::Who,
    /// `view_marks::Read::user`.
    pub user: Option<&'a crate::core::rql::view_marks::Who>,
    /// The statement's role, for a query put into its own text: a table
    /// whose policies hold neither it nor the owner is left as it is.
    pub bare_for: Option<&'a crate::core::rql::view_marks::Who>,
    /// What reads it, for a message.
    pub by: &'a str,
}

/// `query`, the one of `view`, with a mark on each table in it that has
/// row-level security: whose policies hold what is read there. A view
/// `WITH (security_invoker = true)` reads as its reader does and has none.
///
/// Boxed: the executor comes to this module again (see [`run`]).
pub(crate) fn marked<'a>(
    database: &'a Arc<Database>,
    view: &'a ViewDef,
    query: String,
    marks: &'a crate::core::rql::view_marks::Marks,
    options: ExpandOptions<'a>,
    tx: Option<TxId>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<String, Refusal>> + Send + 'a>> {
    use crate::core::rql::{policies, privileges, view_marks};
    Box::pin(async move {
        let by = format!("view {}", view.name);
        if let Some(reader) = options.invokers.filter(|_| view.invoker) {
            let reads = Reads { owner: reader, user: options.user, bare_for: None, by: &by };
            return with_marks(database, query, &reads, marks, tx).await;
        }
        if view.invoker || !privileges::has_any(database) {
            return Ok(query);
        }
        let rows = privileges::load_shared(database, tx).await.map_err(|e| privileges::unreadable("privilege", &e.to_string()))?;
        if !rows.iter().any(|r| r.privilege == policies::RLS) {
            return Ok(query);
        }
        // One with no owner is read by superusers alone.
        let Some(owner) = privileges::owner_of(&rows, &view.name) else { return Ok(query) };
        let superuser = crate::auth::is_superuser(database, owner, tx).await;
        let owner = view_marks::Who { role: owner.to_string(), superuser };
        let reads = Reads { owner: &owner, user: options.user, bare_for: options.bare_for, by: &by };
        with_marks(database, query, &reads, marks, tx).await
    })
}

/// `query` with a mark, as `reads` says, on each table in it that has
/// row-level security and no mark yet.
pub(crate) async fn with_marks(
    database: &Arc<Database>,
    query: String,
    reads: &Reads<'_>,
    marks: &crate::core::rql::view_marks::Marks,
    tx: Option<TxId>,
) -> Result<String, Refusal> {
    use crate::core::rql::lock_set::{Tok, column_key, cte_at, cte_items, is_kw, relation_references, reserved, tokens_spanned};
    use crate::core::rql::{policies, privileges, view_marks};
    let rows = privileges::load_shared(database, tx).await.map_err(|e| privileges::unreadable("privilege", &e.to_string()))?;
    if !rows.iter().any(|r| r.privilege == policies::RLS) {
        return Ok(query);
    }
    let query = crate::core::sql_scan::spaced_identifiers(&query).unwrap_or(query);
    let names: Vec<String> = relation_references(&query).into_iter().map(|r| r.name).collect();
    let governed = policies::governed_among(database, &rows, &names, tx).await.map_err(|e| refusal("XX000", e))?;
    let held = match reads.bare_for {
        Some(reader) => policies::held_among(database, &rows, governed, &[reader, reads.owner], tx).await.map_err(|e| refusal("XX000", e))?,
        None => governed,
    };
    if held.is_empty() {
        return Ok(query);
    }
    // A `tableoid` is read of the table here: a derived one has none.
    let (query, brings) = match Box::pin(crate::pgwire::with_tableoids(database, &query, tx)).await? {
        Some((text, brings)) => (text, brings),
        None => (query, false),
    };
    let mut replaced: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    {
        let references = relation_references(&query);
        let (toks, spans) = tokens_spanned(&query);
        let items = cte_items(&toks);
        let alias_at = |next: usize| if toks.get(next).is_some_and(|t| is_kw(t, "AS")) { next + 1 } else { next };
        for r in references.iter().filter(|r| held.contains(&r.name)) {
            let Ok(at) = spans.binary_search_by_key(&r.span.start, |s| s.start) else {
                let message = format!("table {} with row-level security is read by {} in a way that cannot be held to its policies", r.name, reads.by);
                return Err(refusal("0A000", message));
            };
            if spans[at] == r.span && cte_at(&items, &r.name, at).is_some() {
                continue;
            }
            let next = spans.partition_point(|s| s.start < r.span.end);
            if let Some(Tok::Word { text, quoted }) = toks.get(alias_at(next))
                && view_marks::read_of(database, &column_key(text, *quoted)).is_some()
            {
                continue;
            }
            let only = |i: usize| toks.get(i).is_some_and(|t| is_kw(t, "ONLY"));
            // `ONLY t`, and `ONLY (t)`, whose alias stands after the `)`.
            let (span, table, aliased) = if at > 1
                && toks[at - 1] == Tok::Punct('(')
                && only(at - 2)
                && toks.get(next) == Some(&Tok::Punct(')'))
            {
                let aliased = match toks.get(next + 1) {
                    Some(t @ Tok::Word { quoted, .. }) => *quoted || is_kw(t, "AS") || !reserved(t),
                    _ => false,
                };
                (spans[at - 2].start..spans[next].end, format!("ONLY {}", &query[r.span.clone()]), aliased)
            } else if at > 0 && only(at - 1) {
                (spans[at - 1].start..r.span.end, query[spans[at - 1].start..r.span.end].to_string(), r.aliased)
            } else {
                (r.span.clone(), query[r.span.clone()].to_string(), r.aliased)
            };
            let mark = marks.of(view_marks::Read { relation: r.name.clone(), owner: reads.owner.clone(), user: reads.user.cloned(), locks: false });
            let columns = match brings && database.declared_partitions.contains(&r.name) {
                true => format!("*, {}", crate::pgwire::TABLEOID_COLUMNS.join(", ")),
                false => "*".to_string(),
            };
            let read = format!("(SELECT {columns} FROM {table} AS {mark})");
            replaced.push((span, if aliased { read } else { format!("{read} AS {}", quote_ident(&r.name)) }));
        }
    }
    Ok(if replaced.is_empty() { query } else { crate::core::sql_scan::put_in(&query, replaced) })
}

/// A view's stored `query` as this session reads it.
pub(crate) async fn as_read(database: &Arc<Database>, query: &str, tx: Option<TxId>) -> Result<String, Refusal> {
    // It is kept as it was written, and read as a statement is: a view that it
    // names with a capital was no view.
    let query: &str = &crate::core::sql_scan::fold_unquoted_identifiers(query);
    // `t COLLATE rdb_ci`, as a statement's own (`rql::collation_given`).
    let given = crate::core::rql::collation_given::given_in_a_query(query).map_err(|e| refusal("0A000", e))?;
    let query = given.as_deref().unwrap_or(query);
    // A view made before 1.3.0 may keep an aggregate of its outer query as
    // it was written (`rql::outer_aggregates`).
    let of_groups = crate::core::rql::outer_aggregates::rewrite_in(database, query, &|_| None)?;
    let query = of_groups.as_deref().unwrap_or(query);
    let ordered = Box::pin(crate::core::rql::user_types::run_view(database, query, tx)).await?;
    let query = ordered.unwrap_or_else(|| query.to_string());
    // A constant kept without an offset is one of a view a UTC session made.
    if crate::core::session_zone::current().is_utc() {
        return Ok(query);
    }
    Box::pin(constants_with_offsets(database, &query, true, tx)).await.map_err(|e| refusal("XX000", e))
}

/// `sql` with another name for each of its `WITH` items that has the name of
/// a table a view it reads reads, at any depth: for a text the views are
/// written into other than by [`expand`]. `None` when no item has.
pub(crate) async fn items_apart(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, String> {
    use crate::core::rql::call_scope::{Text, without_hiding};
    if cte_names(sql).is_empty() {
        return Ok(None);
    }
    let mut text = sql.to_string();
    let mut changed = false;
    'again: loop {
        for r in crate::core::rql::lock_set::relation_references(&text) {
            let mut read = vec![r.name.clone()];
            let mut at = 0;
            while at < read.len() {
                let view = if database.views.contains(&read[at]) { lookup(database, &read[at], tx).await? } else { None };
                at += 1;
                let Some(view) = view.filter(|v| v.kind == ViewKind::View) else { continue };
                let renamed = without_hiding(&Text::new(&text), r.span.start, &view.definition);
                if let Some(renamed) = renamed {
                    text = renamed;
                    changed = true;
                    continue 'again;
                }
                for name in Text::new(&view.definition).relations() {
                    if !read.contains(&name) {
                        read.push(name);
                    }
                }
            }
        }
        return Ok(changed.then_some(text));
    }
}

/// `sql` with every view it reads written as the derived table it stands for,
/// recursively; `Ok(None)` when it names no view. A write to a view, and to a
/// materialized view other than by `REFRESH`, is refused.
pub async fn expand(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    options: ExpandOptions<'_>,
) -> Result<Option<String>, Refusal> {
    // `SHOW COLUMNS FROM v` describes the view: its query is not read.
    if crate::core::sql_scan::starts_with_keyword(sql.trim_start(), "SHOW") || !may_name_a_view(database, sql).await {
        return Ok(None);
    }
    let mut text = sql.to_string();
    let mut cache: std::collections::HashMap<String, Option<ViewDef>> = std::collections::HashMap::new();
    let mut changed = false;
    // A view that reads another twice, read twice by the next …: a short text
    // doubles at each level. What the views hold themselves is theirs.
    let mut most = crate::core::stack_limit::most_text(sql.len());
    let mut depth = 0;
    let mut looped = String::new();
    'pass: while depth < MAX_DEPTH {
        let ctes = cte_names(&text);
        let refs: Vec<RelationRef> = crate::core::rql::lock_set::relation_references(&text)
            .into_iter()
            .filter(|r| !ctes.contains(&r.name.to_ascii_lowercase()))
            .filter(|r| database.views.contains(&r.name))
            .filter(|r| !crate::core::rql::catalog_views::is_the_catalogues(&text[r.span.clone()]))
            .collect();
        if refs.is_empty() {
            if !changed {
                return Ok(None);
            }
            // The statement's own names, now that the views' columns are known.
            let columns = |name: &str| cache.get(name).and_then(|v| v.as_ref()).map(|v| v.columns.clone());
            if let Some(message) = crate::core::rql::exact_names::refused(database, sql, &|_| None, &columns) {
                return Err(refusal("42703", message));
            }
            // A view's query may hold a `WITH` in a derived table.
            let text = crate::core::rql::cte::hoist_nested_with(&text).unwrap_or(text);
            // And two columns whose names differ only by case.
            let marked = crate::core::rql::case_marks::rewrite_in(database, &text).map_err(|e| refusal("0A000", e))?;
            return Ok(Some(marked.unwrap_or(text)));
        }
        // Each once, however often it is named: what it adds to `most` below
        // grew with the text that is held to it.
        let mut missing: Vec<String> = refs.iter().map(|r| r.name.clone()).filter(|n| !cache.contains_key(n)).collect();
        missing.sort_unstable();
        missing.dedup();
        if !missing.is_empty() {
            let found = load(database, Some(&missing), tx).await.map_err(|e| refusal("XX000", e))?;
            for name in missing {
                let def = found.iter().find(|v| v.name == name).cloned();
                most = most.saturating_add(def.as_ref().map_or(0, |v| v.definition.len().saturating_mul(16)));
                cache.insert(name, def);
            }
        }
        let mut replaced: Vec<(std::ops::Range<usize>, String)> = Vec::new();
        let mut written = text.len();
        let names = (!ctes.is_empty()).then(|| crate::core::rql::call_scope::Text::new(&text));
        // The relations read by the queries put in.
        let mut brought: std::collections::HashSet<String> = std::collections::HashSet::new();
        for r in &refs {
            let Some(Some(view)) = cache.get(&r.name) else {
                continue;
            };
            let writes = r.mode != crate::core::mvcc::table_locks::TableMode::AccessShare;
            match view.kind {
                ViewKind::Materialized => {
                    if writes && options.writing_materialized != Some(view.name.as_str()) {
                        return Err(refusal("42809", format!("cannot change materialized view \"{}\"", view.name)));
                    }
                }
                ViewKind::Rollup if writes => {
                    return Err(refusal("42809", format!("cannot change materialized view \"{}\"", view.name)));
                }
                ViewKind::View | ViewKind::Rollup => {
                    // One replaced by a query that reads it.
                    if view.deps.iter().any(|dep| *dep == view.name.to_ascii_lowercase()) {
                        return Err(recursion(&view.name));
                    }
                    looped = view.name.clone();
                    if writes {
                        // PostgreSQL's words for a view it cannot write
                        // through (55000), by the verb.
                        let before = text[..r.span.start].trim_end();
                        let last = before.rsplit(|c: char| c.is_whitespace()).next().unwrap_or("");
                        let action = if last.eq_ignore_ascii_case("INTO") {
                            "insert into"
                        } else if last.eq_ignore_ascii_case("FROM") {
                            "delete from"
                        } else {
                            "update"
                        };
                        return Err(refusal(
                            "55000",
                            format!(
                                "cannot {action} view \"{}\": views are not automatically updatable here; write to \
                                 the table it reads",
                                view.name
                            ),
                        ));
                    }
                    let computed = match &view.rollup {
                        Some(rollup) => Some(crate::core::rql::rollups::reading(database, rollup, tx).await?),
                        None => None,
                    };
                    let query = computed.as_ref().unwrap_or(&view.definition);
                    // One made before 1.2.10 may: read, it changed them.
                    if crate::core::rql::cte::writes_in_a_with(query) {
                        return Err(refusal("0A000", crate::core::rql::cte::WITH_BELOW_THE_TOP));
                    }
                    // Its owner's own functions of the engine's names.
                    let own = match query.contains('(') {
                        true => {
                            let marked = crate::core::rql::functions::marked_for_relation(database, query.clone(), &view.name, tx);
                            Some(Box::pin(marked).await.map_err(|e| refusal("XX000", e))?)
                        }
                        false => None,
                    };
                    let query = as_read(database, own.as_deref().unwrap_or(query), tx).await?;
                    // A `WITH` item of the statement is not the table of its
                    // name that the view reads: the item gets another name.
                    if let Some(names) = &names
                        && let Some(renamed) = crate::core::rql::call_scope::without_hiding(names, r.span.start, &query)
                    {
                        text = renamed;
                        continue 'pass;
                    }
                    if crate::core::sql_scan::contains_ignore_ascii_case(&text, b"WITH") {
                        brought.extend(crate::core::rql::call_scope::relation_names(&query));
                    }
                    let query = match options.marks {
                        Some(marks) => marked(database, view, query, marks, options, tx).await?,
                        None => query,
                    };
                    let derived = if r.aliased {
                        format!("({query})")
                    } else {
                        format!("({query}) AS {}", quote_ident(&r.name))
                    };
                    written = written.saturating_add(derived.len());
                    crate::core::stack_limit::fits_text(most, written)?;
                    replaced.push((r.span.clone(), derived));
                }
            }
        }
        if replaced.is_empty() {
            return Ok(changed.then_some(text));
        }
        // A view's query names the relations of the catalogue: an item of the
        // statement's WITH called as one of them would stand in for it, at
        // whatever depth it is.
        if let Some(renamed) = crate::core::rql::policies::with_items_renamed(&text, &brought)? {
            text = renamed;
            changed = true;
            continue;
        }
        text = crate::core::sql_scan::put_in(&text, replaced);
        changed = true;
        depth += 1;
    }
    Err(recursion(&looped))
}

/// PostgreSQL's refusal of a view that reads itself, told when it is read.
fn recursion(view: &str) -> Refusal {
    refusal("42P17", format!("infinite recursion detected in rules for relation \"{}\"", crate::core::sql_scan::shown_spaces(view)))
}

/// The views among `names`, as `tx` sees them, by name.
pub async fn views_among(
    database: &Arc<Database>,
    names: &[String],
    tx: Option<TxId>,
) -> Result<Vec<ViewDef>, String> {
    if !has_any(database) {
        return Ok(Vec::new());
    }
    load(database, Some(names), tx).await
}

/// A table DDL statement that a view's name or its dependencies bear on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableDdl {
    Create { name: String, if_not_exists: bool },
    Drop { names: Vec<String>, if_exists: bool, cascade: bool },
    Alter { name: String, rename_to: Option<String> },
}

/// The target of `CREATE TABLE`, `DROP TABLE` or `ALTER TABLE`; `None` for
/// any other statement.
pub fn table_ddl(sql: &str) -> Option<TableDdl> {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    let mut c = Cursor::new(sql);
    if c.eat("CREATE") {
        let _ = c.eat("GLOBAL") || c.eat("LOCAL");
        let _ = c.eat("TEMP") || c.eat("TEMPORARY") || c.eat("UNLOGGED");
        if !c.eat("TABLE") {
            return None;
        }
        let if_not_exists = c.eat_all(&["IF", "NOT", "EXISTS"]);
        return Some(TableDdl::Create { name: c.name()?, if_not_exists });
    }
    if c.eat("DROP") {
        if !c.eat("TABLE") {
            return None;
        }
        let if_exists = c.eat_all(&["IF", "EXISTS"]);
        let mut names = Vec::new();
        loop {
            names.push(c.name()?);
            if !c.punct(',') {
                break;
            }
        }
        let cascade = c.eat("CASCADE");
        return Some(TableDdl::Drop { names, if_exists, cascade });
    }
    if c.eat("ALTER") {
        if !c.eat("TABLE") {
            return None;
        }
        c.eat_all(&["IF", "EXISTS"]);
        c.eat("ONLY");
        let name = c.name()?;
        let rename_to = if c.eat_all(&["RENAME", "TO"]) { c.name() } else { None };
        return Some(TableDdl::Alter { name, rename_to });
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create(sql: &str) -> ViewStatement {
        parse_view_statement(sql).expect("a view statement").expect("parses")
    }

    /// Which names a query defines itself, and that the query whose select
    /// list names one still reads its tables' column by it.
    #[test]
    fn a_query_defines_names_of_its_own() {
        let seen_at_end = |query: &str| {
            let end = query.len() - 1;
            let mut names: Vec<String> =
                names_defined(query).into_iter().filter(|(_, unseen)| !unseen.contains(&end)).map(|(n, _)| n).collect();
            names.sort();
            names.dedup();
            names.join(" ")
        };
        for (query, own) in [
            ("SELECT * FROM (SELECT to_char(w, 'YYYY') AS w, id FROM t) s WHERE w = '#'", "w"),
            ("SELECT * FROM (SELECT to_char(w, 'YYYY') w, id FROM t) s WHERE w = '#'", "w"),
            ("SELECT * FROM (SELECT DISTINCT p AS \"W\" FROM t) s WHERE w = '#'", "w"),
            ("SELECT * FROM (SELECT w::date, id FROM t) s WHERE w = '#'", "w"),
            ("SELECT * FROM (SELECT CAST(t.w AS date) FROM t) s WHERE w = '#'", "w"),
            ("SELECT * FROM (SELECT max(id) FROM t) s WHERE w = '#'", "max"),
            ("WITH c(w, n) AS (SELECT p, id FROM t) SELECT * FROM c WHERE w = '#'", "n w"),
            ("WITH a AS (SELECT 1 AS n), c (w) AS MATERIALIZED (SELECT p FROM t) SELECT * FROM c WHERE w = '#'", "n w"),
            ("SELECT * FROM (SELECT p, id FROM t) AS s(w, n) WHERE w = '#'", "n w"),
            ("SELECT * FROM unnest(ARRAY['a']) AS w WHERE w = '#'", "w"),
            ("WITH RECURSIVE r AS (SELECT p AS w FROM t UNION ALL SELECT w FROM r) SELECT 1 FROM r WHERE w = '#'", "w"),
            // Just the column, by its own name.
            ("SELECT * FROM (SELECT t.w AS w, w, t.w w, (id) FROM t) s WHERE w = '#'", ""),
            ("SELECT * FROM (SELECT DISTINCT ON (id) w, id FROM t) s WHERE w = '#'", ""),
            ("SELECT * FROM (SELECT DISTINCT w FROM t WHERE id IS DISTINCT FROM 1) s WHERE w = '#'", ""),
            ("SELECT id FROM t LEFT JOIN u ON (t.id = u.id) WHERE w AT TIME ZONE 'UTC' > p AND w = '#'", ""),
            // The query's own select list is not what its WHERE reads.
            ("SELECT date_trunc('day', w) AS w, w::date FROM t WHERE w = '#'", ""),
        ] {
            assert_eq!(seen_at_end(query), own, "{query}");
        }
        let query = "SELECT * FROM (SELECT to_char(w, 'YYYY') AS w FROM t WHERE w > '#') s WHERE w = '2026'";
        let (own, unseen) = names_defined(query).remove(0);
        assert_eq!(own, "w");
        assert!(unseen.contains(&query.find('#').expect("inside")));
        assert!(!unseen.contains(&query.find("'2026'").expect("outside")));
    }

    #[test]
    fn a_views_query_names_a_column_or_does_not() {
        let has = |relation: &str, column: &str| match relation {
            "t" => ["id", "a", "b"].contains(&column),
            "u" => ["id", "a", "z"].contains(&column),
            _ => false,
        };
        let names = |query: &str| names_column(query, "t", "a", &has);
        for query in [
            "SELECT a FROM t",
            "SELECT id FROM t WHERE A > 1",
            "SELECT \"a\" + 1 AS n FROM public.t",
            "SELECT * FROM t",
            "SELECT x.*, 1 FROM t x JOIN u ON u.id = x.id",
            "SELECT x.a FROM t AS x",
            "SELECT id FROM t JOIN u USING (id, a)",
            "SELECT id FROM t NATURAL JOIN u",
            "SELECT t FROM t",
            "SELECT count(x) FROM t x",
            "SELECT n FROM (SELECT a AS n FROM t) q",
            "WITH q AS (SELECT * FROM t) SELECT id FROM q",
            "SELECT z FROM u WHERE EXISTS (SELECT 1 FROM t WHERE t.a = u.a)",
            "SELECT u.z FROM u UNION ALL SELECT a FROM t",
            // The row, or the column, beside a name of the same spelling.
            "SELECT count(t) t FROM t",
            "SELECT b t FROM t WHERE t IS NOT NULL",
            "SELECT b AS a FROM t GROUP BY a",
            "SELECT b AS a FROM t ORDER BY a + 1",
            "SELECT a FROM t ORDER BY a",
            "SELECT b IS NULL OR a FROM t",
            "SELECT id FROM t ORDER BY a",
            "SELECT id OPERATOR(pg_catalog.+) a FROM t",
        ] {
            assert!(names(query), "{query}");
        }
        for query in [
            "SELECT id, b FROM t",
            "SELECT count(*), sum(b * id) FROM t",
            "SELECT b AS a FROM t",
            "SELECT u.a, u.*, t.b FROM t JOIN u ON u.id = t.id",
            "SELECT id FROM t WHERE EXISTS (SELECT a FROM u WHERE u.id = t.id)",
            "SELECT id FROM t WHERE b IN (SELECT z FROM (SELECT * FROM u) q)",
            "SELECT a FROM u",
            "SELECT 'a', b::a FROM t",
            // A name the select list gives, the table's own or the column's.
            "SELECT count(*) t FROM t",
            "SELECT count(*) AS t FROM t",
            "SELECT count(*) a FROM t",
            "SELECT id AS t FROM t",
            "SELECT id t, count(*) a FROM t GROUP BY t ORDER BY t, a DESC",
            "SELECT x.t FROM (SELECT id AS t FROM t) x",
            "SELECT b a FROM t ORDER BY a",
            "SELECT id AS t FROM t UNION SELECT id FROM u ORDER BY t",
        ] {
            assert!(!names(query), "{query}");
        }
    }

    #[test]
    fn view_statements_are_read() {
        assert_eq!(
            create("CREATE OR REPLACE VIEW public.\"V\" (a, b) AS SELECT x, y FROM t;"),
            ViewStatement::Create {
                name: "V".into(),
                columns: Some(vec!["a".into(), "b".into()]),
                query: "SELECT x, y FROM t".into(),
                or_replace: true,
                kind: ViewKind::View,
                if_not_exists: false,
                with_data: true,
                every: None,
                invoker: false,
                settings: ViewSettings::default(),
            }
        );
        assert_eq!(
            create("create materialized view if not exists mv as select 1 with no data"),
            ViewStatement::Create {
                name: "mv".into(),
                columns: None,
                query: "select 1".into(),
                or_replace: false,
                kind: ViewKind::Materialized,
                if_not_exists: true,
                with_data: false,
                every: None,
                invoker: false,
                settings: ViewSettings::default(),
            }
        );
        assert_eq!(
            create("CREATE VIEW v AS TABLE t"),
            ViewStatement::Create {
                name: "v".into(),
                columns: None,
                query: "SELECT * FROM t".into(),
                or_replace: false,
                kind: ViewKind::View,
                if_not_exists: false,
                with_data: true,
                every: None,
                invoker: false,
                settings: ViewSettings::default(),
            }
        );
        assert_eq!(
            create("DROP VIEW IF EXISTS a, public.b CASCADE"),
            ViewStatement::Drop { names: vec!["a".into(), "b".into()], kind: ViewKind::View, if_exists: true, cascade: true }
        );
        assert_eq!(
            create("REFRESH MATERIALIZED VIEW mv WITH NO DATA"),
            ViewStatement::Refresh { name: "mv".into(), with_data: false }
        );
        assert_eq!(
            create("ALTER VIEW v RENAME TO w"),
            ViewStatement::Rename { from: "v".into(), to: "w".into(), kind: ViewKind::View, if_exists: false }
        );
        for sql in ["ALTER VIEW v RENAME COLUMN a TO \"B c\"", "alter view v rename a to \"B c\";"] {
            let Some(Ok(ViewStatement::RenameColumn { view, from, if_exists: false, .. })) = parse_view_statement(sql) else {
                panic!("{sql}");
            };
            assert_eq!((view.as_str(), from.as_str()), ("v", "a"));
        }
        assert_eq!(parse_view_statement("ALTER VIEW v RENAME COLUMN a").unwrap().unwrap_err().0, "42601");
        let columns = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        let once = with_columns_named("SELECT a, 1 AS b FROM t", &columns(&["a", "b"]), &columns(&["a", "c"]));
        assert_eq!(once, "SELECT a AS \"a\", 1 AS \"c\" FROM t");
        let again = with_columns_named(&once, &columns(&["a", "c"]), &columns(&["d", "c"]));
        assert_eq!(again, "SELECT a AS \"d\", 1 AS \"c\" FROM t");
        // One of another form is read by an outer select.
        let once = with_columns_named("SELECT a, 1 AS b FROM t LIMIT 1", &columns(&["a", "b"]), &columns(&["a", "c"]));
        assert_eq!(once, "SELECT __v.\"a\" AS \"a\", __v.\"b\" AS \"c\" FROM (SELECT a, 1 AS b FROM t LIMIT 1) AS __v");
        assert_eq!(
            with_columns_named(&once, &columns(&["a", "c"]), &columns(&["d", "c"])),
            "SELECT __v.\"a\" AS \"d\", __v.\"b\" AS \"c\" FROM (SELECT a, 1 AS b FROM t LIMIT 1) AS __v"
        );
        let two = columns(&["x", "y"]);
        for (query, shown, want) in [
            ("SELECT t.id, count(*) OVER () n FROM t WHERE a > 1", ["id", "n"], Some("SELECT t.id AS \"x\", count(*) OVER () AS \"y\" FROM t WHERE a > 1")),
            ("SELECT a.id, b.id FROM a JOIN b ON a.id IS DISTINCT FROM b.id", ["id", "id"], Some("SELECT a.id AS \"x\", b.id AS \"y\" FROM a JOIN b ON a.id IS DISTINCT FROM b.id")),
            ("SELECT a, b FROM t", ["a", "c"], None),
            ("SELECT DISTINCT a, b FROM t", ["a", "b"], None),
            ("SELECT * FROM t", ["a", "b"], None),
            ("SELECT t.*, 1 AS b FROM t", ["a", "b"], None),
            ("SELECT a, b FROM t UNION SELECT 1, 2", ["a", "b"], None),
            ("SELECT 1, 2", ["?column?", "?column?1"], None),
            ("WITH q AS (SELECT 1 AS a, 2 AS b) SELECT a, b FROM q", ["a", "b"], None),
        ] {
            assert_eq!(named_in_place(query, &columns(&shown), &two).as_deref(), want, "{query}");
        }
        assert!(parse_view_statement("CREATE TABLE t (a INT)").is_none());
        assert!(parse_view_statement("DROP TABLE v").is_none());
        for (sql, check) in [
            ("CREATE VIEW v AS SELECT a FROM t WITH CHECK OPTION", CheckOption::Cascaded),
            ("CREATE VIEW v AS SELECT a FROM t WITH LOCAL CHECK OPTION", CheckOption::Local),
            ("CREATE VIEW v WITH (check_option = local) AS SELECT a FROM t", CheckOption::Local),
        ] {
            let ViewStatement::Create { query, settings, .. } = create(sql) else { panic!("{sql}") };
            assert_eq!((query.as_str(), settings.check), ("SELECT a FROM t", Some(check)), "{sql}");
        }
        let twice = "CREATE VIEW v WITH (check_option = local) AS SELECT a FROM t WITH CHECK OPTION";
        assert_eq!(parse_view_statement(twice).unwrap().unwrap_err().0, "22023");
        assert_eq!(
            create("ALTER VIEW v ALTER COLUMN a SET DEFAULT f(1, 2)"),
            ViewStatement::ColumnDefault { view: "v".into(), column: "a".into(), value: Some("f(1, 2)".into()), if_exists: false }
        );
        assert_eq!(parse_view_statement("ALTER VIEW v ALTER a TYPE text").unwrap().unwrap_err().0, "42809");
        assert!(parse_view_statement("CREATE TEMP VIEW v AS SELECT 1").unwrap().is_err());
        assert!(parse_view_statement("CREATE VIEW v").unwrap().is_err());
    }

    #[test]
    fn table_ddl_targets_are_read() {
        assert_eq!(
            table_ddl("CREATE TABLE IF NOT EXISTS public.\"T\" (a INT)"),
            Some(TableDdl::Create { name: "T".into(), if_not_exists: true })
        );
        assert_eq!(
            table_ddl("drop table if exists a, b cascade;"),
            Some(TableDdl::Drop { names: vec!["a".into(), "b".into()], if_exists: true, cascade: true })
        );
        assert_eq!(table_ddl("ALTER TABLE t RENAME TO u"), Some(TableDdl::Alter { name: "t".into(), rename_to: Some("u".into()) }));
        assert_eq!(table_ddl("ALTER TABLE t RENAME COLUMN a TO b"), Some(TableDdl::Alter { name: "t".into(), rename_to: None }));
        assert_eq!(table_ddl("CREATE INDEX i ON t (a)"), None);
    }

    /// A name without quotes is folded, one in quotes is kept.
    #[test]
    fn unquoted_names_are_folded() {
        assert_eq!(table_ddl("CREATE TABLE Public.Orders (Id INT)"), Some(TableDdl::Create { name: "orders".into(), if_not_exists: false }));
        assert_eq!(
            table_ddl("ALTER TABLE \"Orders\" RENAME TO Orders2"),
            Some(TableDdl::Alter { name: "Orders".into(), rename_to: Some("orders2".into()) })
        );
        let ViewStatement::Create { name, columns, .. } = create("CREATE VIEW Mv (Aa, \"Bb\") AS SELECT 1, 2") else { panic!() };
        assert_eq!((name.as_str(), columns), ("mv", Some(vec!["aa".to_string(), "Bb".to_string()])));
        assert_eq!(create("DROP VIEW Mv, \"Mv\""), create("DROP VIEW mv, \"Mv\""));
    }

    #[test]
    fn a_reference_is_retargeted_and_keeps_its_name_as_alias() {
        assert_eq!(
            retarget("SELECT t.a FROM t JOIN u x ON x.id = t.id WHERE t.a IN (SELECT a FROM t)", "t", "t2"),
            "SELECT t.a FROM \"t2\" AS \"t\" JOIN u x ON x.id = t.id WHERE t.a IN (SELECT a FROM \"t2\" AS \"t\")"
        );
        assert_eq!(retarget("SELECT * FROM t AS z", "t", "t2"), "SELECT * FROM \"t2\" AS z");
    }

    #[test]
    fn a_ctes_name_is_no_dependency() {
        assert_eq!(query_deps("WITH v AS (SELECT * FROM t) SELECT * FROM v JOIN u ON true"), vec!["t", "u"]);
        assert_eq!(query_deps("SELECT * FROM (WITH w AS (SELECT 1) SELECT * FROM w) z, s"), vec!["s"]);
        assert_eq!(query_deps("SELECT * FROM ONLY t JOIN ONLY u ON true"), vec!["t", "u"]);
    }
}
