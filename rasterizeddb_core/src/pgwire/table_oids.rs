//! `tableoid`: the oid of the table a row is stored in, for a partitioned
//! table the partition's.
//!
//! No row holds it. Within one table it is the same for every row, so each
//! reference is written as that value before the statement is read: the oid
//! `pg_class` shows, and for `tableoid::regclass` the table's name where it is
//! shown and the oid where it is compared (as `rql::reg_casts` has a literal).
//!
//! Where the value differs from row to row a column stands for it:
//!
//! * a partitioned table read by the query is given [`READ_OID`] and
//!   [`READ_NAME`], which each partition's rows bring along
//!   (`declared_partition_statements`);
//! * one that is written is given [`TARGET_OID`] and [`TARGET_NAME`], which
//!   become the values in each partition's own statement; where its rows may
//!   be in another afterwards, and in a `MERGE`, the partition is told by the
//!   row's key (`declared_partition_statements::ByKey`);
//! * a query grouped by `ROLLUP`, `CUBE` or `GROUPING SETS` reads its table
//!   through a derived one that has the two columns;
//! * on the side of an outer join that may have no row it is NULL when a
//!   column that is never NULL is.
//!
//! A `*` beside such a column is written as the columns it means.

use super::temp_tables::TempTable;
use super::declared_partition_statements::ByKey;
use super::view_locks::{Item, Source, TAIL, bare, items, merged_columns};
use super::*;
use crate::core::rql::catalog_model::{catalogue_relation_oid, oid_of};
use crate::core::rql::lock_set::{self, CteItem, Tok, is_kw};
use crate::core::rql::reg_casts::regclass_text;
use crate::core::rql::views::quote_ident;
use crate::core::sql_scan::{SPACE_IN_NAME, contains_ignore_ascii_case, fold_core_statement};
use std::collections::{HashMap, HashSet};
use std::ops::Range;

const NAME: &str = "tableoid";

/// The columns of a partitioned table's rows as a query reads them.
pub(super) const READ_OID: &str = "__tableoid";
pub(super) const READ_NAME: &str = "__tableoid_name";
/// What a partition's own `INSERT`, `UPDATE` or `DELETE` has a value for.
pub(super) const TARGET_OID: &str = "__target_tableoid";
pub(super) const TARGET_NAME: &str = "__target_tableoid_name";

type Refusal = (&'static str, String);

/// All that a statement without the column pays.
pub(super) fn mentioned(stmt: &str) -> bool {
    contains_ignore_ascii_case(stmt, NAME.as_bytes())
}

/// The oid of the table `name`, and its name, as they are written for its
/// rows.
pub(super) fn values_of(name: &str) -> (String, String) {
    (oid_text(name), name_text(name))
}

fn oid_text(name: &str) -> String {
    format!("CAST({} AS BIGINT)", oid_of(name))
}

fn name_text(name: &str) -> String {
    format!("'{}'::text", regclass_text(name).replace('\'', "''"))
}

/// `text` with the columns `oid` and `named` as the values of the table
/// `table`.
pub(super) fn of_table(text: &str, (oid, named): (&str, &str), table: &str) -> String {
    let (toks, spans) = lock_set::tokens_spanned(text);
    let (oid_value, name_value) = values_of(table);
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    for (i, t) in toks.iter().enumerate() {
        let value = if is_kw(t, oid) {
            &oid_value
        } else if is_kw(t, named) {
            &name_value
        } else {
            continue;
        };
        let start = if i > 1 && toks[i - 1] == Tok::Punct('.') { i - 2 } else { i };
        out.push_str(&text[copied..spans[start].start]);
        out.push_str(value);
        copied = spans[i].end;
    }
    out.push_str(&text[copied..]);
    out
}

/// Whether `stmt` is one whose rows are read or written now. A view keeps the
/// column as it was written, and is read here when a query names the view.
fn reads_rows(stmt: &str) -> bool {
    let head = stmt.trim_start();
    if head.starts_with('(') {
        return true;
    }
    let mut words = head.split(|c: char| c.is_ascii_whitespace() || c == '(').filter(|w| !w.is_empty());
    let first = words.next().unwrap_or_default();
    let is = |w: &str, all: &[&str]| all.iter().any(|k| w.eq_ignore_ascii_case(k));
    is(first, &["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE", "EXPLAIN", "DECLARE", "COPY"])
        || (is(first, &["CREATE"])
            && is(words.next().unwrap_or_default(), &["TABLE", "TEMP", "TEMPORARY", "LOCAL", "GLOBAL", "UNLOGGED"]))
}

/// `stmt` with each `tableoid` of a user's table as its value; `None` when
/// there is none. `described` is for a statement that is only described:
/// every value is written plainly, for its type. (The box hides the future's
/// type, as `describe_query`'s does.)
pub(super) fn rewrite<'a>(
    database: &'a Arc<Database>,
    temps: &'a [TempTable],
    stmt: &'a str,
    tx: Option<TxId>,
    described: bool,
) -> std::pin::Pin<Box<dyn Future<Output = Result<Option<String>, Refusal>> + Send + 'a>> {
    Box::pin(read(database, temps, stmt, tx, described))
}

async fn read(
    database: &Arc<Database>,
    temps: &[TempTable],
    stmt: &str,
    tx: Option<TxId>,
    described: bool,
) -> Result<Option<String>, Refusal> {
    if !mentioned(stmt) {
        return Ok(None);
    }
    let stripped = if stmt.contains("--") || stmt.contains("/*") {
        std::borrow::Cow::Owned(crate::core::rql::lexer_s1::strip_sql_comments(stmt))
    } else {
        std::borrow::Cow::Borrowed(stmt)
    };
    if !reads_rows(&stripped) {
        return Ok(None);
    }
    let text = fold_core_statement(&stripped);
    let text = of_named_rows(&text).map_or(text, std::borrow::Cow::Owned);
    let mut parents: HashMap<String, Option<ByKey>> = HashMap::new();
    let writes = ["MERGE", "UPDATE"].iter().any(|w| contains_ignore_ascii_case(&text, w.as_bytes()));
    if !described && crate::core::rql::declared_partitions::may_name_a_parent(database, &text).await {
        // The list may hold a name no parent has any more.
        let mut asked: HashSet<String> = HashSet::new();
        let words: Vec<String> = {
            let (toks, _) = lock_set::tokens_spanned(&text);
            toks.iter()
                .filter_map(|t| match t {
                    Tok::Word { text, quoted } => Some(lock_set::column_key(text, *quoted)),
                    _ => None,
                })
                .filter(|name| database.declared_partitions.contains(name) && asked.insert(name.clone()))
                .collect()
        };
        for name in words {
            if temps.iter().any(|t| t.name == name) {
                continue;
            }
            let partitions = crate::core::rql::declared_partitions::partition_names(database, &name, tx)
                .await
                .map_err(|e| (sqlstate_for(&e), e))?;
            if !partitions.is_empty() {
                let by_key = match writes {
                    true => super::declared_partition_statements::by_key(database, &name, tx)
                        .await
                        .map_err(|(_, message)| (sqlstate_for(&message), message))?,
                    false => None,
                };
                parents.insert(name, by_key);
            }
        }
    }
    let _ = crate::core::rql::views::may_name_a_view(database, &text).await;
    written(database, temps, &text, &parents, described)
}

/// `text` with each `(t).tableoid`, of a relation's row, as `t.tableoid`;
/// `None` where there is none.
fn of_named_rows(text: &str) -> Option<String> {
    let (toks, spans) = lock_set::tokens_spanned(text);
    let column = |t: &Tok<'_>| match t {
        Tok::Word { text, quoted: true } => *text == NAME,
        Tok::Word { text, quoted: false } => text.eq_ignore_ascii_case(NAME),
        _ => false,
    };
    let rows: Vec<usize> = (4..toks.len())
        .filter(|&i| {
            column(&toks[i])
                && toks[i - 4] == Tok::Punct('(')
                && matches!(toks[i - 3], Tok::Word { .. })
                && toks[i - 2] == Tok::Punct(')')
                && toks[i - 1] == Tok::Punct('.')
        })
        .collect();
    if rows.is_empty() {
        return None;
    }
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    for i in rows {
        out.push_str(&text[copied..spans[i - 4].start]);
        // (`SELECT(t).tableoid`.)
        if out.ends_with(|c: char| c.is_alphanumeric() || c == '_' || c == '"') {
            out.push(' ');
        }
        out.push_str(&text[spans[i - 3].clone()]);
        copied = spans[i - 2].end;
    }
    out.push_str(&text[copied..]);
    Some(out)
}

/// [`rewrite`] of text that a view or a function brought into a statement.
pub(super) async fn in_new_text(
    database: &Arc<Database>,
    temps: &[TempTable],
    text: String,
    tx: Option<TxId>,
) -> Result<String, Refusal> {
    if !mentioned(&text) {
        return Ok(text);
    }
    let read = rewrite(database, temps, &text, tx, false).await?;
    Ok(read.unwrap_or(text))
}

/// A table of a user's, as a `FROM` names it.
struct Table {
    /// As the session names it, and as it is stored.
    shown: String,
    columns: Vec<String>,
    /// A column that is never NULL.
    never_null: Option<String>,
    /// The columns that name one row, or none.
    key: Vec<String>,
    parent: bool,
}

/// One query in parentheses, or the statement.
struct Level {
    tokens: Range<usize>,
    /// The query around it, and its opening parenthesis there.
    around: Option<(usize, usize)>,
}

/// A `SELECT`, or what a write reads and returns, whose `FROM` gives names.
struct Arm {
    /// The tokens that see those names.
    reach: Range<usize>,
    from: Range<usize>,
    /// With whether each is joined: a joined table's column is not seen
    /// without its table's name, as in PostgreSQL. `None` for a `FROM` that
    /// is not read here.
    items: Option<Vec<(Item, bool)>>,
    /// The first item is written.
    writes: bool,
    merges: bool,
    /// The select list, or the `RETURNING` one.
    list: Range<usize>,
    group: Range<usize>,
    order: Range<usize>,
    /// Joined by `USING` or `NATURAL`.
    merges_columns: bool,
    /// Grouped by `ROLLUP`, `CUBE` or `GROUPING SETS`: what it groups by is
    /// NULL in some of its rows.
    rolls: bool,
}

/// Where a reference was found.
struct Found {
    level: usize,
    arm: usize,
    item: usize,
    /// In the query the reference stands in.
    own: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum Form {
    Oid,
    Name,
}

enum Value {
    /// The same for every row.
    Constant,
    /// NULL where the named column is.
    Nullable(String),
    /// The columns of a relation read, or of the one written.
    Read,
    Target,
    /// By the key of the row written, a row of the relation of this name.
    ByKey(String),
}

struct Reader<'a> {
    database: &'a Database,
    temps: &'a [TempTable],
    parents: &'a HashMap<String, Option<ByKey>>,
    described: bool,
    text: &'a str,
    toks: &'a [Tok<'a>],
    spans: &'a [Range<usize>],
    level_of: Vec<usize>,
    levels: Vec<Level>,
    arms: Vec<Option<Vec<Arm>>>,
    ctes: Vec<CteItem>,
}

const SET_OPERATIONS: &[&str] = &["UNION", "INTERSECT", "EXCEPT"];

/// The words an expression can follow. After any other word, `tableoid` is
/// an alias or a name.
const BEFORE_AN_EXPRESSION: &[&str] = &[
    "SELECT", "DISTINCT", "ALL", "WHERE", "AND", "OR", "NOT", "ON", "HAVING", "BY", "RETURNING", "CASE", "WHEN", "THEN",
    "ELSE", "IN", "LIKE", "ILIKE", "BETWEEN", "SYMMETRIC", "ESCAPE",
];

impl<'a> Reader<'a> {
    fn is(&self, i: usize, kw: &str) -> bool {
        self.toks.get(i).is_some_and(|t| is_kw(t, kw))
    }

    fn punct(&self, i: usize, c: char) -> bool {
        self.toks.get(i) == Some(&Tok::Punct(c))
    }

    fn find(&self, range: Range<usize>, words: &[&str]) -> Option<usize> {
        lock_set::find_at_depth(self.toks, range, |i| words.iter().any(|w| self.is(i, w)))
    }

    fn find_from(&self, range: Range<usize>) -> Option<usize> {
        lock_set::find_at_depth(self.toks, range, |i| self.is(i, "FROM") && !(i > 0 && self.is(i - 1, "DISTINCT")))
    }

    fn is_the_column(&self, i: usize) -> bool {
        match self.toks[i] {
            Tok::Word { text, quoted: true } => text == NAME,
            Tok::Word { text, quoted: false } => text.eq_ignore_ascii_case(NAME),
            _ => false,
        }
    }

    /// The table a `FROM` calls `name`; `None` for a view, a catalogue and
    /// what is not there.
    fn table(&self, name: &str) -> Option<Table> {
        if catalogue_relation_oid(name).is_some() || name.get(..3).is_some_and(|p| p.eq_ignore_ascii_case("pg_")) {
            return None;
        }
        let lower = name.to_ascii_lowercase();
        for name in [name, lower.as_str()] {
            let temporary = self.temps.iter().find(|t| t.name == name);
            let shown = name.replace(' ', SPACE_IN_NAME);
            let stored = temporary.map_or(shown.as_str(), |t| t.real.as_str());
            let Some(view) = self.database.schema_view(stored) else { continue };
            let schema = view.schema();
            let fields = crate::core::rql::nullable::visible_fields(&schema.fields);
            let never_null = fields.iter().find(|f| !crate::core::rql::nullable::is_nullable(&f.name, &schema.fields));
            return Some(Table {
                never_null: never_null.map(|f| f.name.clone()),
                columns: fields.iter().map(|f| f.name.clone()).collect(),
                key: crate::core::rql::triggers::key_columns(schema).unwrap_or_default(),
                parent: temporary.is_none() && self.parents.contains_key(name),
                shown,
            });
        }
        None
    }

    /// The token a place in the text is at.
    fn token_at(&self, at: usize) -> usize {
        self.spans.partition_point(|s| s.start < at)
    }

    /// The table `item` reads: not a `WITH` query of its name.
    fn table_of(&self, item: &Item) -> Option<Table> {
        let Source::Relation(name) = &item.source else { return None };
        if lock_set::cte_at(&self.ctes, name, self.token_at(item.span.start)).is_some() {
            return None;
        }
        self.table(name)
    }

    /// Whether what `item` reads, which is no table, may have a column of
    /// this name.
    fn may_give_it(&self, item: &Item) -> bool {
        let named = |tokens: Range<usize>| tokens.into_iter().any(|i| self.is_the_column(i));
        match &item.source {
            Source::Query(at) => named(self.token_at(at.start)..self.token_at(at.end)),
            Source::Function => false,
            Source::Relation(name) => match lock_set::cte_at(&self.ctes, name, self.token_at(item.span.start)) {
                Some(cte) => {
                    let at = self.ctes[cte].name_at;
                    let body = (at..self.toks.len())
                        .find(|&i| self.punct(i, '(') && (self.is(i - 1, "AS") || self.is(i - 1, "MATERIALIZED")))
                        .unwrap_or(at);
                    named(at..lock_set::past_parens(self.toks, body))
                }
                None => true,
            },
        }
    }

    /// The items of the `FROM` list `range`.
    fn read_items(&self, range: Range<usize>) -> Option<Vec<(Item, bool)>> {
        if range.is_empty() {
            return Some(Vec::new());
        }
        let found = items(self.toks, self.spans, range.clone())?;
        let mut joined: Vec<Range<usize>> = Vec::new();
        let mut start = range.start;
        while start < range.end {
            let end = lock_set::find_at_depth(self.toks, start..range.end, |i| self.punct(i, ',')).unwrap_or(range.end);
            if self.find(start..end, &["JOIN"]).is_some() {
                joined.push(self.spans[start].start..self.spans[end - 1].end);
            }
            start = end + 1;
        }
        Some(
            found
                .into_iter()
                .map(|item| {
                    let is_joined = joined.iter().any(|part| part.contains(&item.span.start));
                    (item, is_joined)
                })
                .collect(),
        )
    }

    /// The `SELECT`s of `range`, one after the other's `UNION`.
    fn selects(&self, range: Range<usize>, out: &mut Vec<Arm>) {
        let mut start = range.start;
        while start < range.end {
            let end = self.find(start..range.end, SET_OPERATIONS).unwrap_or(range.end);
            if let Some(select) = self.find(start..end, &["SELECT"]) {
                out.push(self.select(select, end));
            }
            start = end + 1;
        }
    }

    fn select(&self, at: usize, end: usize) -> Arm {
        let mut list = at + 1;
        if self.is(list, "DISTINCT") || self.is(list, "ALL") {
            list += 1;
            if self.is(list, "ON") && self.is(list - 1, "DISTINCT") && self.punct(list + 1, '(') {
                list = lock_set::past_parens(self.toks, list + 1);
            }
        }
        let list = list.min(end);
        let from = self.find_from(list..end);
        let tail = self.find(from.map_or(list, |f| f + 1)..end, TAIL).unwrap_or(end);
        let clause = |word: &str, until: &[&str]| match self.find(tail..end, &[word]) {
            Some(at) if self.is(at + 1, "BY") => at + 2..self.find(at + 2..end, until).unwrap_or(end),
            _ => end..end,
        };
        let from = from.map_or(tail..tail, |f| f + 1..tail);
        let group = clause("GROUP", &["HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]);
        Arm {
            rolls: group.clone().any(|k| ["ROLLUP", "CUBE", "GROUPING"].iter().any(|w| self.is(k, w))),
            reach: at..end,
            items: self.read_items(from.clone()),
            merges_columns: self.find(from.clone(), &["USING", "NATURAL"]).is_some(),
            writes: false,
            merges: false,
            list: list..if from.is_empty() { tail } else { from.start - 1 },
            group,
            order: clause("ORDER", &["LIMIT", "OFFSET", "FETCH", "FOR"]),
            from,
        }
    }

    /// The arms of the query `tokens`.
    fn read_arms(&self, tokens: Range<usize>) -> Vec<Arm> {
        let mut out = Vec::new();
        let mut end = tokens.end;
        while end > tokens.start && self.punct(end - 1, ';') {
            end -= 1;
        }
        let Some(verb) = self.find(tokens.start..end, &["SELECT", "INSERT", "UPDATE", "DELETE", "MERGE"]) else { return out };
        if self.is(verb, "SELECT") {
            self.selects(verb..end, &mut out);
            return out;
        }
        let returning = self.find(verb..end, &["RETURNING"]);
        let write = |reach: usize, items: Option<Vec<(Item, bool)>>, from: Range<usize>, merges: bool| Arm {
            reach: reach.min(end)..end,
            merges_columns: self.find(from.clone(), &["USING", "NATURAL"]).is_some(),
            from,
            items,
            writes: true,
            merges,
            list: returning.map_or(end..end, |r| r + 1..end),
            group: end..end,
            order: end..end,
            rolls: false,
        };
        let both = |target: Range<usize>, read: Range<usize>| {
            let mut all = self.read_items(target)?;
            all.extend(self.read_items(read)?);
            Some(all)
        };
        let clauses = &["WHERE", "RETURNING"];
        if self.is(verb, "INSERT") {
            let tail = lock_set::find_at_depth(self.toks, verb..end, |i| {
                self.is(i, "RETURNING") || (self.is(i, "ON") && self.is(i + 1, "CONFLICT"))
            })
            .unwrap_or(end);
            if let Some(select) = self.find(verb..tail, &["SELECT"]) {
                self.selects(select..tail, &mut out);
            }
            let target = lock_set::relation_span_at(self.toks, verb + 2).filter(|_| self.is(verb + 1, "INTO"));
            if let Some((name, start, next)) = target {
                let aliased = self.is(next, "AS");
                let label = if aliased { lock_set::label_of(self.toks, next, &name) } else { name.clone() };
                let span = self.spans[start].start..self.spans[next - 1].end;
                let item = Item { source: Source::Relation(name), label, span, aliased, nullable: false };
                out.push(write(tail, Some(vec![(item, false)]), end..end, false));
            }
        } else if self.is(verb, "UPDATE") {
            if let Some(set) = self.find(verb + 1..end, &["SET"]) {
                let from = match self.find_from(set..end) {
                    Some(at) => at + 1..self.find(at + 1..end, clauses).unwrap_or(end),
                    None => end..end,
                };
                out.push(write(set + 1, both(verb + 1..set, from.clone()), from, false));
            }
        } else if self.is(verb, "DELETE") {
            let named = self.find(verb + 1..end, &["USING", "WHERE", "RETURNING"]).unwrap_or(end);
            let from = if self.is(named, "USING") && named < end {
                named + 1..self.find(named + 1..end, clauses).unwrap_or(end)
            } else {
                end..end
            };
            out.push(write(named, both((verb + 2).min(named)..named, from.clone()), from, false));
        } else if let Some(using) = self.find(verb..end, &["USING"])
            && let Some(on) = self.find(using..end, &["ON"])
        {
            let from = using + 1..on;
            let start = if self.is(verb + 1, "INTO") { verb + 2 } else { verb + 1 };
            out.push(write(on, both(start..using, from.clone()), from, true));
        }
        out
    }

    fn read_level(&mut self, level: usize) {
        if self.arms[level].is_none() {
            let arms = self.read_arms(self.levels[level].tokens.clone());
            self.arms[level] = Some(arms);
        }
    }

    fn arms_of(&self, level: usize) -> &[Arm] {
        self.arms[level].as_deref().unwrap_or_default()
    }

    /// The relation whose `tableoid` the token `at` reads; `None` leaves it
    /// as it is written.
    fn resolve(&mut self, mut at: usize, qualifier: Option<&str>) -> Result<Option<Found>, Refusal> {
        let mut level = self.level_of[at];
        let mut own = true;
        loop {
            self.read_level(level);
            if let Some((n, arm)) = self.arms_of(level).iter().enumerate().find(|(_, arm)| arm.reach.contains(&at)) {
                let Some(items) = &arm.items else { return Ok(None) };
                // A derived table sees what stands beside it only when it is
                // LATERAL.
                let apart = !own
                    && arm.from.contains(&at)
                    && !self.is(at - 1, "LATERAL")
                    && items.iter().any(|(item, _)| item.span.start == self.spans[at].start);
                let found = |item: usize| Found { level, arm: n, item, own };
                if let Some(qualifier) = qualifier.filter(|_| !apart) {
                    let named = items
                        .iter()
                        .position(|(item, _)| item.label == qualifier)
                        .or_else(|| items.iter().position(|(item, _)| item.label.eq_ignore_ascii_case(qualifier)));
                    if let Some(k) = named {
                        let has = self.table_of(&items[k].0).is_some_and(|t| !t.columns.iter().any(|c| c == NAME));
                        return Ok(has.then(|| found(k)));
                    }
                } else if qualifier.is_none() && !apart {
                    let mut seen = Vec::new();
                    for (k, (item, joined)) in items.iter().enumerate() {
                        match self.table_of(item) {
                            Some(table) if table.columns.iter().any(|c| c == NAME) => return Ok(None),
                            Some(_) if *joined => {}
                            Some(_) => seen.push(k),
                            None if self.may_give_it(item) => return Ok(None),
                            None => {}
                        }
                    }
                    match seen.as_slice() {
                        [] => {}
                        [one] => return Ok(Some(found(*one))),
                        _ => return Err(("42702", format!("column reference \"{NAME}\" is ambiguous"))),
                    }
                }
            }
            let Some((around, open)) = self.levels[level].around else { return Ok(None) };
            (level, at, own) = (around, open, false);
        }
    }

    /// Whether the token `at`, a bare `tableoid`, is a column that is read.
    fn stands_as_a_column(&self, at: usize) -> bool {
        let Some(before) = at.checked_sub(1) else { return false };
        match &self.toks[before] {
            Tok::Word { quoted: false, .. } => {
                if BEFORE_AN_EXPRESSION.iter().any(|w| self.is(before, w)) {
                    return true;
                }
                // `x IS DISTINCT FROM tableoid`.
                self.is(before, "FROM") && before > 0 && self.is(before - 1, "DISTINCT")
            }
            Tok::Word { .. } | Tok::Other | Tok::Punct(']' | '.' | ':') => false,
            // After a list in parentheses it is an alias, but for the one
            // that `DISTINCT ON` has.
            Tok::Punct(')') => {
                let mut depth = 0usize;
                for i in (0..=before).rev() {
                    match self.toks[i] {
                        Tok::Punct(')') => depth += 1,
                        Tok::Punct('(') => {
                            depth -= 1;
                            if depth == 0 {
                                return i > 1 && self.is(i - 1, "ON") && self.is(i - 2, "DISTINCT");
                            }
                        }
                        _ => {}
                    }
                }
                false
            }
            Tok::Punct(_) => {
                // `USING (tableoid)`, `x AS s (id, tableoid)`: names.
                let mut depth = 0usize;
                for i in (0..=before).rev() {
                    match self.toks[i] {
                        Tok::Punct(')') => depth += 1,
                        Tok::Punct('(') if depth > 0 => depth -= 1,
                        Tok::Punct('(') => {
                            const NO_ALIAS: &[&str] = &["OVER", "FILTER", "VALUES", "ANY", "SOME", "IS", "OVERLAPS"];
                            return !(i > 0 && self.is(i - 1, "USING"))
                                && !(i > 1
                                    && matches!(self.toks[i - 1], Tok::Word { .. })
                                    && !lock_set::reserved(&self.toks[i - 1])
                                    && !BEFORE_AN_EXPRESSION.iter().chain(NO_ALIAS).any(|w| self.is(i - 1, w))
                                    && (self.is(i - 2, "AS") || self.punct(i - 2, ')')));
                        }
                        Tok::Word { .. } if depth == 0 && self.is(i, "SELECT") => return true,
                        _ => {}
                    }
                }
                true
            }
        }
    }

    /// The type a cast at `i` is to, in lower case, and the token past it.
    fn cast_at(&self, i: usize) -> Option<(String, usize)> {
        if !self.punct(i, ':') || !self.punct(i + 1, ':') {
            return None;
        }
        self.type_at(i + 2)
    }

    fn type_at(&self, mut i: usize) -> Option<(String, usize)> {
        if self.is(i, "pg_catalog") && self.punct(i + 1, '.') {
            i += 2;
        }
        match self.toks.get(i)? {
            Tok::Word { text, .. } => Some((text.to_ascii_lowercase(), i + 1)),
            _ => None,
        }
    }

    /// The item of the list `list` that holds the token `at`.
    fn item_in(&self, list: &Range<usize>, at: usize) -> Option<Range<usize>> {
        if !list.contains(&at) {
            return None;
        }
        let mut depth = 0usize;
        let mut start = list.start;
        for i in list.clone() {
            match self.toks[i] {
                Tok::Punct('(' | '[') => depth += 1,
                Tok::Punct(')' | ']') => depth = depth.saturating_sub(1),
                Tok::Punct(',') if depth == 0 => {
                    if i > at {
                        return Some(start..i);
                    }
                    start = i + 1;
                }
                _ => {}
            }
        }
        Some(start..list.end)
    }

    /// Whether `item` is the reference `at` and casts of it alone, which
    /// PostgreSQL names by the column.
    fn is_named_by(&self, item: &Range<usize>, at: &Range<usize>) -> bool {
        let mut depth = 0usize;
        for i in item.start..at.start {
            match self.toks[i] {
                Tok::Punct('(') => depth += 1,
                _ if self.is(i, "CAST") && self.punct(i + 1, '(') => {}
                _ => return false,
            }
        }
        let mut i = at.end;
        while i < item.end {
            if let Some((_, next)) = self.cast_at(i) {
                i = if self.punct(next, '(') { lock_set::past_parens(self.toks, next) } else { next };
            } else if self.punct(i, ')') && depth > 0 {
                depth -= 1;
                i += 1;
            } else if self.is(i, "AS") && depth > 0 {
                let Some(close) = closing(self.toks, i) else { return false };
                i = close;
            } else {
                return false;
            }
        }
        depth == 0
    }

    /// The partitions of the table `item` names, by their keys.
    fn by_key(&self, item: &Item) -> Option<(&str, &ByKey)> {
        let Source::Relation(name) = &item.source else { return None };
        let lower = name.to_ascii_lowercase();
        [name.as_str(), lower.as_str()].iter().find_map(|name| {
            let (name, by_key) = self.parents.get_key_value(*name)?;
            Some((name.as_str(), by_key.as_ref()?))
        })
    }

    /// Whether the token `k` is the name of an aggregate that is called, and
    /// not over a window.
    fn calls_an_aggregate(&self, k: usize) -> bool {
        if !matches!(self.toks[k], Tok::Word { quoted: false, .. })
            || !self.punct(k + 1, '(')
            || !crate::core::sql_scan::contains_aggregate_call(&self.text[self.spans[k].start..self.spans[k + 1].end])
        {
            return false;
        }
        let mut after = lock_set::past_parens(self.toks, k + 1);
        if self.is(after, "WITHIN") && self.is(after + 1, "GROUP") {
            after = lock_set::past_parens(self.toks, after + 2);
        }
        if self.is(after, "FILTER") {
            after = lock_set::past_parens(self.toks, after + 1);
        }
        !self.is(after, "OVER")
    }

    /// The parenthesis the token `at` stands in, no further back than `from`.
    fn opening(&self, from: usize, at: usize) -> Option<usize> {
        let mut depth = 0usize;
        (from..at).rev().find(|&k| match self.toks[k] {
            Tok::Punct(')') => {
                depth += 1;
                false
            }
            Tok::Punct('(') if depth > 0 => {
                depth -= 1;
                false
            }
            Tok::Punct('(') => true,
            _ => false,
        })
    }

    /// How `arm`, grouped or with an aggregate, reads its table's column at
    /// the token `i`.
    fn grouped(&self, level: usize, arm: &Arm, i: usize, table: &Table) -> Grouped {
        if arm.writes {
            return Grouped::Fine;
        }
        let end = arm.reach.end;
        let having = match self.find(arm.from.end.max(arm.list.end)..end, &["HAVING"]) {
            Some(at) => at + 1..self.find(at + 1..end, &["WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]).unwrap_or(end),
            None => end..end,
        };
        if ![&arm.list, &arm.order, &having].iter().any(|place| place.contains(&i)) {
            return Grouped::Fine;
        }
        let aggregates = |range: &Range<usize>| range.clone().any(|k| self.level_of[k] == level && self.calls_an_aggregate(k));
        if arm.group.is_empty() && having.is_empty() && !aggregates(&arm.list) && !aggregates(&arm.order) {
            return Grouped::Fine;
        }
        let mut inside = i;
        while let Some(open) = self.opening(arm.reach.start, inside) {
            if open > 0 && (self.is(open - 1, "FILTER") || self.is(open - 1, "GROUP") || self.calls_an_aggregate(open - 1)) {
                return Grouped::Fine;
            }
            inside = open;
        }
        if arm.group.clone().any(|k| self.is_the_column(k)) {
            return Grouped::Fine;
        }
        // By an item of the list that has the column: its number, or its name.
        let mut list = Vec::new();
        let mut at = arm.list.start;
        while let Some(item) = self.item_in(&arm.list, at) {
            at = item.end + 1;
            list.push(item);
        }
        let has_it = |item: &Range<usize>| item.clone().any(|k| self.is_the_column(k));
        let by_an_item = arm.group.clone().any(|k| match &self.toks[k] {
            Tok::Word { text, quoted } => list.iter().any(|item| {
                item.len() > 1
                    && matches!(&self.toks[item.end - 1], Tok::Word { text: alias, quoted: q }
                        if lock_set::column_key(alias, *q) == lock_set::column_key(text, *quoted))
                    && has_it(item)
            }),
            _ => self.text[self.spans[k].clone()].parse::<usize>().is_ok_and(|n| n > 0 && list.get(n - 1).is_some_and(has_it)),
        });
        if by_an_item {
            return Grouped::Fine;
        }
        let names = |column: &String| {
            arm.group
                .clone()
                .any(|k| matches!(&self.toks[k], Tok::Word { text, quoted } if lock_set::column_key(text, *quoted) == *column))
        };
        if !arm.rolls && !table.key.is_empty() && table.key.iter().all(names) {
            return Grouped::ByRow;
        }
        Grouped::No
    }

    /// What the reference at the token `i` reads.
    fn value_of(&self, found: &Found, i: usize, anew: &mut HashSet<(usize, usize, usize)>) -> Result<(Value, Table), Refusal> {
        let arm = &self.arms_of(found.level)[found.arm];
        let item = &arm.items.as_ref().expect("its items were read")[found.item].0;
        let table = self.table_of(item).expect("it was found there");
        if self.described {
            return Ok((Value::Constant, table));
        }
        let target = arm.writes && found.item == 0;
        if arm.merges && table.parent && target {
            let Some((name, _)) = self.by_key(item) else {
                let message = format!(
                    "{NAME} of the table a MERGE writes is not supported where its partitions are made as rows come: \"{}\" is one",
                    table.shown
                );
                return Err(("0A000", message));
            };
            return Ok((Value::ByKey(name.to_string()), table));
        }
        // An `UPDATE` that sets the key, where the row it gives back may be in
        // another partition than it was.
        if target
            && table.parent
            && arm.list.contains(&i)
            && self.is(arm.reach.start.wrapping_sub(1), "SET")
            && let Some((name, by_key)) = self.by_key(item)
        {
            let end = self.find(arm.reach.clone(), &["FROM", "WHERE", "RETURNING"]).unwrap_or(arm.reach.end);
            let sets_the_key = self.toks[arm.reach.start..end]
                .iter()
                .any(|t| matches!(t, Tok::Word { text, quoted } if by_key.is_key(&lock_set::column_key(text, *quoted))));
            if sets_the_key {
                return Ok((Value::ByKey(name.to_string()), table));
            }
        }
        if (arm.merges && table.parent) || (arm.rolls && !table.parent) {
            anew.insert((found.level, found.arm, found.item));
            return Ok((Value::Read, table));
        }
        let value = match &table.never_null {
            _ if table.parent => {
                if target { Value::Target } else { Value::Read }
            }
            _ if !item.nullable => Value::Constant,
            Some(column) => Value::Nullable(format!("{}.{}", bare(&item.label), quote_ident(column))),
            None => {
                anew.insert((found.level, found.arm, found.item));
                Value::Read
            }
        };
        Ok((value, table))
    }
}

/// How a grouped query reads the column.
#[derive(PartialEq)]
enum Grouped {
    Fine,
    /// It is grouped by the table's key, which says what the column is.
    ByRow,
    No,
}

/// The parenthesis that closes the group the token `at` stands in.
fn closing(toks: &[Tok<'_>], at: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (i, t) in toks.iter().enumerate().skip(at) {
        match t {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') if depth == 0 => return Some(i),
            Tok::Punct(')') => depth -= 1,
            _ => {}
        }
    }
    None
}

/// The queries of a statement, and for each token the one it stands in.
fn levels(toks: &[Tok<'_>]) -> (Vec<Level>, Vec<usize>) {
    let mut levels = vec![Level { tokens: 0..toks.len(), around: None }];
    let mut level_of = Vec::with_capacity(toks.len());
    let mut open: Vec<usize> = Vec::new();
    let mut current = 0;
    for (i, t) in toks.iter().enumerate() {
        if *t == Tok::Punct(')')
            && let Some(outer) = open.pop()
        {
            if outer != current {
                levels[current].tokens.end = i;
            }
            current = outer;
        }
        level_of.push(current);
        if *t == Tok::Punct('(') {
            open.push(current);
            let next = toks.get(i + 1);
            if ["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| next.is_some_and(|n| is_kw(n, w))) {
                levels.push(Level { tokens: i + 1..toks.len(), around: Some((current, i)) });
                current = levels.len() - 1;
            }
        }
    }
    (levels, level_of)
}

/// [`rewrite`] of `text`, whose names are folded.
fn written(
    database: &Database,
    temps: &[TempTable],
    text: &str,
    parents: &HashMap<String, Option<ByKey>>,
    described: bool,
) -> Result<Option<String>, Refusal> {
    let (toks, spans) = lock_set::tokens_spanned(text);
    let (levels, level_of) = levels(&toks);
    let mut reader = Reader {
        database,
        temps,
        parents,
        described,
        text,
        arms: levels.iter().map(|_| None).collect(),
        levels,
        level_of,
        ctes: lock_set::cte_items(&toks),
        toks: &toks,
        spans: &spans,
    };
    let mut edits: Vec<(Range<usize>, String)> = Vec::new();
    // The lists that have an output column of this name, and what it shows.
    let mut named: HashMap<(usize, usize), Option<Form>> = HashMap::new();
    // The tables read through a derived table that has the column.
    let mut anew: HashSet<(usize, usize, usize)> = HashSet::new();
    // The queries grouped by a partitioned table's key alone.
    let mut by_row: HashSet<(usize, usize, String)> = HashSet::new();
    let mut reads = contains_ignore_ascii_case(text, READ_OID.as_bytes());
    for i in 0..toks.len() {
        if !reader.is_the_column(i) || reader.punct(i + 1, '(') || reader.punct(i + 1, '.') {
            continue;
        }
        if i % 256 == 0
            && let Some(reason) = crate::core::cancel::tripped()
        {
            let message = reason.eval_error().as_str().to_string();
            return Err((sqlstate_for(&message), message));
        }
        let own_level = reader.level_of[i];
        reader.read_level(own_level);
        let own_arm = reader.arms_of(own_level).iter().position(|arm| arm.reach.contains(&i));
        let mut at = i..i + 1;
        let mut qualifier = None;
        if i > 1
            && reader.punct(i - 1, '.')
            && let Tok::Word { text, quoted } = toks[i - 2]
        {
            qualifier = Some(lock_set::column_key(text, quoted));
            at.start = i - 2;
            while at.start > 1 && reader.punct(at.start - 1, '.') && matches!(toks[at.start - 2], Tok::Word { .. }) {
                at.start -= 2;
            }
        } else if !reader.stands_as_a_column(i) {
            // `… AS tableoid`, which an ORDER BY may name.
            if let Some(arm) = own_arm.filter(|&n| reader.arms_of(own_level)[n].list.contains(&i)) {
                named.insert((own_level, arm), None);
            }
            continue;
        }
        // `SET a = 1, tableoid = …` is refused where the column is not found.
        if reader.punct(i + 1, '=')
            && reader.punct(at.start.saturating_sub(1), ',')
            && let Some(arm) = own_arm.map(|n| &reader.arms_of(own_level)[n])
            && arm.writes
            && reader.find(arm.reach.start..i, &["FROM", "WHERE", "RETURNING"]).is_none()
        {
            continue;
        }
        let Some(found) = reader.resolve(i, qualifier.as_deref())? else { continue };
        // `(tableoid)::regclass`.
        while at.start > 0
            && reader.punct(at.start - 1, '(')
            && reader.punct(at.end, ')')
            && reader.cast_at(at.end + 1).is_some()
            && !at.start.checked_sub(2).is_some_and(|k| {
                matches!(toks[k], Tok::Word { .. }) && !BEFORE_AN_EXPRESSION.iter().any(|w| reader.is(k, w))
            })
        {
            at = at.start - 1..at.end + 1;
        }
        // The casts this has the value of.
        let in_cast = |reader: &Reader<'_>, at: &Range<usize>| -> Option<(String, Range<usize>)> {
            if at.start < 2 || !reader.punct(at.start - 1, '(') || !reader.is(at.start - 2, "CAST") || !reader.is(at.end, "AS") {
                return None;
            }
            let (to, next) = reader.type_at(at.end + 1)?;
            reader.punct(next, ')').then(|| (to, at.start - 2..next + 1))
        };
        let cast = |reader: &Reader<'_>, at: &Range<usize>| {
            reader.cast_at(at.end).map(|(to, next)| (to, at.start..next)).or_else(|| in_cast(reader, at))
        };
        let mut regclass = false;
        let mut form = Form::Oid;
        let mut settled = false;
        while let Some((to, wider)) = cast(&reader, &at) {
            match to.as_str() {
                "regclass" if !regclass => regclass = true,
                "oid" | "int8" | "bigint" => (regclass, settled) = (false, false),
                "text" if regclass => (form, settled) = (Form::Name, true),
                "varchar" | "name" if regclass => {
                    (form, settled) = (Form::Name, true);
                    break;
                }
                _ => break,
            }
            at = wider;
            if settled {
                break;
            }
        }
        if regclass && !settled {
            let compares = |k: usize| matches!(toks.get(k), Some(Tok::Punct('=' | '<' | '>' | '!')));
            let compared = compares(at.end)
                || at.start.checked_sub(1).is_some_and(|k| compares(k) || reader.is(k, "FROM") || reader.is(k, "BETWEEN"))
                || ["IN", "NOT", "BETWEEN", "IS"].iter().any(|w| reader.is(at.end, w));
            // `x IN (SELECT tableoid::regclass …)`.
            let asked = reader.levels[own_level].around.and_then(|(_, open)| open.checked_sub(1)).is_some_and(|k| {
                compares(k) || ["IN", "ANY", "ALL", "SOME"].iter().any(|w| reader.is(k, w))
            }) && own_arm.is_some_and(|n| reader.arms_of(own_level)[n].list.contains(&i));
            form = if compared || asked { Form::Oid } else { Form::Name };
        }
        let (value, table) = reader.value_of(&found, i, &mut anew)?;
        reads |= matches!(value, Value::Read);
        let label = {
            let arm = &reader.arms_of(found.level)[found.arm];
            let items = arm.items.as_deref().unwrap_or_default();
            if found.own && items.len() == 1 { String::new() } else { format!("{}.", bare(&items[found.item].0.label)) }
        };
        let by_key = |name: &str, form: Form| {
            let item = &reader.arms_of(found.level)[found.arm].items.as_ref().expect("its items were read")[found.item].0;
            let partitions = parents.get(name).and_then(Option::as_ref).expect("it was found there");
            partitions.case(&bare(&item.label), if form == Form::Oid { oid_text } else { name_text })
        };
        let write = |form: Form| {
            let plain = match form {
                Form::Oid => oid_text(&table.shown),
                Form::Name => name_text(&table.shown),
            };
            match &value {
                Value::Constant => plain,
                Value::Nullable(column) => format!("CASE WHEN {column} IS NULL THEN NULL ELSE {plain} END"),
                Value::Read => format!("{label}{}", if form == Form::Oid { READ_OID } else { READ_NAME }),
                Value::Target => (if form == Form::Oid { TARGET_OID } else { TARGET_NAME }).to_string(),
                Value::ByKey(name) => by_key(name, form),
            }
        };
        let span = spans[at.start].start..spans[at.end - 1].end;
        let arm = own_arm.map(|n| (n, &reader.arms_of(own_level)[n]));
        // Grouped by the one it is grouped by the other, so both may be
        // selected.
        if let Some(item) = arm.and_then(|(_, arm)| reader.item_in(&arm.group, i)) {
            // Alone in a list of sets, or beside others in one set.
            if item != at
                && matches!(value, Value::Read)
                && item.clone().any(|k| ["ROLLUP", "CUBE", "GROUPING"].iter().any(|w| reader.is(k, w)))
                && at.start.checked_sub(1).is_some_and(|k| reader.punct(k, '(') || reader.punct(k, ','))
                && (reader.punct(at.end, ')') || reader.punct(at.end, ','))
            {
                let both = format!("{}, {}", write(Form::Oid), write(Form::Name));
                let of_sets = reader
                    .opening(item.start, at.start)
                    .and_then(|open| open.checked_sub(1))
                    .is_some_and(|k| ["ROLLUP", "CUBE", "SETS"].iter().any(|w| reader.is(k, w)));
                edits.push((span, if of_sets { format!("({both})") } else { both }));
                continue;
            }
            if item == at && !matches!(value, Value::Constant) {
                edits.push((span, format!("{}, {}", write(Form::Oid), write(Form::Name))));
                continue;
            }
        }
        if let Some((n, arm)) = arm
            && let Some(item) = reader.item_in(&arm.order, i)
            && item.start == at.start
            && (at.end..item.end).all(|k| ["ASC", "DESC", "NULLS", "FIRST", "LAST"].iter().any(|w| reader.is(k, w)))
            && let Some(shown) = named.get(&(own_level, n))
        {
            // The output column's own name, or one it has the value of.
            if at.len() == 1 && qualifier.is_none() {
                continue;
            }
            if shown.is_some_and(|shown| shown == form || matches!(value, Value::Constant)) {
                edits.push((span, NAME.to_string()));
                continue;
            }
        }
        if found.own
            && let Some((n, arm)) = arm
        {
            match reader.grouped(own_level, arm, i, &table) {
                Grouped::No => {
                    let name = &arm.items.as_deref().unwrap_or_default()[found.item].0.label;
                    let message = format!("column \"{name}.{NAME}\" must appear in the GROUP BY clause or be used in an aggregate function");
                    return Err(("42803", message));
                }
                Grouped::ByRow if matches!(value, Value::Read) => {
                    by_row.insert((own_level, n, label.clone()));
                }
                Grouped::ByRow | Grouped::Fine => {}
            }
        }
        let mut new = write(form);
        let operator = |k: Option<usize>| {
            k.and_then(|k| toks.get(k)).is_some_and(|t| matches!(t, Tok::Punct(c) if !matches!(c, '(' | ')' | ',' | ';')))
        };
        if matches!(value, Value::Nullable(_) | Value::ByKey(_)) && (operator(at.start.checked_sub(1)) || operator(Some(at.end))) {
            new = format!("({new})");
        }
        // PostgreSQL names the item by the column.
        if let Some((n, arm)) = arm
            && let Some(item) = reader.item_in(&arm.list, i)
            && reader.is_named_by(&item, &at)
            && !reader.levels[own_level].around.is_some_and(|(_, open)| {
                open > 0 && ["ARRAY", "IN", "ANY", "ALL", "SOME", "EXISTS"].iter().any(|w| reader.is(open - 1, w))
            })
        {
            named.insert((own_level, n), Some(form).filter(|_| item == at));
            if item.end == at.end {
                new.push_str(&format!(" AS {NAME}"));
            } else {
                let end = spans[item.end - 1].end;
                edits.push((end..end, format!(" AS {NAME}")));
            }
        }
        edits.push((span, new));
    }
    for (level, arm, label) in by_row {
        let end = spans[reader.arms_of(level)[arm].group.end - 1].end;
        edits.push((end..end, format!(", {label}{READ_OID}, {label}{READ_NAME}")));
    }
    if reads && !described {
        write_stars_out(&mut reader, &anew, &mut edits)?;
    }
    for (level, arm, item) in anew {
        let item = &reader.arms_of(level)[arm].items.as_ref().expect("its items were read")[item].0;
        let table = reader.table_of(item).expect("it was found there");
        // (A partitioned table's rows bring them along.)
        let both = match table.parent {
            true => format!("{READ_OID}, {READ_NAME}"),
            false => {
                let (oid, name) = values_of(&table.shown);
                format!("{oid} AS {READ_OID}, {name} AS {READ_NAME}")
            }
        };
        let columns: Vec<String> = table.columns.iter().map(|c| quote_ident(c)).collect();
        let mut query = format!(
            "(SELECT {}, {both} FROM {})",
            columns.join(", "),
            &reader.text[item.span.clone()]
        );
        if !item.aliased {
            query.push_str(&format!(" AS {}", bare(&item.label)));
        }
        edits.push((item.span.clone(), query));
    }
    if edits.is_empty() {
        return Ok(None);
    }
    edits.sort_by_key(|(span, _)| (span.start, span.end));
    let mut out = String::with_capacity(text.len() + 32 * edits.len());
    let mut copied = 0;
    for (span, new) in edits {
        out.push_str(&text[copied..span.start]);
        out.push_str(&new);
        copied = span.end;
    }
    out.push_str(&text[copied..]);
    Ok(Some(out))
}

/// Each `*` that would show the columns this module gives a relation, as the
/// relation's own; and each `NATURAL` join that would join by them, by the
/// columns it has in common without.
fn write_stars_out(
    reader: &mut Reader<'_>,
    anew: &HashSet<(usize, usize, usize)>,
    edits: &mut Vec<(Range<usize>, String)>,
) -> Result<(), Refusal> {
    for level in 0..reader.levels.len() {
        reader.read_level(level);
        for (n, arm) in reader.arms_of(level).iter().enumerate() {
            // Its items that are a `*`, with the relation each names.
            let mut stars: Vec<(Range<usize>, Option<String>)> = Vec::new();
            let mut at = arm.list.start;
            while at < arm.list.end {
                let Some(item) = reader.item_in(&arm.list, at) else { break };
                at = item.end + 1;
                if item.is_empty() || !reader.punct(item.end - 1, '*') {
                    continue;
                }
                let of = match item.len() {
                    1 => None,
                    _ => match toks_label(reader.toks, item.end - 1) {
                        Some(label) => Some(label),
                        None => continue,
                    },
                };
                stars.push((item, of));
            }
            if stars.is_empty() && !arm.merges_columns {
                continue;
            }
            let Some(items) = &arm.items else {
                let parent = arm.from.clone().any(|i| {
                    matches!(&reader.toks[i], Tok::Word { text, quoted } if reader.parents.contains_key(&lock_set::column_key(text, *quoted)))
                });
                if parent {
                    return Err(("0A000", format!("* with {NAME} over a partitioned table in this FROM is not supported: name the columns")));
                }
                continue;
            };
            let given: Vec<Option<Table>> = items
                .iter()
                .enumerate()
                .map(|(k, (item, _))| {
                    let written = arm.writes && k == 0;
                    reader.table_of(item).filter(|t| (t.parent && !written) || anew.contains(&(level, n, k)))
                })
                .collect();
            if given.iter().all(Option::is_none) {
                continue;
            }
            // (A written table is not one of those joined.)
            let joined = usize::from(arm.writes);
            let merged = arm.merges_columns.then(|| {
                let columns: Option<Vec<Vec<String>>> =
                    items[joined..].iter().map(|(item, _)| reader.table_of(item).map(|t| t.columns)).collect();
                let items: Vec<Item> = items[joined..].iter().map(|(item, _)| item.clone()).collect();
                merged_columns(reader.toks, reader.spans, arm.from.clone(), &items, &columns?, true)
            });
            let unknown = || {
                let message = format!("{NAME} over a join by USING or NATURAL with what is no table is not supported here: name the columns");
                ("0A000", message)
            };
            if given.iter().flatten().count() > 1 && arm.from.clone().any(|k| reader.is(k, "NATURAL")) {
                let Some(Some((_, naturals))) = &merged else { return Err(unknown()) };
                for join in naturals {
                    edits.push((join.word.clone(), String::new()));
                    let by: Vec<String> = join.columns.iter().map(|c| quote_ident(c)).collect();
                    let by = if by.is_empty() { " ON TRUE".to_string() } else { format!(" USING ({})", by.join(", ")) };
                    edits.push((join.after..join.after, by));
                }
            }
            for (star, of) in stars {
                let columns = |k: usize| -> String {
                    let label = bare(&items[k].0.label);
                    match &given[k] {
                        Some(table) => {
                            let own = |c: &String| if items.len() == 1 { quote_ident(c) } else { format!("{label}.{}", quote_ident(c)) };
                            table.columns.iter().map(own).collect::<Vec<_>>().join(", ")
                        }
                        None => format!("{label}.*"),
                    }
                };
                let new = match &of {
                    Some(of) => match items.iter().position(|(item, _)| item.label == *of) {
                        Some(k) if given[k].is_some() => columns(k),
                        _ => continue,
                    },
                    None if arm.merges_columns => {
                        let Some(Some((all, _))) = &merged else { return Err(unknown()) };
                        (0..joined).map(columns).chain(all.iter().cloned()).collect::<Vec<_>>().join(", ")
                    }
                    // A `MERGE` shows what it reads first.
                    None if arm.merges => (1..items.len()).chain(0..1).map(columns).collect::<Vec<_>>().join(", "),
                    None => (0..items.len()).map(columns).collect::<Vec<_>>().join(", "),
                };
                edits.push((reader.spans[star.start].start..reader.spans[star.end - 1].end, new));
            }
        }
    }
    Ok(())
}

/// The `t` of `t.*`, whose `*` is the token `star`.
fn toks_label(toks: &[Tok<'_>], star: usize) -> Option<String> {
    if star < 2 || toks[star - 1] != Tok::Punct('.') {
        return None;
    }
    match toks[star - 2] {
        Tok::Word { text, quoted } => Some(lock_set::column_key(text, quoted)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_columns_become_a_tables_values() {
        let (oid, name) = values_of("p1");
        assert_eq!(
            of_table("t.__tableoid = 5 AND __tableoid_name <> '__tableoid'", (READ_OID, READ_NAME), "p1"),
            format!("{oid} = 5 AND {name} <> '__tableoid'")
        );
        assert_eq!(of_table("RETURNING __target_tableoid", (READ_OID, READ_NAME), "p1"), "RETURNING __target_tableoid");
        assert_eq!(name_text("O'x"), "'\"O''x\"'::text");
    }

    #[test]
    fn a_rows_tableoid_is_its_relations() {
        for (sql, read) in [
            ("SELECT (t).tableoid, ( x ) . tableoid FROM t, x", Some("SELECT t.tableoid, x . tableoid FROM t, x")),
            ("SELECT(\"T\").tableoid FROM \"T\"", Some("SELECT \"T\".tableoid FROM \"T\"")),
            ("SELECT t.tableoid, (t).id, '(t).tableoid' FROM t", None),
        ] {
            assert_eq!(of_named_rows(sql).as_deref(), read);
        }
    }

    #[test]
    fn a_statement_that_only_defines_something_is_left() {
        for sql in ["SELECT tableoid FROM t", " with a as (select 1) select 1", "(SELECT 1)", "CREATE TEMP TABLE a AS SELECT 1", "COPY(SELECT 1) TO STDOUT"] {
            assert!(reads_rows(sql), "{sql}");
        }
        for sql in ["CREATE VIEW v AS SELECT tableoid FROM t", "CREATE FUNCTION f() RETURNS int", "DROP TABLE tableoid", ""] {
            assert!(!reads_rows(sql), "{sql}");
        }
    }

    #[test]
    fn each_token_is_in_the_query_around_it() {
        let (toks, _) = lock_set::tokens_spanned("SELECT a, (SELECT b FROM u) FROM (SELECT f(c) FROM t) s");
        let (levels, level_of) = levels(&toks);
        assert_eq!(levels.len(), 3);
        let of = |word: &str| level_of[toks.iter().position(|t| is_kw(t, word)).unwrap()];
        assert_eq!((of("a"), of("b"), of("c"), of("s")), (0, 1, 2, 0));
        assert_eq!(levels[2].around, Some((0, 10)));
    }
}
