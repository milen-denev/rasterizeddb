//! A write behind a `WITH`.
//!
//! `WITH n AS (…) INSERT | UPDATE | DELETE` is the plain statement, put
//! through what translates it, with the CTEs in front of the result.
//!
//! **A CTE's name hides a table's.** One that is also a table's is given a
//! name of its own first, so nothing reads the table's columns for it.
//!
//! **A CTE as the target** (`WITH c AS (SELECT …, ROW_NUMBER() OVER (…) AS rn
//! FROM t) DELETE FROM c WHERE rn > 1`) is the table it reads: a copy of the
//! CTE is given the table's key, the rows the write takes and the values it
//! assigns are read from it by one more CTE, and the table's rows of those
//! keys are written. What else reads the CTE reads it as it was. A row is
//! told from another by a key alone, so a table without one is refused, as is
//! a CTE SQL Server would not write through. The engine writes such rows as
//! they were chosen: one changed since is a conflict (`CHOSEN_BEFORE`).

use std::collections::HashSet;

use super::*;
use crate::mssql::lex::decode_dots;

/// The CTE holding the rows a write to a CTE takes, and the table written.
const ROWS: &str = "rdb_rows";
const TARGET: &str = crate::core::rql::executor::CHOSEN_BEFORE;

fn quoted(name: &str) -> Token {
    Token::new(Tok::Quoted(name.to_string()))
}

/// The key's `n`th column in a CTE that is written to.
fn row_key(n: usize) -> String {
    format!("rdb_row_key{n}")
}

/// Whether `t` names what is called `name`, which is in lower case.
fn names(t: &Token, name: &str) -> bool {
    t.ident().is_some_and(|n| n.to_lowercase() == name)
}

/// Where a statement's CTEs stand (name, column list's parentheses, query's
/// parentheses), and the statement behind them.
pub(super) struct Spans {
    recursive: bool,
    pub(super) definitions: Vec<(usize, Option<(usize, usize)>, (usize, usize))>,
    pub(super) main: usize,
}

pub(super) fn spans(tokens: &[Token]) -> Option<Spans> {
    if !kw(tokens, 0, "WITH") {
        return None;
    }
    let is = |i: usize, op: &str| tokens.get(i).is_some_and(|t| t.is_op(op));
    // Not a CTE called `recursive`.
    let recursive = kw(tokens, 1, "RECURSIVE")
        && tokens.get(2).is_some_and(|t| t.ident().is_some())
        && !(kw(tokens, 2, "AS") && is(3, "("));
    let mut at = 1 + usize::from(recursive);
    let mut definitions = Vec::new();
    loop {
        tokens.get(at)?.ident()?;
        let mut open = at + 1;
        let mut columns = None;
        if is(open, "(") {
            let close = matching_paren(tokens, open)?;
            columns = Some((open, close));
            open = close + 1;
        }
        if !kw(tokens, open, "AS") || !is(open + 1, "(") {
            return None;
        }
        let close = matching_paren(tokens, open + 1)?;
        definitions.push((at, columns, (open + 1, close)));
        if !is(close + 1, ",") {
            return Some(Spans { recursive, definitions, main: close + 1 });
        }
        at = close + 2;
    }
}

/// The verb of the write behind a statement's `WITH`; `None` when there is
/// no `WITH`, or it is a SELECT's.
pub(crate) fn verb(tokens: &[Token]) -> Option<&'static str> {
    let at = spans(tokens)?.main;
    ["INSERT", "UPDATE", "DELETE", "MERGE"].into_iter().find(|w| kw(tokens, at, w))
}

struct Definition {
    /// In lower case; `shown` as written.
    name: String,
    shown: String,
    written: Token,
    /// Inside the column list's parentheses.
    columns: Option<Vec<Token>>,
    body: Vec<Token>,
}

struct With {
    recursive: bool,
    definitions: Vec<Definition>,
    main: Vec<Token>,
    /// The statement's `OPTION (…)`.
    option: Vec<Token>,
}

impl With {
    fn read(tokens: &[Token]) -> Result<With, TsqlError> {
        let spans = spans(tokens).ok_or_else(|| TsqlError::syntax("WITH needs name AS (query)"))?;
        let mut definitions: Vec<Definition> = Vec::new();
        for (at, columns, (open, close)) in spans.definitions {
            let shown = tokens[at].ident().unwrap_or_default().to_string();
            let name = shown.to_lowercase();
            if definitions.iter().any(|d| d.name == name) {
                return Err(TsqlError::new(
                    239,
                    format!("Duplicate common table expression name '{shown}' was specified."),
                ));
            }
            definitions.push(Definition {
                name,
                shown,
                written: tokens[at].clone(),
                columns: columns.map(|(open, close)| tokens[open + 1..close].to_vec()),
                body: tokens[open + 1..close].to_vec(),
            });
        }
        let mut main = tokens[spans.main..].to_vec();
        let option = match find_top(&main, 1, &["OPTION"]) {
            Some(o) if main.get(o + 1).is_some_and(|t| t.is_op("(")) => main.split_off(o),
            _ => Vec::new(),
        };
        Ok(With { recursive: spans.recursive, definitions, main, option })
    }

    /// The CTEs, as they stand before their statement.
    fn tokens(&self) -> Vec<Token> {
        let mut out = vec![Token::word("WITH")];
        if self.recursive {
            out.push(Token::word("RECURSIVE"));
        }
        for (k, d) in self.definitions.iter().enumerate() {
            if k > 0 {
                out.push(Token::op(","));
            }
            out.push(d.written.clone());
            if let Some(columns) = &d.columns {
                out.extend(wrap(columns.clone()));
            }
            out.push(Token::word("AS"));
            out.extend(wrap(d.body.clone()));
        }
        out
    }

    /// The CTE `tokens[at]` names, standing alone (`dbo.n` is the table).
    fn named(&self, tokens: &[Token], at: usize) -> Option<&Definition> {
        if tokens.get(at + 1).is_some_and(|t| t.is_op(".")) {
            return None;
        }
        self.definitions.iter().find(|d| tokens.get(at).is_some_and(|t| names(t, &d.name)))
    }

    /// Gives each CTE called as a table is a name that is no table's: what
    /// is read of a table's columns by its name (`tick_columns`, an
    /// aggregate's type, a `*`) was read for the CTE of that name.
    fn settle(&mut self, env: &dyn Env) {
        let is_table = |name: &str| env.database().schema_view(&name_key(name)).is_some();
        let merge = kw(&self.main, 0, "MERGE");
        for k in 0..self.definitions.len() {
            let name = self.definitions[k].name.clone();
            if !is_table(&name) {
                continue;
            }
            let mut fresh = format!("{name}__with");
            while is_table(&fresh) || self.definitions.iter().any(|d| d.name == fresh) {
                fresh.push('_');
            }
            // Its own name is the table's in its query, unless it reads itself.
            let own = self.recursive && reads_itself(&self.definitions[k].body, &name);
            for d in self.definitions.iter_mut().skip(if own { k } else { k + 1 }) {
                rename(&mut d.body, &name, &fresh, false);
            }
            rename(&mut self.main, &name, &fresh, merge);
            let d = &mut self.definitions[k];
            d.written = quoted(&fresh);
            d.name = fresh;
        }
    }
}

/// Whether old-style hints (`t (NOLOCK)`) stand at `at`.
pub(super) fn old_hint(tokens: &[Token], at: usize) -> bool {
    const HINTS: &[&str] = &[
        "NOLOCK", "READUNCOMMITTED", "ROWLOCK", "UPDLOCK", "HOLDLOCK", "READPAST", "TABLOCK", "TABLOCKX", "XLOCK", "PAGLOCK",
        "NOWAIT", "SERIALIZABLE", "REPEATABLEREAD", "READCOMMITTED", "READCOMMITTEDLOCK",
    ];
    if !tokens.get(at).is_some_and(|t| t.is_op("(")) {
        return false;
    }
    let mut k = at + 1;
    // `t (UPDLOCK, ROWLOCK)`
    while tokens.get(k).is_some_and(|t| HINTS.iter().any(|h| t.is_word(h))) {
        match tokens.get(k + 1) {
            Some(t) if t.is_op(")") => return true,
            Some(t) if t.is_op(",") => k += 2,
            _ => return false,
        }
    }
    false
}

/// Where `tokens` read a relation by a name standing alone. A name with a
/// schema is a table's, never a CTE's.
fn relation_places(tokens: &[Token], merge: bool) -> Vec<usize> {
    let mut places = relation_starts(tokens, merge);
    places.retain(|&k| {
        !tokens.get(k + 1).is_some_and(|n| n.is_op("."))
            && (!tokens.get(k + 1).is_some_and(|n| n.is_op("(")) || old_hint(tokens, k + 1))
    });
    places
}

/// Where the name of a relation or a function `tokens` read starts: in a
/// FROM list, after JOIN and APPLY, and as the USING of a `merge`, at any
/// depth.
pub(super) fn relation_starts(tokens: &[Token], merge: bool) -> Vec<usize> {
    struct Level {
        /// A query's own level, where FROM begins its relations: not a
        /// call's (`TRIM('x' FROM y)`).
        query: bool,
        /// Inside a FROM list: a comma is followed by a relation.
        list: bool,
    }
    const ENDS_LIST: &[&str] = &[
        "WHERE", "GROUP", "HAVING", "ORDER", "UNION", "EXCEPT", "INTERSECT", "SELECT", "SET", "OUTPUT", "OPTION", "WHEN",
        "OFFSET", "FOR", "VALUES",
    ];
    let mut out = Vec::new();
    let mut levels = vec![Level { query: true, list: false }];
    let mut expects = false;
    for (k, t) in tokens.iter().enumerate() {
        if t.is_op("(") {
            let query = kw(tokens, k + 1, "SELECT");
            // `FROM (a JOIN b ON …)`: a relation goes on being expected.
            levels.push(Level { query: query || expects, list: expects && !query });
            expects &= !query;
            continue;
        }
        if t.is_op(")") {
            if levels.len() > 1 {
                levels.pop();
            }
            expects = false;
            continue;
        }
        let depth = levels.len();
        let level = levels.last_mut().expect("never empty");
        if t.is_op(",") {
            expects = level.list;
            continue;
        }
        let part = k > 0 && tokens[k - 1].is_op(".");
        if expects && !part {
            expects = false;
            if t.is_word("VALUES") {
                level.list = false;
            }
            if t.ident().is_some() && !is_clause_word(t) {
                out.push(k);
            }
            continue;
        }
        let Some(word) = t.upper().filter(|_| !part) else { continue };
        match word.as_str() {
            // Not `IS DISTINCT FROM`.
            "FROM" if level.query && !(k > 0 && tokens[k - 1].is_word("DISTINCT")) => {
                level.list = true;
                expects = true;
            }
            "JOIN" | "APPLY" if level.query => {
                level.list = true;
                expects = true;
            }
            "USING" if merge && depth == 1 => expects = true,
            w if ENDS_LIST.contains(&w) => level.list = false,
            _ => {}
        }
    }
    out
}

/// Reads `fresh` wherever `tokens` read the relation `name`, still called
/// `name` in the statement's columns.
fn rename(tokens: &mut Vec<Token>, name: &str, fresh: &str, merge: bool) {
    for at in relation_places(tokens, merge).into_iter().rev() {
        if names(&tokens[at], name) {
            read_as(tokens, at, fresh);
        }
    }
}

/// Reads `fresh` for the relation named at `at`, still called what it is.
fn read_as(tokens: &mut Vec<Token>, at: usize, fresh: &str) {
    const NO_ALIAS: &[&str] = &["OUTPUT", "WHEN", "USING", "PIVOT", "UNPIVOT", "TABLESAMPLE", "WINDOW", "VALUES"];
    let aliased = tokens.get(at + 1).is_some_and(|t| {
        t.ident().is_some() && !is_clause_word(t) && !NO_ALIAS.iter().any(|w| t.is_word(w))
    });
    let written = tokens[at].clone();
    tokens[at].tok = Tok::Quoted(fresh.to_string());
    if !aliased {
        tokens.splice(at + 1..at + 1, [Token::word("AS"), written]);
    }
}

/// An UPDATE's or a DELETE's clauses, as written.
struct Write {
    update: bool,
    /// `TOP (n)`, with its word.
    top: Vec<Token>,
    target: Vec<Token>,
    set: Vec<Token>,
    output: Option<Vec<Token>>,
    from: Option<Vec<Token>>,
    filter: Option<Vec<Token>>,
}

impl Write {
    fn read(main: &[Token]) -> Result<Write, TsqlError> {
        let update = kw(main, 0, "UPDATE");
        let mut at = 1;
        let mut top = Vec::new();
        if kw(main, 1, "TOP") {
            at = match main.get(2) {
                Some(t) if t.is_op("(") => matching_paren(main, 2).ok_or_else(|| TsqlError::syntax("unbalanced TOP"))? + 1,
                _ => 3,
            };
            if kw(main, at, "PERCENT") {
                return Err(TsqlError::unsupported("TOP … PERCENT / WITH TIES"));
            }
            top = main[1..at.min(main.len())].to_vec();
        }
        if !update && kw(main, at, "FROM") {
            at += 1;
        }
        let verb = if update { "UPDATE" } else { "DELETE" };
        let (_, after) = table_name_at(main, at).ok_or_else(|| TsqlError::syntax(format!("{verb} needs a table")))?;
        let start = if update {
            find_top(main, after, &["SET"]).ok_or_else(|| TsqlError::syntax("UPDATE needs SET"))?
        } else {
            after
        };
        let filter_at = find_top(main, start, &["WHERE"]);
        let from_at = sources_at(main, start, filter_at);
        let output_at = find_top(main, start, &["OUTPUT"]).filter(|&o| filter_at.is_none_or(|w| o < w));
        let end_of = |at: usize| {
            [output_at, from_at, filter_at].into_iter().flatten().filter(|&x| x > at).min().unwrap_or(main.len())
        };
        // They are not among the parts kept.
        only_a_target(&main[after..if update { start } else { end_of(start.saturating_sub(1)) }])?;
        let part = |at: Option<usize>| at.map(|a| main[a + 1..end_of(a)].to_vec());
        Ok(Write {
            update,
            top,
            target: main[at..after].to_vec(),
            set: if update { main[start + 1..end_of(start)].to_vec() } else { Vec::new() },
            output: part(output_at),
            from: part(from_at),
            filter: part(filter_at),
        })
    }

    fn tokens(self) -> Vec<Token> {
        let mut out = vec![Token::word(if self.update { "UPDATE" } else { "DELETE" })];
        out.extend(self.top);
        out.extend(self.target);
        if self.update {
            out.push(Token::word("SET"));
            out.extend(self.set);
        }
        for (word, part) in [("OUTPUT", self.output), ("FROM", self.from), ("WHERE", self.filter)] {
            if let Some(part) = part {
                out.push(Token::word(word));
                out.extend(part);
            }
        }
        out
    }

    /// The CTE the statement writes to, if it does; then its FROM clause
    /// names the CTE, and the target is its label there.
    fn over(&mut self, definitions: &[Definition]) -> Result<Option<usize>, TsqlError> {
        let [target] = &self.target[..] else { return Ok(None) };
        let name = target.ident().unwrap_or_default().to_lowercase();
        let named = |name: &str| definitions.iter().position(|d| d.name == name);
        if let Some(from) = &self.from {
            let related = relations_of(from)?;
            if let Some(k) = target_of(&related, &name, true)? {
                let r = &related[k];
                let Some(at) = r.name.as_deref().filter(|_| r.bare).and_then(named) else { return Ok(None) };
                self.target = vec![quoted(&r.label)];
                return Ok(Some(at));
            }
        }
        let Some(at) = named(&name) else { return Ok(None) };
        let mut from = self.target.clone();
        if let Some(others) = self.from.take() {
            from.push(Token::op(","));
            from.extend(others);
        }
        self.from = Some(from);
        Ok(Some(at))
    }
}

/// The names a part of a statement holds: a CTE's column none of them is, is
/// not read there.
#[derive(Clone, Default)]
struct Reads {
    names: HashSet<String>,
    /// A `*` reads every column.
    all: bool,
}

impl Reads {
    fn note(&mut self, tokens: &[Token]) {
        for (k, t) in tokens.iter().enumerate() {
            if let Some(name) = t.ident() {
                self.names.insert(name_key(name));
            } else if t.is_op("*") {
                // Not a product, COUNT(*) or EXISTS (SELECT * …).
                let ends = tokens.get(k + 1).is_none_or(|n| n.is_op(",") || n.is_op(")") || n.is_word("FROM"));
                let counted = k > 0 && tokens[k - 1].is_op("(");
                let asked = k > 2 && tokens[k - 1].is_word("SELECT") && tokens[k - 3].is_word("EXISTS");
                self.all |= ends && !counted && !asked;
            }
        }
    }
}

/// What a write to a CTE needs of it, once a copy of it answers the key.
struct Keyed {
    /// Where the copy stands among the CTEs.
    place: usize,
    /// The CTEs copied, the one read by the next first.
    copied: Vec<String>,
    table: String,
    /// The table's key; the CTE's `row_key(1..)`.
    keys: Vec<String>,
    /// Each column of the CTE and the table's column it is, if it is one.
    columns: Vec<(String, Option<String>)>,
}

impl Keyed {
    /// The table's column `name` of the CTE is; `computed` when it is none.
    fn base(&self, name: &str, computed: impl FnOnce() -> TsqlError) -> Result<String, TsqlError> {
        let key = name_key(name);
        match self.columns.iter().find(|(n, _)| *n == key) {
            Some((_, Some(base))) => Ok(base.clone()),
            Some((_, None)) => Err(computed()),
            None => Err(TsqlError::new(207, format!("Invalid column name '{name}'."))),
        }
    }
}

/// Whether `expr` has an aggregate over the query's own rows: with no OVER,
/// and not a subquery's.
fn aggregates(expr: &[Token]) -> bool {
    const AGGREGATES: &[&str] = &[
        "COUNT", "COUNT_BIG", "SUM", "AVG", "MIN", "MAX", "STRING_AGG", "STDEV", "STDEVP", "VAR", "VARP", "CHECKSUM_AGG",
        "GROUPING", "GROUPING_ID", "APPROX_COUNT_DISTINCT",
    ];
    let mut k = 0;
    while k < expr.len() {
        let open = expr[k].is_op("(");
        if open && kw(expr, k + 1, "SELECT") {
            k = matching_paren(expr, k).unwrap_or(expr.len());
        } else if AGGREGATES.iter().any(|a| expr[k].is_word(a)) && expr.get(k + 1).is_some_and(|t| t.is_op("(")) {
            let close = matching_paren(expr, k + 1).unwrap_or(expr.len());
            if !kw(expr, close + 1, "OVER") {
                return true;
            }
        }
        k += 1;
    }
    false
}

/// Puts behind the CTE `at` a copy that answers the key of the one table it
/// reads, itself or through CTEs before it, beside its own columns. A copy:
/// the key would be in every other `*` over the CTE, and a DISTINCT or an
/// EXCEPT there would tell rows apart by it. A column of the table that
/// `reads`, what is read of the copy, does not hold is left out: a `*` would
/// have it read a `datetime2(7)` no one asked for, which it cannot
/// (`tick_refused`).
fn keyed(definitions: &mut Vec<Definition>, at: usize, reads: &Reads, env: &dyn Env) -> Result<Keyed, TsqlError> {
    crate::core::stack_limit::must();
    let mut at = at;
    let shown = decode_dots(&definitions[at].shown).into_owned();
    let mut body = definitions[at].body.clone();
    let refused = |why: &str| TsqlError::unsupported(format!("a write to the common table expression '{shown}'{why}"));
    let grouped = || {
        TsqlError::new(
            4403,
            format!("Cannot update the view or function '{shown}' because it contains aggregates, or a DISTINCT or GROUP BY clause, or PIVOT or UNPIVOT operator."),
        )
    };
    if find_top(&body, 0, &["UNION", "EXCEPT", "INTERSECT"]).is_some() {
        return Err(TsqlError::new(
            4426,
            format!("View '{shown}' is not updatable because the definition contains a UNION operator."),
        ));
    }
    if !kw(&body, 0, "SELECT") {
        return Err(refused(", whose query is not a SELECT"));
    }
    let mut i = 1;
    if kw(&body, i, "DISTINCT") {
        return Err(grouped());
    }
    if kw(&body, i, "ALL") {
        i += 1;
    }
    if kw(&body, i, "TOP") {
        i = match body.get(i + 1) {
            Some(t) if t.is_op("(") => matching_paren(&body, i + 1).ok_or_else(|| TsqlError::syntax("unbalanced TOP"))? + 1,
            _ => i + 2,
        };
        if kw(&body, i, "PERCENT") || (kw(&body, i, "WITH") && kw(&body, i + 1, "TIES")) {
            return Err(TsqlError::unsupported("TOP … PERCENT / WITH TIES"));
        }
    }
    let from = sources_at(&body, i, None).ok_or_else(|| refused(", which reads no table"))?;
    let mut rest = find_top(&body, from + 1, &["WHERE", "GROUP", "HAVING", "ORDER", "OFFSET", "FOR", "OPTION", "WINDOW"])
        .unwrap_or(body.len());
    if find_top(&body, rest, &["GROUP", "HAVING"]).is_some()
        || find_top(&body[..rest], from, &["PIVOT", "UNPIVOT"]).is_some()
    {
        return Err(grouped());
    }
    if find_top(&body, rest, &["FOR", "OPTION", "WINDOW"]).is_some()
        || find_top(&body[..rest], i, &["INTO", "TABLESAMPLE"]).is_some()
    {
        return Err(refused(", whose query has a clause that is not read there"));
    }
    let related = relations_of(&body[from + 1..rest])?;
    let [relation] = &related[..] else {
        return Err(TsqlError::new(
            4405,
            format!("View or function '{shown}' is not updatable because the modification affects multiple base tables."),
        ));
    };
    let Some(source) = relation.name.clone() else {
        return Err(refused(", which reads no table by its name"));
    };
    let before = definitions[..at].iter().position(|d| relation.bare && d.name == source);
    // The relation's columns, and the key's names among them.
    let mut copied = Vec::new();
    let (table, keys, columns, key_names) = match before {
        Some(k) => {
            let mut own = Reads::default();
            own.note(&body);
            let inner = keyed(definitions, k, &own, env)?;
            // Each copy was put before this one.
            at += inner.copied.len();
            copied = inner.copied;
            let before = body.len();
            read_as(&mut body, from + 1 + relation.at, &definitions[inner.place].name);
            rest += body.len() - before;
            let named = (1..=inner.keys.len()).map(row_key).collect::<Vec<_>>();
            (inner.table, inner.keys, inner.columns, named)
        }
        None => {
            let seen = decode_dots(&source);
            let view = env
                .database()
                .schema_view(&name_key(&source))
                .ok_or_else(|| refused(&format!(" over '{seen}', which is not a table")))?;
            let keys = key_columns(env, &source).ok_or_else(|| {
                refused(&format!(" over '{seen}', a table without a primary key or a unique key of NOT NULL columns"))
            })?;
            let columns = view
                .schema()
                .fields
                .iter()
                .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                .map(|f| (f.name.clone(), Some(f.name.clone())))
                .collect::<Vec<_>>();
            (source.clone(), keys.clone(), columns, keys)
        }
    };
    struct Item {
        expr: Vec<Token>,
        name: Option<String>,
        base: Option<String>,
        /// The relation's column as it is, and what that is called there.
        column: Option<String>,
    }
    let label = quoted(&relation.label);
    let column = |name: &str| vec![label.clone(), Token::op("."), quoted(name)];
    let mut items: Vec<Item> = Vec::new();
    for item in split_commas(&body[i..from]) {
        let n = item.len();
        if item.last().is_some_and(|t| t.is_op("*")) && (n == 1 || item[n - 2].is_op(".")) {
            items.extend(columns.iter().map(|(name, base)| Item {
                expr: column(name),
                name: Some(name.clone()),
                base: base.clone(),
                column: Some(name.clone()),
            }));
            continue;
        }
        // T-SQL's `alias = expr`.
        let first = match item.first().map(|t| &t.tok) {
            Some(Tok::Word(w) | Tok::Quoted(w)) => Some(w.clone()),
            Some(Tok::Str(s)) => Some(String::from_utf8_lossy(s).into_owned()),
            _ => None,
        };
        let (expr, alias) = match first {
            Some(name) if n >= 3 && item[1].is_op("=") => (item[2..].to_vec(), Some(name)),
            _ => split_alias(&item),
        };
        if expr.is_empty() {
            return Err(TsqlError::syntax("a column was expected"));
        }
        if aggregates(&expr) {
            return Err(grouped());
        }
        let alias = alias.map(|a| name_key(&a));
        let read = is_column_reference(&expr)
            .then(|| expr.last().and_then(|t| t.ident()).map(name_key))
            .flatten()
            .and_then(|c| columns.iter().find(|(n, _)| *n == c));
        items.push(match read {
            Some((name, base)) => Item {
                expr,
                name: alias.or_else(|| Some(name.clone())),
                base: base.clone(),
                column: Some(name.clone()),
            },
            None => Item { expr, name: alias, base: None, column: None },
        });
    }
    if let Some(list) = definitions[at].columns.clone() {
        let list = split_commas(&list);
        if list.len() != items.len() {
            let (number, than) = if list.len() < items.len() { (8158, "more") } else { (8159, "fewer") };
            return Err(TsqlError::new(number, format!("'{shown}' has {than} columns than were specified in the column list.")));
        }
        for (item, name) in items.iter_mut().zip(list) {
            item.name = name.last().and_then(|t| t.ident()).map(name_key);
        }
    }
    let order = find_top(&body, rest, &["ORDER"]).map_or(&[][..], |o| &body[o..]);
    // `ORDER BY 2`: the list keeps its places.
    let by_place = order.len() > 2 && split_commas(&order[2..]).iter().any(|k| matches!(k.first().map(|t| &t.tok), Some(Tok::Num(_))));
    let mut ordered = Reads::default();
    ordered.note(order);
    let mut out = body[..i].to_vec();
    let mut all: Vec<(String, Option<String>)> = Vec::with_capacity(items.len());
    let first = out.len();
    for (k, item) in items.into_iter().enumerate() {
        let name = item.name.ok_or_else(|| {
            TsqlError::new(8155, format!("No column name was specified for column {} of '{shown}'.", k + 1))
        })?;
        if all.iter().any(|(n, _)| *n == name) {
            return Err(TsqlError::new(8156, format!("The column '{name}' was specified multiple times for '{shown}'.")));
        }
        let renamed = item.column.as_deref() != Some(name.as_str());
        let kept = item.column.is_none()
            || by_place
            || reads.all
            || reads.names.contains(&name)
            || (renamed && ordered.names.contains(&name));
        if kept {
            if out.len() > first {
                out.push(Token::op(","));
            }
            out.extend(item.expr);
            out.push(Token::word("AS"));
            out.push(quoted(&name));
        }
        all.push((name, item.base));
    }
    for (k, key) in key_names.iter().enumerate() {
        if out.len() > first {
            out.push(Token::op(","));
        }
        out.extend(column(key));
        out.push(Token::word("AS"));
        out.push(quoted(&row_key(k + 1)));
    }
    out.extend(body[from..].iter().cloned());
    copied.push(definitions[at].name.clone());
    let name = format!("rdb_keyed{}", copied.len());
    let copy = Definition {
        shown: definitions[at].shown.clone(),
        written: quoted(&name),
        name,
        columns: None,
        body: out,
    };
    definitions.insert(at + 1, copy);
    Ok(Keyed { place: at + 1, copied, table, keys, columns: all })
}

/// Whether a value assigned reads no column: it is assigned as it stands
/// (a NULL, a parameter or DEFAULT takes the column's type there).
fn stands_alone(value: &[Token]) -> bool {
    const PLAIN: &[&str] = &[
        "NULL", "DEFAULT", "CASE", "WHEN", "THEN", "ELSE", "END", "AND", "OR", "NOT", "IS", "IN", "LIKE", "BETWEEN", "AS",
        "CURRENT_TIMESTAMP",
    ];
    value.iter().enumerate().all(|(k, t)| match &t.tok {
        Tok::Word(_) => {
            PLAIN.iter().any(|w| t.is_word(w))
                || (k > 0 && value[k - 1].is_word("AS"))
                || (!t.is_word("SELECT") && value.get(k + 1).is_some_and(|n| n.is_op("(")))
        }
        Tok::Quoted(_) | Tok::Raw(_) => false,
        _ => true,
    })
}

/// A write to a CTE's OUTPUT list over the table's own columns.
fn output_over(output: &[Token], keyed: &Keyed, shown: &str) -> Result<Vec<Token>, TsqlError> {
    let base = |name: &str| {
        keyed.base(name, || {
            TsqlError::unsupported(format!("OUTPUT of '{name}', which the common table expression '{shown}' computes"))
        })
    };
    let mut items: Vec<Vec<Token>> = Vec::new();
    for part in split_commas(output) {
        let written = |k: usize| {
            part.get(k).and_then(|t| t.ident()).is_some_and(|w| w.eq_ignore_ascii_case("inserted") || w.eq_ignore_ascii_case("deleted"))
                && part.get(k + 1).is_some_and(|d| d.is_op("."))
        };
        if written(0) && part.len() == 3 {
            let list: Vec<String> = match part[2].ident() {
                Some(name) => vec![name.to_string()],
                None => keyed.columns.iter().map(|(n, _)| n.clone()).collect(),
            };
            for name in list {
                items.push(vec![part[0].clone(), Token::op("."), quoted(&base(&name)?), Token::word("AS"), quoted(&name)]);
            }
            continue;
        }
        let mut item = Vec::with_capacity(part.len());
        let mut k = 0;
        while k < part.len() {
            if written(k)
                && let Some(name) = part.get(k + 2).and_then(|t| t.ident())
            {
                item.extend([part[k].clone(), Token::op("."), quoted(&base(name)?)]);
                k += 3;
                continue;
            }
            if part[k].ident().is_some() && part.get(k + 1).is_some_and(|d| d.is_op(".")) {
                return Err(TsqlError::unsupported(format!(
                    "OUTPUT of another relation's column in a write to the common table expression '{shown}'"
                )));
            }
            item.push(part[k].clone());
            k += 1;
        }
        items.push(item);
    }
    let mut out = Vec::new();
    for (k, item) in items.into_iter().enumerate() {
        if k > 0 {
            out.push(Token::op(","));
        }
        out.extend(item);
    }
    Ok(out)
}

/// `write`, whose target is the CTE `at`, as a write of the table the CTE
/// reads: the rows and the values are read from the CTE by [`ROWS`], and
/// the table is joined to them by its key.
fn write_table(with: &mut With, at: usize, write: Write, env: &dyn Env) -> Result<(), TsqlError> {
    let shown = decode_dots(&with.definitions[at].shown).into_owned();
    let called = write.target.last().and_then(|t| t.ident()).unwrap_or_default().to_lowercase();
    let label = quoted(&called);
    let mut from = write.from.unwrap_or_default();
    let related = relations_of(&from)?;
    if !write.top.is_empty() && related.len() > 1 {
        return Err(TsqlError::unsupported("UPDATE/DELETE TOP over a join"));
    }
    let place = target_of(&related, &called, true)?
        .map(|k| related[k].at)
        .ok_or_else(|| TsqlError::syntax("the write's target is not in its FROM clause"))?;
    let mut reads = Reads::default();
    reads.note(&from);
    reads.note(write.filter.as_deref().unwrap_or_default());
    let mut assigned: Vec<(String, Vec<Token>)> = Vec::new();
    // None, for a DELETE.
    for part in split_commas(&write.set) {
        if part.first().is_some_and(|t| matches!(t.tok, Tok::UserVar(_))) {
            return Err(TsqlError::unsupported("assigning a variable in UPDATE"));
        }
        let eq = part
            .iter()
            .position(|t| t.is_op("=") || t.is_op("+=") || t.is_op("-="))
            .ok_or_else(|| TsqlError::syntax("SET needs col = value"))?;
        let name = part[..eq]
            .last()
            .and_then(|t| t.ident())
            .ok_or_else(|| TsqlError::syntax("a column name was expected"))?;
        own_column(&part[..eq], &[Some(called.as_str()), Some(with.definitions[at].shown.to_lowercase().as_str())])?;
        let mut value = part[eq + 1..].to_vec();
        if !part[eq].is_op("=") {
            let op = Token::op(if part[eq].is_op("+=") { "+" } else { "-" });
            let added = wrap(value);
            value = vec![label.clone(), Token::op("."), quoted(name), op];
            value.extend(added);
        }
        reads.note(&value);
        assigned.push((name.to_string(), value));
    }
    let keyed = keyed(&mut with.definitions, at, &reads, env)?;
    read_as(&mut from, place, &with.definitions[keyed.place].name);

    let mut rows = vec![Token::word("SELECT")];
    rows.extend(write.top);
    let mut on = Vec::new();
    for (k, key) in keyed.keys.iter().enumerate() {
        if k > 0 {
            rows.push(Token::op(","));
        }
        rows.extend([label.clone(), Token::op("."), quoted(&row_key(k + 1)), Token::word("AS")]);
        rows.push(quoted(&format!("rdb_key{}", k + 1)));
        on.push(format!("{TARGET}.{} = {ROWS}.rdb_key{}", ident_sql(key), k + 1));
    }
    let mut set = Vec::new();
    let mut done: Vec<String> = Vec::new();
    for (k, (name, value)) in assigned.into_iter().enumerate() {
        let base = keyed.base(&name, || {
            TsqlError::new(
                4406,
                format!("Update or insert of view or function '{shown}' failed because it contains a derived or constant field."),
            )
        })?;
        if done.contains(&base) {
            return Err(TsqlError::new(
                264,
                format!("The column name '{name}' is specified more than once in the SET clause or column list of an INSERT. A column cannot be assigned more than one value in the same clause. Modify the clause to make sure that a column is updated only once. If this statement updates or inserts columns into a view, column aliasing can conceal the duplication in your code."),
            ));
        }
        if k > 0 {
            set.push(Token::op(","));
        }
        set.push(quoted(&base));
        set.push(Token::op("="));
        done.push(base);
        if stands_alone(&value) {
            set.extend(value);
            continue;
        }
        let held = format!("rdb_value{}", k + 1);
        rows.push(Token::op(","));
        rows.extend(value);
        rows.extend([Token::word("AS"), quoted(&held)]);
        set.extend([quoted(ROWS), Token::op("."), quoted(&held)]);
    }
    rows.push(Token::word("FROM"));
    rows.extend(from);
    if let Some(filter) = write.filter {
        rows.push(Token::word("WHERE"));
        rows.extend(filter);
    }
    with.definitions.push(Definition {
        name: ROWS.to_string(),
        shown: ROWS.to_string(),
        written: quoted(ROWS),
        columns: None,
        body: rows,
    });
    // A CTE copied and read by nothing else goes: its `*` may hold a column
    // that is refused where it is read. The one reading the others first.
    for name in keyed.copied.iter().rev() {
        let read = with.definitions.iter().any(|d| {
            d.name != *name && relation_places(&d.body, false).into_iter().any(|p| names(&d.body[p], name))
        });
        if !read {
            with.definitions.retain(|d| d.name != *name);
        }
    }
    let output = write.output.map(|o| output_over(&o, &keyed, &shown)).transpose()?;
    let mut joined = vec![quoted(&keyed.table), Token::word("AS"), quoted(TARGET)];
    joined.extend([Token::word("INNER"), Token::word("JOIN"), quoted(ROWS), Token::word("ON")]);
    // Raw: the key against itself, compared as the key is.
    joined.push(Token::raw(on.join(" AND ")));
    with.main = Write {
        update: write.update,
        top: Vec::new(),
        target: vec![quoted(TARGET)],
        set,
        output,
        from: Some(joined),
        filter: None,
    }
    .tokens();
    Ok(())
}

/// `WITH … INSERT | UPDATE | DELETE …`, translated as the statement alone is,
/// with its CTEs in front.
pub(super) fn rewrite(sql: &str, tokens: &[Token], cx: &mut Cx) -> Result<Forward, TsqlError> {
    let mut with = With::read(tokens)?;
    let insert = kw(&with.main, 0, "INSERT");
    let update = kw(&with.main, 0, "UPDATE");
    if kw(&with.main, 0, "MERGE") {
        // The session runs one (`Session::merge`).
        return Err(TsqlError::unsupported("a MERGE behind a WITH here"));
    }
    let mut over = None;
    if insert {
        if let Some(e) = find_top(&with.main, 1, &["EXEC", "EXECUTE"]) {
            let word = with.main[e].upper().unwrap_or_default();
            return Err(TsqlError::new(156, format!("Incorrect syntax near the keyword '{word}'.")));
        }
        if let Some(d) = with.named(&with.main, 1 + usize::from(kw(&with.main, 1, "INTO"))) {
            return Err(TsqlError::unsupported(format!("INSERT into the common table expression '{}'", decode_dots(&d.shown))));
        }
    } else {
        let mut write = Write::read(&with.main)?;
        over = write.over(&with.definitions)?;
        with.main = write.tokens();
    }
    with.settle(cx.env);
    if let Some(at) = over {
        let write = Write::read(&with.main)?;
        write_table(&mut with, at, write, cx.env)?;
    }
    let ctes = with.tokens();
    cx.level = Some(whole::Level::of_query(&ctes, None));
    let before = render_text(&rewrite_expr(ctes, cx)?);
    // What a CTE computes is no column of the answer, nor its locks the
    // statement's.
    cx.tick_outputs.clear();
    cx.binary_outputs.clear();
    cx.row_lock = None;
    let mut forward = if insert {
        rewrite_insert(sql, with.main, cx)?
    } else if update {
        rewrite_update(with.main, cx)?
    } else {
        rewrite_delete(with.main, cx)?
    };
    let [statement] = &mut forward.statements[..] else {
        return Err(TsqlError::unsupported("this write behind a WITH"));
    };
    *statement = format!("{before} {statement}");
    Ok(forward)
}

/// The CTEs a MERGE behind a `WITH` reads, each a table's name (`table`
/// makes them) and the query it is filled with, and the MERGE reading those
/// tables: it runs as several statements, which must all see the same rows.
pub(crate) fn merge_copies(
    tokens: Vec<Token>,
    env: &dyn Env,
    mut table: impl FnMut() -> String,
) -> Result<(Vec<(String, Vec<Token>)>, Vec<Token>), TsqlError> {
    let mut with = With::read(&recursive_with(tokens))?;
    if let Some(d) = with.named(&with.main, 1 + usize::from(kw(&with.main, 1, "INTO"))) {
        return Err(TsqlError::unsupported(format!("MERGE into the common table expression '{}'", decode_dots(&d.shown))));
    }
    with.settle(env);
    let mut main = with.main.clone();
    let mut copies = Vec::new();
    for d in &with.definitions {
        if !relation_places(&main, true).into_iter().any(|p| names(&main[p], &d.name)) {
            continue;
        }
        let copy = table();
        let mut query = with.tokens();
        query.extend([Token::word("SELECT"), Token::op("*"), Token::word("FROM"), d.written.clone()]);
        query.extend(with.option.iter().cloned());
        rename(&mut main, &d.name, &copy, true);
        copies.push((copy, query));
    }
    Ok((copies, main))
}
