//! What the MySQL and SQL Server front ends share: a statement as tokens,
//! and those tokens rendered back as text in the engine's dialect.
//!
//! Each front end has its own lexer (their grammars differ in quoting,
//! comments, literals and variables) producing these tokens, and its own
//! rewrites over them. Rendering is common: names are folded to lower case
//! (both dialects compare names case-insensitively), strings are standard
//! literals, and binary strings are `bytea`.

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Tok {
    /// A bare word: an identifier or a keyword, as written.
    Word(String),
    /// A quoted identifier, unescaped.
    Quoted(String),
    /// A string literal's value.
    Str(Vec<u8>),
    /// A numeric literal, as written.
    Num(String),
    /// `x'…'` / `0x…`: a binary string.
    Hex(Vec<u8>),
    /// `?`, numbered from 0 in the order written.
    Param(usize),
    /// `@@name`, `@@session.name`: the name, lowercased, scope dropped.
    SysVar(String),
    /// `@name`: the name, lowercased.
    UserVar(String),
    /// Punctuation and operators.
    Op(String),
    /// Text already in the engine's dialect, put in by a rewrite.
    Raw(String),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Token {
    pub(crate) tok: Tok,
    /// Whitespace (or a comment) came before it in the source.
    pub(crate) space: bool,
    /// Its bytes in the source, for naming a result column as written.
    pub(crate) span: (usize, usize),
    /// A T-SQL `N'…'` string: nvarchar, whose bytes are UTF-16LE
    /// (`CAST(N'A' AS varbinary)` is 0x4100). Set by the SQL Server lexer.
    pub(crate) national: bool,
}

impl Token {
    pub(crate) fn new(tok: Tok) -> Self {
        Token {
            tok,
            space: true,
            span: (0, 0),
            national: false,
        }
    }

    pub(crate) fn raw(text: impl Into<String>) -> Self {
        Token::new(Tok::Raw(text.into()))
    }

    pub(crate) fn op(text: &str) -> Self {
        Token::new(Tok::Op(text.to_string()))
    }

    pub(crate) fn word(text: &str) -> Self {
        Token::new(Tok::Word(text.to_string()))
    }

    /// Whether this is the bare word `kw`, case-insensitively.
    pub(crate) fn is_word(&self, kw: &str) -> bool {
        matches!(&self.tok, Tok::Word(w) if w.eq_ignore_ascii_case(kw))
    }

    pub(crate) fn is_op(&self, op: &str) -> bool {
        matches!(&self.tok, Tok::Op(o) if o == op)
    }

    /// The identifier this token names, bare or quoted.
    pub(crate) fn ident(&self) -> Option<&str> {
        match &self.tok {
            Tok::Word(w) | Tok::Quoted(w) => Some(w),
            _ => None,
        }
    }

    /// The upper-cased word, for keyword matching.
    pub(crate) fn upper(&self) -> Option<String> {
        match &self.tok {
            Tok::Word(w) => Some(w.to_ascii_uppercase()),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LexError(pub(crate) String);

/// Splits tokens into statements at `;`. Empty statements are dropped.
pub(crate) fn split_statements(tokens: Vec<Token>) -> Vec<Vec<Token>> {
    let mut out = Vec::new();
    let mut current = Vec::new();
    for token in tokens {
        if token.is_op(";") {
            if !current.is_empty() {
                out.push(std::mem::take(&mut current));
            }
        } else {
            current.push(token);
        }
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

/// The index of the `)` matching the `(` at `open`, if any.
pub(crate) fn matching_paren(tokens: &[Token], open: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (i, t) in tokens.iter().enumerate().skip(open) {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
            if depth == 0 {
                return Some(i);
            }
        }
    }
    None
}

/// Splits `tokens` at depth-0 commas.
pub(crate) fn split_commas(tokens: &[Token]) -> Vec<Vec<Token>> {
    let mut out = Vec::new();
    let mut current = Vec::new();
    let mut depth = 0i32;
    for t in tokens {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 0 && t.is_op(",") {
            out.push(std::mem::take(&mut current));
            continue;
        }
        current.push(t.clone());
    }
    if !current.is_empty() || !out.is_empty() {
        out.push(current);
    }
    out
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A name as the engine is sent it: folded to lower case, quoted when it
/// would not survive unquoted.
/// The engine keeps a name in at most this many bytes (indexes, keys,
/// columns); SQL Server's `sysname` is 128 *characters*, and a stored name
/// is longer in bytes: an index is `<table>__<name>`, a dot in a bracketed
/// name three bytes (`mssql::lex::NAME_DOT`).
pub(crate) const NAME_BYTES: usize = 128;

/// A name longer than [`NAME_BYTES`] as one that fits: its first bytes (whole
/// characters) and a hash of all of it, the same for every statement that
/// names it, so a DROP or a rename finds what the CREATE made.
pub(crate) fn fit_name(name: String) -> String {
    if name.len() <= NAME_BYTES {
        return name;
    }
    // FNV-1a: stable across builds and platforms, unlike the std hasher.
    let mut h: u64 = 0xcbf29ce484222325;
    for b in name.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    let mut cut = NAME_BYTES - 17;
    while !name.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}_{h:016x}", &name[..cut])
}

pub(crate) fn ident_sql(name: &str) -> String {
    let lower = fit_name(name.to_lowercase());
    let plain = !lower.is_empty()
        && lower
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && lower
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && !is_pg_reserved(&lower);
    if plain { lower } else { quote_ident(&lower) }
}

fn is_pg_reserved(word: &str) -> bool {
    matches!(
        word,
        "all"
            | "analyse"
            | "analyze"
            | "and"
            | "any"
            | "array"
            | "as"
            | "asc"
            | "asymmetric"
            | "both"
            | "case"
            | "cast"
            | "check"
            | "collate"
            | "column"
            | "constraint"
            | "create"
            | "current_catalog"
            | "current_date"
            | "current_role"
            | "current_time"
            | "current_timestamp"
            | "current_user"
            | "default"
            | "deferrable"
            | "desc"
            | "distinct"
            | "do"
            | "else"
            | "end"
            | "except"
            | "false"
            | "fetch"
            | "for"
            | "foreign"
            | "from"
            | "grant"
            | "group"
            | "having"
            | "in"
            | "initially"
            | "intersect"
            | "into"
            | "lateral"
            | "leading"
            | "limit"
            | "localtime"
            | "localtimestamp"
            | "not"
            | "null"
            | "offset"
            | "on"
            | "only"
            | "or"
            | "order"
            | "placing"
            | "primary"
            | "references"
            | "returning"
            | "select"
            | "session_user"
            | "some"
            | "symmetric"
            | "system_user"
            | "table"
            | "then"
            | "to"
            | "trailing"
            | "true"
            | "union"
            | "unique"
            | "user"
            | "using"
            | "variadic"
            | "when"
            | "where"
            | "window"
            | "with"
    )
}

/// Words a `(` after them is not a call of: kept apart, as the engine reads
/// `SELECT(` as one unknown word.
pub(crate) fn is_keyword_before_paren(word: &str) -> bool {
    matches!(
        word.to_ascii_uppercase().as_str(),
        "SELECT"
            | "IN"
            | "VALUES"
            | "AND"
            | "OR"
            | "NOT"
            | "EXISTS"
            | "WHERE"
            | "ON"
            | "AS"
            | "FROM"
            | "JOIN"
            | "USING"
            | "WHEN"
            | "THEN"
            | "ELSE"
            | "CASE"
            | "BY"
            | "ALL"
            | "ANY"
            | "SOME"
            | "INTO"
            | "TABLE"
            | "LIKE"
            | "IS"
            | "BETWEEN"
            | "DISTINCT"
            | "UNION"
            | "RETURNING"
            | "SET"
            | "LIMIT"
            | "OFFSET"
            | "HAVING"
            | "WITH"
            | "RECURSIVE"
            | "LATERAL"
            | "INTERSECT"
            | "EXCEPT"
            | "KEY"
            | "UNIQUE"
            | "CHECK"
            | "REFERENCES"
            | "FOREIGN"
            | "PRIMARY"
            | "DEFAULT"
            | "OVER"
            | "PARTITION"
            | "FILTER"
            | "WITHIN"
    )
}

pub(crate) fn string_sql(value: &[u8]) -> String {
    match std::str::from_utf8(value) {
        Ok(text) if !text.contains('\0') => format!("'{}'", text.replace('\'', "''")),
        _ => bytea_sql(value),
    }
}

pub(crate) fn bytea_sql(value: &[u8]) -> String {
    let mut out = String::with_capacity(value.len() * 2 + 12);
    out.push_str("'\\x");
    for b in value {
        out.push_str(&format!("{:02x}", b));
    }
    out.push_str("'::bytea");
    out
}

/// Tokens back to text.
pub(crate) fn render_text(tokens: &[Token]) -> String {
    let mut out = String::new();
    let mut prev: Option<&Token> = None;
    for t in tokens {
        if let Some(p) = prev {
            let glue = p.is_op("(")
                || p.is_op(".")
                || t.is_op(",")
                || t.is_op(")")
                || t.is_op(".")
                || matches!(&t.tok, Tok::Raw(r) if r.starts_with("::"));
            let call = t.is_op("(")
                && !t.space
                && match &p.tok {
                    Tok::Word(w) => !is_keyword_before_paren(w),
                    Tok::Raw(_) => true,
                    _ => false,
                };
            if !glue && !call {
                out.push(' ');
            }
        }
        match &t.tok {
            Tok::Word(w) => {
                if w.chars().next().is_some_and(|c| c.is_ascii_digit())
                    || w.contains('$')
                    || !w.is_ascii()
                {
                    out.push_str(&quote_ident(&w.to_lowercase()));
                } else {
                    out.push_str(w);
                }
            }
            Tok::Quoted(name) => out.push_str(&ident_sql(name)),
            Tok::Str(value) => out.push_str(&string_sql(value)),
            Tok::Num(n) => out.push_str(n),
            Tok::Hex(bytes) => out.push_str(&bytea_sql(bytes)),
            Tok::Param(i) => out.push_str(&format!("${}", i + 1)),
            Tok::SysVar(name) => out.push_str(&format!("@@{name}")),
            Tok::UserVar(name) => out.push_str(&format!("@{name}")),
            Tok::Op(o) => out.push_str(o),
            Tok::Raw(r) => out.push_str(r),
        }
        prev = Some(t);
    }
    out
}

/// Session temporary tables. The engine has none, so the MySQL and SQL
/// Server front ends keep them as real tables named per connection (names
/// starting with `__` are hidden from both catalogues) and drop them when
/// their scope or connection ends. The boot id keeps the names of a run
/// apart from tables a crashed run left behind.
pub(crate) const TEMP_PREFIX: &str = crate::core::tenant_quota::CLIENT_TEMP_PREFIX;

pub(crate) fn temp_table_prefix(protocol: &str, connection: u64) -> String {
    format!("{}{connection}_", boot_prefix(protocol))
}

/// What the names of this run's tables of `protocol` begin with.
fn boot_prefix(protocol: &str) -> String {
    format!("{TEMP_PREFIX}{protocol}_{}_", this_run())
}

/// This run of the process, as the names of its tables say it.
pub(crate) fn this_run() -> String {
    static BOOT: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    format!("{:08x}", BOOT.get_or_init(|| fastrand::u32(..)))
}

/// The run that made `table`, a temporary table of either protocol. A SQL
/// Server `##table`'s name says none (`__rdb_tmp_tds_global_…`).
pub(crate) fn run_of(table: &str) -> Option<&str> {
    let (_, rest) = table.strip_prefix(TEMP_PREFIX)?.split_once('_')?;
    let run = rest.split('_').next()?;
    (run.len() == 8 && run.bytes().all(|b| b.is_ascii_hexdigit())).then_some(run)
}

/// Whether `table` holds a temporary table of `protocol` that another run of
/// this process made. A SQL Server `##table`'s name says no run
/// (`__rdb_tmp_tds_global_…`): not one of these.
pub(crate) fn of_another_run(protocol: &str, table: &str) -> bool {
    table.starts_with(&format!("{TEMP_PREFIX}{protocol}_")) && run_of(table).is_some_and(|run| run != this_run())
}

/// A number for each connection of this process.
pub(crate) fn next_connection_id() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// The columns telling one row of a table of `schema` from every other: its
/// primary key, else a unique key of NOT NULL columns. A key with a column
/// that is `refused` is passed over.
pub(crate) fn key_columns(
    schema: &crate::core::row::schema::TableSchema,
    refused: impl Fn(&str) -> bool,
) -> Option<Vec<String>> {
    use crate::core::rql::{collation, nullable};
    let live = |name: &str| schema.fields.iter().any(|f| !f.is_deleted && f.name == name);
    let usable = |columns: &[String], primary: bool| -> Option<Vec<String>> {
        let mut out: Vec<String> = Vec::new();
        for c in columns {
            // The key of a case-insensitive column is kept on its companion.
            let c = collation::companion_of(c).map_or(c.as_str(), |(base, _)| base);
            if !live(c) || nullable::is_hidden(c) || (!primary && live(&nullable::flag_column_name(c))) || refused(c) {
                return None;
            }
            if !out.iter().any(|o| o == c) {
                out.push(c.to_string());
            }
        }
        (!out.is_empty()).then_some(out)
    };
    if let Some(key) = schema.primary_key.as_ref().and_then(|k| usable(std::slice::from_ref(k), true)) {
        return Some(key);
    }
    let keys = || schema.unique_keys.iter().filter(|k| !k.is_deleted && k.is_whole() && !k.deferral.deferrable());
    keys().filter(|k| k.primary).chain(keys().filter(|k| !k.primary)).find_map(|k| usable(&k.columns, k.primary))
}

/// Those columns before an IN: `id`, `(a, b)`.
pub(crate) fn key_operand(keys: &[String]) -> String {
    match keys {
        [key] => ident_sql(key),
        keys => format!("({})", keys.iter().map(|k| ident_sql(k)).collect::<Vec<_>>().join(", ")),
    }
}

/// `label.a, label.b`: the same columns of the relation called `label`.
pub(crate) fn key_items(label: &str, keys: &[String]) -> Vec<Token> {
    let mut out = Vec::with_capacity(keys.len() * 4);
    for (k, key) in keys.iter().enumerate() {
        if k > 0 {
            out.push(Token::op(","));
        }
        out.push(Token::new(Tok::Quoted(label.to_string())));
        out.push(Token::op("."));
        out.push(Token::new(Tok::Quoted(key.clone())));
    }
    out
}

pub(crate) fn kw(tokens: &[Token], i: usize, word: &str) -> bool {
    tokens.get(i).is_some_and(|t| t.is_word(word))
}

/// The index of the next depth-0 word among `words`, from `from`. A word
/// after a dot is a column's or a table's name (`u.union`).
pub(crate) fn find_top(tokens: &[Token], from: usize, words: &[&str]) -> Option<usize> {
    let mut depth = 0i32;
    for (i, t) in tokens.iter().enumerate().skip(from) {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 0 && words.iter().any(|w| t.is_word(w)) && !(i > 0 && tokens[i - 1].is_op(".")) {
            return Some(i);
        }
    }
    None
}

/// What a value [`typed_outputs`] finds is of its column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Given {
    /// All of it.
    Column,
    /// A call's argument or a `CASE`'s branch: other values stand for it.
    Part,
    /// Beside an operator.
    Operand,
}

/// Where a query's token stands, for [`typed_outputs`].
#[derive(Clone, Copy, Default)]
struct Outputs {
    /// In a select list or a `VALUES` row, whose values are columns. A
    /// `GROUP BY` counts too: its terms are matched with the list's.
    list: bool,
    /// The same from the next comma on (a call's later arguments).
    rest: bool,
    /// In a `CASE`'s condition.
    when: bool,
    /// In a call's arguments.
    part: bool,
    /// How many `CASE`s it is in, in these parentheses.
    cases: usize,
}

/// Whether the first and the later things in the parentheses after `word`
/// are values the query gives out as they are, and whether it is a call.
fn outputs_after(word: &str) -> (bool, bool, bool) {
    match word {
        "VALUES" | "ROW" | "SELECT" | "DISTINCT" | "ALL" | "BY" | "THEN" | "ELSE" | "CASE" | "OVER" | "GROUP" | "SETS"
        | "ROLLUP" | "CUBE" | "UNION" | "EXCEPT" | "INTERSECT" => (true, true, false),
        // Calls whose answer has their arguments' type.
        "ISNULL" | "IFNULL" | "COALESCE" | "NULLIF" | "GREATEST" | "LEAST" | "MIN" | "MAX" | "SUM" | "AVG" | "ABS"
        | "CEILING" | "FLOOR" | "SQUARE" | "FIRST_VALUE" | "LAST_VALUE" => (true, true, true),
        "ROUND" => (true, false, true),
        "IIF" | "IF" | "CHOOSE" => (false, true, true),
        _ => (false, false, false),
    }
}

/// `tokens`, a query a table is made from, with each parameter or variable
/// that gives one of its columns a type replaced by what `typed` makes of it
/// (`CAST(@p AS int)`); `None` leaves it. `typed` is told what it is of the
/// column. The engine is sent a bound value as a literal, and the column made
/// of it had the literal's type, not the declared one. With `names`, an `=`
/// before a value names its column (T-SQL's `SELECT k = @p`).
///
/// Not one a condition, a `LIMIT` or a call of any other kind reads: those
/// give the value a type themselves.
pub(crate) fn typed_outputs(
    tokens: Vec<Token>,
    names: bool,
    mut typed: impl FnMut(&Token, Given) -> Option<Vec<Token>>,
) -> Vec<Token> {
    let value = |t: &Token| matches!(t.tok, Tok::Param(_) | Tok::UserVar(_));
    if !tokens.iter().any(value) {
        return tokens;
    }
    let mut outer: Vec<Outputs> = Vec::new();
    let mut at = Outputs::default();
    let mut out = Vec::with_capacity(tokens.len());
    for (i, t) in tokens.iter().enumerate() {
        let before = i.checked_sub(1).map(|k| &tokens[k]);
        let after = tokens.get(i + 1);
        if t.is_op("(") {
            outer.push(at);
            let listed = at.list && !at.when;
            let (first, later, call) = match before {
                Some(b) if b.ident().is_some() || matches!(b.tok, Tok::Raw(_)) => outputs_after(&b.upper().unwrap_or_default()),
                _ => (true, true, false),
            };
            let part = at.part || at.cases > 0 || call;
            at = Outputs { list: listed && first, rest: listed && later, when: false, part, cases: 0 };
        } else if t.is_op(")") {
            at = outer.pop().unwrap_or_default();
        } else if t.is_op(",") {
            at.list = at.rest;
        } else if value(t) {
            let read = before.and_then(Token::upper).is_some_and(|w| {
                matches!(
                    w.as_str(),
                    "LIKE" | "BETWEEN" | "AND" | "OR" | "NOT" | "IS" | "REGEXP" | "RLIKE" | "ESCAPE" | "INTERVAL" | "TOP" | "SEPARATOR"
                )
            }) || after.is_some_and(|t| t.is_word("PRECEDING") || t.is_word("FOLLOWING"));
            if at.list && !at.when && !read {
                let operator = |t: Option<&Token>| t.is_some_and(|t| matches!(&t.tok, Tok::Op(o) if !matches!(o.as_str(), "(" | ")" | "," | ";")));
                let part = at.part || at.cases > 0;
                let named = names && !part && before.is_some_and(|b| b.is_op("="));
                let given = if (operator(before) && !named) || operator(after) {
                    Given::Operand
                } else if part {
                    Given::Part
                } else {
                    Given::Column
                };
                if let Some(cast) = typed(t, given) {
                    out.extend(cast);
                    continue;
                }
            }
        } else if let Some(word) = t.upper().filter(|_| !before.is_some_and(|b| b.is_op("."))) {
            match word.as_str() {
                "SELECT" | "VALUES" | "BY" => at = Outputs { list: true, rest: true, part: at.part, ..Outputs::default() },
                // `a IS DISTINCT FROM b`.
                "FROM" if before.is_some_and(|b| b.is_word("DISTINCT")) => {}
                "FROM" | "WHERE" | "ON" | "HAVING" | "JOIN" | "USING" | "SET" | "INTO" | "LIMIT" | "FETCH" => {
                    at = Outputs { part: at.part, ..Outputs::default() }
                }
                "OFFSET" if after.is_some_and(|t| value(t) || t.is_op("(") || matches!(t.tok, Tok::Num(_))) => {
                    at = Outputs { part: at.part, ..Outputs::default() }
                }
                "CASE" => at.cases += 1,
                "WHEN" => at.when = true,
                "THEN" | "ELSE" => at.when = false,
                "END" => {
                    at.when = false;
                    at.cases = at.cases.saturating_sub(1);
                }
                _ => {}
            }
        }
        out.push(t.clone());
    }
    out
}

pub(crate) fn wrap(inner: Vec<Token>) -> Vec<Token> {
    let mut out = Vec::with_capacity(inner.len() + 2);
    out.push(Token::op("("));
    out.extend(inner);
    out.push(Token::op(")"));
    out
}

pub(crate) fn call(name: &str, args: Vec<Vec<Token>>) -> Vec<Token> {
    let mut out = vec![Token::raw(name)];
    let mut open = Token::op("(");
    open.space = false;
    out.push(open);
    for (i, arg) in args.into_iter().enumerate() {
        if i > 0 {
            out.push(Token::op(","));
        }
        out.extend(arg);
    }
    out.push(Token::op(")"));
    out
}

pub(crate) fn literal_str(text: &str) -> Token {
    Token::new(Tok::Str(text.as_bytes().to_vec()))
}

/// MySQL's and SQL Server's index names are per table; the engine's are per database. An
/// index made here is named `<table>__<name>`, which [`plain_index_name`]
/// takes apart again.
pub(crate) fn index_name(table: &str, name: &str) -> String {
    format!("{}__{}", table.to_lowercase(), name.to_lowercase())
}

/// An index name as MySQL shows it.
pub(crate) fn plain_index_name<'a>(table: &str, name: &'a str) -> &'a str {
    name.strip_prefix(&format!("{}__", table.to_lowercase()))
        .unwrap_or(name)
}

/// The full-text document a front end's full-text key indexes and its
/// search predicates read, over `columns` (each already SQL): each column
/// NULL-safe, joined by a space, which ends a word, so the engine keys a row
/// by each column's own lexemes (`core::index::ddl::tsvector_expression`)
/// and answers a search over any of them from the same index.
pub(crate) fn fulltext_document(columns: &[String]) -> String {
    columns
        .iter()
        .map(|c| format!("coalesce({c}, '')"))
        .collect::<Vec<_>>()
        .join(" || ' ' || ")
}
