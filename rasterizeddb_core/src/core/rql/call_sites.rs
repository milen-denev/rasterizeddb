//! Where a word before a parenthesis is not a call: for the scanner that
//! finds the calls of a database's own routines (`functions::calls_in`).
//!
//! PostgreSQL reads `IN (…)` and `CREATE INDEX i ON t (a)` by its grammar,
//! so a function named `in` or `t` has nothing to do with them. A scanner
//! that takes every `name(…)` for a call put such a function in their place.
//! Two things rule a call out:
//!
//! - the word itself, unquoted and unqualified: one PostgreSQL 18 reserves
//!   entirely, or a type or construct no function can be called by
//!   ([`KEYWORDS`]), but where its syntax cannot stand
//!   (`Sites::may_be_called`). `left`, `right`, `like` and the others that
//!   may name a function are not among them.
//!   Those written as a call is ([`AS_A_CALL`], `coalesce(…)`) are none
//!   either where only their grammar can be meant (`position(a IN b)`).
//! - its place, quoted or not: the name before a column list (`INSERT INTO
//!   t (`, an alias's `AS a (x, y)`, a `WITH` query's), a type with a
//!   modifier, or a word that is syntax there (`ON CONFLICT (`, `SET (`).
//!
//! What is left of those words may be a routine's, by the rule for the names
//! the engine answers (`functions::is_engines`): its owner's to call by the
//! bare word, or every role's when a superuser owns it.
//!
//! In doubt it stays a call, as it was: a function's call that is not seen
//! would be a statement refused.

/// Words that never name a function in a call, sorted. Those PostgreSQL 18
/// reserves (`pg_get_keywords()` of category `R`), and of category `C` those
/// written before a parenthesis as syntax or as a type.
const KEYWORDS: [&str; 107] = [
    "all", "analyse", "analyze", "and", "any", "array", "as", "asc", "asymmetric", "between", "bigint", "bit",
    "boolean", "both", "case", "cast", "char", "character", "check", "collate", "column", "constraint", "create",
    "current_catalog", "current_date", "current_role", "current_time", "current_timestamp", "current_user", "dec",
    "decimal", "default", "deferrable", "desc", "distinct", "do", "else", "end", "except", "exists", "false", "fetch",
    "float", "for", "foreign", "from", "grant", "group", "grouping", "having", "in", "initially", "inout", "int",
    "integer", "intersect", "interval", "into", "lateral", "leading", "limit", "localtime", "localtimestamp",
    "national", "nchar", "none", "not", "null", "numeric", "offset", "on", "only", "or", "order", "out", "placing",
    "precision", "primary", "real", "references", "returning", "row", "select", "session_user", "setof", "smallint",
    "some", "symmetric", "system_user", "table", "then", "time", "timestamp", "to", "trailing", "true", "union",
    "unique", "user", "using", "values", "varchar", "variadic", "when", "where", "window", "with",
];

fn is_keyword(word: &str) -> bool {
    KEYWORDS.binary_search(&word).is_ok()
}

/// The words of category `C` that are written as a function's call is,
/// sorted: the grammar's, and by their arguments alone told from one.
const AS_A_CALL: [&str; 34] = [
    "coalesce", "extract", "greatest", "json", "json_array", "json_arrayagg", "json_exists", "json_object", "json_objectagg",
    "json_query", "json_scalar", "json_serialize", "json_table", "json_value", "least", "merge_action", "normalize", "nullif",
    "overlay", "position", "substring", "treat", "trim", "xmlattributes", "xmlconcat", "xmlelement", "xmlexists", "xmlforest",
    "xmlnamespaces", "xmlparse", "xmlpi", "xmlroot", "xmlserialize", "xmltable",
];

/// Whether PostgreSQL keeps the unquoted `word` from being a function's name.
pub(crate) fn is_the_grammars(word: &str) -> bool {
    is_keyword(word) || AS_A_CALL.binary_search(&word).is_ok()
}

/// Those of them that `pg_catalog` has a function by the name of: in quotes,
/// they are its, and any other a routine's.
const IN_THE_CATALOGUE: [&str; 17] = [
    "bit", "char", "current_user", "extract", "interval", "json_object", "normalize", "numeric", "overlay", "position",
    "session_user", "substring", "system_user", "time", "timestamp", "varchar", "xmlexists",
];

/// Whether `word`, in quotes, can only be a routine's name.
pub(crate) fn is_a_routines_in_quotes(word: &str) -> bool {
    is_the_grammars(word) && !IN_THE_CATALOGUE.contains(&word)
}

/// Reserved words no grammar writes before a parenthesis: there one is a call
/// of a function that has the name, which this engine lets one have.
/// (`NULL` is not one: `ON DELETE SET NULL (a)`.)
const NEVER_BEFORE_ONE: [&str; 14] = [
    "asc", "collate", "constraint", "create", "deferrable", "desc", "end", "false", "foreign", "grant", "initially", "primary",
    "true", "window",
];

/// Words PostgreSQL does not reserve that an expression, a routine or a
/// frame follows: one of these before a name does not make it an alias.
const LEADS_ON: [&str; 26] = [
    "by", "call", "elsif", "escape", "exclude", "execute", "function", "groups", "if", "ilike", "is", "join", "key",
    "like", "nothing", "perform", "procedure", "query", "range", "return", "routine", "rows", "set", "similar", "value", "while",
];

/// What stands before a name that a list of columns, not of arguments,
/// follows.
const BEFORE_COLUMNS: [&str; 10] =
    ["as", "copy", "into", "ordinality", "prepare", "references", "table", "tablesample", "type", "view"];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    Word,
    Quoted,
    /// A string, a number, or anything else that is not one character.
    Literal,
    Mark(u8),
}

struct Token {
    start: usize,
    end: usize,
    kind: Kind,
    /// The `(` around it.
    within: Option<usize>,
    /// Of a `(` or a `)`: the other one.
    pair: Option<usize>,
    /// The first token of its statement (after a `;`).
    statement: usize,
}

/// The tokens of a text, read once for all of its calls.
pub(crate) struct Sites<'a> {
    sql: &'a str,
    tokens: Vec<Token>,
}

impl<'a> Sites<'a> {
    /// Words are read as `functions::calls_in` reads them, so that each it
    /// finds is one of these.
    pub(crate) fn read(sql: &'a str) -> Self {
        use crate::core::sql_scan::{dollar_quote_end, quoted_end, skip_comment, string_literal_end};
        let bytes = sql.as_bytes();
        let mut tokens: Vec<Token> = Vec::new();
        let mut open: Vec<usize> = Vec::new();
        let mut statement = 0;
        let mut i = 0;
        while i < bytes.len() {
            let b = bytes[i];
            if b.is_ascii_whitespace() {
                i += 1;
                continue;
            }
            if let Some(end) = skip_comment(bytes, i) {
                i = end;
                continue;
            }
            let run = |from: usize, of: &dyn Fn(u8) -> bool| bytes[from..].iter().position(|b| !of(*b)).map_or(bytes.len(), |n| from + n);
            let (kind, end) = match b {
                b'\'' => (Kind::Literal, string_literal_end(bytes, i, false)),
                b'"' => (Kind::Quoted, quoted_end(bytes, i, b'"')),
                b'$' if let Some(end) = dollar_quote_end(bytes, i) => (Kind::Literal, end),
                b if b.is_ascii_alphabetic() || b == b'_' => {
                    (Kind::Word, run(i, &|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$'))
                }
                b if b.is_ascii_digit() => (Kind::Literal, run(i, &|b| b.is_ascii_digit())),
                b if !b.is_ascii() => (Kind::Literal, run(i, &|b| !b.is_ascii())),
                b => (Kind::Mark(b), i + 1),
            };
            let at = tokens.len();
            let mut pair = None;
            if kind == Kind::Mark(b')') {
                pair = open.pop();
                if let Some(opened) = pair {
                    tokens[opened].pair = Some(at);
                }
            }
            tokens.push(Token { start: i, end, kind, within: open.last().copied(), pair, statement });
            match kind {
                Kind::Mark(b'(') => open.push(at),
                Kind::Mark(b';') => statement = at + 1,
                _ => {}
            }
            i = end;
        }
        Sites { sql, tokens }
    }

    /// Whether the name that begins at `start` (at its qualifier, when it is
    /// qualified) and is followed by a parenthesis is no call.
    pub(crate) fn no_call(&self, start: usize) -> bool {
        let Ok(first) = self.tokens.binary_search_by_key(&start, |t| t.start) else { return false };
        // The name itself, past a qualifier.
        let mut name = first;
        while self.is_mark(name + 1, b'.') {
            name += 2;
        }
        if !self.is_mark(name + 1, b'(') {
            return false;
        }
        let bare = first == name && self.tokens[name].kind == Kind::Word;
        let word = if bare { self.word(name) } else { String::new() };
        if bare && is_keyword(&word) && !self.may_be_called(name, &word) {
            return true;
        }
        if bare && AS_A_CALL.contains(&word.as_str()) && self.has_its_grammar(name, &word) {
            return true;
        }
        self.is_named(first, name) || (bare && self.is_syntax(name, &word))
    }

    /// Whether the reserved `word` at `at` names a function there all the
    /// same. (`TRIM(BOTH (a) FROM b)` is the one place of those three.)
    fn may_be_called(&self, at: usize, word: &str) -> bool {
        match word {
            "both" | "leading" | "trailing" => !(at > 0 && self.is_mark(at - 1, b'(') && self.before(at - 1, 1) == "trim"),
            _ => NEVER_BEFORE_ONE.contains(&word),
        }
    }

    /// Whether what is in the parentheses after the `word` at `at`, one of
    /// [`AS_A_CALL`], is no list of arguments: `substring(a FROM 1)`,
    /// `xmlforest(a AS b)`.
    fn has_its_grammar(&self, at: usize, word: &str) -> bool {
        const WORDS: [&str; 10] =
            ["as", "both", "for", "from", "leading", "passing", "placing", "returning", "similar", "trailing"];
        let open = at + 1;
        let close = self.tokens[open].pair.unwrap_or(self.tokens.len());
        (open + 1..close).filter(|t| self.tokens[*t].within == Some(open)).any(|t| {
            let inner = self.word(t);
            // (`a IS DISTINCT FROM b`, `t.for`.)
            (WORDS.contains(&inner.as_str()) && self.before(t, 1) != "distinct" && !self.is_mark(t - 1, b'.'))
                || (word == "position" && inner == "in")
        })
    }

    fn is_mark(&self, at: usize, mark: u8) -> bool {
        self.tokens.get(at).is_some_and(|t| t.kind == Kind::Mark(mark))
    }

    /// The word at `at`, in lower case; empty for what is no unquoted word.
    fn word(&self, at: usize) -> String {
        match self.tokens.get(at) {
            Some(t) if t.kind == Kind::Word => self.sql[t.start..t.end].to_ascii_lowercase(),
            _ => String::new(),
        }
    }

    /// The word `n` before `at`.
    fn before(&self, at: usize, n: usize) -> String {
        at.checked_sub(n).map(|at| self.word(at)).unwrap_or_default()
    }

    /// The `n` first words of the statement `at` is in, past the `BEGIN` of
    /// a body.
    fn opening(&self, at: usize, n: usize) -> Vec<String> {
        let mut from = self.tokens[at].statement;
        while self.word(from) == "begin" {
            from += 1;
        }
        (from..from + n).map(|at| self.word(at)).collect()
    }

    /// Whether `at` is at the statement's own level, in no parenthesis.
    fn is_outermost(&self, at: usize) -> bool {
        self.tokens[at].within.is_none_or(|open| open < self.tokens[at].statement)
    }

    /// Whether the token at `at` can be a name an alias follows.
    fn is_name(&self, at: usize) -> bool {
        match self.tokens[at].kind {
            Kind::Quoted => true,
            Kind::Word => {
                let word = self.word(at);
                !is_keyword(&word) && !LEADS_ON.contains(&word.as_str())
            }
            _ => false,
        }
    }

    /// Whether the name from `first` to `at` names a relation, an alias or a
    /// type by where it stands, with its columns or modifiers after it.
    fn is_named(&self, first: usize, at: usize) -> bool {
        // `n (cols) AS [NOT] [MATERIALIZED] (SELECT …`: a WITH query's name.
        if let Some(close) = self.tokens[at + 1].pair {
            let mut next = close + 1;
            if self.word(next) == "as" {
                next += 1;
                for skipped in ["not", "materialized"] {
                    if self.word(next) == skipped {
                        next += 1;
                    }
                }
                if self.is_mark(next, b'(')
                    && (self.is_mark(next + 1, b'(')
                        || matches!(
                            self.word(next + 1).as_str(),
                            "select" | "with" | "values" | "insert" | "update" | "delete" | "merge" | "table"
                        ))
                {
                    return true;
                }
            }
        }
        let opening = self.opening(first, 4);
        // Their parentheses hold columns, options and types alone.
        if matches!(opening[0].as_str(), "vacuum" | "analyze" | "analyse" | "grant" | "revoke") {
            return true;
        }
        let Some(last) = first.checked_sub(1).filter(|last| *last >= self.tokens[first].statement) else { return false };
        let word = self.word(last);
        if BEFORE_COLUMNS.contains(&word.as_str()) || word == "returns" {
            return true;
        }
        // `COMMENT ON FUNCTION f(…)`, `ALTER ROUTINE f(…)`, `CREATE CAST … WITH
        // FUNCTION f(…)`: the function is named, with the types of its
        // arguments. (What a trigger executes is left as it was.)
        if matches!(word.as_str(), "function" | "procedure" | "routine" | "aggregate") && self.is_outermost(last) {
            let named = match opening[0].as_str() {
                "comment" => opening[1] == "on",
                "security" => opening[1] == "label",
                "create" => matches!(opening[1].as_str(), "cast" | "event"),
                verb => matches!(verb, "alter" | "drop" | "reindex"),
            };
            if named {
                return true;
            }
        }
        match self.tokens[last].kind {
            // `IF NOT EXISTS n (`.
            Kind::Word if word == "exists" => return self.before(last, 1) == "not" && self.before(last, 2) == "if",
            // `CREATE INDEX i ON [ONLY] t [USING m] (`: that of the statement
            // itself, no join's in it.
            Kind::Word if matches!(word.as_str(), "on" | "only" | "using") => {
                if word == "using" && self.before(last, 1) == "exclude" {
                    return true;
                }
                let indexes = opening[0] == "create" && opening[1..].iter().any(|w| w == "index");
                return indexes && self.is_outermost(last) && (word != "only" || self.before(last, 1) == "on");
            }
            Kind::Word if word == "of" => return self.before(last, 1) == "partition",
            // `"t" a (x)`: a quoted name ends no expression a call follows.
            Kind::Quoted => return true,
            // `(…) a (x)`, `(…) INCLUDE (x)`, `f(…) OVER (…)`; but `DISTINCT ON
            // (a) f(b)`, `OPERATOR(+) f(b)` and `TOP (1) f(b)`.
            Kind::Mark(b')') => {
                let Some(opened) = self.tokens[last].pair else { return false };
                return match self.before(opened, 1).as_str() {
                    "on" => self.before(opened, 2) != "distinct",
                    "operator" | "top" => false,
                    _ => true,
                };
            }
            // `x::geometry(Point, 4326)`.
            Kind::Mark(b':') => {
                return last > 0 && self.is_mark(last - 1, b':') && self.tokens[last - 1].end == self.tokens[last].start;
            }
            _ => {}
        }
        // `FROM t a (x)`, `, t a (x)`, `(c vector(3)`, `ADD COLUMN c vector(3)`.
        if !self.is_name(last) {
            return false;
        }
        let mut whole = last;
        while whole >= 2 && self.is_mark(whole - 1, b'.') {
            whole -= 2;
        }
        let Some(lead) = whole.checked_sub(1).filter(|lead| *lead >= self.tokens[first].statement) else { return false };
        self.is_mark(lead, b',')
            || self.is_mark(lead, b'(')
            || matches!(self.word(lead).as_str(), "from" | "join" | "using" | "only" | "column" | "domain" | "declare")
            || (self.word(lead) == "add" && opening[0] == "alter")
            // `ADD COLUMN IF NOT EXISTS c vector(3)`.
            || (self.word(lead) == "exists" && self.before(lead, 1) == "not")
    }

    /// Whether the unquoted `word` at `at` is syntax there: words that may
    /// name a function, elsewhere.
    fn is_syntax(&self, at: usize, word: &str) -> bool {
        let after = self.tokens[at + 1].pair.map(|close| self.word(close + 1)).unwrap_or_default();
        let before = self.before(at, 1);
        match word {
            // `PRIMARY KEY (`, `FOREIGN KEY (`, `UNIQUE KEY (`.
            "key" => matches!(before.as_str(), "primary" | "foreign" | "unique"),
            // `CREATE TABLE … PARTITION BY RANGE (`; in a window it is a call.
            "range" | "list" | "hash" => {
                before == "by"
                    && self.before(at, 2) == "partition"
                    && self.is_outermost(at)
                    && matches!(self.opening(at, 1)[0].as_str(), "create" | "alter")
            }
            // `ON CONFLICT (…) [WHERE …] DO …`; `JOIN u ON conflict(…)` has
            // no DO.
            "conflict" => {
                let close = self.tokens[at + 1].pair.unwrap_or(at);
                let within = self.tokens[at].within;
                let statement = self.tokens[at].statement;
                before == "on"
                    && (after == "do"
                        || (after == "where"
                            && (close..self.tokens.len()).take_while(|t| self.tokens[*t].statement == statement).any(|t| {
                                self.tokens[t].within == within
                                    && self.word(t) == "do"
                                    && matches!(self.word(t + 1).as_str(), "nothing" | "update")
                            })))
            }
            // `SUM(x) IGNORE NULLS OVER (` (after a `)` is above).
            "over" => before == "nulls",
            // `UPDATE t SET (a, b) = `, `ALTER TABLE t SET (`, `DO UPDATE SET (`.
            "set" | "reset" => at.checked_sub(1).is_some_and(|last| last >= self.tokens[at].statement && self.is_name(last)),
            // `WHEN NOT MATCHED THEN INSERT (a) VALUES`.
            "insert" => before == "then" && matches!(after.as_str(), "values" | "overriding"),
            "sets" => before == "grouping",
            // `now() AT TIME ZONE ('UTC')`.
            "zone" => before == "time",
            // `a LIKE b ESCAPE ('!')`: after the pattern, a value.
            "escape" => self.follows_a_value(at),
            "cube" | "rollup" => self.in_group_by(at),
            // `GROUP BY (a)`, `PARTITION BY (a)`: no name comes before a call.
            "by" => matches!(before.as_str(), "group" | "order") || at.checked_sub(1).is_some_and(|last| self.is_name(last)),
            // `a JOIN (SELECT …)`, `ON a.x = 1 JOIN (…)`, `LEFT JOIN (…)`.
            "join" => self.follows_a_value(at),
            // `a LIKE ('x')`, `a NOT LIKE ('x')`; but `NOT like(a)`.
            "like" | "ilike" | "is" | "overlaps" => match before.as_str() {
                "not" => self.follows_a_value(at - 1) || at.checked_sub(2).is_some_and(|last| self.is_mark(last, b')')),
                _ => self.follows_a_value(at),
            },
            // `EXPLAIN ANALYZE VERBOSE (SELECT …)`.
            "verbose" => matches!(before.as_str(), "explain" | "analyze" | "analyse"),
            // `EXCLUDE (a WITH =)`, a table's constraint.
            "exclude" => {
                let close = self.tokens[at + 1].pair.unwrap_or(self.tokens.len());
                (at + 2..close).any(|t| self.tokens[t].within == Some(at + 1) && self.word(t) == "with")
            }
            "materialized" => before == "not" && self.before(at, 2) == "as",
            "force_quote" | "force_not_null" | "force_null" => self.opening(at, 1)[0] == "copy",
            // `EXPLAIN (options) SELECT …`, `COPY (query) TO …`, `REINDEX
            // (options) TABLE t`.
            _ if at != self.tokens[at].statement => false,
            "explain" => matches!(
                after.as_str(),
                "select" | "with" | "values" | "insert" | "update" | "delete" | "merge" | "table" | "execute" | "create" | "declare"
            ),
            "copy" => after == "to",
            "reindex" => matches!(after.as_str(), "index" | "table" | "schema" | "database" | "system"),
            _ => false,
        }
    }

    /// Whether the token before `at` ends a value. (That a `)` does is told by
    /// [`Sites::is_named`].)
    fn follows_a_value(&self, at: usize) -> bool {
        const NONE: [&str; 39] = [
            "all", "and", "as", "between", "by", "call", "case", "default", "distinct", "else", "elsif", "from", "function", "having",
            "if", "ilike", "in", "is", "join", "lateral", "like", "limit", "not", "offset", "on", "or", "perform", "return", "returning",
            "select", "symmetric", "then", "to", "until", "using", "values", "when", "where", "while",
        ];
        let Some(last) = at.checked_sub(1).filter(|last| *last >= self.tokens[at].statement) else { return false };
        match self.tokens[last].kind {
            Kind::Quoted | Kind::Literal | Kind::Mark(b']') => true,
            Kind::Word => !NONE.contains(&self.word(last).as_str()),
            Kind::Mark(_) => false,
        }
    }

    /// Whether `at` is an item of a `GROUP BY`, or of `GROUPING SETS (…)` in
    /// one.
    fn in_group_by(&self, at: usize) -> bool {
        let mut item = at;
        while let Some(open) = self.tokens[item].within
            && self.before(open, 1) == "sets"
        {
            item = open;
        }
        let within = self.tokens[item].within;
        let statement = self.tokens[item].statement;
        (statement..item)
            .rev()
            .take_while(|t| Some(*t) != within)
            .filter(|t| self.tokens[*t].within == within)
            .find_map(|t| match self.word(t).as_str() {
                "by" => Some(self.before(t, 1) == "group"),
                "select" | "where" | "having" | "from" | "on" => Some(false),
                _ => None,
            })
            .unwrap_or(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whether the last `name` before a parenthesis in `sql` is no call.
    fn no_call(sql: &str, name: &str) -> bool {
        let at = sql
            .match_indices(name)
            .filter(|(at, _)| sql[at + name.len()..].trim_start().starts_with('('))
            .map(|(at, _)| at)
            .last()
            .unwrap_or_else(|| panic!("{sql}: no {name}("));
        // From its qualifier, as `functions::calls_in` asks.
        let at = if sql[..at].ends_with("public.") { at - "public.".len() } else { at };
        Sites::read(sql).no_call(at)
    }

    #[test]
    fn the_keywords_are_sorted_and_leave_the_ones_that_name_functions() {
        assert!(KEYWORDS.windows(2).all(|w| w[0] < w[1]), "binary search needs them sorted");
        assert!(AS_A_CALL.windows(2).all(|w| w[0] < w[1]), "and these");
        assert!(AS_A_CALL.iter().all(|w| !is_keyword(w) && is_the_grammars(w)));
        assert!(IN_THE_CATALOGUE.iter().all(|w| is_the_grammars(w) && !is_a_routines_in_quotes(w)));
        assert!(is_a_routines_in_quotes("in") && is_a_routines_in_quotes("coalesce") && !is_a_routines_in_quotes("lower"));
        for word in ["in", "table", "values", "any", "some", "all", "array", "case", "check", "with", "where"] {
            assert!(is_keyword(word), "{word}");
        }
        // Category T (a function's or a type's name) and the unreserved.
        for word in [
            "authorization", "binary", "collation", "concurrently", "cross", "current_schema", "freeze", "full", "ilike", "inner",
            "is", "isnull", "join", "left", "like", "natural", "notnull", "outer", "overlaps", "right", "similar", "tablesample",
            "verbose", "set", "range", "key", "over", "conflict", "coalesce",
        ] {
            assert!(!is_keyword(word), "{word}");
        }
    }

    #[test]
    fn a_reserved_word_is_no_call_unless_it_is_quoted() {
        assert!(no_call("SELECT 1 WHERE a IN (1)", "IN"));
        assert!(no_call("SELECT 1 WHERE a = any (b)", "any"));
        assert!(no_call("INSERT INTO t VALUES (1)", "VALUES"));
        assert!(no_call("CREATE TABLE t (a int CHECK (a > 0))", "CHECK"));
        assert!(no_call("CREATE TABLE t (a numeric(10, 2))", "numeric"));
        assert!(no_call("SELECT count(*) FROM t WHERE EXISTS (SELECT 1)", "EXISTS"));
        assert!(!no_call("SELECT \"in\"(1)", "\"in\""));
        assert!(!no_call("SELECT public.table(1)", "public.table"));
        // Words no syntax has there.
        assert!(!no_call("SELECT * FROM both(1)", "both"));
        assert!(!no_call("SELECT desc(1), a FROM t", "desc"));
        assert!(no_call("SELECT trim(both ('x') FROM a)", "both"));
        assert!(no_call("SELECT TRIM( TRAILING ('x') FROM a)", "TRAILING"));
        for sql in ["SELECT left(a, 1)", "SELECT 1 + left(a, 1)", "SELECT a FROM t WHERE left(a, 1) = 'x'"] {
            assert!(!no_call(sql, "left"), "{sql}");
        }
    }

    /// A statement about a function names it, and runs nothing.
    #[test]
    fn a_function_a_statement_is_about_is_not_called() {
        for sql in [
            "COMMENT ON FUNCTION f() IS 'x'",
            "comment on function public.f(int) is 'x'",
            "COMMENT ON AGGREGATE f(int) IS NULL",
            "ALTER FUNCTION f() STABLE",
            "ALTER ROUTINE public.f() RENAME TO g",
            "ALTER EXTENSION e ADD FUNCTION f()",
            "DROP PROCEDURE f()",
            "SECURITY LABEL ON FUNCTION f() IS 'x'",
            "CREATE CAST (a AS b) WITH FUNCTION f(a)",
            "CREATE EVENT TRIGGER e ON ddl_command_end EXECUTE FUNCTION f()",
            "REINDEX FUNCTION f()",
        ] {
            assert!(no_call(sql, if sql.contains("public.f") { "public.f" } else { "f" }), "{sql}");
        }
        for sql in [
            "ALTER TABLE t ADD COLUMN a int DEFAULT f()",
            "ALTER TABLE t ALTER COLUMN a TYPE int USING f()",
            "CREATE TABLE t (a int CHECK (a > f()))",
            "CREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()",
            "SELECT function, f() FROM t",
            "SELECT 1; SELECT f()",
        ] {
            assert!(!no_call(sql, "f"), "{sql}");
        }
    }

    /// A type with its length is one wherever it stands, and a word written
    /// as a call is a call but where its arguments say otherwise.
    #[test]
    fn a_word_of_the_grammar_is_none_as_a_type_or_with_its_own_arguments() {
        for (sql, word) in [
            ("CREATE TABLE x (a varchar(5))", "varchar"),
            ("SELECT a::varchar(5) FROM x", "varchar"),
            ("SELECT CAST(a AS char (5)) FROM x", "char"),
            ("SELECT cast(a AS int)", "cast"),
            ("SELECT a, row(1, 2)", "row"),
            ("SELECT timestamp(3) '2024-01-01'", "timestamp"),
            ("SELECT a FROM x GROUP BY GROUPING SETS (a) HAVING grouping(a) = 0", "grouping"),
            ("SELECT position('a' IN b)", "position"),
            ("SELECT substring(b FROM 1 FOR 2)", "substring"),
            ("SELECT overlay(b PLACING 'c' FROM 1)", "overlay"),
            ("SELECT extract(year FROM now())", "extract"),
            ("SELECT trim(both 'x' FROM b)", "trim"),
            ("SELECT json_value(a, '$.b' RETURNING int)", "json_value"),
        ] {
            assert!(no_call(sql, word), "{sql}");
        }
        for (sql, word) in [
            ("SELECT coalesce(a, 1)", "coalesce"),
            ("SELECT position(a, b)", "position"),
            ("SELECT substring((SELECT b FROM x), 1)", "substring"),
            ("SELECT nullif(a IS DISTINCT FROM b, true)", "nullif"),
            ("SELECT \"cast\"(1)", "\"cast\""),
            ("SELECT \"position\"(1)", "\"position\""),
            ("SELECT public.varchar(5)", "public.varchar"),
        ] {
            assert!(!no_call(sql, word), "{sql}");
        }
    }

    #[test]
    fn a_name_before_a_column_list_is_no_call() {
        for sql in [
            "CREATE INDEX i ON t (a)",
            "CREATE UNIQUE INDEX IF NOT EXISTS i ON ONLY t (a)",
            "CREATE INDEX i ON public.t (a)",
            "CREATE INDEX i ON x USING t (a)",
            "INSERT INTO t (a) VALUES (1)",
            "INSERT INTO public.t (a) VALUES (1)",
            "BEGIN; INSERT INTO t (a) SELECT 1",
            "CREATE TABLE x (a int REFERENCES t (id))",
            "ALTER TABLE x ADD FOREIGN KEY (a) REFERENCES t (id)",
            "CREATE TABLE t (a int)",
            "CREATE TABLE IF NOT EXISTS t (a int)",
            "CREATE VIEW t (a) AS SELECT 1",
            "CREATE TABLE p PARTITION OF t (a DEFAULT 1) FOR VALUES IN (1)",
            "COPY t (a) FROM STDIN",
            "WITH t (a) AS (SELECT 1) SELECT a FROM t",
            "WITH RECURSIVE x AS (SELECT 1), t (a) AS NOT MATERIALIZED (SELECT 1) SELECT 1",
            "SELECT * FROM x AS t (a, b)",
            "SELECT * FROM x t (a, b)",
            "SELECT * FROM public.x t (a, b)",
            "SELECT * FROM \"x\" t (a, b)",
            "SELECT * FROM y, x t (a, b)",
            "SELECT * FROM (SELECT 1) t (a)",
            "SELECT * FROM g(1) WITH ORDINALITY t (a, n)",
            "VACUUM t (a)",
            "VACUUM (ANALYZE) x, t (a)",
            "ANALYZE t (a)",
            "PREPARE t (int) AS SELECT $1",
            "CREATE TABLE x (c t(3))",
            "CREATE TABLE x (a int, \"C\" t(3))",
            "ALTER TABLE x ADD COLUMN c t(3)",
            "ALTER TABLE x ALTER COLUMN c TYPE t(3)",
            "SELECT a::t(3)",
            "SELECT CAST(a AS t(3))",
            "CREATE TABLE x (a int, EXCLUDE USING t (a WITH =))",
        ] {
            assert!(no_call(sql, "t"), "{sql}");
            let quoted = sql.replace(" t ", " \"t\" ").replace(".t ", ".\"t\" ").replace(" t(", " \"t\"(").replace(":t(", ":\"t\"(");
            assert!(no_call(&quoted, "\"t\""), "{quoted}");
        }
    }

    #[test]
    fn a_call_where_one_can_stand_stays_one() {
        for sql in [
            "t(1)",
            " t (1) ",
            "SELECT t(1)",
            "SELECT a, t(1)",
            "SELECT DISTINCT t(1)",
            "SELECT DISTINCT ON (a) t(1)",
            "SELECT (a) OPERATOR(pg_catalog.+) t(1)",
            "SELECT * FROM t(1)",
            "SELECT * FROM x, t(1)",
            "SELECT * FROM x, LATERAL t(1) AS y (a)",
            "SELECT * FROM t(1) AS (a int)",
            "SELECT * FROM x JOIN t(1) ON true",
            "SELECT * FROM x JOIN y ON t(x.a)",
            "SELECT * FROM x JOIN y ON public.t(x.a)",
            "SELECT a FROM x WHERE t(a) GROUP BY t(a)",
            "SELECT a FROM x ORDER BY t(a)",
            "SELECT a FROM x WHERE a LIKE t(1)",
            "SELECT a FROM x WHERE a IS DISTINCT FROM t(1)",
            "SELECT a[1:t(2)] FROM x",
            "SELECT sum(a) OVER (PARTITION BY t(a)) FROM x",
            "SELECT sum(a) OVER (ORDER BY a ROWS t(1) PRECEDING) FROM x",
            "SELECT extract(year FROM t(1))",
            "SELECT CASE WHEN t(1) THEN 1 END",
            "SELECT CASE WHEN a THEN t(1) ELSE 2 END",
            "INSERT INTO x VALUES (1, t(1))",
            "INSERT INTO x (a) SELECT t(1)",
            "INSERT INTO x (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET b = t(1)",
            "UPDATE x SET a = t(1)",
            "DELETE FROM x USING t(1)",
            "CREATE INDEX i ON x (t(a))",
            "CREATE INDEX i ON x (a, t(a)) WHERE t(b)",
            "CREATE TABLE x (a int DEFAULT t(1))",
            "CREATE TABLE x (a int CHECK (t(a)))",
            "CREATE TABLE x AS SELECT t(1)",
            "ALTER TABLE x ALTER COLUMN a TYPE int USING t(a)",
            "CREATE POLICY p ON x USING (t(a))",
            "CREATE VIEW v AS SELECT * FROM t(1)",
            "COPY (SELECT t(1)) TO STDOUT",
            "EXPLAIN ANALYZE SELECT t(1)",
            "EXPLAIN (ANALYZE) SELECT t(1)",
            "PERFORM t(1)",
            "RETURN t(1)",
            "RETURN QUERY SELECT t(1)",
            "IF t(1) THEN",
            "CALL t(1)",
            "SELECT 1 LIMIT t(1)",
            "SELECT a FROM x -- INSERT INTO\n WHERE t(1)",
            "SELECT NOT t(1)",
            "SELECT (t(1))",
            "SELECT -t(1)",
        ] {
            assert!(!no_call(sql, "t"), "{sql}");
            let quoted = sql.replace("t(1)", "\"t\"(1)").replace("t(a)", "\"t\"(a)");
            if quoted != sql {
                assert!(!no_call(&quoted, "\"t\""), "{quoted}");
            }
        }
    }

    #[test]
    fn words_that_are_syntax_in_their_place_alone() {
        for (sql, word) in [
            ("CREATE TABLE x (a int, PRIMARY KEY (a))", "KEY"),
            ("ALTER TABLE x ADD FOREIGN KEY (a) REFERENCES y", "KEY"),
            ("CREATE TABLE x (a int) PARTITION BY RANGE (a)", "RANGE"),
            ("CREATE TABLE x (a int) PARTITION BY list (a)", "list"),
            ("INSERT INTO x (a) VALUES (1) ON CONFLICT (a) DO NOTHING", "CONFLICT"),
            ("INSERT INTO x (a) VALUES (1) ON CONFLICT (a) WHERE b DO UPDATE SET a = 2", "CONFLICT"),
            ("SELECT count(*) OVER (ORDER BY a) FROM x", "OVER"),
            ("SELECT count(*) FILTER (WHERE a) FROM x", "FILTER"),
            ("SELECT first_value(a) IGNORE NULLS OVER (ORDER BY a) FROM x", "OVER"),
            ("UPDATE x SET (a, b) = (1, 2)", "SET"),
            ("UPDATE x AS y SET (a, b) = (1, 2)", "SET"),
            ("INSERT INTO x VALUES (1) ON CONFLICT (a) DO UPDATE SET (a, b) = (1, 2)", "SET"),
            ("ALTER TABLE x SET (fillfactor = 70)", "SET"),
            ("ALTER TABLE x RESET (fillfactor)", "RESET"),
            ("CREATE INDEX i ON x (a) INCLUDE (b)", "INCLUDE"),
            ("SELECT a FROM x GROUP BY ROLLUP (a)", "ROLLUP"),
            ("SELECT a FROM x WHERE a IN (1) GROUP BY b, CUBE (a)", "CUBE"),
            ("SELECT a FROM x GROUP BY GROUPING SETS (b, CUBE (a))", "CUBE"),
            ("SELECT a FROM x GROUP BY GROUPING SETS (a)", "SETS"),
            ("WITH c AS MATERIALIZED (SELECT 1) SELECT 1", "MATERIALIZED"),
            ("WITH c AS NOT MATERIALIZED (SELECT 1) SELECT 1", "MATERIALIZED"),
            ("GRANT SELECT (a), UPDATE (b) ON x TO y", "UPDATE"),
            ("REVOKE UPDATE (b) ON x FROM y", "UPDATE"),
            ("MERGE INTO x USING y ON (a = b) WHEN NOT MATCHED THEN INSERT (a) VALUES (1)", "INSERT"),
            ("EXPLAIN (ANALYZE) SELECT 1", "EXPLAIN"),
            ("SELECT now() AT TIME ZONE ('UTC')", "ZONE"),
            ("SELECT a LIKE 'x' ESCAPE ('!')", "ESCAPE"),
            ("SELECT a LIKE b ESCAPE ('!')", "ESCAPE"),
            ("SELECT a LIKE $1 ESCAPE ('!')", "ESCAPE"),
            ("SELECT a LIKE f(c) ESCAPE ('!')", "ESCAPE"),
            ("COPY (SELECT 1) TO STDOUT", "COPY"),
            ("COPY x TO STDOUT WITH (FORMAT csv, FORCE_QUOTE (a))", "FORCE_QUOTE"),
        ] {
            assert!(no_call(sql, word), "{sql}");
        }
        for (sql, word) in [
            ("SELECT key(1)", "key"),
            ("SELECT sum(a) OVER (PARTITION BY list(a)) FROM x", "list"),
            ("SELECT a FROM x JOIN y ON conflict(x.a)", "conflict"),
            ("SELECT a FROM x JOIN y ON conflict(x.a) WHERE a > 1", "conflict"),
            ("SELECT over(1)", "over"),
            ("SELECT a, zone(1)", "zone"),
            ("SELECT DISTINCT ON (a) escape(b) FROM x", "escape"),
            ("SELECT a FROM x WHERE a LIKE 'x' AND escape(b) = 'c'", "escape"),
            ("SELECT a FROM x WHERE set(1) = 2", "set"),
            ("SELECT cube(1) FROM x GROUP BY a", "cube"),
            ("SELECT a FROM x GROUP BY a ORDER BY cube(a)", "cube"),
            ("SELECT CASE WHEN a THEN insert(b, 1) END", "insert"),
            ("explain(1)", "explain"),
            ("copy(1)", "copy"),
        ] {
            assert!(!no_call(sql, word), "{sql}");
        }
    }
}
