//! `UPDATE`, `DELETE` and `INSERT` are refused, before anything runs, when
//! they hold words that no part of them takes.
//!
//! The parsers behind this look for the clauses they know: in `DELETE FROM t
//! USING u WHER t.id = u.id` there is no `WHERE`, so every row went; in
//! `UPDATE t SET s = 'x' WHRE id = 1` the rest of the text was the value.
//! Here the statement is read token by token, and what is left over is
//! PostgreSQL's 42601 at the word it names.
//!
//! What the reader does not know it lets pass ([`Stop::Unsure`]): a form that
//! is right here must not be refused for being unusual.

use std::ops::Range;

use crate::core::rql::lock_set::{Tok, is_kw, tokens_spanned, word_text};
use crate::core::sql_scan;

enum Stop {
    Refused(&'static str, String),
    Unsure,
}

type Read<T> = Result<T, Stop>;

/// The code and message of the refusal of `sql`, or `None`. `front_end` for a
/// MySQL or SQL Server client, whose translators write a few things that
/// PostgreSQL refuses.
pub(crate) fn refusal(sql: &str, front_end: bool) -> Option<(&'static str, String)> {
    let start = sql_scan::after_leading_comments(sql);
    let first = |word: &str| sql_scan::starts_with_keyword(start, word);
    if first("INSERT") {
        // Its rows are not read as tokens: they may be megabytes.
        if let Some(read) = insert_of_values(start, front_end) {
            return refused(read);
        }
    } else if !(first("UPDATE") || first("DELETE") || first("MERGE")) {
        let holds = ["WITH", "COPY", "EXPLAIN", "PREPARE", "CREATE"].iter().any(|w| first(w)) || start.starts_with('(');
        let writes = |word: &[u8]| sql_scan::contains_ignore_ascii_case(start, word);
        if !holds || !(writes(b"UPDATE") || writes(b"DELETE") || writes(b"INSERT") || writes(b"MERGE")) {
            return None;
        }
    }
    let reader = Reader::new(start, front_end);
    // Of the `CREATE`s, those that run a query.
    if reader.kw(0, &["CREATE"]) && !(1..6).any(|i| reader.kw(i, &["TABLE", "VIEW"])) {
        return None;
    }
    refused(reader.clauses())
}

fn refused(read: Read<()>) -> Option<(&'static str, String)> {
    match read {
        Err(Stop::Refused(code, message)) => Some((code, message)),
        _ => None,
    }
}

/// An `INSERT … VALUES` read by its head, its rows and what is behind them;
/// `None` when it is not plainly one.
fn insert_of_values(sql: &str, front_end: bool) -> Option<Read<()>> {
    let rows = values_end(sql)?;
    let head = Reader::new(&sql[..rows], front_end);
    match head.insert_head(0) {
        Ok(i) if i + 1 == head.toks.len() && head.kw(i, &["VALUES"]) => {}
        Ok(_) | Err(Stop::Unsure) => return None,
        Err(refused) => return Some(Err(refused)),
    }
    let behind = match past_rows(sql, rows, front_end) {
        Ok(at) => at,
        Err(stop) => return Some(Err(stop)),
    };
    let tail = Reader::new(&sql[behind..], front_end);
    Some(match tail.behind_rows(0) {
        Err(Stop::Refused(code, message)) => Err(Stop::Refused(code, message)),
        _ => tail.clauses(),
    })
}

/// Just past the `VALUES` of an `INSERT` outside brackets, when no query
/// comes before it.
fn values_end(sql: &str) -> Option<usize> {
    let b = sql.as_bytes();
    let (mut i, mut depth) = (0, 0usize);
    while i < b.len() {
        if let Some(end) = sql_scan::skip_quoted(b, i).or_else(|| sql_scan::skip_comment(b, i)) {
            i = end.max(i + 1);
        } else if sql_scan::is_identifier_byte(b[i]) {
            let start = i;
            i = word_end(b, i);
            let word = &sql[start..i];
            if depth > 0 {
                continue;
            }
            if word.eq_ignore_ascii_case("VALUES") {
                return Some(i);
            }
            if ["SELECT", "WITH", "TABLE"].iter().any(|w| word.eq_ignore_ascii_case(w)) {
                return None;
            }
        } else {
            match b[i] {
                b'(' => depth += 1,
                b')' => depth = depth.saturating_sub(1),
                _ => {}
            }
            i += 1;
        }
    }
    None
}

fn word_end(b: &[u8], mut i: usize) -> usize {
    let number = b.get(i).is_some_and(u8::is_ascii_digit);
    while i < b.len() && (sql_scan::is_identifier_byte(b[i]) || b[i] == b'$' || (number && b[i] == b'.')) {
        i += 1;
    }
    i
}

/// Past the blanks and comments at `i`.
fn past_blanks(b: &[u8], mut i: usize) -> usize {
    while i < b.len() {
        if b[i].is_ascii_whitespace() || b[i] == 0x0b {
            i += 1;
        } else if let Some(end) = sql_scan::skip_comment(b, i) {
            i = end.max(i + 1);
        } else {
            break;
        }
    }
    i
}

/// Past the rows `(…), (…)` that begin at `at`.
fn past_rows(sql: &str, mut at: usize, front_end: bool) -> Read<usize> {
    let b = sql.as_bytes();
    loop {
        at = past_blanks(b, at);
        if b.get(at) != Some(&b'(') {
            return Err(Reader::new(&sql[at..], front_end).near(0));
        }
        let (end, plain) = row_end(sql, at).ok_or(Stop::Unsure)?;
        if !plain {
            let row = Reader::new(&sql[at..end], front_end);
            if let Err(Stop::Refused(code, message)) = row.group(1, 0) {
                return Err(Stop::Refused(code, message));
            }
            row.clauses()?;
        }
        at = past_blanks(b, end);
        if b.get(at) != Some(&b',') {
            return Ok(at);
        }
        at += 1;
    }
}

/// Where the row that opens at `at` ends, and whether nothing in it asks for
/// a closer look: no two operands side by side, no missing value, no query.
fn row_end(sql: &str, at: usize) -> Option<(usize, bool)> {
    #[derive(PartialEq, Clone, Copy)]
    enum Last {
        Open,
        Comma,
        Operator,
        Word,
        Literal,
        Close,
    }
    let b = sql.as_bytes();
    let (mut i, mut depth, mut plain, mut last) = (at + 1, 1usize, true, Last::Open);
    while i < b.len() {
        if b[i].is_ascii_whitespace() || b[i] == 0x0b {
            i += 1;
            continue;
        }
        if matches!(b[i], b'-' | b'/')
            && let Some(end) = sql_scan::skip_comment(b, i)
        {
            i = end.max(i + 1);
            continue;
        }
        let operand = matches!(last, Last::Word | Last::Literal | Last::Close);
        match b[i] {
            b'\'' | b'"' | b'$' => {
                let name = b[i] == b'"';
                // (`$1` is no quote.)
                i = sql_scan::skip_quoted(b, i).unwrap_or_else(|| word_end(b, i + 1).max(i + 1));
                // A word before a string is its type.
                plain &= !(operand && (name || last != Last::Word));
                last = if name { Last::Word } else { Last::Literal };
                continue;
            }
            c if sql_scan::is_identifier_byte(c) => {
                let start = i;
                i = word_end(b, i);
                let word = &sql[start..i];
                let is = |words: &[&str]| words.iter().any(|w| word.eq_ignore_ascii_case(w));
                plain &= !(operand && !is(&["WITH", "WITHOUT", "TIME", "ZONE", "PRECISION", "VARYING"]));
                plain &= !is(&["SELECT"]);
                last = if c.is_ascii_digit() || is(LITERALS) { Last::Literal } else { Last::Word };
                continue;
            }
            b'(' => {
                plain &= last != Last::Literal;
                depth += 1;
                last = Last::Open;
            }
            b')' => {
                plain &= last != Last::Comma;
                depth -= 1;
                if depth == 0 {
                    return Some((i + 1, plain));
                }
                last = Last::Close;
            }
            b']' => last = Last::Close,
            b',' => {
                plain &= !matches!(last, Last::Comma | Last::Open);
                last = Last::Comma;
            }
            _ => last = Last::Operator,
        }
        i += 1;
    }
    None
}

/// PostgreSQL's words that are no alias (`SELECT … FROM t limit`): reserved,
/// or only a function's or a type's name.
const NO_ALIAS: &[&str] = &[
    "ALL", "ANALYSE", "ANALYZE", "AND", "ANY", "ARRAY", "AS", "ASC", "ASYMMETRIC", "AUTHORIZATION", "BINARY", "BOTH",
    "CASE", "CAST", "CHECK", "COLLATE", "COLLATION", "COLUMN", "CONCURRENTLY", "CONSTRAINT", "CREATE", "CROSS",
    "CURRENT_CATALOG", "CURRENT_DATE", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_TIME", "CURRENT_TIMESTAMP",
    "CURRENT_USER", "DEFAULT", "DEFERRABLE", "DESC", "DISTINCT", "DO", "ELSE", "END", "EXCEPT", "FALSE", "FETCH", "FOR",
    "FOREIGN", "FREEZE", "FROM", "FULL", "GRANT", "GROUP", "HAVING", "ILIKE", "IN", "INITIALLY", "INNER", "INTERSECT",
    "INTO", "IS", "ISNULL", "JOIN", "LATERAL", "LEADING", "LEFT", "LIKE", "LIMIT", "LOCALTIME", "LOCALTIMESTAMP",
    "NATURAL", "NOT", "NOTNULL", "NULL", "OFFSET", "ON", "ONLY", "OR", "ORDER", "OUTER", "OVERLAPS", "PLACING",
    "PRIMARY", "REFERENCES", "RETURNING", "RIGHT", "SELECT", "SESSION_USER", "SIMILAR", "SOME", "SYMMETRIC",
    "SYSTEM_USER", "TABLE", "TABLESAMPLE", "THEN", "TO", "TRAILING", "TRUE", "UNION", "UNIQUE", "USER", "USING",
    "VARIADIC", "VERBOSE", "WHEN", "WHERE", "WINDOW", "WITH",
];

/// Those of them that are a value, which a `FROM` list may read as a relation
/// of one row (`FROM current_date d`).
const VALUE_WORDS: &[&str] = &[
    "CURRENT_CATALOG", "CURRENT_DATE", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_TIME", "CURRENT_TIMESTAMP",
    "CURRENT_USER", "LOCALTIME", "LOCALTIMESTAMP", "SESSION_USER", "SYSTEM_USER", "USER",
];

/// Those no translator writes as an alias either.
const NO_ALIAS_ANYWHERE: &[&str] = &[
    "WHERE", "GROUP", "ORDER", "LIMIT", "OFFSET", "HAVING", "WINDOW", "ON", "USING", "JOIN", "INNER", "LEFT", "RIGHT",
    "FULL", "CROSS", "NATURAL", "OUTER", "UNION", "INTERSECT", "EXCEPT", "RETURNING", "SET", "FOR", "FETCH", "VALUES",
    "SELECT", "AS", "LATERAL", "ONLY", "WITH", "AND", "OR", "NOT", "TABLESAMPLE", "DEFAULT", "DO", "CONFLICT", "INTO",
    "FROM",
];

/// What may follow a query's `FROM` list.
const AFTER_FROM: &[&str] = &[
    "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT",
    "RETURNING", "WITH", "INTO",
];

/// What may follow the list of a joined write.
const AFTER_WRITE: &[&str] = &["WHERE", "RETURNING"];

/// The clauses of a query that a write has not.
const OF_QUERIES: &[&str] =
    &["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT"];

const JOINS: &[&str] = &["NATURAL", "CROSS", "INNER", "LEFT", "RIGHT", "FULL", "JOIN"];
const QUERY: &[&str] = &["SELECT", "WITH", "VALUES", "TABLE"];
const LITERALS: &[&str] = &["NULL", "TRUE", "FALSE", "DEFAULT"];
const INTERVAL_FIELDS: &[&str] = &["YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND", "TO"];
const OPERATORS: &str = "+-*/<>=~!@#%^&|`?";

/// Brackets in an expression are followed this deep; past it the statement is
/// left to the parsers.
const DEEPEST: usize = 64;

/// A relation of a `FROM` list, by the name it goes by.
struct Label {
    name: String,
    alias: bool,
    qualifier: String,
}

struct Reader<'a> {
    sql: &'a str,
    toks: Vec<Tok<'a>>,
    spans: Vec<Range<usize>>,
    /// The index just past the bracket that closes the one at each index; 0
    /// for every other token.
    closed: Vec<usize>,
    front_end: bool,
}

impl<'a> Reader<'a> {
    fn new(sql: &'a str, front_end: bool) -> Self {
        let (toks, spans) = tokens_spanned(sql);
        let mut closed = vec![0; toks.len()];
        let mut open: Vec<(char, usize)> = Vec::new();
        for (i, tok) in toks.iter().enumerate() {
            match tok {
                Tok::Punct(c @ ('(' | '[')) => open.push((*c, i)),
                Tok::Punct(c @ (')' | ']')) => {
                    let opens = if *c == ')' { '(' } else { '[' };
                    if open.last().is_some_and(|(o, _)| *o == opens)
                        && let Some((_, at)) = open.pop()
                    {
                        closed[at] = i + 1;
                    }
                }
                _ => {}
            }
        }
        Self { sql, toks, spans, closed, front_end }
    }

    fn kw(&self, i: usize, words: &[&str]) -> bool {
        self.toks.get(i).is_some_and(|t| words.iter().any(|w| is_kw(t, w)))
    }

    fn punct(&self, i: usize, c: char) -> bool {
        matches!(self.toks.get(i), Some(Tok::Punct(p)) if *p == c)
    }

    fn word(&self, i: usize) -> bool {
        matches!(self.toks.get(i), Some(Tok::Word { .. }))
    }

    fn literal(&self, i: usize) -> bool {
        matches!(self.toks.get(i), Some(Tok::Other))
    }

    fn text(&self, i: usize) -> &'a str {
        &self.sql[self.spans[i].clone()]
    }

    /// A string: neither a number nor a parameter.
    fn string(&self, i: usize) -> bool {
        if !self.literal(i) {
            return false;
        }
        let text = self.text(i);
        !text.strip_prefix('$').unwrap_or(text).starts_with(|c: char| c.is_ascii_digit())
    }

    fn over(&self, i: usize) -> bool {
        i >= self.toks.len() || self.punct(i, ')') || self.punct(i, ';')
    }

    fn near(&self, i: usize) -> Stop {
        let message = if i >= self.toks.len() {
            "syntax error at end of input".to_string()
        } else {
            format!("syntax error at or near \"{}\"", self.text(i))
        };
        Stop::Refused("42601", message)
    }

    /// Past the bracket that opens at `i`.
    fn past(&self, i: usize) -> Read<usize> {
        match self.closed.get(i) {
            Some(&end) if end > 0 => Ok(end),
            _ => Err(Stop::Unsure),
        }
    }

    /// One token on, or past the brackets that open there.
    fn on(&self, i: usize) -> Read<usize> {
        if self.punct(i, '(') { self.past(i) } else { Ok(i + 1) }
    }

    /// Past the name at `i`, its qualifiers and a `.*`.
    fn path(&self, mut i: usize) -> usize {
        i += 1;
        while self.punct(i, '.') && (self.word(i + 1) || self.punct(i + 1, '*')) {
            i += 2;
        }
        i
    }

    fn name(&self, i: usize) -> String {
        match self.toks.get(i) {
            Some(Tok::Word { text, quoted: true }) => word_text(text, true),
            Some(Tok::Word { text, quoted: false }) => text.to_ascii_lowercase(),
            _ => String::new(),
        }
    }

    fn no_alias(&self, i: usize) -> bool {
        self.kw(i, if self.front_end { NO_ALIAS_ANYWHERE } else { NO_ALIAS })
    }

    fn on_conflict(&self, i: usize) -> bool {
        self.kw(i, &["ON"]) && self.kw(i + 1, &["CONFLICT"]) && !self.punct(i + 2, '.')
    }

    /// Whether the word at `i` is a name whatever it says: `a.end`, `AS end`.
    fn label_at(&self, i: usize) -> bool {
        i.checked_sub(1).is_some_and(|before| self.punct(before, '.') || self.kw(before, &["AS"]))
    }

    /// The end of a clause, or one of `words`.
    fn ended(&self, i: usize, words: &[&str]) -> Read<()> {
        if self.over(i) || self.kw(i, words) { Ok(()) } else { Err(self.near(i)) }
    }

    // ---- expressions ----

    /// Past the expression at `i`: operands with an operator between any two.
    /// It ends where an operand cannot go on, which its caller judges.
    fn expr(&self, mut i: usize, depth: usize) -> Read<usize> {
        // An operand has been read, and it was a constant.
        let (mut have, mut constant) = (false, false);
        loop {
            let Some(tok) = self.toks.get(i) else {
                return if have { Ok(i) } else { Err(self.near(i)) };
            };
            if matches!(tok, Tok::Punct(',' | ')' | ';')) {
                return if have { Ok(i) } else { Err(self.near(i)) };
            }
            if !have {
                match tok {
                    Tok::Other => {
                        i += 1;
                        (have, constant) = (true, true);
                    }
                    Tok::Punct('(') => {
                        let end = self.past(i)?;
                        self.group(i + 1, depth + 1)?;
                        i = end;
                        (have, constant) = (true, false);
                    }
                    Tok::Punct('?' | '[' | ']' | '{' | '}' | ':' | '=') => return Err(Stop::Unsure),
                    Tok::Punct(_) => i += 1,
                    Tok::Word { .. } => {
                        if self.kw(i, &["NOT"]) {
                            i += 1;
                            continue;
                        }
                        if self.kw(i, &[
                            "WHERE", "FROM", "RETURNING", "UNION", "INTERSECT", "EXCEPT", "AND", "OR", "AS", "THEN", "WHEN",
                            "ELSE",
                        ]) {
                            return Err(self.near(i));
                        }
                        (i, constant) = self.operand(i, depth)?;
                        have = true;
                    }
                }
                continue;
            }
            match tok {
                // `'a'` and `'b'` on the next line are one string.
                Tok::Other => {
                    let between = &self.sql[self.spans[i - 1].end..self.spans[i].start];
                    if !(self.string(i) && self.string(i - 1) && (self.front_end || between.contains(['\n', '\r']))) {
                        return Ok(i);
                    }
                    i += 1;
                }
                Tok::Word { quoted: true, .. } => return Ok(i),
                Tok::Punct(':') if self.punct(i + 1, ':') => {
                    if !self.word(i + 2) {
                        return Err(Stop::Unsure);
                    }
                    i = self.past_type(i + 2, self.path(i + 2))?;
                    if self.kw(i, &["ARRAY"]) {
                        i += 1;
                    }
                    while self.punct(i, '[') {
                        i = self.past(i)?;
                    }
                    constant = false;
                }
                Tok::Punct('[') => {
                    i = self.past(i)?;
                    constant = false;
                }
                Tok::Punct('.') if self.word(i + 1) || self.punct(i + 1, '*') => i += 2,
                Tok::Punct('(') if constant => return Ok(i),
                Tok::Punct('.' | '(' | ':' | ']' | '{' | '}') => return Err(Stop::Unsure),
                Tok::Punct(_) => {
                    i += 1;
                    // An operator of several characters.
                    while matches!(self.toks.get(i), Some(Tok::Punct(c)) if OPERATORS.contains(*c))
                        && self.spans[i].start == self.spans[i - 1].end
                    {
                        i += 1;
                    }
                    have = false;
                }
                Tok::Word { .. } => match self.operator(i)? {
                    Some((next, operand)) => {
                        i = next;
                        have = operand;
                        constant = false;
                    }
                    None => return Ok(i),
                },
            }
        }
    }

    /// Past the operand that begins with the word at `i`, and whether it is a
    /// constant.
    fn operand(&self, i: usize, depth: usize) -> Read<(usize, bool)> {
        if self.kw(i, &["CASE"]) {
            return Ok((self.past_case(i)?, false));
        }
        if self.kw(i, &["ARRAY"]) && self.punct(i + 1, '[') {
            return Ok((self.past(i + 1)?, false));
        }
        if self.kw(i, &["ROW"]) && self.punct(i + 1, '(') {
            let end = self.past(i + 1)?;
            self.group(i + 2, depth + 1)?;
            return Ok((end, false));
        }
        if self.kw(i, LITERALS) {
            return Ok((i + 1, true));
        }
        if self.kw(i, &["INTERVAL"]) {
            let at = self.on_if(i + 1, '(')?;
            if self.literal(at) {
                return Ok((self.past_fields(at + 1)?, true));
            }
        }
        let after = self.path(i);
        let typed = self.past_type(i, after)?;
        Ok(if self.string(typed) {
            (typed + 1, true)
        } else if self.punct(after, '(') {
            (self.past(after)?, false)
        } else {
            (after, false)
        })
    }

    fn on_if(&self, i: usize, open: char) -> Read<usize> {
        if self.punct(i, open) { self.past(i) } else { Ok(i) }
    }

    /// Past the operator of words at `i`, and whether it leaves an operand
    /// (`IS NULL`); `None` when the word is none.
    fn operator(&self, i: usize) -> Read<Option<(usize, bool)>> {
        let after = |next: usize, operand: bool| Ok(Some((next, operand)));
        if self.kw(i, &[
            "AND", "OR", "IN", "LIKE", "ILIKE", "ESCAPE", "UESCAPE", "OVERLAPS", "REGEXP", "RLIKE", "DIV", "MOD", "XOR", "GLOB",
            "MATCH",
        ]) {
            return after(i + 1, false);
        }
        if self.kw(i, &["NOT", "ISNULL", "NOTNULL"]) {
            return after(i + 1, true);
        }
        if self.kw(i, &["BETWEEN"]) {
            return after(if self.kw(i + 1, &["SYMMETRIC", "ASYMMETRIC"]) { i + 2 } else { i + 1 }, false);
        }
        if self.kw(i, &["SIMILAR"]) && self.kw(i + 1, &["TO"]) {
            return after(i + 2, false);
        }
        if self.kw(i, &["AT"]) && self.kw(i + 1, &["TIME"]) && self.kw(i + 2, &["ZONE"]) {
            return after(i + 3, false);
        }
        if self.kw(i, &["AT"]) && self.kw(i + 1, &["LOCAL"]) {
            return after(i + 2, true);
        }
        if self.kw(i, &["COLLATE"]) && self.word(i + 1) {
            return after(self.path(i + 1), true);
        }
        if self.kw(i, &["OPERATOR"]) && self.punct(i + 1, '(') {
            return after(self.past(i + 1)?, false);
        }
        if self.kw(i, &["OVER"]) && self.word(i + 1) {
            return after(i + 2, true);
        }
        if self.kw(i, &["OVER", "FILTER"]) && self.punct(i + 1, '(') {
            return after(self.past(i + 1)?, true);
        }
        if self.kw(i, &["WITHIN"]) && self.kw(i + 1, &["GROUP"]) && self.punct(i + 2, '(') {
            return after(self.past(i + 2)?, true);
        }
        if self.kw(i, &["RESPECT", "IGNORE"]) && self.kw(i + 1, &["NULLS"]) {
            return after(i + 2, true);
        }
        if self.kw(i, &["IS"]) {
            let mut i = if self.kw(i + 1, &["NOT"]) { i + 2 } else { i + 1 };
            if self.kw(i, &["DISTINCT"]) && self.kw(i + 1, &["FROM"]) {
                return after(i + 2, false);
            }
            if self.kw(i, &["JSON"]) {
                i += 1;
                while self.kw(i, &["VALUE", "ARRAY", "OBJECT", "SCALAR", "WITH", "WITHOUT", "UNIQUE", "KEYS"]) {
                    i += 1;
                }
                return after(i, true);
            }
            if self.kw(i, &["NFC", "NFD", "NFKC", "NFKD"]) {
                i += 1;
            }
            return if self.word(i) { after(i + 1, true) } else { Err(Stop::Unsure) };
        }
        Ok(None)
    }

    /// What stands in brackets from `i` on: expressions with commas between
    /// them, or a query, which is not read here.
    fn group(&self, mut i: usize, depth: usize) -> Read<()> {
        if self.punct(i, ')') || self.kw(i, QUERY) {
            return Ok(());
        }
        if depth > DEEPEST {
            return Err(Stop::Unsure);
        }
        loop {
            i = self.expr(i, depth)?;
            if self.punct(i, ',') {
                i += 1;
                continue;
            }
            let ends = &["UNION", "INTERSECT", "EXCEPT", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];
            return if self.punct(i, ')') || self.kw(i, ends) { Ok(()) } else { Err(self.near(i)) };
        }
    }

    fn past_case(&self, mut i: usize) -> Read<usize> {
        let mut depth = 0usize;
        while i < self.toks.len() {
            // (`e.end` is a column.)
            let named = self.label_at(i);
            if !named && self.kw(i, &["CASE"]) {
                depth += 1;
            } else if !named && self.kw(i, &["END"]) {
                depth -= 1;
                if depth == 0 {
                    return Ok(i + 1);
                }
            }
            i = self.on(i)?;
        }
        Err(Stop::Unsure)
    }

    /// `DAY TO SECOND(3)`.
    fn past_fields(&self, mut i: usize) -> Read<usize> {
        while self.kw(i, INTERVAL_FIELDS) {
            i = self.on_if(i + 1, '(')?;
        }
        Ok(i)
    }

    /// Past the rest of the type whose name is at `first` and ends before `i`.
    fn past_type(&self, first: usize, mut i: usize) -> Read<usize> {
        if self.kw(first, &["NATIONAL"]) && self.kw(i, &["CHARACTER", "CHAR"]) {
            i += 1;
        }
        if self.kw(first, &["DOUBLE"]) && self.kw(i, &["PRECISION"])
            || self.kw(first, &["CHARACTER", "CHAR", "NCHAR", "BIT", "NATIONAL"]) && self.kw(i, &["VARYING"])
        {
            i += 1;
        }
        i = self.on_if(i, '(')?;
        if self.kw(i, &["WITH", "WITHOUT"]) {
            let at = if self.kw(i + 1, &["LOCAL"]) { i + 2 } else { i + 1 };
            if self.kw(at, &["TIME"]) && self.kw(at + 1, &["ZONE"]) {
                i = at + 2;
            }
        }
        if self.kw(first, &["INTERVAL"]) { self.past_fields(i) } else { Ok(i) }
    }

    // ---- FROM and USING ----

    fn label(&self, first: usize, last: usize, alias: bool) -> Label {
        let qualifier = self.sql[self.spans[first].start..self.spans[last].start].to_ascii_lowercase();
        Label { name: self.name(last), alias, qualifier }
    }

    /// Whether the word at `i - 1` can only have been an alias.
    fn alias_ends(&self, i: usize) -> bool {
        self.over(i)
            || self.punct(i, ',')
            || self.punct(i, '(')
            || self.kw(i, &["ON", "USING"])
            || self.kw(i, AFTER_FROM)
            || self.kw(i, JOINS)
    }

    /// Past the relation at `i` and its alias.
    fn item(&self, mut i: usize, labels: &mut Vec<Label>) -> Read<usize> {
        while self.kw(i, &["LATERAL", "ONLY"]) {
            i += 1;
        }
        let mut label = None;
        if self.punct(i, '(') {
            i = self.past(i)?;
        } else if self.word(i) {
            if self.no_alias(i) && !self.kw(i, VALUE_WORDS) && !self.punct(i + 1, '.') && !self.punct(i + 1, '(') {
                return Err(self.near(i));
            }
            if self.kw(i, &["ROWS"]) && self.kw(i + 1, &["FROM"]) && self.punct(i + 2, '(') {
                i = self.past(i + 2)?;
            } else {
                let end = self.path(i);
                label = Some(self.label(i, end - 1, false));
                i = end;
                if self.punct(i, '*') {
                    i += 1;
                } else {
                    i = self.on_if(i, '(')?;
                }
            }
            if self.kw(i, &["WITH"]) && self.kw(i + 1, &["ORDINALITY"]) {
                i += 2;
            }
        } else if self.over(i) || self.punct(i, ',') {
            return Err(self.near(i));
        } else {
            return Err(Stop::Unsure);
        }
        i = self.past_sample(i)?;
        let mut alias = None;
        if self.kw(i, &["AS"]) {
            if self.punct(i + 1, '(') {
                return self.past(i + 1);
            }
            if self.literal(i + 1) || self.kw(i + 1, &["OF"]) && !self.alias_ends(i + 2) {
                return Err(Stop::Unsure);
            }
            if !self.word(i + 1) || self.no_alias(i + 1) {
                return Err(self.near(i + 1));
            }
            alias = Some(i + 1);
        } else if self.word(i) && !self.no_alias(i) {
            if self.kw(i, &["AT"]) && !self.alias_ends(i + 1) {
                return Err(Stop::Unsure);
            }
            alias = Some(i);
        }
        if let Some(at) = alias {
            label = Some(self.label(at, at, true));
            i = self.on_if(at + 1, '(')?;
        }
        i = self.past_sample(i)?;
        labels.extend(label);
        Ok(i)
    }

    fn past_sample(&self, mut i: usize) -> Read<usize> {
        if self.kw(i, &["TABLESAMPLE"]) && self.word(i + 1) {
            i = self.on_if(self.path(i + 1), '(')?;
            if self.kw(i, &["REPEATABLE"]) && self.punct(i + 1, '(') {
                i = self.past(i + 1)?;
            }
        }
        Ok(i)
    }

    /// (`left(…)` is a function.)
    fn joins(&self, i: usize) -> bool {
        self.kw(i, &["JOIN"]) || self.kw(i, JOINS) && !self.punct(i + 1, '(')
    }

    /// Past the list of relations at `i`, which one of `ends` follows, or an
    /// `ON CONFLICT`.
    fn relations(&self, mut i: usize, ends: &[&str], labels: &mut Vec<Label>) -> Read<usize> {
        loop {
            i = self.item(i, labels)?;
            loop {
                if self.joins(i) {
                    while self.kw(i, &["NATURAL", "CROSS", "INNER", "LEFT", "RIGHT", "FULL", "OUTER"]) {
                        i += 1;
                    }
                    if self.kw(i, &["APPLY"]) {
                        return Err(Stop::Unsure);
                    }
                    if !self.kw(i, &["JOIN"]) {
                        return Err(self.near(i));
                    }
                    i = self.item(i + 1, labels)?;
                } else if self.kw(i, &["USING"]) && self.punct(i + 1, '(') {
                    i = self.past(i + 1)?;
                    if self.kw(i, &["AS"]) && self.word(i + 1) {
                        i += 2;
                    }
                } else if self.kw(i, &["ON"]) && !self.on_conflict(i) {
                    i += 1;
                    // (`a.left = b.right` are columns.)
                    while !self.over(i)
                        && (self.label_at(i)
                            || !(self.punct(i, ',')
                                || self.joins(i)
                                || self.kw(i, &["ON", "USING"])
                                || self.kw(i, ends)))
                    {
                        i = self.on(i)?;
                    }
                } else {
                    break;
                }
            }
            if self.punct(i, ',') {
                i += 1;
                continue;
            }
            return if self.over(i) || self.kw(i, ends) || self.on_conflict(i) { Ok(i) } else { Err(self.near(i)) };
        }
    }

    // ---- the statements ----

    /// Past the table that is written and its alias.
    fn target(&self, mut i: usize, before_set: bool) -> Read<(usize, Label)> {
        if self.kw(i, &["ONLY"]) && (self.word(i + 1) || self.punct(i + 1, '(')) {
            i += 1;
        }
        let (first, last);
        if self.punct(i, '(') {
            let end = self.past(i)?;
            (first, last) = (i + 1, end - 2);
            i = end;
            if !self.word(first) || !self.word(last) || last < first {
                return Err(Stop::Unsure);
            }
        } else {
            if i >= self.toks.len() {
                return Err(self.near(i));
            }
            if !self.word(i) {
                return Err(Stop::Unsure);
            }
            first = i;
            i = self.path(i);
            last = i - 1;
        }
        let mut label = self.label(first, last, false);
        if self.punct(i, '*') {
            i += 1;
        }
        if self.kw(i, &["AS"]) {
            if !self.word(i + 1) || self.no_alias(i + 1) && !self.kw(i + 1, &["SET"]) {
                return Err(self.near(i + 1));
            }
            label = self.label(i + 1, i + 1, true);
            i += 2;
        } else if self.word(i) && !self.no_alias(i) && !(before_set && self.kw(i, &["SET"])) {
            label = self.label(i, i, true);
            i += 1;
        }
        Ok((i, label))
    }

    /// PostgreSQL's 42712: two relations by one name, unless both are tables
    /// of different schemas.
    fn each_once(&self, labels: &[Label]) -> Read<()> {
        if self.front_end {
            return Ok(());
        }
        for (n, a) in labels.iter().enumerate() {
            if labels[..n].iter().any(|b| a.name == b.name && (a.alias || b.alias || a.qualifier == b.qualifier)) {
                return Err(Stop::Refused("42712", format!("table name \"{}\" specified more than once", a.name)));
            }
        }
        Ok(())
    }

    /// The `WHERE` and the `RETURNING` a write ends with, and nothing of a
    /// query behind them: on a table with row triggers `DELETE FROM t WHERE
    /// v > 0 GROUP BY id` and `DELETE FROM t RETURNING id WHERE id = 1` ran
    /// without the rest.
    fn rest(&self, mut i: usize) -> Read<()> {
        self.ended(i, AFTER_WRITE)?;
        if self.front_end {
            return Ok(());
        }
        let (mut condition, mut returning) = (false, false);
        while !self.over(i) {
            // (`WHERE offset = 1`: a column, to this engine.)
            if !self.label_at(i) && (self.operand_before(i) || !condition && !returning) {
                if self.kw(i, OF_QUERIES)
                    || self.kw(i, &["WHERE"]) && (condition || returning)
                    || self.kw(i, &["RETURNING"]) && returning
                {
                    return Err(self.near(i));
                }
                condition |= self.kw(i, &["WHERE"]);
                returning |= self.kw(i, &["RETURNING"]);
            }
            i = self.on(i)?;
        }
        Ok(())
    }

    /// Whether what stands before `i` ends an operand or a `*`.
    fn operand_before(&self, i: usize) -> bool {
        let Some(before) = i.checked_sub(1) else { return false };
        if self.punct(before, '*') {
            return before > 0
                && (self.kw(before - 1, &["RETURNING"]) || self.punct(before - 1, '.') || self.punct(before - 1, ','));
        }
        self.literal(before)
            || self.punct(before, ')')
            || self.punct(before, ']')
            || self.word(before)
                && (self.label_at(before)
                    || !self.kw(before, &[
                        "WHERE", "RETURNING", "AND", "OR", "NOT", "IN", "LIKE", "ILIKE", "BETWEEN", "SYMMETRIC", "FROM", "TO",
                        "ESCAPE", "ZONE", "CASE", "WHEN", "THEN", "ELSE",
                    ]))
    }

    /// The names of the columns in the brackets that open at `i`: no word
    /// stands behind one.
    fn columns(&self, mut i: usize) -> Read<()> {
        while self.word(i + 1) {
            i = self.path(i + 1);
            while self.punct(i, '[') {
                i = self.past(i)?;
            }
            if self.word(i) || self.literal(i) {
                return Err(self.near(i));
            }
            if !self.punct(i, ',') {
                break;
            }
        }
        Ok(())
    }

    /// The rest of a joined write, from the first of its other relations on.
    fn joined(&self, i: usize, target: Label) -> Read<()> {
        let mut labels = vec![target];
        let i = self.relations(i, AFTER_WRITE, &mut labels)?;
        self.rest(i)?;
        self.each_once(&labels)
    }

    fn delete(&self, i: usize) -> Read<()> {
        let (i, target) = self.target(i + 2, false)?;
        if self.kw(i, &["USING"]) {
            return self.joined(i + 1, target);
        }
        self.rest(i)
    }

    fn update(&self, i: usize) -> Read<()> {
        // (`SELECT (a) update FROM t`: a label.)
        if self.no_alias(i + 1) && !self.kw(i + 1, &["ONLY"]) {
            return Err(Stop::Unsure);
        }
        let (i, target) = self.target(i + 1, true)?;
        if !self.kw(i, &["SET"]) {
            return Err(self.near(i));
        }
        let i = self.assignments(i + 1)?;
        if self.kw(i, &["FROM"]) {
            return self.joined(i + 1, target);
        }
        self.rest(i)
    }

    /// Past the `c = …, (a, b) = …` at `i`.
    fn assignments(&self, mut i: usize) -> Read<usize> {
        loop {
            if self.punct(i, '(') {
                self.columns(i)?;
                i = self.past(i)?;
            } else if self.word(i) && !self.kw(i, &["WHERE", "FROM", "RETURNING"]) {
                i = self.path(i);
                loop {
                    if self.punct(i, '[') {
                        i = self.past(i)?;
                    } else if self.punct(i, '.') && self.word(i + 1) {
                        i += 2;
                    } else {
                        break;
                    }
                }
            } else {
                return Err(self.near(i));
            }
            if !self.punct(i, '=') {
                return Err(if self.over(i) || self.word(i) { self.near(i) } else { Stop::Unsure });
            }
            i = self.expr(i + 1, 0)?;
            if !self.punct(i, ',') {
                return Ok(i);
            }
            i += 1;
        }
    }

    /// Past `INSERT INTO t AS a (…) OVERRIDING … VALUE`.
    fn insert_head(&self, mut i: usize) -> Read<usize> {
        if !self.kw(i + 1, &["INTO"]) || !self.word(i + 2) {
            return Err(Stop::Unsure);
        }
        i = self.path(i + 2);
        if self.kw(i, &["AS"]) && self.word(i + 1) {
            i += 2;
        } else if self.word(i) && !self.no_alias(i) && !self.kw(i, &["VALUES"]) && self.punct(i + 1, '(') {
            // An alias without `AS` has always been taken here.
            i += 1;
        }
        if self.punct(i, '(') && !self.kw(i + 1, QUERY) && !self.punct(i + 1, '(') {
            self.columns(i)?;
            i = self.past(i)?;
        }
        if self.kw(i, &["OVERRIDING"]) {
            if !self.kw(i + 1, &["SYSTEM", "USER"]) {
                return Err(self.near(i + 1));
            }
            if !self.kw(i + 2, &["VALUE"]) {
                return Err(self.near(i + 2));
            }
            i += 3;
        }
        Ok(i)
    }

    fn insert(&self, i: usize) -> Read<()> {
        let mut i = self.insert_head(i)?;
        if self.kw(i, &["VALUES"]) {
            let behind = past_rows(self.sql, self.spans[i].end, self.front_end)?;
            return self.behind_rows(self.spans.partition_point(|span| span.start < behind));
        }
        if self.kw(i, &["DEFAULT"]) && self.kw(i + 1, &["VALUES"]) {
            return self.behind_rows(i + 2);
        }
        if self.kw(i, &["SET"]) {
            return Err(Stop::Unsure);
        }
        if !(self.kw(i, QUERY) || self.punct(i, '(')) {
            return Err(self.near(i));
        }
        while !self.over(i) {
            if self.on_conflict(i) {
                return self.conflict(i + 2);
            }
            if self.kw(i, &["RETURNING"]) && !self.label_at(i) {
                return self.rest(i);
            }
            i = self.on(i)?;
        }
        Ok(())
    }

    /// What follows the rows of an `INSERT`.
    fn behind_rows(&self, i: usize) -> Read<()> {
        if self.on_conflict(i) {
            return self.conflict(i + 2);
        }
        if self.kw(i, &["RETURNING"]) {
            return self.rest(i);
        }
        if self.kw(i, &["ORDER"]) && !self.kw(i + 1, &["BY"]) || self.kw(i, &["LIMIT", "OFFSET", "FETCH"]) && self.over(i + 1) {
            return Err(self.near(i + 1));
        }
        self.ended(i, &["ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT"])
    }

    /// An `ON CONFLICT`, from behind these words on.
    fn conflict(&self, mut i: usize) -> Read<()> {
        let mut named = true;
        if self.punct(i, '(') {
            i = self.past(i)?;
            if self.kw(i, &["WHERE"]) {
                while !self.over(i) && (self.label_at(i) || !self.kw(i, &["DO"])) {
                    i = self.on(i)?;
                }
            }
        } else if self.kw(i, &["ON"]) && self.kw(i + 1, &["CONSTRAINT"]) && self.word(i + 2) {
            i += 3;
        } else {
            named = false;
        }
        if !self.kw(i, &["DO"]) {
            return Err(self.near(i));
        }
        if self.kw(i + 1, &["NOTHING"]) {
            self.ended(i + 2, &["RETURNING"])?;
            return self.rest(i + 2);
        }
        if !self.kw(i + 1, &["UPDATE"]) {
            return Err(self.near(i + 1));
        }
        if !self.kw(i + 2, &["SET"]) {
            return Err(self.near(i + 2));
        }
        let end = self.assignments(i + 3)?;
        self.rest(end)?;
        // (MySQL's `ON DUPLICATE KEY UPDATE` names no key.)
        if !named && !self.front_end {
            let message = "ON CONFLICT DO UPDATE requires inference specification or constraint name";
            return Err(Stop::Refused("42601", message.to_string()));
        }
        Ok(())
    }

    /// Whether a statement can begin at `i`: the text, what a `WITH` list or
    /// an `EXPLAIN` is before, or a part of one.
    fn starts(&self, i: usize) -> bool {
        let Some(before) = i.checked_sub(1) else { return true };
        if self.punct(before, ')') {
            return true;
        }
        if self.punct(before, '(') {
            return before > 0 && self.kw(before - 1, &["AS", "MATERIALIZED", "COPY"]);
        }
        self.kw(0, &["EXPLAIN"]) && self.kw(before, &["EXPLAIN", "ANALYZE", "ANALYSE", "VERBOSE"])
            || self.kw(0, &["PREPARE"]) && self.kw(before, &["AS"])
    }

    /// A `WHERE` with nothing behind it.
    fn condition(&self, i: usize) -> Read<()> {
        let empty = self.over(i)
            || self.kw(i, &["RETURNING", "UNION", "INTERSECT", "EXCEPT", "HAVING"])
            || self.kw(i, &["GROUP", "ORDER"]) && self.kw(i + 1, &["BY"])
            || self.kw(i, &["LIMIT", "OFFSET"]) && (self.literal(i + 1) || self.over(i + 1) || self.kw(i + 1, &["ALL"]));
        if empty { Err(self.near(i)) } else { Ok(()) }
    }

    /// The `FROM` list of the `SELECT` before `i`.
    fn select(&self, mut i: usize) -> Read<()> {
        while !self.over(i) {
            if self.punct(i - 1, '.') || self.kw(i - 1, &["AS"]) {
                i = self.on(i)?;
                continue;
            }
            if self.kw(i, &["WHERE", "UNION", "INTERSECT", "EXCEPT", "ORDER", "LIMIT", "HAVING"]) {
                return Ok(());
            }
            if self.kw(i, &["FROM"]) && !(self.kw(i - 1, &["DISTINCT"]) && i > 1 && self.kw(i - 2, &["IS", "NOT"])) {
                return self.relations(i + 1, AFTER_FROM, &mut Vec::new()).map(|_| ());
            }
            i = self.on(i)?;
        }
        Ok(())
    }

    /// Every write, every query and every condition of the text, each by
    /// itself: one that cannot be judged does not excuse the next.
    fn clauses(&self) -> Read<()> {
        let creates = self.kw(0, &["CREATE"]);
        for i in 0..self.toks.len() {
            if i > 0 && self.punct(i - 1, '.') {
                continue;
            }
            let read = if self.kw(i, &["WHERE"]) {
                if i > 0 && self.kw(i - 1, &["AS"]) { Ok(()) } else { self.condition(i + 1) }
            } else if self.kw(i, &["SELECT"]) {
                if creates { Ok(()) } else { self.select(i + 1) }
            } else if self.kw(i, &["DELETE"]) && self.kw(i + 1, &["FROM"]) && self.starts(i) {
                self.delete(i)
            } else if self.kw(i, &["UPDATE"]) && (self.word(i + 1) || self.punct(i + 1, '(')) && self.starts(i) {
                self.update(i)
            } else if self.kw(i, &["INSERT"]) && self.kw(i + 1, &["INTO"]) && self.starts(i) {
                self.insert(i)
            } else {
                Ok(())
            };
            if let Err(refused @ Stop::Refused(..)) = read {
                return Err(refused);
            }
        }
        Ok(())
    }
}

/// `sql` with each string that goes on in one on a later line written as one:
/// `'a'`, a line break and `'b'` are `'ab'`. `None` when it has none.
pub(crate) fn strings_over_lines(sql: &str) -> Option<String> {
    let b = sql.as_bytes();
    // A quote that begins a line, behind a line that ends with one (or with a
    // comment): a list's ends with its comma. Read from each quote back, so
    // that a run of blanks is read once.
    let possible = memchr::memchr_iter(b'\'', b).any(|quote| {
        let blank = |c: &u8| c.is_ascii_whitespace();
        let Some(last) = b[..quote].iter().rposition(|c| !blank(c)) else { return false };
        if !b[last + 1..quote].iter().any(|c| matches!(c, b'\n' | b'\r')) {
            return false;
        }
        let line = b[..last].iter().rposition(|c| matches!(c, b'\n' | b'\r')).map_or(0, |p| p + 1);
        b[last] == b'\'' || memchr::memmem::find(&b[line..=last], b"--").is_some()
    });
    if !possible {
        return None;
    }
    let mut out = String::with_capacity(sql.len());
    let (mut copied, mut i) = (0, 0);
    while i < b.len() {
        if b[i] != b'\'' {
            i = sql_scan::skip_quoted(b, i).or_else(|| sql_scan::skip_comment(b, i)).map_or(i + 1, |end| end.max(i + 1));
            continue;
        }
        let escapes = sql_scan::is_escape_string_quote(b, i);
        let mut end = sql_scan::string_literal_end(b, i, escapes);
        loop {
            // Blanks and `--` comments with a line break among them.
            let (mut next, mut line) = (end, false);
            while next < b.len() {
                if b[next].is_ascii_whitespace() {
                    line |= matches!(b[next], b'\n' | b'\r');
                    next += 1;
                } else if b[next..].starts_with(b"--") {
                    next = sql_scan::skip_comment(b, next).unwrap_or(b.len());
                } else {
                    break;
                }
            }
            if !line || b.get(next) != Some(&b'\'') || b[end - 1] != b'\'' {
                break;
            }
            out.push_str(&sql[copied..end - 1]);
            copied = next + 1;
            end = sql_scan::string_literal_end(b, next, escapes);
        }
        i = end;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn said(sql: &str) -> String {
        refusal(sql, false).map_or_else(String::new, |(code, message)| format!("{code} {message}"))
    }

    fn near(word: &str) -> String {
        format!("42601 syntax error at or near \"{word}\"")
    }

    #[test]
    fn a_word_no_clause_takes_is_refused() {
        for (sql, word) in [
            ("DELETE FROM t USING u WHER t.id = u.id", "t"),
            ("DELETE FROM t USING u x WHER t.id = u.id", "WHER"),
            ("UPDATE t SET v = 1 FROM u x WHER t.id = x.id", "WHER"),
            ("UPDATE t SET v = 1 FROM u WHER t.id = u.id", "t"),
            ("UPDATE t SET s = 'x' WHRE id = 1", "WHRE"),
            ("UPDATE t SET s = $1 WHRE id = $2", "WHRE"),
            ("UPDATE t SET s = 'x' LIMIT 1", "LIMIT"),
            ("UPDATE t SET s = ;", ";"),
            ("UPDATE t SET (v, s) = (1, 'x' junk)", "junk"),
            ("UPDATE t SET s = 'a' 'b' WHERE id = 1", "'b'"),
            ("UPDATE t SET v = 0, WHERE id = 1", "WHERE"),
            ("UPDATE t SET v = 99 WHERE;", ";"),
            ("UPDATE t SET v = 99 WHERE RETURNING id", "RETURNING"),
            ("DELETE FROM t WHERE id IN (SELECT id FROM u WHERE)", ")"),
            ("DELETE FROM t WHERE id IN (SELECT u.id FROM u, w x WHER u.id = 1)", "WHER"),
            ("WITH d AS (SELECT u.id FROM u, w x WHER u.id = 1) DELETE FROM t USING d WHERE d.id = t.id", "WHER"),
            ("WITH d AS (DELETE FROM t USING u x WHER t.id = 1 RETURNING t.id) SELECT * FROM d", "WHER"),
            ("DELETE FROM t OFFSET", "OFFSET"),
            ("DELETE FROM t AND", "AND"),
            ("DELETE FROM t GROUP WHERE id = 1", "GROUP"),
            ("UPDATE t WITH SET v = 1", "WITH"),
            ("UPDATE t AS a WHERE a.id = 1 SET v = (SELECT 1)", "WHERE"),
            ("DELETE FROM t x junk USING u WHERE u.id = x.id", "junk"),
            ("EXPLAIN ANALYZE DELETE FROM t USING u x WHER t.id = 1", "WHER"),
            ("COPY (UPDATE t SET v = 1 WHERE RETURNING id) TO STDOUT", "RETURNING"),
            ("PREPARE p AS UPDATE t SET s = 'x' WHRE id = 1", "WHRE"),
            ("INSERT INTO t VALUES (1, 'x') WHERE id = 1", "WHERE"),
            ("INSERT INTO t junk VALUES (1, 'x')", "junk"),
            ("INSERT INTO t (id) junk VALUES (1)", "junk"),
            ("INSERT INTO t VALUES (1, 'x' junk)", "junk"),
            ("INSERT INTO t VALUES (1, 'x'), (2,)", ")"),
            ("INSERT INTO t VALUES (1) ON CONFLICT (id) WHER v = 1 DO NOTHING", "WHER"),
            ("INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE t SET v = 1", "t"),
            ("INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING WHERE id = 1", "WHERE"),
            ("INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET s = 'x' WHRE t.id = 1", "WHRE"),
            ("INSERT INTO t SELECT 1 ON CONFLICT (id) DO UPDATE SET s = 'x' WHRE t.id = 1", "WHRE"),
            ("INSERT INTO t OVERRIDING FOO VALUE VALUES (1)", "FOO"),
            ("INSERT INTO t (id v, s) VALUES (1, 'x')", "v"),
            ("INSERT INTO t SELECT 1 RETURNING id WHERE id = 1", "WHERE"),
            ("UPDATE t SET (v junk) = (1)", "junk"),
            ("DELETE FROM t USING u WHERE t.id = u.id LIMIT 1", "LIMIT"),
            ("DELETE FROM t WHERE v > 0 GROUP BY id", "GROUP"),
            ("DELETE FROM t WHERE v IS NULL ORDER BY id LIMIT 1", "ORDER"),
            ("DELETE FROM t RETURNING id WHERE id = 1", "WHERE"),
            ("DELETE FROM t RETURNING * LIMIT 1", "LIMIT"),
            ("UPDATE t SET s = 'x' WHERE id = 1 WHERE id = 2", "WHERE"),
        ] {
            assert_eq!(said(sql), near(word), "{sql}");
        }
        assert_eq!(said("UPDATE t SET v = 99 WHERE"), "42601 syntax error at end of input");
        assert_eq!(said("DELETE FROM t USING t WHERE true"), "42712 table name \"t\" specified more than once");
        assert_eq!(said("UPDATE t SET v = 1 FROM u t WHERE true"), "42712 table name \"t\" specified more than once");
        assert!(said("INSERT INTO t VALUES (1) ON CONFLICT DO UPDATE SET v = 1").contains("requires inference"));
        // MySQL's `ON DUPLICATE KEY UPDATE`.
        assert_eq!(refusal("INSERT INTO t VALUES (1) ON CONFLICT DO UPDATE SET v = 1", true), None);
    }

    #[test]
    fn what_is_right_passes() {
        for sql in [
            "UPDATE t SET s = 'a'\n  'b' WHERE id = 1",
            "UPDATE ONLY t * AS a SET v = -v + 1, s = E'\\'x' || a.s WHERE a.id = 1 RETURNING *",
            "UPDATE t SET d = DATE '2026-01-01', i = INTERVAL '1' DAY, j = interval '1 day' * 2, n = numeric(5,2) '1.5'",
            "UPDATE t SET d = now() AT TIME ZONE 'utc', e = ts AT LOCAL, s = 'x' COLLATE \"C\"",
            "UPDATE t SET b = a IS DISTINCT FROM 1, c = a IS NOT NULL, e = NOT a, f = a <= 3 AND b != 'x'",
            "UPDATE t SET v = CASE WHEN id = 1 THEN 2 ELSE 3 END, a = ARRAY[1, 2], a[2] = 5, r = ROW(1, 'x')",
            "UPDATE t SET (v, s) = (1, 'x'), (a, b) = (SELECT 1, 2), (c, d) = ROW(DEFAULT, NULL)",
            "UPDATE t SET j = j #>> '{a,b}', k = $1::jsonb -> 'x', l = CAST('1' AS int), m = '1'::character varying(3)",
            "UPDATE t SET b = s LIKE 'a%' ESCAPE '!', c = s SIMILAR TO 'x', d = v BETWEEN SYMMETRIC 1 AND 2, e = s IN ('a', 'b')",
            "UPDATE t SET v = (SELECT count(*) FILTER (WHERE x > 1) FROM u), w = 5 OPERATOR(pg_catalog.+) 3",
            "UPDATE t SET v = u.v FROM u LEFT JOIN w ON w.id = u.id, LATERAL (SELECT 1) l(a) WHERE t.id = u.id",
            "UPDATE t SET v = u.v FROM u WHERE CURRENT OF c",
            "UPDATE t SET v = CASE WHEN a.end > 1 THEN a.case ELSE 3 END FROM a JOIN b ON a.left = b.right WHERE t.id = a.id",
            "UPDATE t SET v = 1 FROM current_date d, user WHERE t.d = d.d",
            "DELETE FROM t WHERE offset = 1 AND limit > 2 OR t.group = 'x' RETURNING t.where, id AS order, v IS DISTINCT FROM 1",
            "DELETE FROM t WHERE (SELECT count(*) FROM u GROUP BY v ORDER BY 1 LIMIT 1) = 1 RETURNING (SELECT 1 LIMIT 1), *",
            "DELETE FROM t USING u, f(1) WITH ORDINALITY AS g(a, b), (VALUES (1)) v(x) WHERE t.id = u.id",
            "DELETE FROM t USING u JOIN w USING (id) RETURNING t.*",
            "DELETE FROM a.t USING b.t WHERE true",
            "DELETE FROM t values WHERE values.id = 1",
            "WITH d AS MATERIALIZED (DELETE FROM t RETURNING *) INSERT INTO u SELECT * FROM d ON CONFLICT DO NOTHING",
            "INSERT INTO t DEFAULT VALUES RETURNING id",
            "INSERT INTO t AS a (id, s) OVERRIDING SYSTEM VALUE VALUES (1, 'x'), (DEFAULT, NULL::text) RETURNING id",
            "INSERT INTO t q (id, s) VALUES (1, 'x')",
            "INSERT INTO t VALUES (1, 'it''s', -2.5e3, now(), DATE '2026-01-01', x'ab', '{1}'::int[], (SELECT 1), 'a'\n'b')",
            "INSERT INTO t VALUES (1) ON CONFLICT (lower(s), id) WHERE v > 0 DO UPDATE SET s = excluded.s WHERE t.v = 1",
            "INSERT INTO t VALUES (1) ON CONFLICT ON CONSTRAINT t_pkey DO UPDATE SET (v, s) = (excluded.v, 'x')",
            "INSERT INTO t VALUES (1), (2) /* two */ ; ",
            "INSERT INTO values (values) VALUES (1)",
            "INSERT INTO t SELECT a.id FROM a JOIN conflict ON conflict.id = a.id",
            "INSERT INTO t (id) (SELECT 1 UNION SELECT 2)",
            "INSERT INTO t VALUES (1) RETURNING id AS where",
            "CREATE TABLE x AS SELECT a.updated FROM a WHERE a.id = 1",
            "COPY t (id, updated) FROM STDIN WITH (FORMAT csv)",
        ] {
            assert_eq!(said(sql), "", "{sql}");
        }
    }

    #[test]
    fn strings_on_several_lines_are_one() {
        assert_eq!(strings_over_lines("SELECT 'a'\n  'b' -- c\n 'd', 'e'").as_deref(), Some("SELECT 'abd', 'e'"));
        assert_eq!(strings_over_lines("SELECT 'a' -- c\n -- d\n\n 'b'\r'c'").as_deref(), Some("SELECT 'abc'"));
        assert_eq!(strings_over_lines("SELECT E'a\\'' \n 'b\\'c'").as_deref(), Some("SELECT E'a\\'b\\'c'"));
        for sql in ["SELECT 'a' 'b'", "SELECT 'a',\n'b'", "SELECT 'a\n''b'", "SELECT $$'a'\n'b'$$", "SELECT 'a' ||\n'b'"] {
            assert_eq!(strings_over_lines(sql), None, "{sql}");
        }
    }
}
