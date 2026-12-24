//! Expressions whose meaning in MySQL depends on a column's type: a number
//! where a condition stands (`WHERE 1`), a TINYINT(1) among values (a
//! boolean here, the number 1 there), HEX of a BLOB or an integer, LIKE
//! over a date. Rewritten on the statement's tokens, before `rewrite_expr`.
//! A statement with none of the words below pays one look at its tokens.

use super::blocks::{Blocks, assignments};
use super::lex::{Tok, Token, matching_paren};
use super::translate::{COMPARISONS, Env, Value};
use crate::core::db_type::DbType;
use crate::sqlcompat::ident_sql;

/// A column where a statement names one: its type and its tokens.
struct Column {
    ty: DbType,
    /// A `timestamp`, not a `timestamptz`.
    plain_time: bool,
    json: bool,
    from: usize,
    to: usize,
}

struct Scope<'a> {
    tokens: &'a [Token],
    env: &'a dyn Env,
    /// Read at the first column asked after: label → table.
    relations: std::cell::OnceCell<Vec<(String, String)>>,
    /// Read at the first column asked after by [`Scope::own_column`].
    blocks: std::cell::OnceCell<Blocks>,
}

impl<'a> Scope<'a> {
    fn new(tokens: &'a [Token], env: &'a dyn Env) -> Scope<'a> {
        Scope { tokens, env, relations: std::cell::OnceCell::new(), blocks: std::cell::OnceCell::new() }
    }

    /// The column `name` of `table`, written as the tokens `from..to`.
    fn column_of(&self, table: &str, name: &str, from: usize, to: usize) -> Option<Column> {
        let view = self.env.database().schema_view(&super::translate::stored_key(table))?;
        let schema = view.schema();
        let f = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name))?;
        Some(Column {
            ty: f.db_type.clone(),
            plain_time: f.without_time_zone,
            json: f.json_text || schema.json_columns.iter().any(|c| !c.is_deleted && c.column.eq_ignore_ascii_case(&f.name)),
            from,
            to,
        })
    }

    /// [`Scope::column`], and only a column that can be of no other relation
    /// (`blocks`): a value is replaced by its type.
    fn own_column(&self, i: usize) -> Option<Column> {
        let first = self.tokens.get(i)?.ident()?;
        if i > 0 && self.tokens[i - 1].is_op(".") {
            return None;
        }
        let (label, name, to) = match self.tokens.get(i + 1) {
            Some(d) if d.is_op(".") => (Some(first), self.tokens.get(i + 2)?.ident()?, i + 3),
            _ => (None, first, i + 1),
        };
        let blocks = self.blocks.get_or_init(|| {
            Blocks::read(self.tokens, &|table| self.env.database().schema_view(&super::translate::stored_key(table)).is_some())
        });
        let table = blocks.table_of(i, label, name, &|table, name| self.column_of(table, name, i, to).is_some())?;
        self.column_of(table, name, i, to)
    }

    /// [`Scope::own_column`] whose reference ends just before `end`.
    fn own_column_ending(&self, end: usize) -> Option<Column> {
        let from = if end >= 3 && self.tokens[end - 2].is_op(".") { end - 3 } else { end.checked_sub(1)? };
        self.own_column(from).filter(|c| c.to == end)
    }

    /// The column a reference starting at `i` names, when the statement's
    /// relations have just one of the name.
    fn column(&self, i: usize) -> Option<Column> {
        let first = self.tokens.get(i)?.ident()?;
        if i > 0 && self.tokens[i - 1].is_op(".") {
            return None;
        }
        let relations = self.relations.get_or_init(|| super::translate::statement_relations(self.tokens, self.env));
        let found = |table: &str, column: &str, to: usize| self.column_of(table, column, i, to);
        if self.tokens.get(i + 1).is_some_and(|d| d.is_op(".")) {
            let column = self.tokens.get(i + 2)?.ident()?;
            let table = relations.iter().find(|(l, _)| l.eq_ignore_ascii_case(first)).map(|(_, t)| t)?;
            return found(table, column, i + 3);
        }
        let mut all = relations.iter().filter_map(|(_, t)| found(t, first, i + 1));
        let column = all.next()?;
        all.next().is_none().then_some(column)
    }

    /// The column whose reference ends just before `end`.
    fn column_ending(&self, end: usize) -> Option<Column> {
        let from = if end >= 3 && self.tokens[end - 2].is_op(".") { end - 3 } else { end.checked_sub(1)? };
        self.column(from).filter(|c| c.to == end)
    }

    /// Whether the tokens `from..to` are bytes: `x'…'`, a part of a
    /// BLOB, or text decoded to bytes.
    fn is_bytes(&self, from: usize, to: usize) -> bool {
        if from + 1 == to && matches!(self.tokens[from].tok, Tok::Hex(_)) {
            return true;
        }
        let Some(name) = self.tokens.get(from).and_then(|t| t.upper()) else { return false };
        if !self.tokens.get(from + 1).is_some_and(|p| p.is_op("(")) || matching_paren(self.tokens, from + 1) != Some(to.saturating_sub(1)) {
            return false;
        }
        let blob = |c: Option<Column>| c.is_some_and(|c| c.ty == DbType::BYTEA && (self.tokens[c.to].is_op(",") || self.tokens[c.to].is_word("FROM")));
        match name.as_str() {
            "UNHEX" | "FROM_BASE64" => true,
            "LEFT" | "RIGHT" | "SUBSTR" | "SUBSTRING" | "MID" => blob(self.column(from + 2)),
            _ => false,
        }
    }

    fn text(&self, c: &Column) -> String {
        self.tokens[c.from..c.to].iter().filter_map(|t| t.ident()).map(ident_sql).collect::<Vec<_>>().join(".")
    }
}

/// Functions whose arguments are values: a TINYINT(1) among them is 1 or 0.
const VALUE_CALLS: &[&str] = &[
    "CONCAT", "CONCAT_WS", "IFNULL", "NVL", "COALESCE", "GREATEST", "LEAST", "IF", "NULLIF", "GROUP_CONCAT", "LENGTH", "CHAR_LENGTH",
    "LPAD", "RPAD", "REPLACE", "CAST", "CONVERT", "FIELD", "ELT", "MD5", "SHA1", "SHA", "SHA2",
];

/// After one of these a condition stands.
fn before_condition(t: &Token, pipes: bool) -> bool {
    ["WHERE", "HAVING", "ON", "AND", "OR", "NOT"].iter().any(|w| t.is_word(w)) || t.is_op("&&") || (t.is_op("||") && !pipes)
}

/// What ends a condition that is one token (or column) long.
fn after_condition(t: Option<&Token>, pipes: bool) -> bool {
    let Some(t) = t else { return true };
    t.is_op(")")
        || t.is_op(";")
        || t.is_op("&&")
        || (t.is_op("||") && !pipes)
        || [
            "AND", "OR", "GROUP", "ORDER", "LIMIT", "HAVING", "UNION", "EXCEPT", "INTERSECT", "THEN", "FOR", "LOCK", "WINDOW", "WHERE", "JOIN",
            "LEFT", "RIGHT", "INNER", "CROSS", "NATURAL", "STRAIGHT_JOIN",
        ]
        .iter()
        .any(|w| t.is_word(w))
}

/// Whether the tokens `from..to`, which start a condition, are all of it:
/// what follows is looked at past the parentheses around them alone, as
/// `WHERE (a) = 1` is a comparison.
fn whole_condition(tokens: &[Token], mut from: usize, mut to: usize, pipes: bool) -> bool {
    while from > 0 && tokens[from - 1].is_op("(") && tokens.get(to).is_some_and(|t| t.is_op(")")) {
        from -= 1;
        to += 1;
    }
    after_condition(tokens.get(to), pipes)
}

/// Whether the operand that starts at `from` is all that LIKE compares: in
/// `a + b LIKE …` it is the sum.
fn lone_operand(tokens: &[Token], from: usize, pipes: bool) -> bool {
    match from.checked_sub(1).map(|k| &tokens[k]) {
        Some(t) if matches!(t.tok, Tok::Op(_)) => t.is_op("(") || t.is_op(",") || t.is_op("&&") || (t.is_op("||") && !pipes),
        Some(t) => !["DIV", "MOD", "INTERVAL"].iter().any(|w| t.is_word(w)),
        None => true,
    }
}

/// For each token, whether a condition may start there.
fn condition_starts(tokens: &[Token], pipes: bool) -> Vec<bool> {
    let mut out = vec![false; tokens.len()];
    // Per depth: a BETWEEN whose AND is still to come.
    let mut between = vec![false];
    for i in 0..tokens.len() {
        let t = &tokens[i];
        out[i] = i > 0 && {
            let p = &tokens[i - 1];
            if p.is_op("(") {
                // `WHERE (1)`: the parenthesis itself starts a condition.
                out[i - 1]
            } else {
                before_condition(p, pipes)
                    && !(p.is_word("AND") && between.last() == Some(&true))
                    // `x IS NOT TRUE` is a test of its own.
                    && !(p.is_word("NOT") && i >= 2 && tokens[i - 2].is_word("IS"))
            }
        };
        if i > 0 && tokens[i - 1].is_word("AND")
            && let Some(b) = between.last_mut()
        {
            *b = false;
        }
        if t.is_op("(") {
            between.push(false);
        } else if t.is_op(")") {
            if between.len() > 1 {
                between.pop();
            }
        } else if t.is_word("BETWEEN")
            && let Some(b) = between.last_mut()
        {
            *b = true;
        }
    }
    out
}

/// The number a string token holds as MySQL compares it with a number: its
/// leading one, 0 for none (`'12abc'`, `'abc'`), written or in a user
/// variable. `None` for one the engine reads by the type `of` itself, which
/// keeps its quotes, and for a token that is no string.
fn string_as_number(t: &Token, of: &DbType, env: &dyn Env) -> Option<String> {
    let text = match &t.tok {
        Tok::Str(s) => String::from_utf8_lossy(s).into_owned(),
        Tok::UserVar(name) => match env.user_variable(name) {
            Value::Str(s) => s,
            _ => return None,
        },
        _ => return None,
    };
    let plain = text.trim_ascii();
    let read = match of {
        DbType::I8 | DbType::U8 => plain.parse::<i8>().is_ok(),
        DbType::I16 | DbType::U16 => plain.parse::<i16>().is_ok(),
        DbType::I32 | DbType::U32 => plain.parse::<i32>().is_ok(),
        DbType::I64 | DbType::U64 => plain.parse::<i64>().is_ok(),
        _ => !matches!(Value::number(plain.to_string()), Value::Str(_)),
    };
    if read {
        return None;
    }
    // `.5` and `5.` as every reader takes them.
    let number = crate::core::rql::pg_functions::leading_number_text(&text);
    let (sign, digits) = match number.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", number.strip_prefix('+').unwrap_or(number)),
    };
    let at = digits.find(['e', 'E']).unwrap_or(digits.len());
    let (whole, exponent) = digits.split_at(at);
    let whole = whole.strip_suffix('.').unwrap_or(whole);
    let zero = if whole.is_empty() || whole.starts_with('.') { "0" } else { "" };
    Some(format!("{sign}{zero}{whole}{exponent}"))
}

/// Each string compared with a numeric column or a number (`id > @a`,
/// `id IN ('1.5')`, `5 > '3.5'`) as the number MySQL compares: the engine
/// reads the string by the number's type and refuses one that is not of it.
/// And a user variable's number as that number, for the passes after this.
pub(super) fn strings_as_numbers(mut tokens: Vec<Token>, env: &dyn Env) -> Vec<Token> {
    let compares = |t: &Token| COMPARISONS.iter().any(|c| t.is_op(c));
    let value = |t: &Token| matches!(t.tok, Tok::Str(_) | Tok::UserVar(_));
    let compared = |i: usize| {
        (compares(&tokens[i]) && i > 0 && (value(&tokens[i - 1]) || tokens.get(i + 1).is_some_and(value)))
            || tokens[i].is_word("IN")
            || tokens[i].is_word("BETWEEN")
    };
    if !tokens.iter().any(value) || !(0..tokens.len()).any(compared) {
        return tokens;
    }
    let assigned = assignments(&tokens);
    let pipes = env.mode().pipes_as_concat;
    let starts = condition_starts(&tokens, pipes);
    let scope = Scope::new(&tokens, env);
    let number = |t: &DbType| is_number(t) || matches!(t, DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64);
    // What a number written at `i` is read by: PostgreSQL's integer, or a
    // number of any size.
    let written = |i: usize| -> Option<DbType> {
        let kept = match &tokens.get(i)?.tok {
            Tok::Num(n) => Value::number(n.clone()),
            Tok::UserVar(name) => env.user_variable(name),
            _ => return None,
        };
        match kept {
            Value::Int(n) => Some(if i32::try_from(n).is_ok() { DbType::I32 } else { DbType::I64 }),
            Value::Num(_) => Some(DbType::DECIMAL),
            Value::Null | Value::Str(_) => None,
        }
    };
    let word = |i: usize, words: &[&str]| tokens.get(i).is_some_and(|t| words.iter().any(|w| t.is_word(w)));
    let joins = |i: usize| pipes && tokens.get(i).is_some_and(|t| t.is_op("||"));
    // A number that is the last of an operand of texts: `s || n`, `BINARY n`.
    let of_text = |from: usize| from > 0 && (joins(from - 1) || word(from - 1, &["BINARY"]));
    // The number that ends before `end`, and the one that starts at `at`.
    let before = |end: usize| -> Option<DbType> {
        match scope.own_column_ending(end) {
            Some(c) => (number(&c.ty) && !of_text(c.from)).then_some(c.ty),
            None => written(end.checked_sub(1)?).filter(|_| !of_text(end - 1)),
        }
    };
    let after = |at: usize| -> Option<DbType> {
        let (ty, to) = match scope.own_column(at) {
            Some(c) => (Some(c.ty).filter(number), c.to),
            None => {
                let at = at + usize::from(tokens.get(at).is_some_and(|m| m.is_op("-")));
                (written(at), at + 1)
            }
        };
        ty.filter(|_| !joins(to))
    };
    // `DATE '…'` and `_utf8'…'` are no plain string, nor is one with more
    // of an expression after it.
    let alone = |i: usize| {
        !(i > 0 && matches!(&tokens[i - 1].tok, Tok::Word(w) if w.starts_with('_') || ["DATE", "TIME", "TIMESTAMP"].iter().any(|t| w.eq_ignore_ascii_case(t))))
            && !tokens.get(i + 1).is_some_and(|n| matches!(n.tok, Tok::Str(_)))
            && !joins(i + 1)
            // These bind closer than a comparison: `n = 'a' IN ('a')`.
            && !word(i + 1, &["COLLATE", "IN", "LIKE", "NOT", "BETWEEN", "REGEXP", "RLIKE", "SOUNDS"])
    };
    // Whether the operand at `i` is the whole left side: in `s = 'a' = 0`
    // and `s LIKE 'a' = 0` it is the comparison before it.
    let begins = |i: usize| {
        i == 0
            || starts[i]
            || tokens[i - 1].is_op("(")
            || tokens[i - 1].is_op(",")
            || word(i - 1, &["SELECT", "DISTINCT", "ALL", "XOR", "CASE", "WHEN", "THEN", "ELSE", "BY"])
    };
    let mut edits: Vec<(usize, String)> = Vec::new();
    for k in 1..tokens.len() {
        let t = &tokens[k];
        if compares(t) {
            // `SET id = '5abc'` stores the string: the column says what it takes.
            if assigned[k] {
                continue;
            }
            for side in [k - 1, k + 1] {
                if written(side).is_some()
                    && let Some(Tok::UserVar(name)) = tokens.get(side).map(|t| &t.tok)
                    && let Some(text) = env.user_variable(name).text()
                {
                    edits.push((side, text));
                }
            }
            if let Some(value) = tokens.get(k + 1)
                && alone(k + 1)
                && let Some(of) = before(k)
                && let Some(text) = string_as_number(value, &of, env)
            {
                edits.push((k + 1, text));
            }
            if alone(k - 1)
                && begins(k - 1)
                && let Some(of) = after(k + 1)
                && let Some(text) = string_as_number(&tokens[k - 1], &of, env)
            {
                edits.push((k - 1, text));
            }
            continue;
        }
        let (within, between) = (t.is_word("IN"), t.is_word("BETWEEN"));
        if !within && !between {
            continue;
        }
        let end = if tokens[k - 1].is_word("NOT") { k - 1 } else { k };
        let Some(of) = scope.own_column_ending(end).filter(|c| number(&c.ty) && !of_text(c.from)).map(|c| c.ty) else { continue };
        let values: Vec<usize> = if between {
            let and = (k + 2..k + 4).find(|&a| tokens.get(a).is_some_and(|t| t.is_word("AND")));
            std::iter::once(k + 1).chain(and.map(|a| a + 1)).collect()
        } else {
            let Some(close) = tokens.get(k + 1).filter(|t| t.is_op("(")).and_then(|_| matching_paren(&tokens, k + 1)) else { continue };
            // The list's own values, none of a call or a query in it.
            let mut depth = 0i32;
            let mut own = Vec::new();
            for i in k + 1..close {
                if tokens[i].is_op("(") {
                    depth += 1;
                } else if tokens[i].is_op(")") {
                    depth -= 1;
                } else if depth == 1 && (i == k + 2 || tokens[i - 1].is_op(",")) && (i + 1 == close || tokens[i + 1].is_op(",")) {
                    own.push(i);
                }
            }
            own
        };
        for i in values {
            if let Some(value) = tokens.get(i)
                && alone(i)
                && let Some(text) = string_as_number(value, &of, env)
            {
                edits.push((i, text));
            }
        }
    }
    for (i, text) in edits {
        tokens[i].tok = Tok::Num(text);
    }
    tokens
}

/// Rewrites the expressions above; see the module's text.
pub(super) fn typed_expressions(tokens: Vec<Token>, env: &dyn Env) -> Vec<Token> {
    let head = tokens.first().and_then(|t| t.upper()).unwrap_or_default();
    let view = matches!(head.as_str(), "CREATE") && !tokens.get(1).is_some_and(|t| t.is_word("TABLE") || t.is_word("INDEX") || t.is_word("UNIQUE"));
    if !(view || matches!(head.as_str(), "" | "SELECT" | "WITH" | "INSERT" | "REPLACE" | "UPDATE" | "DELETE" | "EXPLAIN" | "DESCRIBE" | "DESC")) {
        return tokens;
    }
    let pipes = env.mode().pipes_as_concat;
    let call = |i: usize| tokens.get(i + 1).is_some_and(|p| p.is_op("("));
    let words = tokens.iter().enumerate().any(|(i, t)| match &t.tok {
        Tok::Word(w) => {
            let is = |word: &&str| w.eq_ignore_ascii_case(word);
            ["LIKE", "REGEXP", "RLIKE"].iter().any(is) || (call(i) && (["HEX", "LEFT", "RIGHT", "TO_BASE64"].iter().any(is) || VALUE_CALLS.iter().any(is)))
        }
        _ => false,
    });
    let bare = |i: usize| {
        i > 0
            && matches!(tokens[i].tok, Tok::Num(_) | Tok::Word(_) | Tok::Quoted(_))
            && (before_condition(&tokens[i - 1], pipes) || tokens[i - 1].is_op("(") || (i > 1 && tokens[i - 1].is_op(".")))
            && after_condition(tokens.get(i + 1), pipes)
    };
    let conditions = (0..tokens.len()).any(bare);
    if !words && !conditions {
        return tokens;
    }
    let scope = Scope::new(&tokens, env);
    // (first token, one past the last, what stands there instead).
    let mut edits: Vec<(usize, usize, Vec<Token>)> = Vec::new();
    let replaced = |from: usize, to: usize, text: String| -> (usize, usize, Vec<Token>) {
        let t = Token {
            tok: Tok::Raw(text),
            space: tokens[from].space,
            span: (tokens[from].span.0, tokens[to - 1].span.1),
            national: false,
        };
        (from, to, vec![t])
    };
    if conditions {
        let starts = condition_starts(&tokens, pipes);
        for i in (0..tokens.len()).filter(|&i| starts[i]) {
            let literal = match &tokens[i].tok {
                Tok::Num(n) => n.parse::<f64>().ok().map(|v| v != 0.0),
                Tok::Word(w) if w.eq_ignore_ascii_case("TRUE") => Some(true),
                Tok::Word(w) if w.eq_ignore_ascii_case("FALSE") => Some(false),
                _ => None,
            };
            if let Some(holds) = literal {
                if whole_condition(&tokens, i, i + 1, pipes) {
                    edits.push(replaced(i, i + 1, if holds { "(1 = 1)".into() } else { "(1 = 0)".into() }));
                }
                continue;
            }
            // A column alone: whether its number is not 0.
            let end = if tokens.get(i + 1).is_some_and(|d| d.is_op(".")) { i + 3 } else { i + 1 };
            if tokens[i].ident().is_none() || !whole_condition(&tokens, i, end, pipes) {
                continue;
            }
            if let Some(c) = scope.column(i) {
                let name = scope.text(&c);
                match c.ty {
                    DbType::BOOL => {}
                    DbType::STRING | DbType::CHAR | DbType::BPCHAR(_) => {
                        edits.push(replaced(c.from, c.to, format!("(rdb_mysql_number({name}) <> 0)")))
                    }
                    ref ty if is_number(ty) => edits.push(replaced(c.from, c.to, format!("({name} <> 0)"))),
                    _ => {}
                }
            }
        }
    }
    if words {
        for i in 0..tokens.len() {
            let Tok::Word(w) = &tokens[i].tok else { continue };
            let upper = w.to_ascii_uppercase();
            if matches!(upper.as_str(), "LIKE" | "REGEXP" | "RLIKE") {
                let end = if i > 0 && tokens[i - 1].is_word("NOT") { i - 1 } else { i };
                if let Some(c) = scope.column_ending(end)
                    && lone_operand(&tokens, c.from, pipes)
                    && let Some(text) = text_form(&c, &scope.text(&c))
                {
                    edits.push(replaced(c.from, c.to, text));
                }
                continue;
            }
            if !call(i) || (i > 0 && tokens[i - 1].is_op(".")) {
                continue;
            }
            let Some(close) = matching_paren(&tokens, i + 1) else { continue };
            match upper.as_str() {
                // Of bytes that are no column: the argument stays, for the
                // rewrites of its own.
                "HEX" | "TO_BASE64" if scope.is_bytes(i + 2, close) => {
                    let (head, tail) = if upper == "HEX" { ("upper(encode(", ", 'hex'))") } else { ("encode(", ", 'base64')") };
                    edits.push(replaced(i, i + 2, head.into()));
                    edits.push(replaced(close, close + 1, tail.into()));
                }
                "HEX" => {
                    if let Some(c) = scope.column(i + 2).filter(|c| c.to == close) {
                        let name = scope.text(&c);
                        match &c.ty {
                            DbType::BYTEA => edits.push(replaced(i, close + 1, format!("upper(encode({name}, 'hex'))"))),
                            DbType::BOOL => edits.push(replaced(i, close + 1, format!("upper(to_hex(({name}::int)::bigint))"))),
                            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 => {
                                edits.push(replaced(i, close + 1, format!("upper(to_hex({name}::bigint))")))
                            }
                            _ => {}
                        }
                    }
                }
                // The bytes of a BLOB, not the text `\x…` of them.
                "TO_BASE64" | "SHA2" if scope.column(i + 2).is_some_and(|c| c.ty == DbType::BYTEA) => {
                    let Some(c) = scope.column(i + 2) else { continue };
                    let name = scope.text(&c);
                    let bits = tokens.get(c.to + 1).map(|t| &t.tok);
                    match (upper.as_str(), bits) {
                        ("TO_BASE64", _) if c.to == close => edits.push(replaced(i, close + 1, format!("encode({name}, 'base64')"))),
                        ("SHA2", Some(Tok::Num(n))) if c.to + 2 == close && ["0", "224", "256", "384", "512"].contains(&n.as_str()) => {
                            let bits = if n == "0" { "256" } else { n.as_str() };
                            edits.push(replaced(i, close + 1, format!("encode(sha{bits}({name}), 'hex')")))
                        }
                        _ => {}
                    }
                }
                "LEFT" | "RIGHT" => {
                    // The bytes of a BLOB: the engine's functions are text's.
                    if let Some(c) = scope.column(i + 2).filter(|c| c.ty == DbType::BYTEA && tokens[c.to].is_op(",")) {
                        let name = scope.text(&c);
                        let mut out = replaced(i, close + 1, if upper == "LEFT" {
                            format!("substr({name}, 1, ")
                        } else {
                            format!("substr({name}, greatest(octet_length({name}) - (")
                        });
                        out.2.extend(tokens[c.to + 1..close].iter().cloned());
                        let mut last = Token::raw(if upper == "LEFT" { ")" } else { ") + 1, 1))" });
                        last.span = tokens[close].span;
                        out.2.push(last);
                        edits.push(out);
                    }
                }
                _ if VALUE_CALLS.contains(&upper.as_str()) => {
                    // Each argument that is a TINYINT(1) alone.
                    let mut depth = 0i32;
                    let mut argument = 0usize;
                    for k in i + 1..close {
                        if tokens[k].is_op("(") {
                            depth += 1;
                        } else if tokens[k].is_op(")") {
                            depth -= 1;
                        } else if depth == 1 && tokens[k].is_op(",") {
                            argument += 1;
                        }
                        let starts = depth == 1 && (tokens[k].is_op("(") || tokens[k].is_op(",") || tokens[k].is_word("DISTINCT"));
                        if !starts || (upper == "IF" && argument == 0) {
                            continue;
                        }
                        let Some(c) = scope.column(k + 1).filter(|c| c.ty == DbType::BOOL) else { continue };
                        let ends = c.to == close
                            || tokens[c.to].is_op(",")
                            || tokens[c.to].is_word("AS")
                            || tokens[c.to].is_word("ORDER")
                            || tokens[c.to].is_word("SEPARATOR");
                        if ends {
                            edits.push(replaced(c.from, c.to, format!("({}::int)", scope.text(&c))));
                        }
                    }
                }
                _ => {}
            }
        }
    }
    drop(scope);
    if edits.is_empty() {
        return tokens;
    }
    edits.sort_by_key(|(from, to, _)| (*from, std::cmp::Reverse(*to)));
    let mut out = Vec::with_capacity(tokens.len() + edits.len());
    let mut at = 0;
    for (from, to, with) in edits {
        // Inside one already replaced.
        if from < at {
            continue;
        }
        out.extend(tokens[at..from].iter().cloned());
        out.extend(with);
        at = to;
    }
    out.extend(tokens[at..].iter().cloned());
    out
}

fn is_number(t: &DbType) -> bool {
    matches!(t, DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::F32 | DbType::F64 | DbType::DECIMAL)
}

/// A column's value as MySQL writes it as text, for LIKE; `None` for a text
/// column, compared as it is.
fn text_form(c: &Column, name: &str) -> Option<String> {
    Some(match &c.ty {
        _ if c.json => format!("({name}::text)"),
        DbType::STRING | DbType::CHAR | DbType::BPCHAR(_) => return None,
        DbType::BOOL => format!("(({name}::int)::text)"),
        DbType::BYTEA => format!("encode({name}, 'escape')"),
        DbType::DATETIME | DbType::TIMESTAMP if !c.plain_time => format!("to_char({name}, 'YYYY-MM-DD HH24:MI:SS')"),
        _ => format!("({name}::text)"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens(sql: &str) -> Vec<Token> {
        super::super::lex::lex(sql.as_bytes(), Default::default()).unwrap()
    }

    /// Mutation: the token after `a` looked at alone, which made `(a) = 1`
    /// a boolean compared with a number.
    #[test]
    fn a_condition_in_parentheses_ends_past_them() {
        for (sql, whole) in [
            ("a", true),
            ("(a)", true),
            ("((a)) AND b = 1", true),
            ("(a AND b = 1)", true),
            ("(a) = 1", false),
            ("((a)) IN (1, 2)", false),
            ("(a) + 1 > 2", false),
        ] {
            let tokens = tokens(&format!("WHERE {sql}"));
            let at = tokens.iter().position(|t| t.is_word("a")).unwrap();
            assert_eq!(whole_condition(&tokens, at, at + 1, false), whole, "{sql}");
        }
    }

    /// Mutation: the last column of a sum given a text form of its own.
    #[test]
    fn like_compares_the_whole_operand() {
        for (sql, lone) in [
            ("WHERE a LIKE '1%'", true),
            ("WHERE (a LIKE '1%')", true),
            ("WHERE NOT a LIKE '1%'", true),
            ("WHERE b + a LIKE '1%'", false),
            ("WHERE b DIV a LIKE '1%'", false),
        ] {
            let tokens = tokens(sql);
            let at = tokens.iter().position(|t| t.is_word("a")).unwrap();
            assert_eq!(lone_operand(&tokens, at, false), lone, "{sql}");
        }
    }

    /// Mutation: BETWEEN's AND read as the one between two conditions.
    #[test]
    fn conditions_start_where_one_may_stand() {
        let tokens = tokens("SELECT x FROM t WHERE x BETWEEN 1 AND 2 AND (3) AND y IS NOT TRUE");
        let starts = condition_starts(&tokens, false);
        let at = |n: &str| tokens.iter().position(|t| matches!(&t.tok, Tok::Num(v) if v == n)).unwrap();
        assert!(!starts[at("2")] && starts[at("3")]);
        assert!(!starts[tokens.len() - 1]);
    }
}
