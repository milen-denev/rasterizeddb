//! Whether a `DROP`, an `ALTER` or a `TRUNCATE` is read to its end.
//!
//! What such a statement takes away is taken by several readers, one after
//! the other (a table's views, its owner, its policies, the table), and each
//! reads only the words it needs: `TRUNCATE p PARTITION (p1)` emptied all of
//! `p`, and a `DROP TABLE t garbage` that was refused in the end had by then
//! lost the table its policies. So the client's statement is asked here,
//! whole and before the first of them, and refused with PostgreSQL's 42601.
//!
//! Only words that stand where nothing may stand are refused. A form this
//! does not know is left to its own reader.

use super::lock_set::{is_kw, past_parens, tokens_spanned, word_text, Tok};
use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};

const VERBS: [&str; 3] = ["DROP", "ALTER", "TRUNCATE"];

/// The words a type's name goes on with after its first.
const OF_A_TYPE: &[&str] = &[
    "PRECISION", "VARYING", "WITH", "WITHOUT", "LOCAL", "TIME", "ZONE", "ARRAY", "YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND", "TO",
    // `NATIONAL CHARACTER VARYING`.
    "CHARACTER", "CHAR",
];

/// The words that begin what is said of a column after its type or its
/// `DEFAULT`.
const OF_A_COLUMN: &[&str] = &[
    "CONSTRAINT", "NOT", "NULL", "DEFAULT", "CHECK", "UNIQUE", "PRIMARY", "REFERENCES", "GENERATED", "COLLATE", "COMPRESSION", "STORAGE",
    "DEFERRABLE", "INITIALLY",
];

/// What MySQL and SQL Server have behind a column's `CHECK` or `REFERENCES`:
/// their translators pass on all from there as it was written.
const OF_ANOTHER_DIALECT: &[&str] = &[
    "COMMENT", "AUTO_INCREMENT", "KEY", "VISIBLE", "INVISIBLE", "COLUMN_FORMAT", "CHARACTER", "CHARSET", "SRID", "IDENTITY", "CLUSTERED",
    "NONCLUSTERED", "ROWGUIDCOL", "SPARSE",
];

/// PostgreSQL's message for the first word of the client's `sql` that stands
/// where none may, before anything of it is run; `None` where there is none,
/// and for any other statement.
pub(crate) fn refusal(sql: &str) -> Option<String> {
    let sql = after_leading_comments(sql).trim_start();
    // Asked of every statement: most are read no further.
    if !VERBS.iter().any(|verb| starts_with_keyword(sql, verb)) {
        return None;
    }
    Words::each(sql).iter().find_map(Words::refused)
}

/// [`refusal`], of a text that may hold several statements, as the string of
/// an `EXECUTE` does: `;TRUNCATE p garbage`, `SELECT 1; DROP TABLE p garbage`.
pub(crate) fn refusal_in_text(sql: &str) -> Option<String> {
    let several = sql.trim_end_matches(|c: char| c == ';' || c.is_whitespace()).contains(';')
        && VERBS.iter().any(|verb| contains_ignore_ascii_case(sql, verb.as_bytes()));
    match several {
        true => Words::each(sql).iter().find_map(Words::refused),
        false => refusal(sql),
    }
}

/// The columns an `ALTER TABLE ONLY t` drops, as written.
pub(crate) fn dropped_of_only(sql: &str) -> Vec<String> {
    let sql = after_leading_comments(sql).trim_start();
    if !starts_with_keyword(sql, "ALTER") {
        return Vec::new();
    }
    let Some(words) = Words::each(sql).into_iter().next() else { return Vec::new() };
    let only = words.if_exists(2);
    if !(words.kw(1, "TABLE") && words.kw(only, "ONLY")) {
        return Vec::new();
    }
    let end = words.toks.len();
    let Some(actions) = words.name(only + 1, end).ok().and_then(|i| words.actions(i, end)) else { return Vec::new() };
    let dropped = |(i, end): (usize, usize)| {
        if !words.kw(i, "DROP") || words.kw(i + 1, "CONSTRAINT") {
            return None;
        }
        let at = words.if_exists(if words.kw(i + 1, "COLUMN") { i + 2 } else { i + 1 });
        match words.toks[..end].get(at) {
            Some(&Tok::Word { text, quoted }) => Some(word_text(text, quoted)),
            _ => None,
        }
    };
    actions.into_iter().filter_map(dropped).collect()
}

struct Words<'a> {
    sql: &'a str,
    toks: Vec<Tok<'a>>,
    spans: Vec<std::ops::Range<usize>>,
}

type Read = Result<(), String>;

impl<'a> Words<'a> {
    /// Those of each statement of `sql`.
    fn each(sql: &'a str) -> Vec<Self> {
        let (toks, spans) = tokens_spanned(sql);
        let mut all = vec![Words { sql, toks: Vec::with_capacity(toks.len()), spans: Vec::with_capacity(toks.len()) }];
        for (tok, span) in toks.into_iter().zip(spans) {
            if tok == Tok::Punct(';') {
                all.push(Words { sql, toks: Vec::new(), spans: Vec::new() });
            } else if let Some(words) = all.last_mut() {
                words.push(tok, span);
            }
        }
        all
    }

    /// One token more. `U&"d\0061t"` is one name, with its `UESCAPE '!'`:
    /// what it means is read later (`rql::literal_spellings`).
    fn push(&mut self, tok: Tok<'a>, span: std::ops::Range<usize>) {
        let n = self.toks.len();
        if matches!(tok, Tok::Word { quoted: true, .. })
            && n >= 2
            && self.punct(n - 1, '&')
            && self.kw(n - 2, "U")
            && self.spans[n - 1].end == span.start
            && self.spans[n - 2].end == self.spans[n - 1].start
        {
            let from = self.spans[n - 2].start;
            self.toks.truncate(n - 2);
            self.spans.truncate(n - 2);
            self.toks.push(tok);
            self.spans.push(from..span.end);
            return;
        }
        if tok == Tok::Other
            && n >= 2
            && self.kw(n - 1, "UESCAPE")
            && matches!(self.toks[n - 2], Tok::Word { quoted: true, .. })
            && self.sql.as_bytes().get(self.spans[n - 2].start + 1) == Some(&b'&')
        {
            self.toks.pop();
            self.spans.pop();
            return;
        }
        self.toks.push(tok);
        self.spans.push(span);
    }

    /// What is wrong with it, if it is one of this module's.
    fn refused(&self) -> Option<String> {
        let read = if self.kw(0, "DROP") {
            self.dropped()
        } else if self.kw(0, "TRUNCATE") {
            self.truncated()
        } else if self.kw(0, "ALTER") {
            self.altered()
        } else {
            return None;
        };
        read.err()
    }

    fn kw(&self, i: usize, word: &str) -> bool {
        self.toks.get(i).is_some_and(|t| is_kw(t, word))
    }

    fn any(&self, i: usize, words: &[&str]) -> bool {
        words.iter().any(|word| self.kw(i, word))
    }

    fn punct(&self, i: usize, mark: char) -> bool {
        self.toks.get(i) == Some(&Tok::Punct(mark))
    }

    fn near(&self, i: usize) -> String {
        match self.toks.get(i).and(self.spans.get(i)).and_then(|span| self.sql.get(span.clone())) {
            Some(word) => format!("syntax error at or near \"{word}\""),
            None => "syntax error at end of input".to_string(),
        }
    }

    /// Nothing between `i` and `end`.
    fn ends(&self, i: usize, end: usize) -> Read {
        if i < end { Err(self.near(i)) } else { Ok(()) }
    }

    /// Past `a` or `s.a` at `i`.
    fn name(&self, mut i: usize, end: usize) -> Result<usize, String> {
        loop {
            if i >= end || !matches!(self.toks[i], Tok::Word { .. }) {
                return Err(self.near(i));
            }
            i += 1;
            if i >= end || !self.punct(i, '.') {
                return Ok(i);
            }
            i += 1;
        }
    }

    /// Past `(…)` or `[…]` at `i`; `None` for one that is not closed.
    fn group(&self, i: usize, end: usize) -> Option<usize> {
        if self.punct(i, '(') {
            let after = past_parens(&self.toks, i);
            return (after <= end && self.punct(after - 1, ')')).then_some(after);
        }
        let close = (i..end).find(|&k| self.punct(k, ']'))?;
        Some(close + 1)
    }

    fn if_exists(&self, i: usize) -> usize {
        if self.kw(i, "IF") && self.kw(i + 1, "EXISTS") { i + 2 } else { i }
    }

    fn if_not_exists(&self, i: usize) -> usize {
        if self.kw(i, "IF") && self.kw(i + 1, "NOT") && self.kw(i + 2, "EXISTS") { i + 3 } else { i }
    }

    /// `[CASCADE | RESTRICT]` and the end.
    fn behavior(&self, i: usize, end: usize) -> Read {
        self.ends(if i < end && self.any(i, &["CASCADE", "RESTRICT"]) { i + 1 } else { i }, end)
    }

    fn dropped(&self) -> Read {
        let end = self.toks.len();
        let mut i = if self.kw(1, "MATERIALIZED") && self.kw(2, "VIEW") { 3 } else { 2 };
        let routines = self.any(1, &["FUNCTION", "PROCEDURE", "ROUTINE", "AGGREGATE"]);
        let on_a_table = self.any(1, &["TRIGGER", "POLICY", "RULE"]);
        let table = self.kw(1, "TABLE");
        if !(i == 3
            || routines
            || on_a_table
            || table
            || self.any(1, &["VIEW", "INDEX", "SEQUENCE", "TYPE", "DOMAIN", "SCHEMA", "COLLATION", "EXTENSION"]))
        {
            return Ok(());
        }
        // (An index may be called so.)
        if self.kw(1, "INDEX") && self.kw(2, "CONCURRENTLY") && end > 3 {
            i = 3;
        }
        i = self.if_exists(i);
        // SQL Server's `[t]` is told what it is by its own refusal.
        if self.punct(i, '[') {
            return Ok(());
        }
        i = self.name(i, end)?;
        if on_a_table {
            if !self.kw(i, "ON") {
                return Err(self.near(i));
            }
            return self.behavior(self.name(i + 1, end)?, end);
        }
        loop {
            if routines && self.punct(i, '(') {
                let Some(after) = self.group(i, end) else { return Ok(()) };
                i = after;
            }
            if !self.punct(i, ',') {
                break;
            }
            i = self.name(i + 1, end)?;
        }
        // `DROP TABLE t FORCE` is the engine's own, for one it cannot open.
        let end = if table && end - 1 > 2 && i < end && self.kw(end - 1, "FORCE") { end - 1 } else { end };
        self.behavior(i, end)
    }

    fn truncated(&self) -> Read {
        let end = self.toks.len();
        let mut i = if self.kw(1, "TABLE") { 2 } else { 1 };
        loop {
            let only = self.kw(i, "ONLY");
            i += only as usize;
            // `ONLY (t)`, and SQL Server's `[t]`.
            if self.punct(i, '(') || self.punct(i, '[') {
                return Ok(());
            }
            i = self.name(i, end)?;
            if !only && self.punct(i, '*') {
                i += 1;
            }
            if !self.punct(i, ',') {
                break;
            }
            i += 1;
        }
        // Each once. (In either order, which was always taken.)
        let (mut identity, mut behavior) = (false, false);
        while i < end {
            if !identity && self.any(i, &["RESTART", "CONTINUE"]) {
                if !self.kw(i + 1, "IDENTITY") {
                    return Err(self.near(i + 1));
                }
                identity = true;
                i += 2;
            } else if !behavior && self.any(i, &["CASCADE", "RESTRICT"]) {
                behavior = true;
                i += 1;
            } else {
                return Err(self.near(i));
            }
        }
        Ok(())
    }

    fn altered(&self) -> Read {
        let end = self.toks.len();
        if !self.kw(1, "TABLE") {
            return self.altered_object();
        }
        let mut i = self.if_exists(2);
        i += self.kw(i, "ONLY") as usize;
        // What is no name there is refused by who looks the table up.
        let Ok(mut i) = self.name(i, end) else { return Ok(()) };
        i += self.punct(i, '*') as usize;
        let Some(actions) = self.actions(i, end) else { return Ok(()) };
        actions.into_iter().try_for_each(|(from, to)| self.action(from, to))
    }

    /// Where each action of `i..end` begins and ends: at the commas outside
    /// any parentheses. `None` where those do not match.
    fn actions(&self, i: usize, end: usize) -> Option<Vec<(usize, usize)>> {
        let mut actions = Vec::new();
        let (mut from, mut depth) = (i, 0usize);
        for at in i..end {
            match self.toks[at] {
                Tok::Punct('(' | '[') => depth += 1,
                Tok::Punct(')' | ']') if depth == 0 => return None,
                Tok::Punct(')' | ']') => depth -= 1,
                Tok::Punct(',') if depth == 0 => {
                    actions.push((from, at));
                    from = at + 1;
                }
                _ => {}
            }
        }
        actions.push((from, end));
        (depth == 0).then_some(actions)
    }

    /// `ALTER VIEW v …` and its like, of which what every object has is read
    /// here.
    fn altered_object(&self) -> Read {
        let end = self.toks.len();
        let i = if self.kw(1, "MATERIALIZED") && self.kw(2, "VIEW") {
            3
        } else if self.any(1, &["VIEW", "SEQUENCE", "INDEX", "TYPE", "DOMAIN"]) {
            2
        } else {
            return Ok(());
        };
        let Ok(i) = self.name(self.if_exists(i), end) else { return Ok(()) };
        let of_its_own = self.kw(1, "TYPE") && self.any(i + 1, &["VALUE", "ATTRIBUTE"]);
        if self.kw(i, "RENAME") {
            return if of_its_own { Ok(()) } else { self.action(i, end) };
        }
        // (A list of the others is PostgreSQL's too.)
        let Some(actions) = self.actions(i, end) else { return Ok(()) };
        actions.into_iter().try_for_each(|(from, to)| {
            match self.kw(from, "OWNER") || self.any(from, &["SET", "RESET"]) && self.punct(from + 1, '(') {
                true => self.action(from, to),
                false => Ok(()),
            }
        })
    }

    /// One action of an `ALTER TABLE`, the tokens `i..end`.
    fn action(&self, i: usize, end: usize) -> Read {
        // (Its last word may be the first of a phrase.)
        let kw = |at: usize, word: &str| at < end && self.kw(at, word);
        let row_level_security = |at: usize| -> Read {
            for (n, word) in ["ROW", "LEVEL", "SECURITY"].into_iter().enumerate() {
                if !kw(at + n, word) {
                    return Err(self.near(at + n));
                }
            }
            self.ends(at + 3, end)
        };
        if kw(i, "DROP") {
            return self.drop_action(i + 1, end);
        }
        if kw(i, "ADD") {
            return self.add_action(i + 1, end);
        }
        if kw(i, "RENAME") {
            return self.rename_action(i + 1, end);
        }
        if kw(i, "ALTER") {
            return self.alter_action(i + 1, end);
        }
        if kw(i, "VALIDATE") && kw(i + 1, "CONSTRAINT") {
            return self.ends(self.name(i + 2, end)?, end);
        }
        if kw(i, "OWNER") {
            return match kw(i + 1, "TO") {
                true => self.ends(self.name(i + 2, end)?, end),
                false => Err(self.near(i + 1)),
            };
        }
        if kw(i, "ENABLE") || kw(i, "DISABLE") {
            let which = kw(i, "ENABLE") && (kw(i + 1, "ALWAYS") || kw(i + 1, "REPLICA"));
            let at = i + 1 + which as usize;
            return match kw(at, "TRIGGER") || kw(at, "RULE") {
                true => self.ends(self.name(at + 1, end)?, end),
                false => row_level_security(at),
            };
        }
        if kw(i, "FORCE") {
            return row_level_security(i + 1);
        }
        if kw(i, "NO") {
            return match kw(i + 1, "INHERIT") {
                true => self.ends(self.name(i + 2, end)?, end),
                false if kw(i + 1, "FORCE") => row_level_security(i + 2),
                false => Err(self.near(i + 1)),
            };
        }
        if kw(i, "CLUSTER") {
            return match kw(i + 1, "ON") {
                true => self.ends(self.name(i + 2, end)?, end),
                false => Err(self.near(i + 1)),
            };
        }
        if kw(i, "SET") || kw(i, "RESET") {
            if self.punct(i + 1, '(') {
                return self.group(i + 1, end).map_or(Ok(()), |after| self.ends(after, end));
            }
            if kw(i, "RESET") {
                return Err(self.near(i + 1));
            }
            if kw(i + 1, "LOGGED") || kw(i + 1, "UNLOGGED") {
                return self.ends(i + 2, end);
            }
            if kw(i + 1, "SCHEMA") || kw(i + 1, "TABLESPACE") {
                return self.ends(self.name(i + 2, end)?, end);
            }
            if kw(i + 1, "WITHOUT") {
                return match kw(i + 2, "CLUSTER") || kw(i + 2, "OIDS") {
                    true => self.ends(i + 3, end),
                    false => Err(self.near(i + 2)),
                };
            }
        }
        Ok(())
    }

    /// `[COLUMN | CONSTRAINT] [IF EXISTS] c [CASCADE | RESTRICT]`.
    fn drop_action(&self, i: usize, end: usize) -> Read {
        // `DROP PARTITIONS OLDER THAN '…'` (`rql::analytics`), beside a
        // column of that name.
        if self.kw(i, "PARTITIONS") && i + 1 < end && !self.any(i + 1, &["CASCADE", "RESTRICT"]) {
            return Ok(());
        }
        let i = self.if_exists(if self.any(i, &["COLUMN", "CONSTRAINT"]) { i + 1 } else { i });
        if self.punct(i, '[') {
            return Ok(());
        }
        self.behavior(self.name(i, end)?, end)
    }

    /// `TO t`, or `[COLUMN | CONSTRAINT | INDEX] a TO b`.
    fn rename_action(&self, mut i: usize, end: usize) -> Read {
        if !self.kw(i, "TO") {
            // (`RENAME index TO x` is a column's.)
            if self.kw(i, "COLUMN") || self.any(i, &["CONSTRAINT", "INDEX", "KEY"]) && !self.kw(i + 1, "TO") {
                i += 1;
            }
            if self.punct(i, '[') {
                return Ok(());
            }
            i = self.name(i, end)?;
            if i >= end || !self.kw(i, "TO") {
                return Err(self.near(i));
            }
        }
        if self.punct(i + 1, '[') {
            return Ok(());
        }
        self.ends(self.name(i + 1, end)?, end)
    }

    /// `[COLUMN] c` and what is changed of it.
    fn alter_action(&self, i: usize, end: usize) -> Read {
        if self.kw(i, "CONSTRAINT") {
            return Ok(());
        }
        let Ok(i) = self.name(if self.kw(i, "COLUMN") { i + 1 } else { i }, end) else { return Ok(()) };
        if i >= end {
            return Err(self.near(i));
        }
        if self.kw(i, "DROP") {
            if self.kw(i + 1, "NOT") {
                return if self.kw(i + 2, "NULL") { self.ends(i + 3, end) } else { Err(self.near(i + 2)) };
            }
            // `DROP SEARCH` is a `search_text` column's.
            if self.any(i + 1, &["DEFAULT", "SEARCH"]) {
                return self.ends(i + 2, end);
            }
            if self.any(i + 1, &["IDENTITY", "EXPRESSION"]) {
                return self.ends(self.if_exists(i + 2), end);
            }
            return Err(self.near(i + 1));
        }
        if self.kw(i, "TYPE") {
            return self.retyped(i + 1, end);
        }
        if self.any(i, &["SET", "RESET"]) && self.punct(i + 1, '(') {
            return self.group(i + 1, end).map_or(Ok(()), |after| self.ends(after, end));
        }
        if self.kw(i, "SET") {
            if self.kw(i + 1, "DATA") && self.kw(i + 2, "TYPE") {
                return self.retyped(i + 3, end);
            }
            if self.kw(i + 1, "NOT") {
                return if self.kw(i + 2, "NULL") { self.ends(i + 3, end) } else { Err(self.near(i + 2)) };
            }
            if self.kw(i + 1, "STATISTICS") {
                let at = i + 2 + (self.punct(i + 2, '-') || self.punct(i + 2, '+')) as usize;
                return match at < end && (self.toks[at] == Tok::Other || self.kw(at, "DEFAULT")) {
                    true => self.ends(at + 1, end),
                    false => Err(self.near(at)),
                };
            }
            if self.kw(i + 1, "STORAGE") {
                return self.ends(self.name(i + 2, end)?, end);
            }
        }
        Ok(())
    }

    /// The type of a `TYPE …` and its `COLLATE`, up to its `USING`.
    fn retyped(&self, i: usize, end: usize) -> Read {
        let Ok(mut i) = self.name(i, end) else { return Ok(()) };
        while i < end {
            if self.punct(i, '(') || self.punct(i, '[') {
                let Some(after) = self.group(i, end) else { return Ok(()) };
                i = after;
            } else if self.any(i, OF_A_TYPE) {
                i += 1;
            } else if self.kw(i, "COLLATE") {
                i = self.name(i + 1, end)?;
            } else if self.any(i, &["USING", "ENCRYPTED"]) {
                return Ok(());
            } else {
                return Err(self.near(i));
            }
        }
        Ok(())
    }

    /// `[CONSTRAINT k] CHECK (…)` and the other constraints, or a column.
    fn add_action(&self, i: usize, end: usize) -> Read {
        let column = self.kw(i, "COLUMN");
        let mut i = self.if_not_exists(if column { i + 1 } else { i });
        if !column && self.kw(i, "CONSTRAINT") {
            let Ok(after) = self.name(self.if_not_exists(i + 1), end) else { return Ok(()) };
            i = after;
        } else if column || !self.any(i, &["CHECK", "UNIQUE", "PRIMARY", "FOREIGN", "NOT", "EXCLUDE"]) {
            return self.added_column(i, end);
        }
        // Up to the parentheses each of them has.
        let foreign = self.kw(i, "FOREIGN");
        let i = if self.kw(i, "CHECK") {
            i + 1
        } else if self.kw(i, "UNIQUE") {
            self.nulls_distinct(i + 1)
        } else if self.any(i, &["PRIMARY", "FOREIGN"]) && self.kw(i + 1, "KEY") {
            i + 2
        } else {
            return Ok(());
        };
        // (`USING INDEX i` has none.)
        if !self.punct(i, '(') {
            return Ok(());
        }
        let Some(mut i) = self.group(i, end) else { return Ok(()) };
        if foreign {
            if !self.kw(i, "REFERENCES") {
                return Err(self.near(i));
            }
            let Some(after) = self.referenced(i + 1, end)? else { return Ok(()) };
            i = after;
        }
        while i < end {
            // `WHERE …` and `AS INDEX` are how the engine writes an index as
            // the key it is.
            if self.any(i, &["WHERE", "AS"]) {
                return Ok(());
            }
            let Some(after) = self.of_a_constraint(i, end)? else { return Ok(()) };
            i = after;
        }
        Ok(())
    }

    fn nulls_distinct(&self, i: usize) -> usize {
        match self.kw(i, "NULLS") {
            true if self.kw(i + 1, "NOT") && self.kw(i + 2, "DISTINCT") => i + 3,
            true if self.kw(i + 1, "DISTINCT") => i + 2,
            _ => i,
        }
    }

    /// Past `t [(…)]`; `None` where its parentheses are not closed.
    fn referenced(&self, i: usize, end: usize) -> Result<Option<usize>, String> {
        let i = self.name(i, end)?;
        Ok(if self.punct(i, '(') { self.group(i, end) } else { Some(i) })
    }

    /// Past one of the phrases a constraint ends in; `None` where it is left
    /// to its reader.
    fn of_a_constraint(&self, i: usize, end: usize) -> Result<Option<usize>, String> {
        let one_of = |at: usize, words: &[&str]| match at < end && self.any(at, words) {
            true => Ok(Some(at + 1)),
            false => Err(self.near(at)),
        };
        if self.any(i, &["DEFERRABLE", "ENFORCED"]) {
            return Ok(Some(i + 1));
        }
        if self.kw(i, "NOT") {
            return one_of(i + 1, &["DEFERRABLE", "ENFORCED", "VALID"]);
        }
        if self.kw(i, "INITIALLY") {
            return one_of(i + 1, &["DEFERRED", "IMMEDIATE"]);
        }
        if self.kw(i, "NO") {
            return one_of(i + 1, &["INHERIT"]);
        }
        if self.kw(i, "MATCH") {
            return one_of(i + 1, &["FULL", "PARTIAL", "SIMPLE"]);
        }
        if self.kw(i, "ON") {
            one_of(i + 1, &["DELETE", "UPDATE"])?;
            if self.kw(i + 2, "NO") {
                return one_of(i + 3, &["ACTION"]);
            }
            if self.kw(i + 2, "SET") {
                one_of(i + 3, &["NULL", "DEFAULT"])?;
                return Ok(if self.punct(i + 4, '(') { self.group(i + 4, end) } else { Some(i + 4) });
            }
            return one_of(i + 2, &["CASCADE", "RESTRICT"]);
        }
        if self.any(i, &["INCLUDE", "WITH"]) && self.punct(i + 1, '(') {
            return Ok(self.group(i + 1, end));
        }
        if self.kw(i, "USING") {
            return match self.kw(i + 1, "INDEX") && self.kw(i + 2, "TABLESPACE") {
                true => Ok(Some(self.name(i + 3, end)?)),
                false => Ok(None),
            };
        }
        Err(self.near(i))
    }

    fn added_column(&self, i: usize, end: usize) -> Read {
        let Ok(i) = self.name(i, end) else { return Ok(()) };
        // What is no type is told by the reader of types.
        let Ok(mut i) = self.name(i, end) else { return Ok(()) };
        while i < end && !self.any(i, OF_A_COLUMN) {
            if self.punct(i, '(') || self.punct(i, '[') {
                let Some(after) = self.group(i, end) else { return Ok(()) };
                i = after;
            } else if self.any(i, OF_A_TYPE) {
                i += 1;
            } else {
                return Ok(());
            }
        }
        let mut as_written = false;
        while i < end {
            as_written |= self.any(i, &["CHECK", "REFERENCES"]);
            if as_written && self.of_another_dialect(i) {
                return Ok(());
            }
            let next = if self.kw(i, "CONSTRAINT") {
                Some(self.name(self.if_not_exists(i + 1), end)?)
            } else if self.kw(i, "NULL") {
                Some(i + 1)
            } else if self.kw(i, "NOT") && self.kw(i + 1, "NULL") {
                Some(i + 2)
            } else if self.kw(i, "DEFAULT") {
                self.past_default(i + 1, end)
            } else if self.kw(i, "CHECK") && self.punct(i + 1, '(') {
                self.group(i + 1, end)
            } else if self.kw(i, "UNIQUE") {
                Some(self.nulls_distinct(i + 1))
            } else if self.kw(i, "PRIMARY") && self.kw(i + 1, "KEY") {
                Some(i + 2)
            } else if self.kw(i, "REFERENCES") {
                self.referenced(i + 1, end)?
            } else if self.kw(i, "COLLATE") {
                Some(self.name(i + 1, end)?)
            } else if self.kw(i, "STORAGE") {
                Some(self.name(i + 1, end)?)
            } else if self.any(i, &["CHECK", "PRIMARY"]) {
                return Err(self.near(i + 1));
            } else if self.any(i, &["GENERATED", "COMPRESSION", "ENCRYPTED"]) {
                None
            } else {
                self.of_a_constraint(i, end)?
            };
            // (Left to its reader.)
            let Some(next) = next else { return Ok(()) };
            i = next;
        }
        Ok(())
    }

    /// (`NOT FOR REPLICATION` may stand within a `CHECK` too.)
    fn of_another_dialect(&self, i: usize) -> bool {
        let at = i + self.kw(i, "CHECK") as usize;
        self.any(i, OF_ANOTHER_DIALECT)
            || self.kw(at, "NOT") && self.kw(at + 1, "FOR")
            || self.kw(i, "ON") && self.kw(i + 1, "UPDATE") && self.any(i + 2, &["CURRENT_TIMESTAMP", "NOW", "LOCALTIME", "LOCALTIMESTAMP"])
    }

    /// Past the expression of a `DEFAULT`: up to a word that begins something
    /// else said of the column. `None` for one with such words of its own.
    fn past_default(&self, i: usize, end: usize) -> Option<usize> {
        let mut at = i;
        while at < end && (at == i || !self.any(at, OF_A_COLUMN)) {
            // `CASE WHEN a IS NULL …`
            if self.any(at, &["CASE", "IS"]) {
                return None;
            }
            at = if self.punct(at, '(') || self.punct(at, '[') { self.group(at, end)? } else { at + 1 };
        }
        Some(at)
    }
}

#[cfg(test)]
mod tests {
    use super::{dropped_of_only, refusal, refusal_in_text};

    #[test]
    fn a_word_that_belongs_to_nothing_is_named() {
        // (`""` for the end of the statement.)
        for (sql, word) in [
            ("TRUNCATE t,", ""),
            ("TRUNCATE p PARTITION (p1)", "PARTITION"),
            ("truncate p WHERE id = 1", "WHERE"),
            ("TRUNCATE t RESTRICT CASCADE", "CASCADE"),
            ("TRUNCATE t RESTART IDENTITY CONTINUE IDENTITY", "CONTINUE"),
            ("TRUNCATE t RESTART", ""),
            ("DROP TABLE p PARTITION (p1)", "PARTITION"),
            ("DROP TABLE IF EXISTS sec RESTRCT", "RESTRCT"),
            ("DROP TABLE sec CASCADE garbage", "garbage"),
            ("DROP TABLE t FORCE CASCADE", "FORCE"),
            ("DROP INDEX i1 i2", "i2"),
            ("DROP INDEX CONCURRENTLY i1 garbage", "garbage"),
            ("DROP DOMAIN d RESTRICT garbage", "garbage"),
            ("DROP FUNCTION f(int), g garbage", "garbage"),
            ("DROP TRIGGER tg", ""),
            ("DROP TRIGGER tg ON t garbage", "garbage"),
            ("/* a note */ ALTER TABLE t DROP COLUMN v garbage;", "garbage"),
            ("ALTER TABLE t DROP v CASCADE junk", "junk"),
            ("ALTER TABLE t DROP COLUMN a, DROP COLUMN b WHERE id = 1", "WHERE"),
            ("ALTER TABLE t DROP CONSTRAINT cv uq", "uq"),
            ("ALTER TABLE t RENAME a TO b c", "c"),
            ("ALTER TABLE t RENAME TO u garbage", "garbage"),
            ("ALTER TABLE t ALTER a DROP garbage", "garbage"),
            ("ALTER TABLE t ALTER COLUMN a TYPE numeric(3, 1) garbage", "garbage"),
            ("ALTER TABLE t ADD COLUMN a INT NOT NULL garbage", "garbage"),
            ("ALTER TABLE t ADD CHECK (a > 0) AND (b > 0)", "AND"),
            ("ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES u (id) ON DELETE garbage", "garbage"),
            ("ALTER TABLE t ENABLE ROW LEVEL SECURTY", "SECURTY"),
            ("ALTER TABLE t OWNER garbage", "garbage"),
            ("ALTER VIEW v RENAME TO w garbage", "garbage"),
            ("ALTER VIEW v RESET (security_barrier) garbage", "garbage"),
            ("ALTER TABLE t ALTER a TYPE varchar(5) COLLATE \"C\" garbage", "garbage"),
            ("ALTER TABLE t ADD a INT PRIMARY garbage", "garbage"),
            ("ALTER TABLE t ADD a INT CHECK (a > 0) garbage", "garbage"),
            ("ALTER TABLE t ADD a INT NOT NULL AUTO_INCREMENT", "AUTO_INCREMENT"),
            ("ALTER TABLE t ADD a TEXT STORAGE EXTERNAL garbage", "garbage"),
            ("ALTER TABLE t ADD UNIQUE (a) USING INDEX TABLESPACE x garbage", "garbage"),
            ("DROP TABLE a garbage; DROP TABLE b", "garbage"),
            ("DROP TABLE a; DROP TABLE b garbage;", "garbage"),
            ("DROP TABLE U&\"a\" garbage", "garbage"),
            // (No name in Unicode escapes with a space in it.)
            ("DROP TABLE U &\"a\"", "&"),
        ] {
            let message = match word {
                "" => "syntax error at end of input".to_string(),
                word => format!("syntax error at or near \"{word}\""),
            };
            assert_eq!(refusal(sql).as_deref(), Some(message.as_str()), "{sql}");
        }
    }

    /// PostgreSQL's forms, the engine's own, and what is left to its reader.
    #[test]
    fn what_is_right_is_let_through() {
        for sql in [
            "SELECT 1 garbage",
            "DROP TABLE a; SELECT 1 garbage;; DROP TABLE b;",
            "DROP TABLE U&\"d\\0061t\", u&\"d!0061t\" UESCAPE '!' CASCADE",
            "ALTER TABLE t DROP COLUMN U&\"v\" CASCADE",
            "TRUNCATE a, ONLY s.b, \"c d\" * RESTART IDENTITY CASCADE;",
            "TRUNCATE ONLY (t)",
            "DROP TABLE IF EXISTS a, s.\"b c\" CASCADE",
            "DROP TABLE t FORCE",
            "drop table if exists t cascade force;",
            "DROP TABLE force",
            "DROP INDEX CONCURRENTLY IF EXISTS i",
            "DROP INDEX concurrently",
            "DROP INDEX cascade",
            "DROP FUNCTION IF EXISTS f(a int, numeric(3, 1)), g CASCADE",
            "DROP AGGREGATE a (*)",
            "DROP POLICY po ON s.t RESTRICT",
            "DROP SETTLING TABLE IF EXISTS t",
            "DROP OWNED BY r CASCADE",
            "ALTER TABLE IF EXISTS ONLY s.t DROP COLUMN IF EXISTS a CASCADE, DROP b, ADD c INT",
            "ALTER TABLE t DROP PARTITIONS OLDER THAN '3 days'",
            "ALTER TABLE t DROP COLUMN partitions",
            "ALTER TABLE t DROP partitions CASCADE",
            "ALTER TABLE t RENAME index TO key",
            "ALTER TABLE t RENAME CONSTRAINT a TO b",
            "ALTER TABLE t RENAME INDEX a TO b",
            "ALTER TABLE t ADD CONSTRAINT k UNIQUE (a, b) AS INDEX WHERE a > 0",
            "ALTER TABLE t ADD CONSTRAINT k UNIQUE NULLS NOT DISTINCT (a) INCLUDE (b) DEFERRABLE INITIALLY DEFERRED",
            "ALTER TABLE t ADD CONSTRAINT k PRIMARY KEY USING INDEX i",
            "ALTER TABLE t ADD CONSTRAINT IF NOT EXISTS k CHECK (a > 0) NO INHERIT NOT VALID",
            "ALTER TABLE t ADD FOREIGN KEY (a, b) REFERENCES s.u (a, b) MATCH FULL ON DELETE SET NULL (b) ON UPDATE NO ACTION NOT ENFORCED",
            "ALTER TABLE t ADD COLUMN IF NOT EXISTS a TIMESTAMP(3) WITHOUT TIME ZONE DEFAULT now() - interval '1 day' NOT NULL",
            "ALTER TABLE t ADD a INT[] DEFAULT ARRAY[1, 2]::int[] CONSTRAINT c CHECK (a IS NOT NULL) UNIQUE",
            "ALTER TABLE t ADD a INT DEFAULT CASE WHEN 1 IS NULL THEN 1 ELSE 2 END",
            "ALTER TABLE t ADD a INT GENERATED ALWAYS AS (b + 1) STORED",
            "ALTER TABLE t ADD a TEXT NOT NULL ENCRYPTED WITH VAULT v KEY 'k'",
            "ALTER TABLE t ADD a INT REFERENCES u ON DELETE CASCADE DEFERRABLE",
            "ALTER TABLE t ALTER a TYPE national character varying(5) COLLATE \"C\" USING a::text",
            "ALTER TABLE t ALTER COLUMN a TYPE search_text",
            "ALTER TABLE t ALTER COLUMN a DROP SEARCH",
            "ALTER TABLE t ALTER a DROP EXPRESSION IF EXISTS",
            "ALTER TABLE t ALTER a SET STATISTICS -1",
            "ALTER TABLE t ALTER a SET STATISTICS +100",
            "ALTER TABLE t ADD a TEXT STORAGE EXTERNAL COMPRESSION pglz NOT NULL",
            "ALTER TABLE t ADD UNIQUE (a) USING INDEX TABLESPACE x DEFERRABLE",
            "ALTER MATERIALIZED VIEW v SET (fillfactor = 50), CLUSTER ON i",
            // As the MySQL and SQL Server translators pass them on.
            "ALTER TABLE t ADD COLUMN a integer NOT NULL CHECK (a > 0) COMMENT 'x'",
            "ALTER TABLE t ADD COLUMN a timestamp CHECK (a > b) ON UPDATE CURRENT_TIMESTAMP",
            "ALTER TABLE t ADD COLUMN a integer CHECK (a > 0) UNIQUE KEY",
            "ALTER TABLE t ADD COLUMN a integer REFERENCES u (id) NOT FOR REPLICATION",
            "ALTER TABLE t ADD COLUMN a integer CHECK NOT FOR REPLICATION (a > 0)",
            "ALTER TABLE t ADD COLUMN a integer CHECK (a > 0) PRIMARY KEY NONCLUSTERED",
            "ALTER VIEW v OWNER TO x, SET (security_barrier)",
            "ALTER TABLE t ALTER a SET (n_distinct = 5)",
            "ALTER TABLE t SET (json_storage = inline), RESET (fillfactor)",
            "ALTER TABLE t PARTITION BY HASH (id) PARTITIONS 4",
            "ALTER TABLE t ATTACH PARTITION p1 FOR VALUES FROM (0) TO (10)",
            "ALTER TABLE t ENABLE ALWAYS TRIGGER tg, DISABLE TRIGGER ALL",
            "ALTER TABLE t NO FORCE ROW LEVEL SECURITY",
            "ALTER TABLE t OWNER TO CURRENT_USER",
            "ALTER TYPE e RENAME VALUE 'a' TO 'b'",
            "ALTER TYPE e ADD VALUE IF NOT EXISTS 'c' BEFORE 'b'",
            "ALTER DOMAIN d SET DEFAULT 5",
            "ALTER SEQUENCE s OWNER TO r",
            "ALTER SEQUENCE s RESTART WITH 5 INCREMENT BY 2",
        ] {
            assert_eq!(refusal(sql), None, "{sql}");
        }
    }

    #[test]
    fn each_statement_of_a_text_is_read() {
        let near = Some("syntax error at or near \"garbage\"".to_string());
        for sql in ["TRUNCATE p garbage", ";TRUNCATE p garbage", "SELECT 1; drop table p garbage", "/* a */ SELECT 1;\nALTER TABLE p DROP v garbage;;"] {
            assert_eq!(refusal_in_text(sql), near, "{sql}");
        }
        for sql in ["SELECT 1; DROP TABLE p;", "INSERT INTO t VALUES ('a; drop table p garbage')", "SELECT E'it\\'s; drop table p garbage'", ";;", ""] {
            assert_eq!(refusal_in_text(sql), None, "{sql}");
        }
    }

    #[test]
    fn the_columns_only_loses() {
        let of = |sql: &str| dropped_of_only(sql).join(" ");
        assert_eq!(of("ALTER TABLE ONLY s.p DROP COLUMN IF EXISTS v CASCADE, DROP \"a b\", ADD z INT, DROP CONSTRAINT k"), "v a b");
        assert_eq!(of("/* x */ alter table if exists only p drop v;"), "v");
        assert_eq!(of("ALTER TABLE p DROP COLUMN v"), "");
        assert_eq!(of("ALTER TABLE ONLY p DROP"), "");
    }
}
