//! `x IN (1) = true`, `b = x BETWEEN 1 AND 3`, `b IS NULL = false`: a test
//! beside a comparison, put in parentheses of its own. `IN`, `BETWEEN`,
//! `LIKE` and `SIMILAR TO` bind closer than `=` does, and the readers of an
//! expression cut it at the first of either they find.

use std::ops::Range;

use crate::core::rql::lock_set::{Tok, tokens_spanned};
use crate::core::sql_scan::{is_identifier_byte, put_in};

/// Brackets deeper than this are left as they are.
const MAX_DEPTH: usize = 60;

/// `sql` with each such test in parentheses; `None` when it has none.
///
/// MySQL reads all of these from the left, and SQL Server compares no test.
pub(crate) fn rewrite(sql: &str) -> Option<String> {
    if crate::core::statement_clock::front_end() || !may_hold_one(sql) {
        return None;
    }
    let edits = read(sql)?.edits;
    (!edits.is_empty()).then(|| put_in(sql, edits))
}

/// Whether a test is compared with something in `sql`, as `x IN (1) = 1` or
/// `(x = 1) = 1`.
pub(crate) fn compares_a_test(sql: &str) -> bool {
    (may_hold_one(sql) || beside_a_group(sql)) && read(sql).is_some_and(|read| read.compared || !read.edits.is_empty())
}

/// The cheap test before the tokens are read: a comparison, and the word of a
/// test, whole (`INTO` and `like_count` are none).
fn may_hold_one(sql: &str) -> bool {
    const WORDS: [&[u8]; 6] = [b"in", b"is", b"between", b"like", b"ilike", b"similar"];
    let mut words = sql.as_bytes().split(|b| !is_identifier_byte(*b));
    sql.contains(['=', '<', '>']) && words.any(|word| WORDS.iter().any(|w| w.eq_ignore_ascii_case(word)))
}

/// Whether a comparison stands beside a bracket.
fn beside_a_group(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let compares = |b: Option<u8>| matches!(b, Some(b'=' | b'<' | b'>' | b'!'));
    let next = |at: usize| bytes[at..].iter().copied().find(|b| !b.is_ascii_whitespace());
    let last = |at: usize| bytes[..at].iter().rev().copied().find(|b| !b.is_ascii_whitespace());
    memchr::memchr2_iter(b'(', b')', bytes).any(|at| if bytes[at] == b')' { compares(next(at + 1)) } else { compares(last(at)) })
}

fn read(sql: &str) -> Option<Reader<'_>> {
    let (toks, spans) = tokens_spanned(sql);
    let mut close = vec![usize::MAX; toks.len()];
    let mut open = Vec::new();
    for (i, tok) in toks.iter().enumerate() {
        match tok {
            Tok::Punct('(' | '[') => open.push(i),
            Tok::Punct(')' | ']') => close[open.pop()?] = i,
            _ => {}
        }
    }
    if !open.is_empty() {
        return None;
    }
    let all = toks.len();
    let mut reader = Reader { toks, spans, close, edits: Vec::new(), compared: false };
    reader.level(0, all, 0)?;
    Some(reader)
}

/// One operand of a comparison as it is read.
#[derive(Clone, Copy)]
struct Operand {
    start: usize,
    /// Where the word of its test stands.
    test: Option<usize>,
    /// The bounds of a window's frame, which are no test.
    frame: bool,
    /// It opens with a bracket that holds a condition.
    condition: bool,
}

impl Operand {
    fn at(start: usize) -> Self {
        Operand { start, test: None, frame: false, condition: false }
    }
}

struct Reader<'a> {
    toks: Vec<Tok<'a>>,
    spans: Vec<Range<usize>>,
    /// The token closing the bracket each token opens.
    close: Vec<usize>,
    edits: Vec<(Range<usize>, String)>,
    compared: bool,
}

/// Words a condition ends at, or that hold one apart from the next.
fn is_boundary(word: &str) -> bool {
    matches!(
        word,
        "and" | "or" | "not" | "is" | "isnull" | "notnull" | "where" | "on" | "having" | "when" | "then" | "else" | "end" | "select"
            | "distinct" | "from" | "set" | "by" | "group" | "order" | "returning" | "as" | "asc" | "desc" | "nulls" | "using"
            | "values" | "join" | "left" | "right" | "full" | "inner" | "cross" | "natural" | "limit" | "offset" | "fetch" | "for"
            | "window" | "union" | "intersect" | "except" | "all" | "with" | "do" | "check" | "constraint" | "default"
    )
}

fn is_test(word: &str) -> bool {
    matches!(word, "in" | "between" | "like" | "ilike" | "similar")
}

fn is_comparison(op: &str) -> bool {
    matches!(op, "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=")
}

impl Reader<'_> {
    /// The unquoted, unqualified word at `i`, lowercased.
    fn word(&self, i: usize) -> Option<String> {
        match self.toks.get(i) {
            Some(Tok::Word { text, quoted: false }) if i == 0 || self.toks[i - 1] != Tok::Punct('.') => Some(text.to_ascii_lowercase()),
            _ => None,
        }
    }

    fn is(&self, i: usize, word: &str) -> bool {
        matches!(self.toks.get(i), Some(Tok::Word { text, quoted: false }) if text.eq_ignore_ascii_case(word))
    }

    /// The operator at `i`, as PostgreSQL's lexer cuts it, and what follows.
    fn operator(&self, i: usize, hi: usize) -> (String, usize) {
        const CHARACTERS: &str = "+-*/<>=~!@#%^&|`?";
        let Some(Tok::Punct(first)) = self.toks.get(i) else { return (String::new(), i + 1) };
        let mut op = first.to_string();
        let mut next = i + 1;
        if CHARACTERS.contains(*first) {
            while next < hi && self.spans[next].start == self.spans[next - 1].end {
                match self.toks[next] {
                    Tok::Punct(c) if CHARACTERS.contains(c) => op.push(c),
                    _ => break,
                }
                next += 1;
            }
            while op.len() > 1 && op.ends_with(['+', '-']) && !op.contains(['~', '!', '@', '#', '%', '^', '&', '|', '`', '?']) {
                op.pop();
                next -= 1;
            }
        }
        (op, next)
    }

    /// Where the `CASE` at `i` ends.
    fn case_end(&self, i: usize, hi: usize) -> Option<usize> {
        let mut nested = 0;
        let mut at = i + 1;
        while at < hi {
            match self.word(at).as_deref() {
                Some("case") => nested += 1,
                Some("end") if nested == 0 => return Some(at),
                Some("end") => nested -= 1,
                _ => {}
            }
            at = if self.close[at] == usize::MAX { at + 1 } else { self.close[at] + 1 };
        }
        None
    }

    fn wrap(&mut self, lo: usize, hi: usize) {
        let (from, to) = (self.spans[lo].start, self.spans[hi - 1].end);
        self.edits.push((from..from, "(".to_string()));
        self.edits.push((to..to, ")".to_string()));
    }

    /// Where the operand `lo..hi` ends without the bare name after it, which
    /// a `RETURNING` may give (`b = x IN (1) ok`).
    fn without_name(&self, lo: usize, hi: usize) -> usize {
        let last = match &self.toks[hi - 1] {
            Tok::Word { quoted: true, .. } => String::new(),
            Tok::Word { text, .. } => text.to_ascii_lowercase(),
            _ => return hi,
        };
        let part = ["zone", "precision", "varying", "end", "year", "month", "day", "hour", "minute", "second"].contains(&last.as_str());
        let after_value = hi >= lo + 2
            && match &self.toks[hi - 2] {
                Tok::Other | Tok::Punct(')' | ']') => true,
                Tok::Word { text, quoted } => {
                    *quoted || !["in", "between", "symmetric", "asymmetric", "and", "like", "ilike", "to", "escape", "collate", "zone", "not"]
                        .iter()
                        .any(|w| text.eq_ignore_ascii_case(w))
                }
                _ => false,
            };
        if after_value && !part { hi - 1 } else { hi }
    }

    /// Puts the test an operand that ends at `end` makes in parentheses, and
    /// what it tests where that is computed. `last`: a name may follow it.
    fn separate(&mut self, operand: Operand, end: usize, last: bool) {
        let Some(test) = operand.test.filter(|_| !operand.frame) else {
            self.compared |= operand.condition;
            return;
        };
        let tested = if test > 0 && self.is(test - 1, "not") { test - 1 } else { test };
        // A word that is no test here: `x = in`.
        if tested <= operand.start || test + 1 >= end {
            return;
        }
        let end = if last { self.without_name(operand.start, end) } else { end };
        let computed = (operand.start..tested).any(|i| matches!(self.toks[i], Tok::Punct('+' | '-' | '*' | '/' | '%' | '|' | '&' | '^' | '#')));
        self.wrap(operand.start, end);
        if computed && tested > operand.start + 1 {
            self.wrap(operand.start, tested);
        }
    }

    /// Reads `lo..hi`, inside one bracket, and says whether it is a
    /// condition. `None` when it is nothing this reads.
    fn level(&mut self, lo: usize, hi: usize, depth: usize) -> Option<bool> {
        if depth > MAX_DEPTH {
            return None;
        }
        let mut condition = false;
        // The left operand of the comparison, with where it ends.
        let mut left: Option<(Operand, usize)> = None;
        let mut operand = Operand::at(lo);
        // The `AND` of a `BETWEEN` is still to come.
        let mut between = false;
        // Two comparisons in one condition, which is an error.
        let mut twice = false;
        // In a `SET` list, where the first `=` assigns.
        let (mut set_list, mut assigns) = (false, false);
        let mut i = lo;
        loop {
            let word = if i < hi { self.word(i) } else { None };
            let ends = i >= hi
                || matches!(self.toks[i], Tok::Punct(',' | ';'))
                || word.as_deref().is_some_and(|w| match w {
                    "and" if between => false,
                    "not" => !self.word(i + 1).is_some_and(|next| is_test(&next)),
                    "left" | "right" => self.toks.get(i + 1) != Some(&Tok::Punct('(')),
                    "all" => self.toks.get(i + 1) != Some(&Tok::Punct('(')),
                    "group" => i == lo || !self.is(i - 1, "within"),
                    "with" => !self.is(i + 1, "time"),
                    w => is_boundary(w),
                });
            // `b IS NOT NULL = …`: what is before the `=` is the test.
            if word.as_deref() == Some("is") && !twice {
                let start = left.map_or(operand.start, |(first, _)| first.start);
                let value = if self.is(i + 1, "not") { i + 2 } else { i + 1 };
                let tested = value < hi && matches!(self.word(value).as_deref(), Some("null" | "true" | "false" | "unknown"));
                if tested && start < i && value + 1 < hi {
                    let (op, next) = self.operator(value + 1, hi);
                    if is_comparison(&op) {
                        if let Some((first, end)) = left.take() {
                            self.separate(first, end, false);
                            self.separate(operand, i, false);
                        }
                        self.wrap(start, value + 1);
                        condition = true;
                        left = Some((Operand::at(start), value + 1));
                        operand = Operand::at(next);
                        between = false;
                        i = next;
                        continue;
                    }
                }
            }
            if ends {
                if let Some((first, end)) = left.take()
                    && !twice
                    && operand.start < i
                {
                    self.separate(first, end, false);
                    self.separate(operand, i, true);
                }
                if i >= hi {
                    return Some(condition || operand.condition);
                }
                (between, twice) = (false, false);
                match word.as_deref() {
                    None => assigns = set_list,
                    Some("set") => (set_list, assigns) = (true, true),
                    Some("where" | "from" | "returning" | "when" | "select") => (set_list, assigns) = (false, false),
                    Some("and" | "or" | "not" | "is" | "isnull" | "notnull") => condition = true,
                    _ => {}
                }
                i += 1;
                // `DISTINCT ON (a) b`: the list is no part of `b`.
                if word.as_deref() == Some("on")
                    && i >= lo + 2
                    && self.is(i - 2, "distinct")
                    && let Some(end) = self.close.get(i).filter(|end| **end != usize::MAX).copied()
                {
                    self.level(i + 1, end, depth + 1)?;
                    i = end + 1;
                }
                operand = Operand::at(i);
                continue;
            }
            if self.close[i] != usize::MAX {
                let end = self.close[i];
                let holds = self.level(i + 1, end, depth + 1)?;
                let query = ["select", "with", "values"].iter().any(|w| self.is(i + 1, w));
                operand.condition = operand.start == i && holds && !query;
                i = end + 1;
                // More than the bracket: `(a = 1)::int`.
                operand.condition &= i >= hi || !matches!(self.toks[i], Tok::Punct(':'));
                continue;
            }
            match word.as_deref() {
                Some("case") => {
                    let end = self.case_end(i, hi)?;
                    self.level(i + 1, end, depth + 1)?;
                    i = end + 1;
                    continue;
                }
                Some("and") => between = false,
                Some("not") => {}
                Some(w) if is_test(w) => {
                    condition = true;
                    between = w == "between";
                    operand.test = operand.test.or(Some(i));
                }
                Some("preceding" | "following" | "unbounded") => operand.frame = true,
                Some("current") if self.is(i + 1, "row") => operand.frame = true,
                None if matches!(self.toks[i], Tok::Punct(_)) => {
                    let (op, next) = self.operator(i, hi);
                    if is_comparison(&op) {
                        if assigns {
                            assigns = false;
                        } else {
                            condition = true;
                            twice |= between || left.is_some();
                            left = left.or(Some((operand, i)));
                        }
                        operand = Operand::at(next);
                    }
                    i = next;
                    continue;
                }
                _ => {}
            }
            i += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{compares_a_test, rewrite};

    #[test]
    fn a_test_beside_a_comparison_has_its_parentheses() {
        for (sql, expected) in [
            ("SELECT id IN (1) = true, id NOT IN (1, 2) = b FROM t", "SELECT (id IN (1)) = true, (id NOT IN (1, 2)) = b FROM t"),
            ("SELECT id BETWEEN 1 AND 2 + 1 = b AS k FROM t", "SELECT (id BETWEEN 1 AND 2 + 1) = b AS k FROM t"),
            ("SELECT s::text NOT LIKE 'q!%' ESCAPE '!' = b FROM t", "SELECT (s::text NOT LIKE 'q!%' ESCAPE '!') = b FROM t"),
            (
                "SELECT 1 FROM t WHERE id IS DISTINCT FROM 2 AND b = id IN (1, 2) AND 1 = id",
                "SELECT 1 FROM t WHERE id IS DISTINCT FROM 2 AND b = (id IN (1, 2)) AND 1 = id",
            ),
            ("SELECT 1 FROM t WHERE id + 1 IN (2) = true", "SELECT 1 FROM t WHERE ((id + 1) IN (2)) = true"),
            ("SELECT 1 FROM t WHERE b = id BETWEEN 1 AND 2 AND id = 1", "SELECT 1 FROM t WHERE b = (id BETWEEN 1 AND 2) AND id = 1"),
            ("SELECT 1 FROM t WHERE id IN (1) <> id IN (2)", "SELECT 1 FROM t WHERE (id IN (1)) <> (id IN (2))"),
            ("SELECT b IS NULL = false, b IS NOT NULL = b FROM t", "SELECT (b IS NULL) = false, (b IS NOT NULL) = b FROM t"),
            ("UPDATE t SET b = id IN (1) = true, c = 2 WHERE id IN (1) = b", "UPDATE t SET b = (id IN (1)) = true, c = 2 WHERE (id IN (1)) = b"),
            ("SELECT CASE WHEN id IN (1) = b THEN 1 END FROM t", "SELECT CASE WHEN (id IN (1)) = b THEN 1 END FROM t"),
            ("SELECT CASE id WHEN 1 THEN 2 END IN (2) = b FROM t", "SELECT (CASE id WHEN 1 THEN 2 END IN (2)) = b FROM t"),
            ("SELECT (id IN (1) = b) FROM t a JOIN u ON a.id IN (1) = u.b LEFT JOIN v ON true", "SELECT ((id IN (1)) = b) FROM t a JOIN u ON (a.id IN (1)) = u.b LEFT JOIN v ON true"),
            ("DELETE FROM t RETURNING b = id IN (1) ok", "DELETE FROM t RETURNING b = (id IN (1)) ok"),
            ("SELECT DISTINCT ON (b) id IN (1) = b FROM t", "SELECT DISTINCT ON (b) (id IN (1)) = b FROM t"),
        ] {
            assert_eq!(rewrite(sql).as_deref(), Some(expected), "{sql}");
            assert_eq!(rewrite(expected), None, "{expected}");
        }
    }

    #[test]
    fn what_no_test_stands_beside_is_left_alone() {
        for sql in [
            "SELECT id FROM t WHERE id IN (1, 2) AND b = true",
            "SELECT id FROM t WHERE b = true AND id BETWEEN 1 AND 2 AND s LIKE 'a' OR id = 1",
            "UPDATE t SET b = id IN (1), c = id BETWEEN 1 AND 2 WHERE id = 1",
            "SELECT sum(n) OVER (ORDER BY id = 1 ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
            "SELECT 'x IN (1) = true' FROM t WHERE id IS NULL AND id = 1",
            "SELECT id IN (SELECT id FROM u WHERE k = 1) FROM t",
            "SELECT t.like = 1 FROM t",
            "in (1) = true",
            "INSERT INTO t (like_count, note) VALUES (1, 'a = b')",
        ] {
            assert_eq!(rewrite(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_compared_condition_is_seen() {
        for sql in ["SELECT id IN (1) = 1", "SELECT (id = 1) = 1", "SELECT 1 = (a AND b)", "SELECT 1 WHERE (NOT a) <> 1"] {
            assert!(compares_a_test(sql), "{sql}");
        }
        for sql in ["SELECT (id + 1) = 1", "SELECT f(id = 1) = 1", "SELECT (id = 1)::int = 1", "SELECT 1 = (SELECT 1 WHERE a = b)"] {
            assert!(!compares_a_test(sql), "{sql}");
        }
    }
}
