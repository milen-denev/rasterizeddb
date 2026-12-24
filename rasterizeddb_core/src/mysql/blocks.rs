//! Which table a column of a statement is of, by the SELECT it stands in.
//!
//! Asked where a wrong table would change an answer: a name is looked for in
//! its own SELECT and then in those around it, and is of no table when one of
//! them reads a relation whose columns are not known here (a derived table, a
//! view, a `WITH` query) that may have it.

use super::lex::{Tok, Token, matching_paren};

/// A SELECT, UPDATE or DELETE of a statement.
#[derive(Default)]
struct Block {
    /// The block around it and the token where it stands there.
    outer: Option<(usize, usize)>,
    /// What it reads, by label; `None` for one whose columns are not known.
    relations: Vec<(String, Option<String>)>,
    /// The names its select list gives, which the clauses from `named_from`
    /// on (GROUP BY, HAVING, ORDER BY) may mean.
    names: Vec<String>,
    named_from: Option<usize>,
}

pub(super) struct Blocks {
    blocks: Vec<Block>,
    /// The block of each token.
    of: Vec<usize>,
}

/// An open parenthesis, or the statement itself.
struct Frame {
    block: usize,
    outer: Option<(usize, usize)>,
    /// A query's clauses stand here, not the terms of an expression.
    query: bool,
    /// `FROM (a JOIN b)`: relations in parentheses.
    joined: bool,
    /// Within a FROM clause, where a comma or a JOIN starts a relation.
    from: bool,
    /// A relation comes next.
    expected: bool,
    /// Within a select list.
    list: bool,
}

fn is_one(t: &Token, words: &[&str]) -> bool {
    words.iter().any(|w| t.is_word(w))
}

/// The names a statement's `WITH` gives its queries, in lower case.
fn with_names(tokens: &[Token]) -> Vec<String> {
    if !tokens.iter().any(|t| t.is_word("WITH")) {
        return Vec::new();
    }
    let mut open = Vec::new();
    let mut out = Vec::new();
    for (i, t) in tokens.iter().enumerate() {
        // Before `AS`: the name, or its columns' list.
        let mut last = i.checked_sub(1);
        if t.is_op("(") {
            open.push(i);
        } else if t.is_op(")") {
            last = open.pop();
            if !tokens.get(i + 1).is_some_and(|n| n.is_word("AS")) {
                continue;
            }
            last = last.and_then(|l: usize| l.checked_sub(1));
        } else if !t.is_word("AS") {
            continue;
        }
        let query = if t.is_word("AS") { i + 1 } else { i + 2 };
        if tokens.get(query).is_some_and(|q| q.is_op("("))
            && let Some(name) = last.and_then(|l| tokens[l].ident())
        {
            out.push(name.to_lowercase());
        }
    }
    out
}

impl Blocks {
    /// `known`: whether a table's name (in lower case) is of one whose
    /// columns can be asked for.
    pub(super) fn read(tokens: &[Token], known: &dyn Fn(&str) -> bool) -> Blocks {
        let with = with_names(tokens);
        let mut blocks = vec![Block::default()];
        let mut of = Vec::with_capacity(tokens.len());
        let mut frames =
            vec![Frame { block: 0, outer: None, query: true, joined: false, from: false, expected: false, list: false }];
        for (i, t) in tokens.iter().enumerate() {
            let top = frames.len() - 1;
            let f = &mut frames[top];
            of.push(f.block);
            let before = i.checked_sub(1).map(|b| &tokens[b]);
            let after = |word: &str| before.is_some_and(|b| b.is_word(word));
            if t.is_op("(") {
                let first = tokens[i..].iter().find(|n| !n.is_op("("));
                let query = first.is_some_and(|n| is_one(n, &["SELECT", "WITH", "VALUES", "TABLE"]));
                let expected = std::mem::take(&mut f.expected);
                if expected && query {
                    let label = matching_paren(tokens, i).map(|close| label_at(tokens, close + 1)).unwrap_or_default();
                    blocks[f.block].relations.push((label, None));
                }
                let block = f.block;
                let joined = expected && !query;
                let outer = query.then_some((block, i));
                frames.push(Frame { block, outer, query, joined, from: joined, expected: joined, list: false });
                continue;
            }
            if t.is_op(")") {
                if frames.len() > 1 {
                    frames.pop();
                }
                continue;
            }
            if f.expected {
                if is_one(t, &["LATERAL", "LOW_PRIORITY", "IGNORE", "ONLY"]) {
                    continue;
                }
                f.expected = false;
                let next = tokens.get(i + 1);
                let relation = match t.ident() {
                    // Another database's, or a function's rows.
                    Some(_) if next.is_some_and(|n| n.is_op(".")) => (label_at(tokens, i + 3), None),
                    Some(_) if next.is_some_and(|n| n.is_op("(")) => {
                        (matching_paren(tokens, i + 1).map(|close| label_at(tokens, close + 1)).unwrap_or_default(), None)
                    }
                    Some(name) => {
                        let name = name.to_lowercase();
                        let label = Some(label_at(tokens, i + 1)).filter(|l| !l.is_empty()).unwrap_or_else(|| name.clone());
                        (label, (!with.contains(&name) && known(&name)).then_some(name))
                    }
                    None => (String::new(), None),
                };
                blocks[f.block].relations.push(relation);
                continue;
            }
            if f.from && (t.is_op(",") || t.is_word("JOIN") || t.is_word("STRAIGHT_JOIN")) {
                f.expected = true;
                continue;
            }
            if !f.query {
                continue;
            }
            // A new block in the place of the one before it.
            let mut begins = |f: &mut Frame, blocks: &mut Vec<Block>| {
                blocks.push(Block { outer: f.outer, ..Block::default() });
                f.block = blocks.len() - 1;
                *of.last_mut().expect("pushed above") = f.block;
                (f.from, f.expected, f.list) = (false, false, false);
            };
            if t.is_word("SELECT") {
                begins(f, &mut blocks);
                f.list = true;
            } else if t.is_word("DELETE") {
                begins(f, &mut blocks);
            } else if t.is_word("UPDATE") && !after("FOR") {
                begins(f, &mut blocks);
                if after("KEY") {
                    // `ON DUPLICATE KEY UPDATE`: the row there, and what the
                    // INSERT reads.
                    blocks[f.block].relations.push((String::new(), None));
                } else {
                    (f.from, f.expected) = (true, true);
                }
            } else if t.is_word("FROM") || (t.is_word("USING") && !f.from && !tokens.get(i + 1).is_some_and(|n| n.is_op("("))) {
                (f.from, f.expected, f.list) = (true, true, false);
            } else if is_one(
                t,
                &["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "UNION", "EXCEPT", "INTERSECT", "FOR", "WINDOW", "INTO", "SET", "VALUES", "LOCK", "PROCEDURE"],
            ) {
                (f.from, f.list) = (false, false);
                if is_one(t, &["GROUP", "HAVING", "ORDER"]) {
                    blocks[f.block].named_from.get_or_insert(i);
                }
            } else if f.list && i > 0 {
                let ends = tokens.get(i + 1).is_none_or(|n| n.is_op(",") || n.is_op(")") || is_one(n, &["FROM", "INTO", "WHERE", "HAVING", "ORDER", "LIMIT", "UNION"]));
                let starts = before.is_some_and(|b| matches!(&b.tok, Tok::Op(o) if o != ")") || is_one(b, &["SELECT", "DISTINCT", "DISTINCTROW", "ALL"]));
                if after("AS") || (ends && !starts) {
                    let name = match &t.tok {
                        Tok::Str(s) => String::from_utf8_lossy(s).to_lowercase(),
                        _ => t.ident().unwrap_or_default().to_lowercase(),
                    };
                    blocks[f.block].names.push(name);
                }
            }
        }
        Blocks { blocks, of }
    }

    /// The table that the column `name` written at the token `at` is of.
    /// `has`: whether a table has the column.
    pub(super) fn table_of(&self, at: usize, label: Option<&str>, name: &str, has: &dyn Fn(&str, &str) -> bool) -> Option<&str> {
        let mut place = Some((*self.of.get(at)?, at));
        while let Some((block, at)) = place {
            let block = &self.blocks[block];
            if let Some(label) = label {
                if let Some((_, table)) = block.relations.iter().find(|(l, _)| l.eq_ignore_ascii_case(label)) {
                    return table.as_deref().filter(|t| has(t, name));
                }
            } else {
                let named = block.named_from.is_some_and(|from| at > from) && block.names.iter().any(|n| n.eq_ignore_ascii_case(name));
                if named || block.relations.iter().any(|(_, table)| table.is_none()) {
                    return None;
                }
                let mut tables = block.relations.iter().filter_map(|(_, table)| table.as_deref()).filter(|t| has(t, name));
                if let Some(table) = tables.next() {
                    return tables.next().is_none().then_some(table);
                }
            }
            place = block.outer;
        }
        None
    }
}

/// The label a relation is given at `at`, `[AS] x`; empty for none.
fn label_at(tokens: &[Token], at: usize) -> String {
    let at = if tokens.get(at).is_some_and(|t| t.is_word("AS")) { at + 1 } else { at };
    let Some(t) = tokens.get(at) else { return String::new() };
    let clause = [
        "WHERE", "ON", "JOIN", "LEFT", "RIGHT", "INNER", "OUTER", "CROSS", "SET", "GROUP", "ORDER", "LIMIT", "USING", "STRAIGHT_JOIN",
        "NATURAL", "HAVING", "UNION", "EXCEPT", "INTERSECT", "FOR", "WINDOW", "USE", "IGNORE", "FORCE", "PARTITION", "LOCK", "INTO",
    ];
    if is_one(t, &clause) { String::new() } else { t.ident().unwrap_or_default().to_lowercase() }
}

/// For each token, whether it is the `=` of an assignment: `SET n = 'a'`,
/// `ON DUPLICATE KEY UPDATE n = 'a'`, whichever word the statement starts
/// with.
pub(super) fn assignments(tokens: &[Token]) -> Vec<bool> {
    let mut out = vec![false; tokens.len()];
    let (mut depth, mut assigns, mut awaited) = (0i32, false, false);
    for (i, t) in tokens.iter().enumerate() {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth != 0 {
            continue;
        } else if t.is_word("SET") || (t.is_word("UPDATE") && i > 0 && tokens[i - 1].is_word("KEY")) {
            (assigns, awaited) = (true, true);
        } else if t.is_op(";") || is_one(t, &["WHERE", "ORDER", "LIMIT", "SELECT", "FROM"]) {
            (assigns, awaited) = (false, false);
        } else if t.is_op(",") {
            awaited = assigns;
        } else if awaited && (t.is_op("=") || t.is_op(":=")) {
            out[i] = true;
            awaited = false;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens(sql: &str) -> Vec<Token> {
        super::super::lex::lex(sql.as_bytes(), Default::default()).unwrap()
    }

    /// The table of the last `mark` in `sql`, or of `label.mark`. Known are
    /// `t` and `u`; both have `id`, only `u` has `code`.
    fn table(sql: &str, label: Option<&str>, mark: &str) -> Option<String> {
        let tokens = tokens(sql);
        let at = tokens.iter().rposition(|t| t.is_word(mark)).unwrap();
        let blocks = Blocks::read(&tokens, &|name| name == "t" || name == "u");
        let has = |table: &str, column: &str| column == "id" || (table == "u" && column == "code") || (table == "t" && column == "status");
        blocks.table_of(at, label, mark, &has).map(str::to_string)
    }

    #[test]
    fn a_column_is_of_a_table_its_own_select_reads() {
        for (sql, of) in [
            ("SELECT 1 FROM t WHERE id", Some("t")),
            ("SELECT id", None),
            ("SELECT 1 FROM t, u WHERE id", None),
            ("SELECT 1 FROM t, u WHERE code", Some("u")),
            ("SELECT 1 FROM t JOIN u ON t.x = u.x, v WHERE code", None),
            ("SELECT 1 FROM t USE INDEX (a, b) WHERE id", Some("t")),
            ("SELECT 1 FROM (t JOIN u ON 1) WHERE code", Some("u")),
            ("SELECT 1 FROM (t, v) WHERE id", None),
            ("SELECT EXTRACT(YEAR FROM d) FROM t WHERE id", Some("t")),
            ("SELECT 1 FROM app2.t WHERE id", None),
            ("SELECT 1 FROM t STRAIGHT_JOIN v WHERE id", None),
            ("SELECT STRAIGHT_JOIN 1 FROM t WHERE id", Some("t")),
            // Not known, or known in another SELECT alone.
            ("SELECT * FROM (SELECT name AS id FROM t) x WHERE id", None),
            ("SELECT * FROM (SELECT name AS id FROM t) x, u WHERE code", None),
            ("SELECT * FROM v WHERE x IN (SELECT id FROM t) AND id", None),
            ("SELECT * FROM t WHERE x IN (SELECT 1 FROM v) AND id", Some("t")),
            ("SELECT * FROM v WHERE x IN (SELECT 1 FROM t WHERE id)", Some("t")),
            ("SELECT * FROM t UNION SELECT * FROM v WHERE id", None),
            ("SELECT * FROM v UNION SELECT * FROM t WHERE id", Some("t")),
            // Of a SELECT around it.
            ("SELECT * FROM u WHERE EXISTS (SELECT 1 FROM t WHERE code)", Some("u")),
            ("SELECT * FROM u WHERE EXISTS (SELECT 1 FROM v WHERE code)", None),
            // A `WITH` query of a table's name.
            ("WITH t AS (SELECT name AS id FROM u) SELECT * FROM t WHERE id", None),
            ("WITH t (id) AS (SELECT name FROM u) SELECT * FROM t WHERE id", None),
            ("WITH c AS (SELECT 1) SELECT * FROM t WHERE id", Some("t")),
            // A name the select list gives.
            ("SELECT name AS status FROM t GROUP BY name HAVING status", None),
            ("SELECT name status FROM t ORDER BY status", None),
            ("SELECT upper(name) status, 1 FROM t HAVING status", None),
            ("SELECT name AS 'status' FROM t HAVING status", None),
            ("SELECT name AS status FROM t WHERE status", Some("t")),
            ("SELECT status FROM t GROUP BY status HAVING status", Some("t")),
            ("UPDATE t SET x = 1 WHERE id", Some("t")),
            ("UPDATE t, v SET x = 1 WHERE id", None),
            ("WITH c AS (SELECT 1 AS a) UPDATE t SET x = 1 WHERE id", Some("t")),
            ("DELETE FROM t WHERE id", Some("t")),
            ("DELETE t FROM t JOIN v ON 1 WHERE id", None),
            ("SELECT 1 FROM t WHERE x = 1 FOR UPDATE", None),
            ("INSERT INTO v SELECT 1 FROM t WHERE x = 1 ON DUPLICATE KEY UPDATE n = id", None),
        ] {
            let mark = ["code", "status", "id"].into_iter().find(|m| sql.ends_with(m) || sql.ends_with(&format!("{m})"))).unwrap_or("UPDATE");
            assert_eq!(table(sql, None, mark).as_deref(), of, "{sql}");
        }
        for (sql, label, of) in [
            ("SELECT 1 FROM t AS a, v WHERE a.id", "a", Some("t")),
            ("SELECT 1 FROM t a WHERE t.id", "t", None),
            ("SELECT 1 FROM u, (SELECT 1 FROM t) AS t WHERE t.id", "t", None),
            ("SELECT 1 FROM t a WHERE EXISTS (SELECT 1 FROM v WHERE a.id)", "a", Some("t")),
            ("SELECT 1 FROM t a WHERE EXISTS (SELECT 1 FROM v a WHERE a.id)", "a", None),
        ] {
            assert_eq!(table(sql, Some(label), "id").as_deref(), of, "{sql}");
        }
    }

    #[test]
    fn an_assignment_is_found_wherever_it_stands() {
        for (sql, marked) in [
            ("UPDATE t SET a = 1, b = c = 2 WHERE d = 3", vec![true, true, false, false]),
            ("WITH c AS (SELECT 1 = 1) UPDATE t SET a = (SELECT 1 = 1) WHERE d = 3", vec![false, true, false, false]),
            ("UPDATE t JOIN u ON t.a = u.a SET t.a = 1", vec![false, true]),
            ("INSERT INTO t SELECT * FROM u WHERE a = 1 ON DUPLICATE KEY UPDATE a = 1, b = 2", vec![false, true, true]),
            ("SET @a = 1, @b = 2", vec![true, true]),
            ("SELECT a = 1, b = 2 FROM t WHERE a = 1 FOR UPDATE", vec![false, false, false]),
        ] {
            let tokens = tokens(sql);
            let found = assignments(&tokens);
            let equals: Vec<bool> = (0..tokens.len()).filter(|&i| tokens[i].is_op("=")).map(|i| found[i]).collect();
            assert_eq!(equals, marked, "{sql}");
        }
    }
}
