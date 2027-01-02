//! A PL/pgSQL function body as one SQL expression, so a call whose
//! arguments read a column (`SELECT f(price) FROM items`) is evaluated row
//! by row by the engine itself.
//!
//! The interpreter (`pgwire::trigger_exec`) runs a body's statements through
//! the session, which the statement calling the function already holds: it
//! runs a call with constant arguments before the statement, and nothing
//! can run it once per row in the middle of a scan. A body that only
//! computes a value can instead be written as the expression it computes:
//!
//! | PL/pgSQL                               | expression                                   |
//! |----------------------------------------|----------------------------------------------|
//! | `DECLARE v t := e`, `v := e`           | `CAST((e) AS t)`, substituted where `v` is read |
//! | `IF c THEN … ELSIF … ELSE … END IF`    | `CASE WHEN (c) THEN … ELSE … END`            |
//! | `SELECT a, b INTO x, y FROM …`         | `(SELECT a FROM … LIMIT 1)` for `x`, …       |
//! | `RETURN e`                             | `e`                                          |
//! | `NULL;`, `RAISE NOTICE` and lower      | nothing                                      |
//! | `BEGIN … END` without handlers         | its statements                               |
//!
//! The statements after an `IF` are carried into each of its branches (a
//! branch that does not `RETURN` goes on with them), so the text can grow
//! with nested `IF`s: past [`MAX_LEN`] the body is not inlined. A body with
//! anything else — a loop, a write, `EXECUTE`, `PERFORM`, an exception
//! handler, `RAISE EXCEPTION` — is not this shape: `None`, and the caller
//! refuses the call as before. PostgreSQL's 2F005 (the end reached without
//! `RETURN`) cannot be raised by an expression, so such a path is not
//! inlined either, unless the function returns `void`.

use crate::core::rql::triggers::{Conflict, PlStmt, parse_plpgsql};

/// The longest expression a body is inlined as.
const MAX_LEN: usize = 64 * 1024;
/// And the most statements, one after the other, it is written from.
const MAX_STATEMENTS: usize = 500;

/// The expression `body` computes, its variables substituted; parameters
/// are left as written, for the caller to substitute. `None` when the body
/// is not of the shape this writes as one expression.
pub(crate) fn as_expression(body: &str, return_type: &str) -> Option<String> {
    let block = parse_plpgsql(body).ok()?;
    // (`functions::with_variables_apart` writes the option where a name has to
    // be told from a column's, which only running it does.)
    if asks_what_ran(body) || (body.trim_start().starts_with('#') && block.conflict != Conflict::Variable) {
        return None;
    }
    let mut scope = Scope { values: Vec::new(), types: Vec::new(), fixed: Vec::new() };
    let mut written = 0usize;
    // Read by a quoted name, which nothing is put in the place of here.
    let names: Vec<String> = block.declarations.iter().map(|(name, ..)| name.clone()).collect();
    if names.iter().any(|name| simple_name(name).is_none()) || quotes_one_of(body, &names) {
        return None;
    }
    for (name, ty, init) in &block.declarations {
        if name == crate::core::rql::plpgsql_statements::LABEL || crate::core::rql::plpgsql_cursors::is_bound(ty) {
            return None;
        }
        let (ty, constant, not_null) = crate::core::rql::plpgsql_statements::plain_type(ty);
        let ty = if ty == crate::core::rql::plpgsql_statements::RESULT { return_type } else { ty };
        // An expression refuses no NULL.
        if not_null || is_row(name, ty, body) {
            return None;
        }
        let name = name.clone();
        let ty = &crate::core::rql::type_modifier::without_bit_length(ty).to_string();
        if constant {
            scope.fixed.push(name.clone());
        }
        let value = match init {
            Some(e) => format!("CAST(({}) AS {ty})", substitute(e, &scope.values)),
            None => format!("CAST(NULL AS {ty})"),
        };
        written += value.len();
        if written > MAX_LEN {
            return None;
        }
        scope.types.push((name.clone(), ty.to_string()));
        scope.values.push((name, value));
    }
    let statements: Vec<&PlStmt> = block.body.iter().collect();
    let void = return_type.eq_ignore_ascii_case("void");
    let expression = compile(&statements, &scope, void)?;
    (expression.len() <= MAX_LEN).then(|| format!("({expression})"))
}

/// Whether `body` reads `FOUND` or the diagnostics of a statement it ran,
/// which only running it tells: the word outside strings, quoted names and
/// comments, and no column's (`t.found`).
fn asks_what_ran(body: &str) -> bool {
    use crate::core::sql_scan::{is_identifier_byte, skip_comment, skip_quoted};
    if crate::core::sql_scan::contains_ignore_ascii_case(body, b"DIAGNOSTICS") {
        return true;
    }
    let bytes = body.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let start = i;
        while i < bytes.len() && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        if bytes[start..i].eq_ignore_ascii_case(b"found") && !(start > 0 && bytes[start - 1] == b'.') {
            return true;
        }
        i = i.max(start + 1);
    }
    false
}

/// Whether the variable `name` of type `ty` holds a row, or its type is one
/// the catalogue still has to tell: the interpreter's to run.
fn is_row(name: &str, ty: &str, body: &str) -> bool {
    ty.contains('%')
        || ty == "record"
        // A table's name is a type too: `r t`, whose fields `body` reads.
        || (crate::core::rql::expr::cast_target(ty.trim_end_matches("[]")).is_none()
            && crate::core::sql_scan::contains_ignore_ascii_case(body, format!("{name}.").as_bytes()))
}

#[derive(Clone)]
struct Scope {
    /// Each variable's current value, the latest binding last.
    values: Vec<(String, String)>,
    /// The declared type of each variable.
    types: Vec<(String, String)>,
    /// The `CONSTANT` ones: an assignment to one is an error, which no
    /// expression raises.
    fixed: Vec<String>,
}

impl Scope {
    fn bind(&mut self, name: &str, value: String) {
        let value = match self.types.iter().rev().find(|(n, _)| n == name) {
            Some((_, ty)) => format!("CAST(({value}) AS {ty})"),
            None => format!("({value})"),
        };
        self.values.push((name.to_string(), value));
    }
}

/// The value the statements return, from the first on, in `scope`.
fn compile(statements: &[&PlStmt], scope: &Scope, void: bool) -> Option<String> {
    // A level for each statement, and what the next ones read written out in
    // each: a body past the longest expression is run instead.
    // (Each level keeps a copy of all values.)
    if crate::core::stack_limit::low()
        || statements.len() > MAX_STATEMENTS
        || scope.values.iter().map(|(_, v)| v.len()).sum::<usize>() > MAX_LEN
    {
        return None;
    }
    let Some((first, rest)) = statements.split_first() else {
        // The end with no RETURN: PostgreSQL's 2F005, unless it returns void.
        return void.then(|| "NULL".to_string());
    };
    match first {
        PlStmt::Null | PlStmt::Line(..) => compile(rest, scope, void),
        PlStmt::Raise { level, .. } => {
            if level.eq_ignore_ascii_case("exception") || level.is_empty() {
                return None;
            }
            compile(rest, scope, void)
        }
        PlStmt::Return(Some(e)) => Some(substitute(e, &scope.values)),
        PlStmt::Return(None) => void.then(|| "NULL".to_string()),
        PlStmt::Assign { target, expr } => {
            let target = simple_name(target).filter(|t| !scope.fixed.contains(t))?;
            let mut scope = scope.clone();
            let value = substitute(expr, &scope.values);
            scope.bind(&target, value);
            compile(rest, &scope, void)
        }
        // (One that is `STRICT` may have to be refused, with an error no
        // expression raises.)
        PlStmt::SelectInto { targets, query, strict: false } => {
            let values = select_into(query, targets.len())?;
            let mut scope = scope.clone();
            for (target, value) in targets.iter().zip(values) {
                let target = simple_name(target).filter(|t| !scope.fixed.contains(t))?;
                let value = substitute(&value, &scope.values);
                scope.bind(&target, value);
            }
            compile(rest, &scope, void)
        }
        PlStmt::Block { body, handlers } if handlers.is_empty() => {
            let joined: Vec<&PlStmt> = body.iter().chain(rest.iter().copied()).collect();
            compile(&joined, scope, void)
        }
        // The operand is written in each branch, so it must answer alike there.
        PlStmt::Case { operand, .. } if super::generated::is_volatile(operand) => None,
        PlStmt::Case { operand, branches, otherwise } => {
            let branches = branches.iter().map(|(tested, run)| (format!("({operand}) IN ({tested})"), run.clone())).collect();
            let read = PlStmt::If { branches, otherwise: otherwise.clone() };
            let statements: Vec<&PlStmt> = std::iter::once(&read).chain(rest.iter().copied()).collect();
            compile(&statements, scope, void)
        }
        PlStmt::If { branches, otherwise } => {
            let mut out = String::from("CASE");
            for (condition, body) in branches {
                let joined: Vec<&PlStmt> = body.iter().chain(rest.iter().copied()).collect();
                let value = compile(&joined, scope, void)?;
                out.push_str(&format!(" WHEN ({}) THEN ({value})", substitute(condition, &scope.values)));
                if out.len() > MAX_LEN {
                    return None;
                }
            }
            let joined: Vec<&PlStmt> = otherwise.iter().chain(rest.iter().copied()).collect();
            let value = compile(&joined, scope, void)?;
            out.push_str(&format!(" ELSE ({value}) END"));
            (out.len() <= MAX_LEN).then_some(out)
        }
        _ => None,
    }
}

/// A variable's name as an assignment writes it: one identifier, lowercase
/// (one with a capital was quoted).
fn simple_name(target: &str) -> Option<String> {
    let t = target.trim();
    let plain = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_';
    (!t.is_empty() && t.chars().all(plain) && !t.starts_with(|c: char| c.is_ascii_digit())).then(|| t.to_string())
}

/// The quoted names in `body` that are one of `names` and that only a
/// variable has: where they stand, and which. In a statement that reads or
/// writes a table one is told from a column's by
/// `functions::with_variables_apart`.
pub(crate) fn quoted_among(body: &str, names: &[String]) -> Vec<(std::ops::Range<usize>, usize)> {
    use crate::core::sql_scan::{contains_ignore_ascii_case, is_identifier_byte, quoted_end, same_stored_name, skip_comment, skip_quoted};
    let mut found = Vec::new();
    if names.is_empty() || !body.contains('"') {
        return found;
    }
    let bytes = body.as_bytes();
    // The statement's own, until its end tells whether it reads a table.
    let mut own = Vec::new();
    let (mut from, mut i) = (0, 0);
    while i <= bytes.len() {
        if i == bytes.len() || bytes[i] == b';' {
            let reads = ["FROM", "UPDATE", "RETURNING", "MERGE"].iter().any(|w| contains_ignore_ascii_case(&body[from..i], w.as_bytes()));
            if !reads {
                found.append(&mut own);
            }
            own.clear();
            i += 1;
            from = i;
            continue;
        }
        if bytes[i] != b'"' {
            i = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)).map_or(i + 1, |end| end.clamp(i + 1, bytes.len()));
            continue;
        }
        let start = i;
        i = quoted_end(bytes, i, b'"').clamp(start + 1, bytes.len());
        let (before, after) = (body[..start].trim_end(), body[i..].trim_start());
        // Part of a longer name, a type, an alias, an argument's name or what
        // an assignment writes.
        let alias = before.len() < start
            && before.len() >= 2
            && before.as_bytes()[before.len() - 2..].eq_ignore_ascii_case(b"AS")
            && !before.as_bytes()[..before.len() - 2].last().is_some_and(|b| is_identifier_byte(*b));
        if alias || before.ends_with('.') || before.ends_with("::") || after.starts_with(['.', '(']) || after.starts_with("=>") || after.starts_with(":=") {
            continue;
        }
        let name = crate::core::rql::triggers::name_of(&body[start..i]);
        if let Some(n) = names.iter().position(|n| !n.is_empty() && same_stored_name(n, &name)) {
            own.push((start..i, n));
        }
    }
    found
}

/// Whether `body` reads one of the variables `names` by a quoted name.
pub(crate) fn quotes_one_of(body: &str, names: &[String]) -> bool {
    !quoted_among(body, names).is_empty()
}

/// `SELECT a, b FROM …` (its `INTO` taken off) as one scalar subquery per
/// item, each its first row's value, as `SELECT … INTO` assigns it.
fn select_into(query: &str, targets: usize) -> Option<Vec<String>> {
    let q = query.trim().trim_end_matches(';').trim_end();
    if q.len() < 7 || !q.as_bytes()[..7].eq_ignore_ascii_case(b"SELECT ") {
        return None;
    }
    let find = |k: &str| crate::core::rql::join::find_keyword(q, k, 0);
    // A set operation's or a lock's first row is not what one item gives.
    if ["UNION", "INTERSECT", "EXCEPT", "FOR"].iter().any(|k| find(k).is_some()) {
        return None;
    }
    let list_end = find("FROM").unwrap_or(q.len());
    let items = crate::core::sql_scan::split_top_level(&q[7..list_end], b',');
    // (`*` is as many values as its tables have columns.)
    if items.len() != targets || items.iter().any(|item| item.trim_end().ends_with('*')) {
        return None;
    }
    let tail = &q[list_end..];
    let limited = find("LIMIT").is_some() || find("FETCH").is_some();
    Some(
        items
            .iter()
            .map(|item| {
                let item = item.trim();
                // `x AS y`: the value, not the name.
                let item = match crate::core::rql::join::find_keyword(item, "AS", 0) {
                    Some(at) => item[..at].trim(),
                    None => item,
                };
                if tail.trim().is_empty() {
                    item.to_string()
                } else if limited {
                    format!("(SELECT {item} {tail})")
                } else {
                    format!("(SELECT {item} {tail} LIMIT 1)")
                }
            })
            .collect(),
    )
}

/// `text` with each variable read in it replaced by its value: whole words
/// outside literals and quoted names, not a column of a qualified name.
fn substitute(text: &str, values: &[(String, String)]) -> String {
    if values.is_empty() {
        return text.to_string();
    }
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len() + 16);
    let mut i = 0;
    while i < bytes.len() {
        // Past the longest expression already, which no caller goes on with.
        if out.len() > MAX_LEN {
            return out;
        }
        let b = bytes[i];
        if b == b'\'' {
            let end = crate::core::sql_scan::string_literal_end(bytes, i, false);
            out.push_str(&text[i..end]);
            i = end;
            continue;
        }
        if b == b'"' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
            out.push_str(&text[i..end]);
            i = end;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let mut j = i;
            while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_' || bytes[j] == b'$') {
                j += 1;
            }
            let word = text[i..j].to_ascii_lowercase();
            // `b'101'`: the constant's own letter, whatever variable is called so.
            if bytes.get(j) == Some(&b'\'') && matches!(word.as_str(), "b" | "x" | "e" | "n") {
                out.push_str(&text[i..j]);
                i = j;
                continue;
            }
            let after_dot = i > 0 && bytes[i - 1] == b'.';
            let before_dot = bytes.get(j) == Some(&b'.');
            let cast_type = i >= 2 && &bytes[i - 2..i] == b"::";
            match values.iter().rev().find(|(n, _)| *n == word) {
                Some((_, value)) if !after_dot && !before_dot && !cast_type => out.push_str(value),
                _ => out.push_str(&text[i..j]),
            }
            i = j;
            continue;
        }
        let ch = text[i..].chars().next().expect("in bounds");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::as_expression;

    #[test]
    fn straight_line_bodies_become_one_expression() {
        let e = as_expression("BEGIN IF x > 0 THEN RETURN 'pos'; ELSIF x < 0 THEN RETURN 'neg'; END IF; RETURN 'zero'; END", "text")
            .expect("inlined");
        assert_eq!(e, "(CASE WHEN (x > 0) THEN ('pos') WHEN (x < 0) THEN ('neg') ELSE ('zero') END)");
        let e = as_expression("DECLARE d int := 2; BEGIN d := d * x; RETURN d + 1; END", "int").expect("inlined");
        assert_eq!(e, "(CAST((CAST((2) AS int) * x) AS int) + 1)");
        let e = as_expression("DECLARE n bigint; BEGIN SELECT count(*) INTO n FROM t WHERE k = p; RETURN n; END", "bigint")
            .expect("inlined");
        assert_eq!(e, "(CAST(((SELECT count(*) FROM t WHERE k = p LIMIT 1)) AS bigint))");
        // A literal and a qualified name keep the variable's name.
        let e = as_expression("DECLARE v text := 'a'; BEGIN RETURN 'v' || t.v || v; END", "text").expect("inlined");
        assert_eq!(e, "('v' || t.v || CAST(('a') AS text))");
        // The word in a string is no `FOUND`; a constant is read as any other.
        let e = as_expression("DECLARE c CONSTANT int := 2; BEGIN CASE abs(x) WHEN c THEN RETURN 'not found'; ELSE RETURN 'y'; END CASE; END", "text");
        assert_eq!(e.as_deref(), Some("(CASE WHEN ((abs(x)) IN (CAST((2) AS int))) THEN ('not found') ELSE ('y') END)"));
    }

    #[test]
    fn a_quoted_name_is_left_to_be_run() {
        for body in [
            "DECLARE \"D\" int := 2; BEGIN \"D\" := 3; RETURN \"D\"; END",
            "DECLARE d int := 2; BEGIN d := 3; RETURN \"d\"; END",
            "BEGIN \"A\" := 3; RETURN a; END",
        ] {
            assert_eq!(as_expression(body, "int"), None, "{body}");
        }
        assert_eq!(as_expression("DECLARE d int := 2; BEGIN \"d\" := 3; RETURN d; END", "int").as_deref(), Some("(CAST((3) AS int))"));
        let names = ["Aa".to_string(), "b".to_string()];
        let places = |text: &str| super::quoted_among(text, &names).into_iter().map(|(at, n)| (at.start, n)).collect::<Vec<_>>();
        assert_eq!(places("RETURN \"Aa\" + \"b\" + \"aa\" + t.\"b\" + 1::\"b\" || '\"b\"'"), [(7, 0), (14, 1)]);
        assert_eq!(places("SELECT \"b\" INTO c FROM t; RETURN \"b\""), [(33, 1)]);
    }

    /// Each statement read takes a copy of the values before it: many long
    /// ones are run instead, and a body of any length is.
    #[test]
    fn a_long_body_is_not_inlined() {
        let body = |n: usize, value: &str| format!("DECLARE d text; BEGIN {} RETURN 1; END", format!("d := '{value}';").repeat(n));
        assert!(as_expression(&body(100, "a"), "int").is_some());
        assert_eq!(as_expression(&body(1_000, "a"), "int"), None);
        assert_eq!(as_expression(&body(100, &"a".repeat(1_000)), "int"), None);
    }

    #[test]
    fn other_bodies_are_not_inlined() {
        for body in [
            "BEGIN FOR i IN 1..3 LOOP NULL; END LOOP; RETURN 1; END",
            "BEGIN INSERT INTO t VALUES (1); RETURN 1; END",
            "BEGIN RAISE EXCEPTION 'no'; END",
            "BEGIN IF x THEN RETURN 1; END IF; END",
            "BEGIN RETURN 1; EXCEPTION WHEN others THEN RETURN 2; END",
            "DECLARE n int; BEGIN SELECT id INTO n FROM t; IF NOT Found THEN RETURN 0; END IF; RETURN n; END",
            "DECLARE n int; BEGIN GET DIAGNOSTICS n = ROW_COUNT; RETURN n; END",
            "DECLARE n int; BEGIN SELECT 1 INTO n FROM t; IF NOT FOUND THEN RETURN 0; END IF; RETURN n; END",
            "DECLARE c CONSTANT int := 1; BEGIN c := 2; RETURN c; END",
            "BEGIN CASE nextval('s') WHEN 1 THEN RETURN 1; ELSE RETURN 2; END CASE; END",
            "DECLARE n int; BEGIN SELECT 1 INTO STRICT n FROM t; RETURN n; END",
        ] {
            assert_eq!(as_expression(body, "int"), None, "{body}");
        }
        let kept = as_expression("BEGIN IF x THEN RETURN 'not found'; END IF; RETURN t.found; END", "text");
        assert_eq!(kept.as_deref(), Some("(CASE WHEN (x) THEN ('not found') ELSE (t.found) END)"));
        assert_eq!(as_expression("BEGIN IF x THEN RETURN; END IF; END", "void").as_deref(), Some("(CASE WHEN (x) THEN (NULL) ELSE (NULL) END)"));
    }
}
