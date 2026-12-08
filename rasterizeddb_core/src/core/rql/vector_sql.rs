//! pgvector's syntax, rewritten before anything parses the statement
//! (`core::vector` has the values, the distances and the index):
//!
//! - the type `vector(n)` is `vector`, a type of its own; in a column definition
//!   with a width, the column also gets `CHECK (vector_dims(column) = n)`;
//! - `a <-> b`, `a <=> b`, `a <#> b` and `a <+> b` are `l2_distance(a, b)`,
//!   `cosine_distance(a, b)`, `vector_negative_inner_product(a, b)` and
//!   `l1_distance(a, b)`;
//! - `SELECT … FROM t [WHERE …] ORDER BY distance(column, '[…]') LIMIT k`
//!   over a column with an approximate index gets the conjunct
//!   `vector_knn_candidate(column, '[…]', 'candidates', 'metric') = TRUE`, which that index
//!   answers with the search's candidates (`index::gin::nearest_leaf`).
//!   True of every row, so the statement means the same without the index.
//!
//! A statement with none of these is recognised by three substring tests.

use crate::core::database::Database;
use crate::core::index::decl::Method;
use crate::core::vector_graph::AnnMetric;
use crate::core::rql::lock_set::{self, Tok};

const OPERATORS: [(&str, &str); 4] = [
    ("<->", "l2_distance"),
    ("<=>", "cosine_distance"),
    ("<#>", "vector_negative_inner_product"),
    ("<+>", "l1_distance"),
];

/// The distance functions a nearest-neighbour `ORDER BY` is written with:
/// those where smaller is nearer.
const ORDERING: [&str; 4] = ["l2_distance", "cosine_distance", "vector_negative_inner_product", "l1_distance"];

fn may_have_vectors(sql: &str) -> bool {
    OPERATORS.iter().any(|(op, _)| sql.contains(op))
        || crate::core::sql_scan::contains_ignore_ascii_case(sql, b"vector")
        || crate::core::sql_scan::contains_ignore_ascii_case(sql, b"halfvec")
        || crate::core::sql_scan::contains_ignore_ascii_case(sql, b"sparsevec")
}

/// `sql` with pgvector's type and operators written as the engine reads
/// them; `None` when it has none.
pub fn rewrite(sql: &str) -> Option<String> {
    if !may_have_vectors(sql) {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let punct = |i: usize, c: char| toks.get(i) == Some(&Tok::Punct(c));
    let is_word = |i: usize| matches!(toks.get(i), Some(Tok::Word { .. }));
    // `::` just before token `i`.
    let cast_before = |i: usize| i >= 2 && punct(i - 1, ':') && punct(i - 2, ':') && spans[i - 2].end == spans[i - 1].start;
    let table_ddl = (kw(0, "CREATE") || kw(0, "ALTER")) && toks.iter().take(4).any(|t| lock_set::is_kw(t, "TABLE"));
    // (bytes, replacement); an insertion has an empty range.
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();

    // The type.
    for i in 0..toks.len() {
        let Some(Tok::Word { text, quoted: false }) = toks.get(i) else { continue };
        let ty = if text.eq_ignore_ascii_case("vector") {
            "vector"
        } else if text.eq_ignore_ascii_case("halfvec") {
            "halfvec"
        } else if text.eq_ignore_ascii_case("sparsevec") {
            "sparsevec"
        } else {
            continue;
        };
        // Its width, `(n)`, and where the type's text ends.
        let (width, end_tok) = if punct(i + 1, '(') && punct(i + 3, ')') {
            let n = sql.get(spans[i + 2].clone()).and_then(|t| t.trim().parse::<usize>().ok());
            match n {
                Some(n) => (Some(n), i + 3),
                None => continue,
            }
        } else if punct(i + 1, '(') {
            // `vector(…)` with anything else inside: a call, not the type.
            continue;
        } else {
            (None, i)
        };
        let range = spans[i].start..spans[end_tok].end;
        let cast = cast_before(i) || (i >= 1 && kw(i - 1, "AS") && cast_target(&toks, i));
        let retype = i >= 1 && kw(i - 1, "TYPE");
        let column = table_ddl
            && i >= 2
            && is_word(i - 1)
            && !retype
            && (punct(i - 2, '(') || punct(i - 2, ',') || kw(i - 2, "COLUMN") || kw(i - 2, "ADD") || kw(i - 2, "EXISTS"));
        if cast || retype {
            edits.push((range, ty.to_string()));
        } else if column {
            if let Some(n) = width
                && (n == 0
                    || n > if ty == "sparsevec" { crate::core::vector::SPARSE_MAX_DIMS } else { crate::core::vector::MAX_DIMS })
            {
                continue;
            }
            let name = sql.get(spans[i - 1].clone()).unwrap_or_default();
            edits.push((
                range,
                match width {
                    Some(n) => format!("{ty} CHECK (vector_dims({name}) = {n})"),
                    None => ty.to_string(),
                },
            ));
        }
    }

    // The operators: each a run of three bytes beginning at a `<`.
    for i in 0..toks.len() {
        if !punct(i, '<') {
            continue;
        }
        let at = spans[i].start;
        let Some((_, function)) = OPERATORS.iter().find(|(op, _)| sql.get(at..at + 3) == Some(*op)) else {
            continue;
        };
        // The token just past the operator, and the one just before it.
        let Some(after) = (i + 1..toks.len()).find(|&j| spans[j].start >= at + 3) else { continue };
        if i == 0 {
            continue;
        }
        let (Some(left), Some(right)) = (operand_start(&toks, &spans, i - 1), operand_end(&toks, &spans, after)) else {
            continue;
        };
        edits.push((spans[left].start..spans[left].start, format!("{function}(")));
        // The operator and the blanks around it.
        edits.push((spans[i - 1].end..spans[after].start, ", ".to_string()));
        edits.push((spans[right].end..spans[right].end, ")".to_string()));
    }
    if edits.is_empty() {
        return None;
    }
    // From the end backwards; at one position, a replacement before an
    // insertion that follows it in the text.
    edits.sort_by(|a, b| (b.0.start, b.0.end).cmp(&(a.0.start, a.0.end)));
    let mut out = sql.to_string();
    for (range, text) in edits {
        out.replace_range(range, &text);
    }
    Some(out)
}

/// Whether the `AS` before token `i` is a `CAST(… AS type)`'s: the type is
/// followed by the cast's `)`, after its width if it has one.
fn cast_target(toks: &[Tok<'_>], i: usize) -> bool {
    let mut next = i + 1;
    if toks.get(next) == Some(&Tok::Punct('(')) {
        next = lock_set::past_parens(toks, next);
    }
    toks.get(next) == Some(&Tok::Punct(')'))
}

/// The first token of the operand that ends at token `end`: a name, a
/// literal, a call or a parenthesised expression, with the casts written
/// after it.
fn operand_start(toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], mut end: usize) -> Option<usize> {
    let punct = |i: usize, c: char| toks.get(i) == Some(&Tok::Punct(c));
    let colons_before = |i: usize| i >= 2 && punct(i - 1, ':') && punct(i - 2, ':') && spans[i - 2].end == spans[i - 1].start;
    loop {
        // `type[]`.
        if punct(end, ']') && end >= 1 && punct(end - 1, '[') {
            end = end.checked_sub(2)?;
            continue;
        }
        match toks.get(end)? {
            Tok::Punct(')') => {
                // Back to its `(`.
                let mut depth = 0usize;
                let mut open = end;
                loop {
                    match toks[open] {
                        Tok::Punct(')') => depth += 1,
                        Tok::Punct('(') => {
                            depth -= 1;
                            if depth == 0 {
                                break;
                            }
                        }
                        _ => {}
                    }
                    open = open.checked_sub(1)?;
                }
                if open >= 1 && matches!(toks[open - 1], Tok::Word { .. }) && !reserved_before_paren(&toks[open - 1]) {
                    let name = open - 1;
                    // `x::numeric(10, 2)`: a cast's type, the operand before it.
                    if colons_before(name) {
                        end = name.checked_sub(3)?;
                        continue;
                    }
                    return Some(qualified_start(toks, name));
                }
                return Some(open);
            }
            Tok::Word { .. } => {
                if colons_before(end) {
                    end = end.checked_sub(3)?;
                    continue;
                }
                return Some(qualified_start(toks, end));
            }
            Tok::Other => return Some(end),
            _ => return None,
        }
    }
}

/// A word before `(` that is no function's name.
fn reserved_before_paren(t: &Tok<'_>) -> bool {
    ["BY", "SELECT", "WHERE", "AND", "OR", "NOT", "ON", "WHEN", "THEN", "ELSE", "IN", "VALUES", "FROM", "HAVING", "LIMIT", "SET"]
        .iter()
        .any(|w| lock_set::is_kw(t, w))
}

/// The first token of the dotted name that ends at token `at`.
fn qualified_start(toks: &[Tok<'_>], mut at: usize) -> usize {
    while at >= 2 && toks[at - 1] == Tok::Punct('.') && matches!(toks[at - 2], Tok::Word { .. }) {
        at -= 2;
    }
    at
}

/// The last token of the operand that begins at token `start`.
fn operand_end(toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], start: usize) -> Option<usize> {
    let punct = |i: usize, c: char| toks.get(i) == Some(&Tok::Punct(c));
    let mut at = start;
    if punct(at, '-') {
        at += 1;
    }
    let mut end = match toks.get(at)? {
        Tok::Punct('(') => lock_set::past_parens(toks, at).checked_sub(1)?,
        Tok::Word { .. } => {
            let mut last = at;
            while punct(last + 1, '.') && matches!(toks.get(last + 2), Some(Tok::Word { .. })) {
                last += 2;
            }
            if punct(last + 1, '(') {
                last = lock_set::past_parens(toks, last + 1).checked_sub(1)?;
            } else if punct(last + 1, '[') {
                // `ARRAY[…]`.
                let mut depth = 0usize;
                let mut close = last + 1;
                loop {
                    match toks.get(close)? {
                        Tok::Punct('[') => depth += 1,
                        Tok::Punct(']') => {
                            depth -= 1;
                            if depth == 0 {
                                break;
                            }
                        }
                        _ => {}
                    }
                    close += 1;
                }
                last = close;
            }
            last
        }
        Tok::Other => at,
        _ => return None,
    };
    if end >= toks.len() {
        return None;
    }
    // The casts written after it.
    while punct(end + 1, ':') && punct(end + 2, ':') && spans[end + 1].end == spans[end + 2].start {
        if !matches!(toks.get(end + 3), Some(Tok::Word { .. })) {
            break;
        }
        end += 3;
        if punct(end + 1, '(') {
            end = lock_set::past_parens(toks, end + 1).checked_sub(1)?;
        }
        if punct(end + 1, '[') && punct(end + 2, ']') {
            end += 2;
        }
    }
    Some(end)
}

/// A nearest-neighbour query over a column with an approximate index, with
/// the conjunct that index answers; `None` for any other statement. `sql`
/// is as [`rewrite`] left it.
pub fn with_candidates(database: &Database, sql: &str) -> Option<String> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"LIMIT")
        || !ORDERING.iter().any(|f| crate::core::sql_scan::contains_ignore_ascii_case(sql, f.as_bytes()))
    {
        return None;
    }
    let single = lock_set::single_relation(sql)?;
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let punct = |i: usize, c: char| toks.get(i) == Some(&Tok::Punct(c));
    if !kw(0, "SELECT") || toks.iter().any(|t| lock_set::is_kw(t, "GROUP") || lock_set::is_kw(t, "DISTINCT") || lock_set::is_kw(t, "HAVING")) {
        return None;
    }
    let order = (0..toks.len()).find(|&i| kw(i, "ORDER") && kw(i + 1, "BY") && lock_set::depth_at(&toks, i) == 0)?;
    // `function ( [alias .] column , literal [:: type] )`.
    let mut at = order + 2;
    let Tok::Word { text: function, quoted: false } = toks.get(at)? else { return None };
    if !ORDERING.iter().any(|f| function.eq_ignore_ascii_case(f)) || !punct(at + 1, '(') {
        return None;
    }
    let close = lock_set::past_parens(&toks, at + 1).checked_sub(1)?;
    at += 2;
    if punct(at + 1, '.') {
        at += 2;
    }
    let Tok::Word { text: column, quoted } = toks.get(at)? else { return None };
    let column_name = lock_set::word_text(column, *quoted);
    let column_text = sql.get(spans[at].clone())?;
    if !punct(at + 1, ',') || toks.get(at + 2) != Some(&Tok::Other) {
        return None;
    }
    let literal = sql.get(spans[at + 2].clone())?;
    if !literal.starts_with('\'') {
        return None;
    }
    // Then only a cast, up to the call's `)`.
    let rest = &toks[at + 3..close];
    if !(rest.is_empty() || rest.starts_with(&[Tok::Punct(':'), Tok::Punct(':')])) {
        return None;
    }
    let mut next = close + 1;
    if kw(next, "ASC") {
        next += 1;
    }
    if !kw(next, "LIMIT") || toks.get(next + 1) != Some(&Tok::Other) {
        return None;
    }
    let number = |i: usize| sql.get(spans.get(i)?.clone())?.trim().parse::<usize>().ok();
    let mut wanted = number(next + 1)?;
    next += 2;
    if kw(next, "OFFSET") {
        wanted = wanted.saturating_add(number(next + 1)?);
        next += 2;
    }
    if !(next >= toks.len() || (punct(next, ';') && next + 1 >= toks.len())) {
        return None;
    }
    // The column's approximate index.
    let view = database.schema_view(&single.name)?;
    let schema = view.schema();
    let field = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&column_name))?;
    // Built for this distance: another's graph would propose the wrong
    // neighbours, and the scan answers exactly instead.
    let metric = [AnnMetric::L2, AnnMetric::Cosine, AnnMetric::Ip, AnnMetric::L1]
        .into_iter()
        .find(|m| function.eq_ignore_ascii_case(m.function()))?;
    let indexed = schema.secondary_indexes.iter().any(|d| {
        !d.is_deleted && d.method == Method::Ann { metric } && d.columns.as_slice() == [field.write_order as u32]
    });
    drop(view);
    if !indexed {
        return None;
    }
    let ef = crate::core::vector::candidates_for(wanted, single.condition.is_some());
    // `SET hnsw.ef_search = n`: the graph is walked that wide, as pgvector
    // walks it, and at least as many candidates as the statement wants are
    // read (pgvector's 1 to 1000).
    let ef = match crate::core::vector::search_width() {
        0 => ef.to_string(),
        width => format!("{}:{}", ef.min(width.max(wanted)), width.max(wanted)),
    };
    let conjunct = format!("vector_knn_candidate({column_text}, {literal}, '{ef}', '{}') = TRUE", metric.tag());
    let mut out = sql.to_string();
    match single.condition {
        Some(condition) => {
            let old = sql.get(condition.clone())?.trim();
            out.replace_range(condition, &format!(" ({old}) AND {conjunct} "));
        }
        None => out.insert_str(spans[order].start, &format!("WHERE {conjunct} ")),
    }
    Some(out)
}

/// `where_clause` with the conjunct [`with_candidates`] added made `TRUE`,
/// or `None` when it has none: the same rows, answered by the scan rather
/// than from the index's candidates.
///
/// The executor asks for it when the candidates left the page short (fewer
/// rows than `LIMIT` and `OFFSET` want). A filter that keeps few of the rows
/// near the query vector, or deleted rows the graph still proposes, can take
/// out every candidate while other rows match; the page is then answered
/// exactly, as it is without the index.
pub fn without_candidates(where_clause: &str) -> Option<String> {
    lifted_without_candidates(where_clause).or_else(|| written_without_candidates(where_clause))
}

const KNN_NAME: &[u8] = b"vector_knn_candidate";

/// The conjunct as the executor holds it: lifted for the expression
/// evaluator (`predicate_rewrite::LIFTED_OPEN`) and compared with `1`.
fn lifted_without_candidates(where_clause: &str) -> Option<String> {
    use crate::core::tokenizer::predicate_rewrite::{LIFTED_OPEN, read_lifted};
    let bytes = where_clause.as_bytes();
    let mut quoted = false;
    for (at, &b) in bytes.iter().enumerate() {
        if b == b'\'' {
            quoted = !quoted;
        }
        if quoted || b != LIFTED_OPEN {
            continue;
        }
        let Some((text, end)) = read_lifted(where_clause, at) else { continue };
        let call = text.trim_start().as_bytes();
        if call.len() < KNN_NAME.len() || !call[..KNN_NAME.len()].eq_ignore_ascii_case(KNN_NAME) {
            continue;
        }
        let after = where_clause[end..].trim_start().strip_prefix('=')?.trim_start();
        let rest = if let Some(rest) = after.strip_prefix('1') {
            rest
        } else if after.len() >= 4 && after[..4].eq_ignore_ascii_case("TRUE") {
            &after[4..]
        } else {
            return None;
        };
        if rest.bytes().next().is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.') {
            return None;
        }
        let stop = where_clause.len() - rest.len();
        let mut out = String::with_capacity(where_clause.len());
        out.push_str(&where_clause[..at]);
        out.push_str("1 = 1");
        out.push_str(&where_clause[stop..]);
        return Some(out);
    }
    None
}

/// The conjunct as [`with_candidates`] wrote it.
fn written_without_candidates(where_clause: &str) -> Option<String> {
    const NAME: &[u8] = KNN_NAME;
    let bytes = where_clause.as_bytes();
    let mut quoted = false;
    let mut at = 0;
    let start = loop {
        let b = *bytes.get(at)?;
        if b == b'\'' {
            quoted = !quoted;
        } else if !quoted
            && bytes.len() - at >= NAME.len()
            && bytes[at..at + NAME.len()].eq_ignore_ascii_case(NAME)
            && (at == 0 || !(bytes[at - 1].is_ascii_alphanumeric() || bytes[at - 1] == b'_'))
        {
            break at;
        }
        at += 1;
    };
    // To the call's closing parenthesis, quotes respected.
    let mut at = start + NAME.len();
    while bytes.get(at)?.is_ascii_whitespace() {
        at += 1;
    }
    if bytes[at] != b'(' {
        return None;
    }
    let (mut depth, mut quoted) = (0usize, false);
    let close = loop {
        match *bytes.get(at)? {
            b'\'' => quoted = !quoted,
            b'(' if !quoted => depth += 1,
            b')' if !quoted => {
                depth -= 1;
                if depth == 0 {
                    break at;
                }
            }
            _ => {}
        }
        at += 1;
    };
    // Then `= TRUE`.
    let rest = &where_clause[close + 1..];
    let trimmed = rest.trim_start();
    let after_eq = trimmed.strip_prefix('=')?.trim_start();
    if after_eq.len() < 4 || !after_eq[..4].eq_ignore_ascii_case("TRUE") {
        return None;
    }
    let end = where_clause.len() - after_eq.len() + 4;
    if where_clause[end..].bytes().next().is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return None;
    }
    let mut out = String::with_capacity(where_clause.len());
    out.push_str(&where_clause[..start]);
    out.push_str("TRUE");
    out.push_str(&where_clause[end..]);
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_candidate_conjunct_is_taken_out_whole() {
        let with = "(cat = 'a)' ) AND vector_knn_candidate(embedding, '[1,2,3]', '2000', 'l2') = TRUE ";
        assert_eq!(without_candidates(with).as_deref(), Some("(cat = 'a)' ) AND TRUE "));
        assert_eq!(
            without_candidates("VECTOR_KNN_CANDIDATE (e, '[1]', '64:400', 'cos')=true").as_deref(),
            Some("TRUE")
        );
        // A string that merely says it, or another function, is left alone.
        assert_eq!(without_candidates("note = 'vector_knn_candidate(x) = TRUE'"), None);
        assert_eq!(without_candidates("my_vector_knn_candidate(e) = TRUE"), None);
        assert_eq!(without_candidates("id = 1"), None);
    }

    #[test]
    fn the_lifted_conjunct_is_taken_out_whole() {
        let lift = |text: &str| {
            let mut out = String::from('\u{2}');
            for b in text.bytes() {
                out.push(char::from(b'g' + (b >> 4)));
                out.push(char::from(b'g' + (b & 15)));
            }
            out.push_str("\u{1f} embedding __null_embedding \u{3}");
            out
        };
        let knn = lift("vector_knn_candidate(embedding, '[0.5,0.5]', '2000', 'l2')");
        assert_eq!(
            without_candidates(&format!("( (__null_cat = 0 AND cat = 'rare') ) AND {knn} = 1")).as_deref(),
            Some("( (__null_cat = 0 AND cat = 'rare') ) AND 1 = 1")
        );
        assert_eq!(without_candidates(&format!("{knn} = 1")).as_deref(), Some("1 = 1"));
        // Another lifted expression is not the conjunct.
        assert_eq!(without_candidates(&format!("{} = 1", lift("lower(name)"))), None);
        assert_eq!(without_candidates(&format!("{knn} = 10")), None);
    }

    fn r(sql: &str) -> String {
        rewrite(sql).unwrap_or_else(|| sql.to_string())
    }

    #[test]
    fn the_type_is_an_array_of_reals() {
        assert_eq!(
            r("CREATE TABLE items (id bigint PRIMARY KEY, embedding vector(3) NOT NULL, other vector)"),
            "CREATE TABLE items (id bigint PRIMARY KEY, embedding vector CHECK (vector_dims(embedding) = 3) NOT NULL, other vector)"
        );
        assert_eq!(
            r("ALTER TABLE items ADD COLUMN e vector(1536)"),
            "ALTER TABLE items ADD COLUMN e vector CHECK (vector_dims(e) = 1536)"
        );
        assert_eq!(r("SELECT '[1,2,3]'::vector(3)"), "SELECT '[1,2,3]'::vector");
        assert_eq!(
            r("CREATE TABLE h (id int, e halfvec(2))"),
            "CREATE TABLE h (id int, e halfvec CHECK (vector_dims(e) = 2))"
        );
        assert_eq!(r("SELECT '[1,2]'::halfvec(2)"), "SELECT '[1,2]'::halfvec");
        assert_eq!(
            r("CREATE TABLE s (id int, e sparsevec(30522))"),
            "CREATE TABLE s (id int, e sparsevec CHECK (vector_dims(e) = 30522))"
        );
        assert_eq!(r("SELECT CAST('[1,2,3]' AS vector)"), "SELECT CAST('[1,2,3]' AS vector)");
        // A column or a table of that name is left alone.
        assert_eq!(r("SELECT vector FROM t"), "SELECT vector FROM t");
        assert_eq!(r("CREATE EXTENSION IF NOT EXISTS vector"), "CREATE EXTENSION IF NOT EXISTS vector");
        assert!(rewrite("SELECT 1").is_none());
    }

    #[test]
    fn the_operators_are_the_distance_functions() {
        assert_eq!(
            r("SELECT id FROM items ORDER BY embedding <-> '[1,2,3]' LIMIT 5"),
            "SELECT id FROM items ORDER BY l2_distance(embedding, '[1,2,3]') LIMIT 5"
        );
        assert_eq!(
            r("SELECT 1 - (i.embedding <=> '[1,2,3]'::vector) AS similarity FROM items i"),
            "SELECT 1 - (cosine_distance(i.embedding, '[1,2,3]'::vector)) AS similarity FROM items i"
        );
        assert_eq!(
            r("SELECT * FROM items WHERE embedding <#> $1 < -0.5"),
            "SELECT * FROM items WHERE vector_negative_inner_product(embedding, $1) < -0.5"
        );
        assert_eq!(
            r("SELECT (a.v)<+>(SELECT v FROM t WHERE id = 1) FROM a"),
            "SELECT l1_distance((a.v), (SELECT v FROM t WHERE id = 1)) FROM a"
        );
        assert_eq!(r("SELECT a <= b, a -> 'k', a <> b FROM t"), "SELECT a <= b, a -> 'k', a <> b FROM t");
        assert_eq!(r("SELECT 'a <-> b'"), "SELECT 'a <-> b'");
    }
}
