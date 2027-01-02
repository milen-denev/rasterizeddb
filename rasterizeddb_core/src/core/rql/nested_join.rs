//! A nested join: a JOIN whose right side is itself a join, written as SQL
//! allows without parentheses, each `ON` belonging to the nearest JOIN that
//! has none yet (NPoco's, Umbraco's content queries):
//!
//! ```sql
//! FROM d LEFT JOIN cv pcv INNER JOIN dv pdv ON pcv.id = pdv.id ON d.id = pcv.nid
//! ```
//!
//! is `d LEFT JOIN (cv pcv INNER JOIN dv pdv ON …) ON …`, and is answered as
//!
//! ```sql
//! FROM d LEFT JOIN (SELECT pcv."id" AS "pcv__id", …, pdv."pub" AS "pdv__pub"
//!                   FROM cv pcv INNER JOIN dv pdv ON pcv.id = pdv.id) AS __nj0
//!   ON d.id = __nj0."pcv__id"
//! ```
//!
//! with every `pcv.x` and `pdv.x` outside the group read from `__nj0`. The
//! parenthesised form is read the same way. It was "JOIN of 'cv' is missing
//! its ON condition".
//!
//! Left alone (`None`): no nested group, a group inside a group, `USING`,
//! `NATURAL`, `CROSS`, a comma list, a relation whose columns are not known,
//! `label.*` of a grouped relation, or a reference to a column it lacks.

use crate::core::rql::join::{find_keyword, parse_from_clause};
use crate::core::rql::window_join::matching_paren;

const CLAUSE_ENDS: &[&str] = &[
    "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "WINDOW", "UNION", "INTERSECT", "EXCEPT",
];

const JOIN_WORDS: &[&str] = &["LEFT", "RIGHT", "FULL", "INNER", "OUTER", "CROSS", "NATURAL"];

/// The rewritten statement, or `None` when it has no nested join to rewrite.
pub(crate) fn rewrite_statement(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    crate::core::stack_limit::must();
    let top = match unwrap_leading_group(sql) {
        Some(unwrapped) => Some(nested(&unwrapped, columns_of).unwrap_or(unwrapped)),
        None => nested(sql, columns_of),
    };
    // (`unwrap_leading_group` also runs before `join_using`, so a USING
    // inside the group is read as a flat one's.)
    // And inside every subquery: NPoco counts a page as `SELECT COUNT(*)
    // FROM (<the nested join>) npoco_tbl`, whose group the statement's own
    // FROM (one derived table) never showed ("JOIN of … is missing its ON
    // condition" from the subquery).
    let base = top.clone().unwrap_or_else(|| sql.to_string());
    subqueries(&base, columns_of).or(top)
}

/// `sql` with each parenthesised `SELECT` rewritten by [`rewrite_statement`]
/// (which descends further); `None` when none changed.
fn subqueries(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    if sql.to_ascii_uppercase().matches("JOIN").count() < 2 {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            let inner_start = i + 1 + (sql[i + 1..].len() - sql[i + 1..].trim_start().len());
            if starts_with_word(&sql[inner_start..], "SELECT")
                && let Some(close) = matching_paren(sql, i)
            {
                if let Some(rewritten) = rewrite_statement(&sql[i + 1..close], columns_of) {
                    out.push_str(&sql[copied..i + 1]);
                    out.push_str(&rewritten);
                    copied = close;
                }
                i = close;
                continue;
            }
        }
        i += 1;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// A join source that starts with a parenthesised join, `FROM (a JOIN b ON
/// …) JOIN c …` or the whole `FROM ((a JOIN b USING (id)) JOIN c USING (id))`:
/// joins group from the left, so it is the same join without those
/// parentheses (Hibernate and SQLAlchemy write them). It was `relation ""
/// does not exist`. `None` when the source starts otherwise.
pub(crate) fn unwrap_leading_group(sql: &str) -> Option<String> {
    if !sql.to_ascii_uppercase().contains("JOIN") {
        return None;
    }
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    if crate::core::rql::cte::has_with_clause(trimmed) || !starts_with_word(trimmed, "SELECT") {
        return None;
    }
    let select_at = trimmed.len() - trimmed.trim_start().len() + "SELECT".len();
    let from_at = find_keyword(trimmed, "FROM", select_at)? + "FROM".len();
    let mut text = trimmed.to_string();
    let mut changed = false;
    for _ in 0..8 {
        let rest = &text[from_at..];
        let open = from_at + rest.len() - rest.trim_start().len();
        if text.as_bytes().get(open) != Some(&b'(') {
            break;
        }
        let close = matching_paren(&text, open)?;
        let inner = &text[open + 1..close];
        if starts_with_word(inner.trim_start(), "SELECT") || starts_with_word(inner.trim_start(), "VALUES") || find_keyword(inner, "JOIN", 0).is_none() {
            break;
        }
        // Not when the group has an alias: `(a JOIN b) AS j` names it.
        let after = text[close + 1..].trim_start();
        let word: String = after.chars().take_while(|c| c.is_ascii_alphanumeric() || *c == '_').collect();
        let joins_next = ["", "JOIN", "LEFT", "RIGHT", "INNER", "FULL", "CROSS", "NATURAL", "WHERE", "GROUP", "ORDER", "LIMIT", "HAVING", "UNION", "OFFSET", "FOR", "WINDOW"]
            .iter()
            .any(|k| word.eq_ignore_ascii_case(k));
        if word.eq_ignore_ascii_case("AS") || !joins_next || after.starts_with('"') {
            break;
        }
        text = format!("{} {} {}", &text[..open], inner.trim(), &text[close + 1..]);
        changed = true;
    }
    // One further down the list, `FROM a, (b JOIN c ON …)`: a comma binds
    // less than a join, so it needs no parentheses either.
    for _ in 0..8 {
        let end = CLAUSE_ENDS.iter().filter_map(|w| find_keyword(&text, w, from_at)).min().unwrap_or(text.len());
        let group = crate::core::sql_scan::split_top_level(&text[from_at..end], b',').into_iter().find_map(|item| {
            // `a CROSS JOIN (b RIGHT JOIN c ON …)`, at the end of an item, is
            // `a, b RIGHT JOIN c ON …`.
            if let Some((cross, inner)) = crossed_group(item) {
                let at = item.as_ptr() as usize - text.as_ptr() as usize;
                return Some((at, item.len(), format!("{}, {inner}", item[..cross].trim_end())));
            }
            let whole = item.starts_with('(') && matching_paren(item, 0) == Some(item.len() - 1);
            let inner = item.get(1..item.len().saturating_sub(1)).filter(|_| whole)?;
            let query = ["SELECT", "VALUES", "WITH"].iter().any(|w| starts_with_word(inner.trim_start(), w));
            if query || find_keyword(inner, "JOIN", 0).is_none() {
                return None;
            }
            let at = item.as_ptr() as usize - text.as_ptr() as usize;
            Some((at, item.len(), inner.trim().to_string()))
        });
        let Some((at, length, inner)) = group else { break };
        text.replace_range(at..at + length, &inner);
        changed = true;
    }
    changed.then_some(text)
}

/// Where the `CROSS JOIN` of `a … CROSS JOIN (b JOIN c ON …)` stands, and the
/// join in the parentheses that end `item`.
fn crossed_group(item: &str) -> Option<(usize, &str)> {
    let mut from = 0;
    while let Some(cross) = find_keyword(item, "CROSS", from) {
        from = cross + "CROSS".len();
        let rest = item[from..].trim_start();
        if !starts_with_word(rest, "JOIN") {
            continue;
        }
        let group = rest["JOIN".len()..].trim();
        if !group.starts_with('(') || matching_paren(group, 0) != Some(group.len() - 1) {
            continue;
        }
        let inner = group[1..group.len() - 1].trim();
        let query = ["SELECT", "VALUES", "WITH"].iter().any(|w| starts_with_word(inner, w));
        return (!query && find_keyword(inner, "JOIN", 0).is_some()).then_some((cross, inner));
    }
    None
}

fn nested(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    let upper = sql.to_ascii_uppercase();
    if upper.matches("JOIN").count() < 2 {
        return None;
    }
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    // The query a WITH introduces, read as one without it (pgAdmin's column
    // query: "missing FROM-clause entry for table cs"). Its own names hide
    // the relations of the same name, and their columns are not known yet.
    if crate::core::rql::cte::has_with_clause(trimmed) {
        let (defs, rest) = crate::core::rql::cte::split_with(trimmed).ok()??;
        let rest = rest.trim();
        let prefix = trimmed.strip_suffix(rest)?;
        let seen = |name: &str| {
            if defs.iter().any(|d| d.name.eq_ignore_ascii_case(name)) { None } else { columns_of(name) }
        };
        return nested(rest, &seen).map(|text| format!("{prefix}{text}"));
    }
    if !starts_with_word(trimmed, "SELECT") {
        return None;
    }
    let select_at = trimmed.len() - trimmed.trim_start().len() + "SELECT".len();
    let from_at = find_keyword(trimmed, "FROM", select_at)?;
    let source_at = from_at + "FROM".len();
    let source_end = CLAUSE_ENDS.iter().filter_map(|w| find_keyword(trimmed, w, source_at)).min().unwrap_or(trimmed.len());
    let source = &trimmed[source_at..source_end];
    if crate::core::rql::lexer_ct::split_definitions(source).len() > 1 {
        return None;
    }
    let elements = elements(source)?;
    let mut parser = Parser { elements: &elements, at: 0 };
    let tree = parser.tree()?;
    if parser.at != elements.len() {
        return None;
    }
    let mut groups = Vec::new();
    let rendered = render(&tree, source, columns_of, &mut groups, false)?;
    if groups.is_empty() {
        return None;
    }
    // Everything outside the source reads the grouped relations by their
    // derived table's names, as does the source outside the groups (an
    // outer `ON`), which `render` already did.
    let head = format!("{}{} FROM", &trimmed[..select_at], select_list(&trimmed[select_at..from_at], &groups)?);
    let tail = rename(&trimmed[source_end..], &groups)?;
    Some(format!("{head} {} {}", rendered.trim(), tail.trim_start()).trim_end().to_string())
}

fn starts_with_word(text: &str, word: &str) -> bool {
    let t = text.trim_start();
    t.get(..word.len()).is_some_and(|h| h.eq_ignore_ascii_case(word))
        && !t[word.len()..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
}

/// One piece of a join source, by its span in the source.
#[derive(Debug, Clone, Copy)]
enum Element {
    Item(usize, usize),
    /// `LEFT OUTER JOIN`: where the phrase starts and ends.
    Join(usize, usize),
    /// An `ON` condition's text.
    On(usize, usize),
}

/// The source as items, JOIN phrases and ON conditions, in order. `None` for
/// a shape this does not read.
fn elements(source: &str) -> Option<Vec<Element>> {
    // (start, end, is_join)
    let mut markers: Vec<(usize, usize, bool)> = Vec::new();
    let mut from = 0;
    while let Some(at) = find_keyword(source, "JOIN", from) {
        let mut start = at;
        loop {
            let head = source[..start].trim_end();
            let word_at = head
                .rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .map_or(0, |p| p + head[p..].chars().next().map_or(1, char::len_utf8));
            let word = &head[word_at..];
            if JOIN_WORDS.iter().any(|w| word.eq_ignore_ascii_case(w)) {
                if word.eq_ignore_ascii_case("NATURAL") || word.eq_ignore_ascii_case("CROSS") {
                    return None;
                }
                start = word_at;
            } else {
                break;
            }
        }
        markers.push((start, at + "JOIN".len(), true));
        from = at + "JOIN".len();
    }
    let mut from = 0;
    while let Some(at) = find_keyword(source, "ON", from) {
        markers.push((at, at + "ON".len(), false));
        from = at + "ON".len();
    }
    if find_keyword(source, "USING", 0).is_some() || find_keyword(source, "LATERAL", 0).is_some() {
        return None;
    }
    markers.sort_by_key(|m| m.0);
    let mut out = Vec::with_capacity(markers.len() * 2 + 1);
    out.push(Element::Item(0, markers.first()?.0));
    for (k, &(start, end, is_join)) in markers.iter().enumerate() {
        let next = markers.get(k + 1).map_or(source.len(), |m| m.0);
        if is_join {
            out.push(Element::Join(start, end));
            out.push(Element::Item(end, next));
        } else {
            out.push(Element::On(end, next));
        }
    }
    Some(out)
}

#[derive(Debug)]
enum Node {
    Item(usize, usize),
    Join { left: Box<Node>, kind: (usize, usize), right: Box<Node>, on: (usize, usize) },
}

struct Parser<'a> {
    elements: &'a [Element],
    at: usize,
}

impl Parser<'_> {
    fn item(&mut self) -> Option<Node> {
        match self.elements.get(self.at)? {
            Element::Item(s, e) => {
                self.at += 1;
                Some(Node::Item(*s, *e))
            }
            _ => None,
        }
    }

    /// `item { JOIN right ON cond }`, left to right.
    fn tree(&mut self) -> Option<Node> {
        crate::core::stack_limit::must();
        let mut left = self.item()?;
        while let Some(Element::Join(s, e)) = self.elements.get(self.at).copied() {
            self.at += 1;
            let right = self.right()?;
            let Some(Element::On(cs, ce)) = self.elements.get(self.at).copied() else { return None };
            self.at += 1;
            left = Node::Join { left: Box::new(left), kind: (s, e), right: Box::new(right), on: (cs, ce) };
        }
        Some(left)
    }

    /// A JOIN's right side: an item, and the joins that follow it before
    /// this JOIN's own `ON` (the nested group).
    fn right(&mut self) -> Option<Node> {
        crate::core::stack_limit::must();
        let mut right = self.item()?;
        while let Some(Element::Join(s, e)) = self.elements.get(self.at).copied() {
            self.at += 1;
            let inner = self.right()?;
            let Some(Element::On(cs, ce)) = self.elements.get(self.at).copied() else { return None };
            self.at += 1;
            right = Node::Join { left: Box::new(right), kind: (s, e), right: Box::new(inner), on: (cs, ce) };
        }
        Some(right)
    }
}

/// A grouped relation: its label, the derived table's name, and its columns.
struct Grouped {
    label: String,
    derived: String,
    columns: Vec<String>,
}

/// The source as text, each nested group a derived table, recorded in
/// `groups`. `inside` is true within a group, where another group is not
/// read.
fn render(
    node: &Node,
    source: &str,
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
    groups: &mut Vec<Grouped>,
    inside: bool,
) -> Option<String> {
    crate::core::stack_limit::must();
    match node {
        Node::Item(s, e) => {
            let text = source[*s..*e].trim();
            // `(a x JOIN b y ON …)`: the parenthesised group.
            if text.starts_with('(') && matching_paren(text, 0) == Some(text.len() - 1) {
                let inner = &text[1..text.len() - 1];
                if find_keyword(inner, "JOIN", 0).is_some() && !starts_with_word(inner, "SELECT") {
                    if inside {
                        return None;
                    }
                    let elements = elements(inner)?;
                    let mut parser = Parser { elements: &elements, at: 0 };
                    let tree = parser.tree()?;
                    if parser.at != elements.len() {
                        return None;
                    }
                    return group(&tree, inner, columns_of, groups);
                }
            }
            Some(text.to_string())
        }
        Node::Join { left, kind, right, on } => {
            let left_text = render(left, source, columns_of, groups, inside)?;
            let right_text = match right.as_ref() {
                Node::Join { .. } if inside => return None,
                Node::Join { .. } => group(right, source, columns_of, groups)?,
                item => render(item, source, columns_of, groups, inside)?,
            };
            let on_text = source[on.0..on.1].trim();
            let on_text = if inside { on_text.to_string() } else { rename(on_text, groups)? };
            Some(format!("{} {} {} ON {}", left_text, source[kind.0..kind.1].trim(), right_text, on_text))
        }
    }
}

/// A nested group as a derived table over its relations' columns.
fn group(
    node: &Node,
    source: &str,
    columns_of: &dyn Fn(&str) -> Option<Vec<String>>,
    groups: &mut Vec<Grouped>,
) -> Option<String> {
    crate::core::stack_limit::must();
    let mut nested = Vec::new();
    let flat = render(node, source, columns_of, &mut nested, true)?;
    let relations = parse_from_clause(&flat).ok()?;
    let derived = format!("__nj{}", groups.last().and_then(|g| g.derived["__nj".len()..].parse::<usize>().ok()).map_or(0, |n| n + 1));
    let mut items = Vec::new();
    for relation in &relations {
        if groups.iter().any(|g| g.label.eq_ignore_ascii_case(&relation.label)) {
            return None;
        }
        let columns: Vec<String> = columns_of(&relation.table)?
            .into_iter()
            .filter(|c| !crate::core::rql::nullable::is_hidden(c))
            .collect();
        for column in &columns {
            items.push(format!("{}.{} AS {}", relation.label, quote(column), quote(&format!("{}__{}", relation.label, column))));
        }
        groups.push(Grouped { label: relation.label.clone(), derived: derived.clone(), columns });
    }
    if items.is_empty() {
        return None;
    }
    Some(format!("(SELECT {} FROM {}) AS {}", items.join(", "), flat, derived))
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// An identifier at `i`, bare or double-quoted: its name (a bare one as
/// written) and where it ends.
fn identifier(text: &str, i: usize) -> Option<(String, usize, bool)> {
    let bytes = text.as_bytes();
    if bytes.get(i) == Some(&b'"') {
        let mut j = i + 1;
        let mut name = String::new();
        while j < bytes.len() {
            if bytes[j] == b'"' {
                if bytes.get(j + 1) == Some(&b'"') {
                    name.push('"');
                    j += 2;
                    continue;
                }
                return Some((name, j + 1, true));
            }
            let c = text[j..].chars().next()?;
            name.push(c);
            j += c.len_utf8();
        }
        return None;
    }
    let end = i + text[i..].find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '$')).unwrap_or(text.len() - i);
    (end > i).then(|| (text[i..end].to_string(), end, false))
}

/// The select list renamed, an item that is only a grouped column keeping
/// its name (`pcv.id` is still `id`).
fn select_list(list: &str, groups: &[Grouped]) -> Option<String> {
    let items = crate::core::rql::join::split_top_level_commas(list);
    let mut out = Vec::with_capacity(items.len());
    for item in &items {
        let renamed = rename(item, groups)?;
        let bare = item.trim();
        let only_a_reference = renamed.trim() != bare
            && bare.split_once('.').is_some_and(|(label, column)| {
                let plain = |t: &str| !t.is_empty() && t.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
                let quoted = |t: &str| t.len() > 2 && t.starts_with('"') && t.ends_with('"') && !t[1..t.len() - 1].contains('"');
                (plain(label) || quoted(label)) && (plain(column) || quoted(column))
            });
        if only_a_reference {
            let column = bare.split_once('.').map(|(_, c)| c.trim_matches('"').to_string())?;
            let column = if bare.split_once('.').is_some_and(|(_, c)| c.starts_with('"')) { column } else { column.to_ascii_lowercase() };
            out.push(format!("{} AS {}", renamed.trim(), quote(&column)));
        } else {
            out.push(renamed);
        }
    }
    Some(format!(" {}", out.iter().map(|s| s.trim()).collect::<Vec<_>>().join(", ")))
}

/// `text` with each `label.column` of a grouped relation read from its
/// derived table. `None` for `label.*` or a column the relation lacks.
fn rename(text: &str, groups: &[Grouped]) -> Option<String> {
    if groups.is_empty() {
        return Some(text.to_string());
    }
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len() + 32);
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                i += 1;
            }
            b'"' | b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                let after_word = i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || matches!(bytes[i - 1], b'_' | b'$' | b'.'));
                let Some((first, end, quoted)) = identifier(text, i) else {
                    i += 1;
                    continue;
                };
                if after_word || bytes.get(end) != Some(&b'.') {
                    i = end;
                    continue;
                }
                let grouped = groups.iter().find(|g| if quoted { g.label == first } else { g.label.eq_ignore_ascii_case(&first) });
                let Some(grouped) = grouped else {
                    i = end;
                    continue;
                };
                if bytes.get(end + 1) == Some(&b'*') {
                    return None;
                }
                let (column, col_end, col_quoted) = identifier(text, end + 1)?;
                let stored = grouped
                    .columns
                    .iter()
                    .find(|c| if col_quoted { **c == column } else { c.eq_ignore_ascii_case(&column) })?;
                out.push_str(&text[copied..i]);
                out.push_str(&format!("{}.{}", grouped.derived, quote(&format!("{}__{}", grouped.label, stored))));
                copied = col_end;
                i = col_end;
            }
            _ => i += 1,
        }
    }
    out.push_str(&text[copied..]);
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns(table: &str) -> Option<Vec<String>> {
        match table {
            "d" => Some(vec!["id".into()]),
            "cv" => Some(vec!["id".into(), "nid".into()]),
            "dv" => Some(vec!["id".into(), "pub".into()]),
            _ => None,
        }
    }

    #[test]
    fn a_nested_join_is_a_derived_table() {
        let got = rewrite_statement(
            "SELECT d.id, pcv.id, pdv.pub FROM d LEFT JOIN cv pcv INNER JOIN dv pdv ON ((pcv.id = pdv.id) AND pdv.pub = 1) ON (d.id = pcv.nid) WHERE pdv.pub IS NULL ORDER BY d.id",
            &columns,
        )
        .unwrap();
        assert_eq!(
            got,
            "SELECT d.id, __nj0.\"pcv__id\" AS \"id\", __nj0.\"pdv__pub\" AS \"pub\" FROM d LEFT JOIN (SELECT pcv.\"id\" AS \"pcv__id\", pcv.\"nid\" AS \"pcv__nid\", \
             pdv.\"id\" AS \"pdv__id\", pdv.\"pub\" AS \"pdv__pub\" FROM cv pcv INNER JOIN dv pdv ON ((pcv.id = pdv.id) AND pdv.pub = 1)) AS __nj0 \
             ON (d.id = __nj0.\"pcv__nid\") WHERE __nj0.\"pdv__pub\" IS NULL ORDER BY d.id"
        );
        let parenthesised = rewrite_statement(
            "SELECT d.id, pcv.id, pdv.pub FROM d LEFT JOIN (cv pcv INNER JOIN dv pdv ON ((pcv.id = pdv.id) AND pdv.pub = 1)) ON (d.id = pcv.nid) WHERE pdv.pub IS NULL ORDER BY d.id",
            &columns,
        )
        .unwrap();
        assert_eq!(parenthesised, got);
    }

    /// Mutation caught: a statement with a WITH left as written, or a group
    /// over a CTE read with the columns of the table it hides.
    #[test]
    fn a_nested_join_after_a_with_is_read_too() {
        let query = "SELECT d.id, pdv.pub FROM d LEFT JOIN (cv pcv JOIN dv pdv ON pcv.id = pdv.id) ON d.id = pcv.nid \
                     LEFT JOIN w ON w.a = pdv.id";
        let alone = rewrite_statement(query, &columns).unwrap();
        assert!(alone.ends_with("LEFT JOIN w ON w.a = __nj0.\"pdv__id\""), "{alone}");
        assert_eq!(
            rewrite_statement(&format!("WITH w AS (SELECT 1 AS a) {query}"), &columns),
            Some(format!("WITH w AS (SELECT 1 AS a) {alone}"))
        );
        assert_eq!(rewrite_statement(&format!("WITH cv AS (SELECT 1 AS id) {query}"), &columns), None);
    }

    #[test]
    fn a_leading_parenthesised_join_is_the_join() {
        assert_eq!(
            unwrap_leading_group("select count(*) from (pa join pb on pa.id = pb.id)").as_deref(),
            Some("select count(*) from  pa join pb on pa.id = pb.id ")
        );
        assert_eq!(
            unwrap_leading_group("select * from ((pa join pb using (id)) join pc using (id))").as_deref(),
            Some("select * from   pa join pb using (id)  join pc using (id) ")
        );
        assert_eq!(unwrap_leading_group("select * from (select 1) s join t on true"), None);
        assert_eq!(unwrap_leading_group("select * from (a join b on a.i = b.i) as j"), None);
        // After a comma as well.
        assert_eq!(
            unwrap_leading_group("select * from a, (b join c using (id)) where a.id = 1").as_deref(),
            Some("select * from a, b join c using (id) where a.id = 1")
        );
        assert_eq!(unwrap_leading_group("select * from a, (select 1 from b join c using (id)) x"), None);
        // Crossed, it is the same as after a comma.
        assert_eq!(
            unwrap_leading_group("select * from a cross join (b right join c on b.i = c.i) where a.id = 1").as_deref(),
            Some("select * from a, b right join c on b.i = c.i where a.id = 1")
        );
        assert_eq!(unwrap_leading_group("select * from a cross join (select 1 from b join c using (id)) x"), None);
        assert_eq!(unwrap_leading_group("select * from a cross join b join (c join d on c.i = d.i) on a.i = d.i"), None);
    }

    #[test]
    fn a_flat_join_and_what_it_cannot_read_are_left_alone() {
        for sql in [
            "SELECT d.id FROM d JOIN cv ON d.id = cv.nid JOIN dv ON dv.id = cv.id",
            "SELECT pcv.* FROM d LEFT JOIN cv pcv INNER JOIN dv pdv ON pcv.id = pdv.id ON d.id = pcv.nid",
            "SELECT d.id FROM d LEFT JOIN zz pcv INNER JOIN dv pdv ON pcv.id = pdv.id ON d.id = pcv.nid",
            "SELECT d.id FROM d LEFT JOIN cv pcv INNER JOIN dv pdv USING (id) ON d.id = pcv.nid",
            "SELECT pcv.nope FROM d LEFT JOIN cv pcv INNER JOIN dv pdv ON pcv.id = pdv.id ON d.id = pcv.nid",
        ] {
            assert_eq!(rewrite_statement(sql, &columns), None, "{sql}");
        }
    }

    #[test]
    fn two_groups_and_a_string_that_looks_like_a_reference() {
        let got = rewrite_statement(
            "SELECT pcv.id, x.pub, 'pcv.id' FROM d LEFT JOIN cv pcv INNER JOIN dv pdv ON pcv.id = pdv.id ON d.id = pcv.nid \
             LEFT JOIN cv c2 INNER JOIN dv x ON c2.id = x.id ON d.id = c2.nid",
            &columns,
        )
        .unwrap();
        assert!(got.starts_with("SELECT __nj0.\"pcv__id\" AS \"id\", __nj1.\"x__pub\" AS \"pub\", 'pcv.id' FROM d LEFT JOIN (SELECT"), "{got}");
        assert!(got.ends_with("AS __nj1 ON d.id = __nj1.\"c2__nid\""), "{got}");
    }
}
