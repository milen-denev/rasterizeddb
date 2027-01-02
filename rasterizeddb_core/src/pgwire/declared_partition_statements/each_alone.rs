//! A read of a partitioned table that asks for its rows as they are, or for
//! values made of each row alone, as the `UNION ALL` of the same read of each
//! partition. Its rows go to the client as the partitions are read
//! (`rql::union_stream`): as a query over a derived table of all of them it
//! wrote every row into a relation of its own first.

use super::*;

/// `stmt`, a `SELECT` of the parent `loaded` alone and nothing after its
/// `WHERE`, as that; `None` where it is anything else, or a partition is
/// columnar: the vectorised engine reads those, and holds no answer whole.
/// The read of the first partition is beside it, for [`chosen`].
pub(super) fn text(database: &Database, stmt: &str, loaded: &Loaded) -> Option<(String, String)> {
    let (stmt, limit) = limited(stmt);
    let of = lock_set::single_relation(stmt).filter(|of| of.name.eq_ignore_ascii_case(&loaded.parent.name))?;
    let mut partitions = loaded.parent.reachable(&constraints(loaded, &of.conjuncts));
    in_key_order(loaded, &mut partitions);
    if partitions.len() < 2
        || partitions.iter().any(|p| database.schema_view(&p.name).is_none_or(|v| v.schema().special.is_columnar()))
    {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let kw = |t: &Tok<'_>, words: &[&str]| words.iter().any(|w| lock_set::is_kw(t, w));
    // Nothing done to the rows together, and nothing of a row that only the
    // partition or the table's row type could say.
    const TOGETHER: &[&str] = &[
        "DISTINCT", "GROUP", "ORDER", "LIMIT", "OFFSET", "HAVING", "WINDOW", "FOR", "FETCH", "ctid", "xmin", "xmax", "cmin", "cmax",
        "tableoid",
    ];
    let own = of.alias.as_deref().unwrap_or(&of.name).trim_matches('"').to_string();
    let is_own = |t: &Tok<'_>| match t {
        Tok::Word { text, quoted } => if *quoted { *text == own } else { text.eq_ignore_ascii_case(&own) },
        _ => false,
    };
    let dot = Tok::Punct('.');
    let name_at = spans.iter().position(|s| s.start >= of.name_span.start)?;
    for (i, t) in toks.iter().enumerate() {
        if kw(t, TOGETHER) {
            return None;
        }
        // The relation's name as a value, not where the `FROM` gives it.
        let given = i + 1 >= name_at && of.condition.as_ref().is_none_or(|c| spans[i].start < c.start);
        if !given && is_own(t) && toks.get(i + 1) != Some(&dot) {
            return None;
        }
    }
    // The end of the statement right after its condition, or its alias. (Up
    // to the last word: a comment after it would take in the next `SELECT`.)
    let last = toks.iter().rposition(|t| *t != Tok::Punct(';'))?;
    let end = spans[last].end;
    let condition_at = match &of.condition {
        Some(c) if c.end < end => return None,
        Some(c) => spans.iter().position(|s| s.start >= c.start)?,
        None => last + 1,
    };
    let named = spans.iter().position(|s| s.start >= of.name_span.end).unwrap_or(toks.len());
    // (Before a condition stands its `WHERE`.)
    let between = toks.get(named..condition_at.checked_sub(usize::from(of.condition.is_some()))?)?;
    match (between, &of.alias) {
        ([], None) | ([_], Some(_)) => {}
        ([word, _], Some(_)) if kw(word, &["AS"]) => {}
        _ => return None,
    }
    let from = name_at.checked_sub(1)?;
    if from < 2 || !kw(&toks[0], &["SELECT"]) || !kw(&toks[from], &["FROM"]) || kw(&toks[1], &["ALL"]) {
        return None;
    }
    let every = || loaded.fields.iter().map(|f| quote_ident(&f.name)).collect::<Vec<_>>().join(", ");
    let mut items: Vec<String> = Vec::new();
    for item in toks[1..from].split(|t| *t == Tok::Punct(',')) {
        // (Where the item is: a slice of the tokens before `FROM`.)
        let at = (item.as_ptr() as usize - toks.as_ptr() as usize) / std::mem::size_of::<Tok<'_>>();
        match item {
            [] => return None,
            [Tok::Punct('*')] => items.push(every()),
            [name, point, Tok::Punct('*')] if *point == dot && is_own(name) => items.push(every()),
            // A call may be of a function that takes the rows together, gives
            // several, or another value each time.
            _ if !only_groups(item) => return None,
            _ => items.push(stmt.get(spans[at].start..spans[at + item.len() - 1].end)?.to_string()),
        }
    }
    let alias = of.alias.clone().unwrap_or_else(|| quote_ident(&of.name));
    let condition = match &of.condition {
        Some(c) => format!(" WHERE {}", stmt.get(c.start..end)?.trim()),
        None => String::new(),
    };
    let items = items.join(", ");
    let each: Vec<String> =
        partitions.iter().map(|p| format!("SELECT {items} FROM {} AS {alias}{condition}", quote_ident(&p.name))).collect();
    let limit = limit.map(|n| format!(" LIMIT {n}")).unwrap_or_default();
    Some((each[0].clone(), each.join(" UNION ALL ") + &limit))
}

/// `stmt` without the `LIMIT` it ends with, and that: where its rows are read
/// in parts, so that those before one that fails are given first
/// (`row::late_error`).
fn limited(stmt: &str) -> (&str, Option<u64>) {
    if !crate::core::row::late_error::watched() {
        return (stmt, None);
    }
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let last = toks.iter().rposition(|t| *t != Tok::Punct(';')).filter(|last| *last > 0 && lock_set::is_kw(&toks[*last - 1], "LIMIT"));
    let count = last.and_then(|last| Some((spans[last - 1].start, stmt.get(spans[last].clone())?.trim().parse().ok()?)));
    match count {
        Some((at, n)) => (&stmt[..at], Some(n)),
        None => (stmt, None),
    }
}

/// Whether what `item` has in parentheses is grouped by them: no call, no
/// query and no list.
fn only_groups(item: &[Tok<'_>]) -> bool {
    let mut open = 0usize;
    for (i, t) in item.iter().enumerate() {
        match t {
            Tok::Punct('(') => {
                let query = item.get(i + 1).is_some_and(|t| ["SELECT", "WITH", "VALUES"].iter().any(|w| lock_set::is_kw(t, w)));
                if query || i > 0 && matches!(item[i - 1], Tok::Word { .. }) {
                    return false;
                }
                open += 1;
            }
            Tok::Punct(')') if open == 0 => return false,
            Tok::Punct(')') => open -= 1,
            _ => {}
        }
    }
    open == 0
}

/// What to run: `planned` as it is, or its rows by partition where the union
/// is described as one partition's rows are (the text of a set operation does
/// not always tell a type or a scale) and no policy holds the session's role
/// to some of them.
pub(super) async fn chosen(database: &Arc<Database>, state: &SessionState, planned: Planned) -> Rewrite {
    let Some((one, alone)) = planned.alone else { return planned.rewrite };
    let described = |sql: &str| recognize_query_purpose(sql).and_then(|purpose| result_description(database, &purpose).ok());
    let alike = described(&alone).is_some_and(|is| is.0.is_some() && described(&one) == Some(is))
        && crate::core::rql::executor::branches_of_unknown_type(&alone, database, false).is_empty();
    if !alike || Box::pin(policy_paths::held_refusal(database, state, std::slice::from_ref(&alone), "")).await.is_some() {
        return planned.rewrite;
    }
    Rewrite::Text(alone)
}
