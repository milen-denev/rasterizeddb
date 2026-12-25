//! What a table must have to become a partition, and a partition whose
//! columns are in another order than the parent's: PostgreSQL attaches one,
//! and matches the columns by name.

use super::*;
use crate::core::rql::type_modifier::{precision_of, scale_of};
use crate::core::rql::{expr, nullable, unique_key};

/// Why the table `name` cannot be a partition of `loaded`, if it cannot: a
/// column too many, missing or of another type, one generated in one of the
/// two alone, an identity of its own, or a NOT NULL or CHECK of the parent it
/// does not hold its rows to.
pub(super) fn refusal(loaded: &Loaded, theirs: &TableSchema, name: &str) -> Option<Failure> {
    let ours = &loaded.schema;
    let parent = &loaded.parent.name;
    let columns = visible_fields(theirs);
    if let Some(more) = columns.iter().find(|c| field(&loaded.fields, &c.name).is_none()) {
        return Some(refuse("42804", format!("table \"{name}\" contains column \"{}\" not found in parent \"{parent}\"", more.name)));
    }
    // (Its numbers come from the parent. A partition that was detached has
    // none either: `DETACH` drops it.)
    let identity = |c: &&SchemaField| crate::core::rql::column_default::identity_of(&c.name, &theirs.defaults).is_some();
    if let Some(own) = columns.iter().find(identity) {
        return Some(refuse(
            "55000",
            format!(
                "table \"{name}\" being attached contains an identity column \"{}\" (DETAIL: The new partition may not contain an \
                 identity column.)",
                own.name
            ),
        ));
    }
    let numeric = |column: &str, schema: &TableSchema| {
        precision_of(column, &schema.type_modifiers).map(|p| (p, scale_of(column, &schema.type_modifiers)))
    };
    // (Its expression may be another: a partition computes its own.)
    let generated = |column: &str, schema: &TableSchema| {
        schema.generated.iter().any(|g| !g.is_deleted && g.column.eq_ignore_ascii_case(column))
    };
    for our in &loaded.fields {
        let Some(their) = field(&columns, &our.name) else {
            return Some(refuse("42804", format!("child table is missing column \"{}\"", our.name)));
        };
        let same = our.db_type == their.db_type
            && our.without_time_zone == their.without_time_zone
            && our.json_text == their.json_text
            && our.cidr == their.cidr
            && our.text_typmod() == their.text_typmod()
            && numeric(&our.name, ours) == numeric(&their.name, theirs);
        if !same {
            return Some(refuse("42804", format!("child table \"{name}\" has different type for column \"{}\"", our.name)));
        }
        if !nullable::is_nullable(&our.name, &ours.fields) && nullable::is_nullable(&their.name, &theirs.fields) {
            return Some(refuse("42804", format!("column \"{}\" in child table \"{name}\" must be marked NOT NULL", our.name)));
        }
        let (computed, theirs_computed) = (generated(&our.name, ours), generated(&their.name, theirs));
        if computed != theirs_computed {
            let must = if computed { "must" } else { "must not" };
            return Some(refuse("42804", format!("column \"{}\" in child table {must} be a generated column", our.name)));
        }
    }
    // (Its files are taken over whole, column by column.)
    if loaded.parent.analytics.is_some() && !columns.iter().map(|c| &c.name).eq(loaded.fields.iter().map(|c| &c.name)) {
        return Some(refuse("42804", format!("table \"{name}\" must have the columns of the analytics table \"{parent}\" in the same order")));
    }
    // The table's columns by the parent's fields too: what is compared is
    // what the conditions say, not where a column is kept.
    let meaning = |text: &str| match expr::parse_cond(text, &ours.fields) {
        Ok(condition) => format!("{condition:?}"),
        Err(_) => text.split_whitespace().collect::<String>().to_ascii_lowercase(),
    };
    let held: Vec<String> = theirs.checks.iter().filter(|c| !c.is_deleted).map(|c| meaning(&c.expression)).collect();
    // (By what they say alone: a partition made by `PARTITION OF` has them
    // under names of its own here.)
    let missing = ours.checks.iter().find(|c| !c.is_deleted && !held.contains(&meaning(&c.expression)))?;
    Some(refuse("42804", format!("child table is missing constraint \"{}\"", missing.name)))
}

/// The statements that give the table `name`, attached to the parent, the
/// primary key and the unique ones of it that it does not have.
pub(super) fn keys_to_add(database: &Database, loaded: &Loaded, name: &str) -> Vec<String> {
    use crate::core::rql::collation::base_of_key;
    let Some(view) = database.schema_view(name) else { return Vec::new() };
    // Each key's columns, whichever way they are listed, its predicate,
    // whether its NULLs are equal, and what an exclusion compares.
    type Key = (Vec<String>, Option<String>, bool, Option<String>);
    let rule = crate::core::rql::exclusion::rule;
    let key = |columns: &[String], predicate: Option<&String>, nulls_equal: bool| -> Key {
        let mut columns: Vec<String> = columns.iter().map(|c| c.trim().to_ascii_lowercase()).collect();
        columns.sort_unstable();
        (columns, predicate.cloned(), nulls_equal, None)
    };
    let has = |schema: &TableSchema| -> Vec<Key> {
        let single = schema.fields.iter().filter(|f| !f.is_deleted && f.is_unique);
        let several = schema.unique_keys.iter().filter(|k| !k.is_deleted);
        single
            .map(|f| key(std::slice::from_ref(&f.name), None, false))
            .chain(several.map(|k| {
                let mut own = key(&k.columns, k.predicate.as_ref(), k.nulls_equal);
                own.3 = rule(k);
                own
            }))
            .chain(unique_key::primary_key_of(schema).map(|k| key(&k.columns, None, false)))
            .collect()
    };
    let (theirs, their_primary) = (has(view.schema()), unique_key::primary_key_of(view.schema()));
    drop(view);
    let ours = &loaded.schema;
    let table = quote_ident(name);
    let list = |columns: &[String]| columns.iter().map(|c| quote_ident(&base_of_key(c.trim()))).collect::<Vec<_>>().join(", ");
    let mut out = Vec::new();
    let mut made: Vec<Key> = Vec::new();
    if let Some(primary) = unique_key::primary_key_of(ours) {
        let own = key(&primary.columns, None, false);
        if their_primary.is_none_or(|k| key(&k.columns, None, false) != own) {
            let deferral = unique_key::deferral_of(ours, &primary.name).sql();
            out.push(format!("ALTER TABLE {table} ADD PRIMARY KEY ({}){deferral}", list(&primary.columns)));
        }
        made.push(own);
    }
    let single = ours.fields.iter().filter(|f| !f.is_deleted && f.is_unique);
    for column in single {
        let own = key(std::slice::from_ref(&column.name), None, false);
        if !theirs.contains(&own) && !made.contains(&own) {
            out.push(format!("ALTER TABLE {table} ADD UNIQUE ({})", quote_ident(&base_of_key(&column.name))));
            made.push(own);
        }
    }
    for k in ours.unique_keys.iter().filter(|k| !k.is_deleted) {
        let mut own = key(&k.columns, k.predicate.as_ref(), k.nulls_equal);
        own.3 = rule(k);
        if theirs.contains(&own) || made.contains(&own) {
            continue;
        }
        let shown = |c: &str| crate::core::rql::exclusion::shown_column(c, &ours.generated);
        if let Some(clause) = crate::core::rql::exclusion::definition(k, shown) {
            out.push(format!("ALTER TABLE {table} ADD {clause}"));
        } else if k.is_index() {
            // As the parent's own statement made it: a predicate, an
            // expression, an order.
            let made_by = |s: &&String| {
                let (toks, _) = lock_set::tokens_spanned(s);
                toks.get(1).is_some_and(|t| lock_set::is_kw(t, "UNIQUE"))
                    && toks.iter().any(|t| matches!(t, Tok::Word { text, quoted } if lock_set::word_text(text, *quoted).eq_ignore_ascii_case(&k.name)))
            };
            out.push(match loaded.parent.recipe.iter().rev().find(made_by) {
                Some(statement) => dp::retarget(statement, &loaded.parent.name, name),
                // One the client gave no name.
                None => {
                    let nulls = if k.nulls_equal { " NULLS NOT DISTINCT" } else { "" };
                    let only = k.predicate.as_ref().map(|p| format!(" WHERE {p}")).unwrap_or_default();
                    format!("CREATE UNIQUE INDEX ON {table} ({}){nulls}{only}", list(&k.columns))
                }
            });
        } else {
            let nulls = if k.nulls_equal { "NULLS NOT DISTINCT " } else { "" };
            out.push(format!("ALTER TABLE {table} ADD UNIQUE {nulls}({}){}", list(&k.columns), k.deferral.sql()));
        }
        made.push(own);
    }
    out
}

/// The statements that give the table `name`, attached to the parent, the
/// plain indexes of it that it does not have, as a partition made by
/// `PARTITION OF` gets them.
pub(super) async fn indexes_to_add(
    database: &Arc<Database>,
    state: &mut SessionState,
    loaded: &Loaded,
    name: &str,
) -> io::Result<Result<Vec<String>, Failure>> {
    let is_plain = |sql: &&String| {
        let (toks, _) = lock_set::tokens_spanned(sql);
        toks.first().is_some_and(|t| lock_set::is_kw(t, "CREATE")) && toks.get(1).is_some_and(|t| lock_set::is_kw(t, "INDEX"))
    };
    let mut wanted: Vec<&String> = loaded.parent.recipe.iter().filter(is_plain).collect();
    // (A column-only table takes none: its row groups are pruned.)
    let takes_none = database.schema_view(name).is_none_or(|view| view.schema().special.is_column_only());
    if wanted.is_empty() || takes_none {
        return Ok(Ok(Vec::new()));
    }
    // Each index of the two, by its name and by what it is over.
    let parent = loaded.parent.name.as_str();
    let literal = crate::auth::quote;
    let sql = format!(
        "SELECT tablename, indexname, indexdef FROM pg_catalog.pg_indexes WHERE tablename IN ({}, {})",
        literal(parent),
        literal(name)
    );
    let rows = match query(database, state, &sql).await? {
        Ok(rows) => rows.rows,
        Err(e) => return Ok(Err(engine(e))),
    };
    let (mut above, mut own, mut names) = (Vec::new(), Vec::new(), Vec::new());
    for row in rows {
        let [Some(table), Some(index), Some(text)] = row.as_slice() else { continue };
        let Some(over) = crate::core::rql::join::find_keyword(text, "USING", 0).map(|at| text[at..].to_string()) else { continue };
        if table.eq_ignore_ascii_case(name) {
            own.push(over);
            names.push(index.to_lowercase());
        } else {
            above.push((index.to_lowercase(), over));
        }
    }
    // One the client gave no name was given it by its columns: whichever it
    // is, it is there when all of the parent's are.
    let all = above.iter().all(|(_, over)| own.contains(over));
    wanted.retain(|sql| match dp::created_index(sql) {
        Some(index) => above.iter().find(|(n, _)| *n == index).is_none_or(|(_, over)| !own.contains(over)),
        None => !all,
    });
    let made = |sql: &String| {
        let text = dp::retarget(sql, parent, name);
        // Another index of the table has the name already.
        let taken = dp::created_index(&text).is_some_and(|index| names.contains(&index));
        let over = dp::created_index(sql).filter(|_| taken).and_then(|index| above.iter().find(|(n, _)| *n == index));
        over.map_or(text, |(_, over)| format!("CREATE INDEX ON {} {over}", quote_ident(name)))
    };
    Ok(Ok(wanted.into_iter().map(made).collect()))
}

/// Whether the partition `name` has its columns in the parent's order, so
/// that what is by place in a statement is the same in both.
pub(super) fn in_parents_order(database: &Database, loaded: &Loaded, name: &str) -> bool {
    database.schema_view(name).is_none_or(|view| {
        let mut theirs: Vec<(u64, &str)> = view
            .schema()
            .fields
            .iter()
            .filter(|f| !f.is_deleted && !nullable::is_hidden(&f.name))
            .map(|f| (f.write_order, f.name.as_str()))
            .collect();
        theirs.sort_unstable_by_key(|(order, _)| *order);
        theirs.iter().map(|(_, name)| *name).eq(loaded.fields.iter().map(|f| f.name.as_str()))
    })
}

/// The edits of `stmt` that write out each `*` of its `RETURNING` as the
/// parent's columns, for a partition that has them in another order. (A whole
/// row was written out as the parent's columns before, `rql::whole_rows`; one
/// that was not is refused, as it would be the partition's.) The statement
/// itself is at `start`, behind its `WITH`.
pub(super) fn returned_by_name(
    stmt: &str,
    start: usize,
    target: &lock_set::RelationRef,
    loaded: &Loaded,
) -> Result<Vec<(std::ops::Range<usize>, String)>, Failure> {
    let (toks, spans) = lock_set::tokens_spanned(stmt);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, w));
    let mut depth = 0usize;
    let mut top: Vec<usize> = Vec::new();
    for (i, t) in toks.iter().enumerate() {
        match t {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth = depth.saturating_sub(1),
            _ if depth == 0 && spans[i].start >= start => top.push(i),
            _ => {}
        }
    }
    let returning = top.iter().copied().rev().find(|&i| kw(i, "RETURNING"));
    let after = top.iter().copied().find(|&i| spans[i].start >= target.span.end);
    // The target's name in the statement.
    let own = match after.filter(|_| target.aliased).map(|i| if kw(i, "AS") { i + 1 } else { i }).and_then(|i| toks.get(i)) {
        Some(Tok::Word { text, quoted }) => lock_set::word_text(text, *quoted),
        _ => target.name.clone(),
    };
    // `WITH (OLD AS o, NEW AS n)` gives the two rows names, before the items.
    let mut rows = vec![own.clone(), "old".to_string(), "new".to_string()];
    let end = toks.len();
    let mut first = returning.map_or(end, |at| at + 1);
    if kw(first, "WITH") && toks.get(first + 1) == Some(&Tok::Punct('(')) {
        while first < toks.len() && toks[first] != Tok::Punct(')') {
            if kw(first, "AS")
                && let Some(Tok::Word { text, quoted }) = toks.get(first + 1)
            {
                rows.push(lock_set::word_text(text, *quoted));
            }
            first += 1;
        }
        first += 1;
    }
    let returning = returning.unwrap_or(end);
    // Before its `RETURNING` the statement has the target's own name alone.
    let is_row = |i: usize, word: &str| {
        let rows = if i < first { std::slice::from_ref(&own) } else { &rows[..] };
        rows.iter().any(|n| word.eq_ignore_ascii_case(n)) && field(&loaded.fields, word).is_none()
    };
    let inserts = crate::core::sql_scan::starts_with_keyword(stmt[start..].trim_start(), "INSERT");
    // What an `INSERT` writes is a query of its own, up to `ON CONFLICT`.
    let from = match inserts {
        true => top.iter().copied().find(|&i| kw(i, "CONFLICT")).unwrap_or(first),
        false => after.unwrap_or(first),
    };
    // Another relation's columns are in a `*` beside the target's.
    let joined = top.iter().any(|&i| i < returning && spans[i].start >= target.span.end && (kw(i, "FROM") || kw(i, "USING")))
        && !inserts;
    // What the other relations of the statement are called, for a `*` that
    // has their columns too; `None` where that is not told by the text.
    let beside = || -> Option<Vec<String>> {
        let at = top.iter().position(|&i| i < returning && spans[i].start >= target.span.end && (kw(i, "FROM") || kw(i, "USING")))?;
        let until = |i: &usize| *i < returning && !kw(*i, "WHERE");
        let mut names = Vec::new();
        let mut last = None;
        for i in top[at + 1..].iter().copied().take_while(until) {
            match &toks[i] {
                Tok::Punct(',') => names.push(last.take()?),
                Tok::Word { .. } if ["JOIN", "ORDINALITY", "TABLESAMPLE"].iter().any(|w| kw(i, w)) => return None,
                Tok::Word { .. } => last = stmt.get(spans[i].clone()).map(str::to_string),
                _ => {}
            }
        }
        names.push(last?);
        Some(names)
    };
    let refused = |what: &str| {
        refuse(
            "0A000",
            format!(
                "{what} is not supported here: a partition of \"{}\" has its columns in another order; name the columns",
                loaded.parent.name
            ),
        )
    };
    let every = |of: Option<&str>| {
        let columns = loaded.fields.iter().map(|f| match of {
            Some(of) => format!("{of}.{}", quote_ident(&f.name)),
            None => quote_ident(&f.name),
        });
        columns.collect::<Vec<_>>().join(", ")
    };
    // The row in a call, a cast or a comparison: `row_to_json(t)`, `t::text`,
    // `(t).a`. (After any other word it is an alias, or a table of a query.)
    let read_whole = |i: usize| match &toks[i - 1] {
        Tok::Punct('.' | ')' | ']') | Tok::Other => false,
        Tok::Punct(_) => true,
        _ => ["RETURNING", "AND", "OR", "NOT", "CASE", "WHEN", "THEN", "ELSE", "DISTINCT", "SELECT", "WHERE", "IN", "LIKE"].iter().any(|w| kw(i - 1, w)),
    };
    let whole = (from.max(1)..end).filter(|i| *i < returning || *i >= first).any(|i| match &toks[i] {
        Tok::Word { text, quoted } => {
            !matches!(toks.get(i + 1), Some(Tok::Punct('.' | '(')))
                && (i == first || read_whole(i))
                && is_row(i, &lock_set::word_text(text, *quoted))
        }
        _ => false,
    });
    if whole {
        return Err(refused("a whole row of the table"));
    }
    let mut edits = Vec::new();
    for &i in top.iter().filter(|&&i| i >= first) {
        if i != first && toks[i - 1] != Tok::Punct(',') {
            continue;
        }
        match &toks[i] {
            Tok::Punct('*') if joined => {
                let Some(others) = beside() else {
                    return Err(refused("RETURNING * of a statement that joins other tables this way"));
                };
                let others: String = others.iter().map(|name| format!(", {name}.*")).collect();
                edits.push((spans[i].clone(), format!("{}{others}", every(Some(&quote_ident(&own))))));
            }
            Tok::Punct('*') => edits.push((spans[i].clone(), every(None))),
            Tok::Word { text, quoted } => {
                let word = lock_set::word_text(text, *quoted);
                if rows.iter().any(|n| word.eq_ignore_ascii_case(n)) && toks.get(i + 1) == Some(&Tok::Punct('.')) && toks.get(i + 2) == Some(&Tok::Punct('*')) {
                    edits.push((spans[i].start..spans[i + 2].end, every(stmt.get(spans[i].clone()))));
                }
            }
            _ => {}
        }
    }
    Ok(edits)
}
