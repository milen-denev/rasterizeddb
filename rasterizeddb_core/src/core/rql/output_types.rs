//! The enum types and domains of what a statement computes, where only the
//! statement's text says them: in the columns of a `CREATE TABLE … AS`, and
//! as the answer of `pg_typeof`.
//!
//! A value of either is stored as its base type, which is all the engine
//! knows of it once `user_types` and `domains` have written the casts. This
//! runs before them, over the statement as it was written, with the types
//! [`enum_order`] finds for each operand:
//!
//! - `CREATE TABLE t (a) AS SELECT max(m), 1` names its columns
//!   `("a\u{1}mood", "\u{1}")`: the name given, if any, then the type.
//!   `ctas::parse` takes them apart. A name is what every pass between here
//!   and there keeps as it is; a comment is not.
//! - `pg_typeof(max(m))` becomes `pg_typeof(max(m), '__rdb:mood')`, whose
//!   argument stays, as an aggregate in it decides how many rows there are.

use rclite::Arc;

use super::enum_order::{self, ARRAY, Typed};
use super::user_types::{self, EnumType, Refusal, Relations, refusal, told_name};
use super::{ctas, domains};
use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};

/// What a type's name follows in the second argument of `pg_typeof`.
pub(crate) const NAMED: &str = "__rdb:";

/// `sql` with those types written into it; `None` when it has neither, or
/// computes no value of such a type.
pub(crate) async fn rewrite(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    user_types::ensure_loaded(database).await;
    domains::ensure_loaded(database).await;
    if database.types.is_empty() && database.domains.is_empty() {
        return Ok(None);
    }
    let head = after_leading_comments(sql).trim_start();
    let creates = (starts_with_keyword(head, "CREATE") || starts_with_keyword(head, "WITH"))
        && contains_ignore_ascii_case(sql, b"create")
        && !sql.contains(ctas::TYPE_MARK);
    if !creates && !contains_ignore_ascii_case(sql, b"pg_typeof") {
        return Ok(None);
    }
    let enums = user_types::load(database, None, tx).await.map_err(|e| refusal("XX000", e))?;
    let defs: Vec<EnumType> = domains::load(database, None, tx)
        .await
        .map_err(|e| refusal("XX000", e))?
        .into_iter()
        .map(|domain| EnumType { name: domain.name, labels: Vec::new() })
        .collect();
    let relations = Box::pin(user_types::relations_of(database, sql, tx)).await?;
    let of_domains = Relations {
        tables: relations.tables.iter().map(|(table, columns)| (table.clone(), of_domains(database, relations.kept(table), columns))).collect(),
        views: relations.views.clone(),
        temporary: Vec::new(),
    };
    let found = relations.resolved(&enums);
    let labelled = enum_order::types_in(sql, &enums, &|name| found.get(name).cloned(), false);
    let found = of_domains.resolved(&defs);
    let of_domains = enum_order::types_in(sql, &defs, &|name| found.get(name).cloned(), true);
    Ok(written(sql, (labelled, &enums), (of_domains, &defs), creates))
}

/// `columns` of `table`, each with the domain it is of.
fn of_domains(
    database: &Arc<Database>,
    table: &str,
    columns: &[(String, Option<(String, bool)>)],
) -> Vec<(String, Option<(String, bool)>)> {
    let view = database.schema_view(table);
    columns
        .iter()
        .map(|(column, _)| {
            let domain = view.as_ref().and_then(|v| super::type_changes::domain_of(v.schema(), column));
            (column.clone(), domain.map(|d| (d, false)))
        })
        .collect()
}

/// `sql` with the types found. A domain comes before the enum it is over.
fn written(sql: &str, labelled: (Typed, &[EnumType]), of_domains: (Typed, &[EnumType]), creates: bool) -> Option<String> {
    let shown = |ty: usize, defs: &[EnumType]| {
        let array = if ty & ARRAY != 0 { "[]" } else { "" };
        defs.get(ty & !ARRAY).map(|def| (def.name.clone(), array))
    };
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let mut placed: Vec<usize> = Vec::new();
    for (typed, defs) in [&of_domains, &labelled] {
        for (at, ty) in &typed.calls {
            // (A part of a recursive query is read twice.)
            if let Some((name, array)) = shown(*ty, defs)
                && !placed.contains(at)
            {
                placed.push(*at);
                edits.push((*at, *at, format!(", {}", crate::auth::quote(&format!("{NAMED}{}{array}", told_name(&name))))));
            }
        }
    }
    if creates && let Some(made) = of_domains.0.table.as_ref().or(labelled.0.table.as_ref()) {
        let columns = |(typed, _): &(Typed, &[EnumType])| typed.table.as_ref().map_or(Vec::new(), |t| t.columns.clone());
        let (domain, label) = (columns(&of_domains), columns(&labelled));
        let mut any = false;
        let list: Vec<String> = (0..domain.len().max(label.len()).max(made.names.len()))
            .map(|k| {
                // An array of a domain is one of its base type here.
                let ty = domain
                    .get(k)
                    .and_then(|c| c.filter(|ty| ty & ARRAY == 0))
                    .and_then(|ty| shown(ty, of_domains.1))
                    .or_else(|| label.get(k).copied().flatten().and_then(|ty| shown(ty, labelled.1)));
                any |= ty.is_some();
                let (name, array) = ty.unwrap_or_default();
                let column = made.names.get(k).map_or("", String::as_str);
                format!("\"{}\"", format!("{column}{}{name}{array}", ctas::TYPE_MARK).replace('"', "\"\""))
            })
            .collect();
        if any {
            edits.push((made.list.start, made.list.end, format!(" ({})", list.join(", "))));
        }
    }
    (!edits.is_empty()).then(|| super::whole_rows::with_edits(sql, edits))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn types(names: &[&str]) -> Vec<EnumType> {
        names.iter().map(|name| EnumType { name: name.to_string(), labels: vec!["sad".into(), "ok".into()] }).collect()
    }

    fn rewritten(sql: &str) -> Option<String> {
        let (enums, defs) = (types(&["mood", "Odd"]), types(&["pos", "five"]));
        let table = |name: &str, own: [Option<usize>; 4]| {
            (name == "t").then(|| ["m", "ms", "p", "f"].iter().zip(own).map(|(c, ty)| (c.to_string(), ty)).collect::<enum_order::Columns>())
        };
        let labelled = enum_order::types_in(sql, &enums, &|name| table(name, [Some(0), Some(ARRAY), None, None]), false);
        let of_domains = enum_order::types_in(sql, &defs, &|name| table(name, [None, None, Some(0), Some(1)]), true);
        written(sql, (labelled, &enums), (of_domains, &defs), !sql.contains(ctas::TYPE_MARK))
    }

    #[test]
    fn a_table_made_of_a_query_is_told_its_types() {
        let made = |sql: &str| rewritten(sql).map(|text| text.replace(ctas::TYPE_MARK, "~"));
        assert_eq!(
            made("CREATE TABLE x AS SELECT max(m), p, p + 1, ms FROM t").as_deref(),
            Some("CREATE TABLE x (\"~mood\", \"~pos\", \"~\", \"~mood[]\") AS SELECT max(m), p, p + 1, ms FROM t")
        );
        assert_eq!(
            made("CREATE TEMP TABLE IF NOT EXISTS s.x (a, \"B\") AS (SELECT 1, 'a'::\"Odd\", 3) WITH NO DATA").as_deref(),
            Some("CREATE TEMP TABLE IF NOT EXISTS s.x (\"a~\", \"B~Odd\", \"~\") AS (SELECT 1, 'a'::\"Odd\", 3) WITH NO DATA")
        );
        assert_eq!(
            made("WITH w AS (SELECT * FROM t) CREATE TABLE x AS SELECT coalesce(p, p), coalesce(p, 1), m FROM w").as_deref(),
            Some("WITH w AS (SELECT * FROM t) CREATE TABLE x (\"~pos\", \"~\", \"~mood\") AS SELECT coalesce(p, p), coalesce(p, 1), m FROM w")
        );
        for left in ["CREATE TABLE x AS SELECT 1, p + 1 FROM t", "CREATE TABLE x (m mood)", "CREATE VIEW v AS SELECT m FROM t", "SELECT m FROM t"] {
            assert_eq!(made(left), None, "{left}");
        }
        let once = rewritten("CREATE TABLE x AS SELECT m FROM t").unwrap();
        assert_eq!(rewritten(&once), None);
    }

    #[test]
    fn a_domain_is_kept_where_every_value_is_of_it() {
        let named = |value: &str| {
            let text = rewritten(&format!("SELECT pg_typeof({value}) FROM t")).unwrap_or_default();
            text.split("'__rdb:").nth(1).map(|rest| rest[..rest.find('\'').unwrap()].to_string())
        };
        for (value, ty) in [
            ("p", Some("pos")),
            ("(p)", Some("pos")),
            ("1::pos", Some("pos")),
            ("CAST(1 AS five)", Some("five")),
            ("coalesce(p, p)", Some("pos")),
            ("coalesce(p, NULL)", None),
            ("coalesce(p, f)", None),
            ("greatest(p, p)", Some("pos")),
            ("nullif(p, p)", None),
            ("max(p)", None),
            ("any_value(p)", Some("pos")),
            ("array_agg(p)", Some("pos[]")),
            ("ARRAY[p, p]", Some("pos[]")),
            ("ARRAY[p, f]", None),
            ("lag(p) OVER ()", Some("pos")),
            ("lag(p, 1, 0) OVER ()", None),
            ("CASE WHEN true THEN p ELSE p END", Some("pos")),
            ("CASE WHEN true THEN p END", None),
            ("CASE WHEN true THEN p + 1 ELSE p END", None),
            ("(SELECT p FROM t)", Some("pos")),
            ("-p", None),
            ("p + 1", None),
            ("p::int", None),
            ("__rdb_domain_value((1::int), 'pos', FALSE)", Some("pos")),
            ("m", Some("mood")),
            ("NULL::mood", Some("mood")),
            ("max(m)", Some("mood")),
            ("array_agg(m)", Some("mood[]")),
            ("m::text", None),
        ] {
            assert_eq!(named(value).as_deref(), ty, "{value}");
        }
        assert_eq!(
            rewritten("SELECT pg_typeof('a'::\"Odd\")").as_deref(),
            Some("SELECT pg_typeof('a'::\"Odd\", '__rdb:\"Odd\"')")
        );
        for (stored, told) in [("my_0x20_mood", r#""my mood""#), ("user", r#""user""#)] {
            let enums = types(&[stored]);
            let sql = format!("SELECT pg_typeof('ok'::\"{stored}\")");
            let labelled = enum_order::types_in(&sql, &enums, &|_| None, false);
            let of_domains = enum_order::types_in(&sql, &[], &|_| None, true);
            assert_eq!(
                written(&sql, (labelled, &enums), (of_domains, &[]), false),
                Some(format!("SELECT pg_typeof('ok'::\"{stored}\", '__rdb:{told}')"))
            );
        }
        assert_eq!(
            rewritten("SELECT pg_typeof(x) FROM (SELECT p AS x FROM t UNION SELECT f FROM t) q"),
            None
        );
    }
}
