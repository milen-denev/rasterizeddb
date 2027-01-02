//! `ALTER TABLE … ALTER COLUMN c TYPE t`, where `t`, or what `c` is now, is
//! an enum type or a domain.
//!
//! Such a column is one of its base type with constraints that say the rest
//! (`user_types`, `domains`), so the change is written as the actions that
//! make it: the old type's constraints dropped, the column given the new base
//! type, and the new type's constraints added, which the rows stored are
//! held to. `ALTER COLUMN t TYPE mood USING t::mood` is
//!
//! ```sql
//! ALTER COLUMN t TYPE text USING __rdb_domain_value(…), ADD CONSTRAINT "__enum_mood__t" CHECK (t IN (…))
//! ```
//!
//! An enum's values are read through the call that names the one refused. A
//! column changed from an enum to `text` kept its constraint, and refused
//! every value but the labels.

use rclite::Arc;

use super::domains::{self, Domain};
use super::user_types::{self, EnumType, Refusal, refusal};
use super::views::quote_ident;
use super::whole_rows::{Kind, Text, with_edits};
use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::mvcc::TxId;
use crate::core::row::schema::TableSchema;
use crate::core::sql_scan::{after_leading_comments, contains_ignore_ascii_case, starts_with_keyword};

/// `sql` with each such change written so; `None` when it makes none.
/// `temporary` gives the real names of the session's temporary tables.
pub(crate) async fn rewrite(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    temporary: &[(String, String)],
) -> Result<Option<String>, Refusal> {
    if !starts_with_keyword(after_leading_comments(sql).trim_start(), "ALTER") || !contains_ignore_ascii_case(sql, b"type") {
        return Ok(None);
    }
    user_types::ensure_loaded(database).await;
    domains::ensure_loaded(database).await;
    if database.types.is_empty() && database.domains.is_empty() {
        return Ok(None);
    }
    let enums = user_types::load(database, None, tx).await.map_err(|e| refusal("XX000", e))?;
    let defs = domains::load(database, None, tx).await.map_err(|e| refusal("XX000", e))?;
    written(sql, &enums, &defs, &|name, read| {
        let real = temporary.iter().find(|(n, _)| n == name).map_or(name, |(_, real)| real.as_str());
        match database.schema_view(real) {
            Some(view) => read(Some(view.schema())),
            None => read(None),
        }
    })
}

/// What a type's name stands for.
#[derive(Default)]
struct Named<'d> {
    /// Its enum, itself or what a domain is over, and whether an array of it.
    label: Option<(&'d EnumType, bool)>,
    domain: Option<&'d Domain>,
}

impl Named<'_> {
    fn is_some(&self) -> bool {
        self.label.is_some() || self.domain.is_some()
    }
}

/// The type named by the tokens `lo..hi`, when it is one of these.
fn named<'d>(t: &Text<'_>, lo: usize, hi: usize, enums: &'d [EnumType], defs: &'d [Domain]) -> Named<'d> {
    let mut out = Named::default();
    let Some(mut name) = t.name(lo) else { return out };
    let mut at = lo + 1;
    if t.kind(at) == Some(Kind::Dot) && (name == "public" || name == "pg_catalog") {
        let Some(own) = t.name(at + 1) else { return out };
        name = own;
        at += 2;
    }
    let array = at < hi && t.text(at) == "[";
    if array {
        at = t.next(at);
    }
    if at != hi {
        return out;
    }
    if let Some(def) = enums.iter().find(|d| d.name == name) {
        out.label = Some((def, array));
    } else if let Some(domain) = defs.iter().find(|d| d.name == name && !array) {
        out.domain = Some(domain);
        if let Some(base) = Text::new(&domain.base) {
            out.label = named(&base, 0, base.t.len(), enums, &[]).label;
        }
    }
    out
}

/// What the constraints of a column say it is.
#[derive(Default)]
struct Held {
    /// The constraints' names.
    constraints: Vec<String>,
    label: Option<(String, bool)>,
    domain: Option<String>,
}

fn held(schema: &TableSchema, column: &str) -> Held {
    let mut out = Held::default();
    for check in schema.checks.iter().filter(|c| !c.is_deleted) {
        if let Some((ty, own)) = user_types::constraint_parts(&check.name, &check.expression) {
            if own.eq_ignore_ascii_case(column) {
                out.constraints.push(check.name.clone());
                out.label = Some((ty, check.expression.contains("cardinality(")));
            }
            continue;
        }
        let Some((domain, own)) = domains::constraint_parts(&check.name, &check.expression, &schema.fields) else { continue };
        if own.eq_ignore_ascii_case(column) {
            out.constraints.push(check.name.clone());
            out.domain = Some(domain);
        }
    }
    out
}

/// The domain `column` is of.
pub(super) fn domain_of(schema: &TableSchema, column: &str) -> Option<String> {
    held(schema, column).domain
}

/// Runs what it is given over a table's schema, `None` when there is no such
/// table.
type Schemas<'a> =
    &'a dyn Fn(&str, &mut dyn FnMut(Option<&TableSchema>) -> Result<Option<String>, Refusal>) -> Result<Option<String>, Refusal>;

fn written(sql: &str, enums: &[EnumType], defs: &[Domain], schemas: Schemas<'_>) -> Result<Option<String>, Refusal> {
    let Some(t) = Text::new(sql) else { return Ok(None) };
    if !(t.is(0, "ALTER") && t.is(1, "TABLE")) {
        return Ok(None);
    }
    let mut at = 2;
    if t.is(at, "IF") {
        at += 2;
    }
    if t.is(at, "ONLY") {
        at += 1;
    }
    let Some(mut table) = t.name(at) else { return Ok(None) };
    at += 1;
    while t.kind(at) == Some(Kind::Dot) {
        let Some(name) = t.name(at + 1) else { return Ok(None) };
        table = name;
        at += 2;
    }
    if t.kind(at) == Some(Kind::Star) {
        at += 1;
    }
    let mut end = t.t.len();
    while end > at && t.text(end - 1) == ";" {
        end -= 1;
    }
    let actions = t.split(at, end);
    // Of each `ALTER [COLUMN] c …`: the action, the column's token and what
    // follows it.
    let columns: Vec<(usize, usize, usize)> = actions
        .iter()
        .filter(|(lo, _)| t.is(*lo, "ALTER"))
        .map(|&(lo, hi)| (lo, if t.is(lo + 1, "COLUMN") { lo + 2 } else { lo + 1 }, hi))
        .collect();
    // The constraints it drops: one written by this names those of the old
    // type, and is read once more when it is run.
    let dropped: Vec<String> = actions
        .iter()
        .filter(|(lo, _)| t.is(*lo, "DROP") && t.is(lo + 1, "CONSTRAINT"))
        .filter_map(|(lo, _)| t.name(if t.is(lo + 2, "IF") { lo + 4 } else { lo + 2 }))
        .collect();
    let undefaulted = |column: &str| {
        columns.iter().any(|&(_, c, hi)| {
            t.name(c).is_some_and(|n| n.eq_ignore_ascii_case(column)) && c + 3 <= hi && t.is(c + 1, "DROP") && t.is(c + 2, "DEFAULT")
        })
    };
    schemas(&table, &mut |schema| {
        let mut edits = Vec::new();
        for &(lo, c, hi) in &columns {
            let Some(column) = t.name(c) else { continue };
            let ty = match (t.is(c + 1, "TYPE"), t.is(c + 1, "SET") && t.is(c + 2, "DATA") && t.is(c + 3, "TYPE")) {
                (true, _) => c + 2,
                (_, true) => c + 4,
                _ => continue,
            };
            let using = t.find(ty, hi, &["USING"]);
            let to = named(&t, ty, using.unwrap_or(hi), enums, defs);
            let change = Change { t: &t, column, token: t.text(c), ty, hi, using, to, dropped: &dropped };
            if let Some(out) = change.actions(schema, defs, &undefaulted)? {
                edits.push((t.t[lo].start, t.t[hi - 1].end, out.join(", ")));
            }
        }
        Ok((!edits.is_empty()).then(|| with_edits(sql, edits)))
    })
}

/// One `ALTER COLUMN c TYPE …`.
struct Change<'a> {
    t: &'a Text<'a>,
    column: String,
    /// The column as it is written.
    token: &'a str,
    /// Where the type starts, the action ends, and its `USING` is.
    ty: usize,
    hi: usize,
    using: Option<usize>,
    to: Named<'a>,
    /// The constraints the statement drops itself.
    dropped: &'a [String],
}

impl Change<'_> {
    /// The actions that make the change; `None` for one between types of the
    /// engine's own.
    fn actions(&self, schema: Option<&TableSchema>, defs: &[Domain], undefaulted: &dyn Fn(&str) -> bool) -> Result<Option<Vec<String>>, Refusal> {
        let t = self.t;
        let field = schema.and_then(|s| s.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&self.column)));
        // The engine says what is wrong with a column that is not there.
        let name = field.map_or(self.column.clone(), |f| f.name.to_string());
        let mut was = schema.map(|s| held(s, &name)).unwrap_or_default();
        was.constraints.retain(|c| !self.dropped.contains(c));
        if !self.to.is_some() && was.constraints.is_empty() {
            return Ok(None);
        }
        let token = self.token;
        let mut out: Vec<String> = was.constraints.iter().map(|c| format!("DROP CONSTRAINT {}", quote_ident(c))).collect();
        let old = was.domain.as_ref().and_then(|d| defs.iter().find(|def| def.name == *d));
        let default = schema
            .and_then(|s| super::column_default::shown_for(&name, &s.defaults).map(|d| d.trim().to_string()))
            .filter(|d| !d.eq_ignore_ascii_case("NULL"));
        // The domain's default is no default of the column's own.
        let inherited = default.is_some() && old.and_then(|d| d.default.as_deref()).map(str::trim) == default.as_deref();
        if let (Some((def, array)), Some(_)) = (self.to.label, field) {
            self.may_become(def, array, &was, schema, default.is_some() && !inherited && !undefaulted(&name))?;
        }
        if inherited {
            out.push(format!("ALTER COLUMN {token} DROP DEFAULT"));
        }
        let not_null = field.is_some() && schema.is_some_and(|s| super::nullable::flag_field(&name, &s.fields).is_none());
        let key = schema.and_then(|s| s.primary_key.as_deref()).is_some_and(|k| {
            k.split(',').any(|c| c.trim().trim_matches('"').eq_ignore_ascii_case(&name))
        });
        let from_domain = not_null
            && !key
            && old.is_some_and(|d| d.not_null && !was.constraints.contains(&domains::own_not_null_marker(&d.name, &name)));
        if from_domain {
            out.push(format!("ALTER COLUMN {token} DROP NOT NULL"));
        }
        let using = self.using.map(|u| t.span(u + 1, self.hi));
        let retyped = match (self.to.label, self.to.domain) {
            (Some((_, true)), _) => match using {
                Some(using) => format!("text[] USING {using}"),
                None => "text[]".to_string(),
            },
            (Some((def, false)), _) => match using {
                Some(using) => format!("text USING {}", domains::checked(&format!("({using})::text"), &Domain::of_enum(def))?),
                None => "text".to_string(),
            },
            (None, Some(domain)) => match using {
                Some(using) => format!("{} USING {using}", domain.base),
                None => domain.base.clone(),
            },
            (None, None) => t.span(self.ty, self.hi).to_string(),
        };
        // The rows of a column-only table are not written again, and need not
        // be: a label is kept as the text it was.
        let as_kept = schema.is_some_and(|s| s.special.is_column_only())
            && field.is_some_and(|f| f.db_type == DbType::STRING && f.text_typmod().is_none())
            && match self.to.label {
                Some((_, array)) => !array,
                None => retyped.trim().eq_ignore_ascii_case("text"),
            }
            && self.using.is_none_or(|u| self.is_itself(t.span(u + 1, self.hi)));
        if !as_kept {
            out.push(format!("ALTER COLUMN {token} TYPE {retyped}"));
        }
        if let Some((def, array)) = self.to.label {
            out.push(format!("ADD {}", user_types::column_constraint(def, &name, array)));
        }
        if let Some(domain) = self.to.domain {
            let mut add = |constraint: String, check: &str| out.push(format!("ADD CONSTRAINT {} CHECK ({check})", quote_ident(&constraint)));
            let prefix = format!("{}{}__{name}", domains::CONSTRAINT_PREFIX, domain.name);
            if domain.checks.is_empty() {
                add(prefix.clone(), "TRUE");
            }
            for (check, expr) in &domain.checks {
                add(format!("{prefix}__{check}"), &domains::value_as(expr, &quote_ident(&name)));
            }
            // Its own NOT NULL, kept apart from the domain's.
            if domain.not_null && not_null && !from_domain {
                add(domains::own_not_null_marker(&domain.name, &name), "TRUE");
            } else if domain.not_null {
                out.push(format!("ALTER COLUMN {token} SET NOT NULL"));
            }
            if let Some(expr) = &domain.default
                && (default.is_none() || inherited)
            {
                out.push(format!("ALTER COLUMN {token} SET DEFAULT {expr}"));
            }
        }
        Ok(Some(out))
    }

    /// Whether `value` is the column's own, cast at most to `text` and to the
    /// type it becomes: as text it is what is stored.
    fn is_itself(&self, value: &str) -> bool {
        let shown = self.t.span(self.ty, self.using.unwrap_or(self.hi)).trim();
        let mut value = value.trim();
        while let Some((of, ty)) = value.rsplit_once("::") {
            if !ty.trim().eq_ignore_ascii_case("text") && ty.trim() != shown {
                return false;
            }
            value = of.trim();
        }
        value.strip_prefix('(').and_then(|v| v.strip_suffix(')')).map_or(value, str::trim) == self.token
    }

    /// PostgreSQL casts nothing to an enum by itself, its own values apart:
    /// neither the column, nor what a `USING` gives, nor a default.
    fn may_become(&self, def: &EnumType, array: bool, was: &Held, schema: Option<&TableSchema>, has_default: bool) -> Result<(), Refusal> {
        let of_it = |held: &Held| held.label.as_ref().is_some_and(|(ty, own)| *ty == def.name && *own == array);
        let shown = self.t.span(self.ty, self.using.unwrap_or(self.hi));
        let same = of_it(was);
        match self.using {
            None if !same => {
                return Err(refusal(
                    "42804",
                    format!(
                        "column \"{}\" cannot be cast automatically to type {shown} (HINT: you might need to specify \"USING {}::{shown}\")",
                        self.column, self.token
                    ),
                ));
            }
            Some(u) if u + 2 == self.hi => {
                let read = self.t.name(u + 1).and_then(|n| {
                    let schema = schema?;
                    let field = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&n))?;
                    Some(held(schema, &field.name))
                });
                if read.is_some_and(|held| !of_it(&held)) {
                    return Err(refusal(
                        "42804",
                        format!(
                            "result of USING clause for column \"{}\" cannot be cast automatically to type {shown} \
                             (HINT: you might need to add an explicit cast)",
                            self.column
                        ),
                    ));
                }
            }
            _ => {}
        }
        if has_default && !same {
            return Err(refusal("42804", format!("default for column \"{}\" cannot be cast automatically to type {shown}", self.column)));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(sql: &str) -> Result<Option<String>, Refusal> {
        let enums = [EnumType { name: "mood".into(), labels: vec!["sad".into(), "ok".into()] }];
        let domain = |name: &str, base: &str, rest: &str| domains::parse_definition(name, &format!("{base} {rest}")).unwrap();
        let defs = [domain("pos", "int", "DEFAULT 7 NOT NULL CHECK (VALUE > 0)"), domain("plain", "text", ""), domain("feeling", "mood", "")];
        written(sql, &enums, &defs, &|_, read| read(None))
    }

    #[test]
    fn a_change_is_the_actions_that_make_it() {
        let made = |sql: &str| change(sql).unwrap();
        assert_eq!(
            made("ALTER TABLE t ALTER COLUMN n TYPE pos;").as_deref(),
            Some(
                "ALTER TABLE t ALTER COLUMN n TYPE int, ADD CONSTRAINT \"__domain_pos__n__pos_check\" CHECK (\"n\" > 0), \
                 ALTER COLUMN n SET NOT NULL, ALTER COLUMN n SET DEFAULT 7;"
            )
        );
        assert_eq!(
            made("ALTER TABLE ONLY public.t ADD x int, ALTER \"N\" SET DATA TYPE public.plain USING upper(s), DROP y").as_deref(),
            Some(
                "ALTER TABLE ONLY public.t ADD x int, ALTER COLUMN \"N\" TYPE text USING upper(s), \
                 ADD CONSTRAINT \"__domain_plain__N\" CHECK (TRUE), DROP y"
            )
        );
        assert_eq!(
            made("ALTER TABLE t ALTER m TYPE mood[] USING m::mood[]").as_deref(),
            Some(
                "ALTER TABLE t ALTER COLUMN m TYPE text[] USING m::mood[], ADD CONSTRAINT \"__enum_mood__m\" \
                 CHECK (cardinality(array_remove(array_remove(array_remove(\"m\", NULL), 'sad'), 'ok')) = 0)"
            )
        );
        let text = made("ALTER TABLE t ALTER m TYPE mood USING m::mood").unwrap();
        assert!(text.contains("TYPE text USING __rdb_domain_value((m::mood)::text, 'mood', FALSE, "), "{text}");
        assert!(text.ends_with("ADD CONSTRAINT \"__enum_mood__m\" CHECK (\"m\" IN ('sad', 'ok'))"), "{text}");
        // A domain over an enum holds a column to both.
        let text = made("ALTER TABLE t ALTER m TYPE feeling USING m::mood").unwrap();
        assert!(text.contains("\"__enum_mood__m\"") && text.contains("\"__domain_feeling__m\""), "{text}");
        for left in [
            "ALTER TABLE t ALTER n TYPE bigint",
            "ALTER TABLE t ADD COLUMN type mood",
            "ALTER TABLE t RENAME type TO kind",
            "ALTER TABLE t ALTER COLUMN type SET DEFAULT 'mood'",
            "ALTER TYPE mood ADD VALUE 'x'",
            "SELECT 1",
        ] {
            assert_eq!(made(left), None, "{left}");
        }
    }
}
