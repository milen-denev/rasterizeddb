//! What the catalogue knows past a table's stored schema: a column's enum or
//! domain type, a view's columns with the types of the columns they show,
//! routines and triggers with the statements that make them.
//!
//! An enum or a domain column is stored as its base type and a check named
//! for the type (`user_types::CONSTRAINT_PREFIX`,
//! `domains::CONSTRAINT_PREFIX`). [`UserTypes::apply`] reads the type back
//! off that check, so `pg_attribute`, `information_schema.columns` and
//! `pg_dump` say `mood`, not `text`. The checks themselves are no
//! constraint a client made, and [`super::build_model`] lists none of them.

use super::*;
use crate::core::rql::domains::{self, Domain};
use crate::core::rql::privileges::{self, AclRow};
use crate::core::rql::triggers::{Event, Timing, TriggerDef};
use crate::core::rql::user_types::{self, EnumType};
use crate::core::rql::views::{ViewDef, ViewKind};

/// `pg_language.oid` of PL/pgSQL, as `pg_proc.prolang` names it.
pub(super) const PLPGSQL: i64 = 13_000;
/// Of `LANGUAGE javascript` (`core::js`).
pub(super) const JAVASCRIPT: i64 = 13_001;

/// The enum types and domains of a database.
#[derive(Debug, Clone, Default)]
pub(crate) struct UserTypes {
    pub enums: Vec<EnumType>,
    pub domains: Vec<Domain>,
    pub collations: Vec<crate::core::rql::collations::Collation>,
    /// The columns given one of those: table, column, collation.
    pub collated: Vec<(String, String, String)>,
}

/// A type as `information_schema` spells it out (`columns`, `domains`,
/// `routines`, `parameters`). `None` is NULL: the type has no such figure.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Described {
    pub data_type: String,
    pub udt_schema: &'static str,
    pub udt_name: String,
    pub character_length: Option<i64>,
    pub octet_length: Option<i64>,
    pub precision: Option<i64>,
    pub radix: Option<i64>,
    pub scale: Option<i64>,
    pub datetime: Option<i64>,
    /// The domain it is, whose base type the rest describes.
    pub domain: Option<String>,
}

/// Whether `oid` is an array type's: a built-in one, or a user type's (the
/// odd oid after the type's own, `user_types::oid_of`).
pub(crate) fn is_array_type(oid: i64) -> bool {
    BUILTIN_TYPES.iter().any(|b| b.5 != 0 && b.5 == oid) || (900_000_000..1_000_000_000).contains(&oid) && oid % 2 == 1
}

fn same_name(a: &str, b: &str) -> bool {
    a == b || crate::core::sql_scan::shown_spaces(a) == crate::core::sql_scan::shown_spaces(b)
}

/// A modifier written in a type's text: `varchar(80)`, `numeric(10,2)`,
/// `timestamp(3) with time zone`; -1 for none.
fn written_typmod(text: &str, oid: i64) -> i64 {
    let (Some(open), Some(close)) = (text.find('('), text.rfind(')')) else { return -1 };
    if close < open {
        return -1;
    }
    let numbers: Vec<i64> = text[open + 1..close].split(',').filter_map(|n| n.trim().parse().ok()).collect();
    match (oid, numbers.as_slice()) {
        (1042 | 1043, [n]) => n + 4,
        (1700, [p]) => (p << 16) + 4,
        (1700, [p, s]) => ((p << 16) | (s & 0xffff)) + 4,
        (1083 | 1114 | 1184 | 1186 | 1266 | 1560 | 1562, [n]) => *n,
        _ => -1,
    }
}

impl UserTypes {
    pub(crate) async fn load(database: &Arc<Database>, tx: Option<crate::core::mvcc::transaction::TxId>) -> UserTypes {
        let collations = Box::pin(crate::core::rql::collations::load(database, None, tx)).await.unwrap_or_default();
        UserTypes {
            enums: Box::pin(user_types::load(database, None, tx)).await.unwrap_or_default(),
            domains: Box::pin(domains::load(database, None, tx)).await.unwrap_or_default(),
            collated: crate::core::rql::comments::collated(database, tx).await.unwrap_or_default(),
            collations,
        }
    }

    fn is_empty(&self) -> bool {
        self.enums.is_empty() && self.domains.is_empty()
    }

    fn domain(&self, oid: i64) -> Option<&Domain> {
        self.domains.iter().find(|d| user_types::oid_of(&d.name) == oid)
    }

    /// The oid of the type `name` writes: a built-in one, an enum, a domain,
    /// or an array of one; 0 for none.
    pub(crate) fn oid_named(&self, name: &str) -> i64 {
        let builtin = type_oid_by_name(name);
        if builtin != 0 {
            return builtin;
        }
        let name = name.trim();
        let (name, array) = match name.strip_suffix("[]") {
            Some(element) => (element.trim(), 1),
            None => (name, 0),
        };
        let name = user_types::fold(crate::core::sql_scan::last_name_segment(name));
        let known = self.enums.iter().map(|e| &e.name).chain(self.domains.iter().map(|d| &d.name)).any(|n| *n == name);
        if known { user_types::oid_of(&name) + array } else { 0 }
    }

    /// The name of the user type `oid` is, as `format_type` writes it.
    pub(crate) fn display(&self, oid: i64) -> Option<String> {
        let names = self.enums.iter().map(|e| &e.name).chain(self.domains.iter().map(|d| &d.name));
        names.into_iter().find_map(|name| match oid - user_types::oid_of(name) {
            0 => Some(user_types::display_name(name)),
            1 => Some(format!("{}[]", user_types::display_name(name))),
            _ => None,
        })
    }

    /// A type written in a routine's declaration, as `format_type` prints it
    /// without its modifier, which a parameter does not keep.
    fn printed(&self, written: &str) -> String {
        let oid = self.oid_named(written);
        format_type(oid, None).or_else(|| self.display(oid)).unwrap_or_else(|| written.trim().to_string())
    }

    /// A domain's base type and its modifier.
    pub(crate) fn base_of(&self, domain: &Domain) -> (i64, i64) {
        let oid = self.oid_named(&domain.base);
        (oid, if is_array_type(oid) { -1 } else { written_typmod(&domain.base, oid) })
    }

    /// A type's storage length and collation, as `pg_attribute` copies them.
    fn storage(&self, oid: i64) -> (i64, i64) {
        if let Some(b) = BUILTIN_TYPES.iter().find(|b| b.0 == oid) {
            return (b.2, collation_of(oid));
        }
        match self.domain(oid) {
            // A domain over a domain cannot be made here, so this ends.
            Some(d) => {
                let base = self.base_of(d).0;
                if base == oid || base == 0 { (-1, 0) } else { self.storage(base) }
            }
            None if is_array_type(oid) => (-1, 0),
            None if self.enums.iter().any(|e| e.oid() == oid) => (4, 0),
            None => (-1, 0),
        }
    }

    /// The default `written` of a column or parameter of the type `oid`, when
    /// it is a label cast to the text an enum's is kept as (`'ok'::text`), as
    /// it was given: PostgreSQL refuses a text for one, in a dump too.
    fn labelled(&self, written: &str, oid: i64) -> Option<String> {
        let e = self.enums.iter().find(|e| e.oid() == oid || e.oid() + 1 == oid)?;
        let array = if e.oid() == oid { "" } else { "[]" };
        let end = crate::core::sql_scan::string_literal_end(written.as_bytes(), 0, false);
        let mut casts = written.starts_with('\'').then(|| written[end..].split("::"))?;
        let text = |cast: &str| matches!(cast.trim().to_ascii_lowercase().as_str(), "text" | "text[]");
        (casts.next()?.trim().is_empty() && casts.next().is_some_and(text) && casts.all(text))
            .then(|| format!("{}::{}{array}", &written[..end], user_types::display_name(&e.name)))
    }

    /// A domain's default, as [`Self::constant_shown`] prints one.
    pub(crate) fn domain_default(&self, d: &Domain) -> Option<String> {
        let written = d.default.as_ref()?;
        let shown = self.constant_shown(written, user_types::oid_of(&d.name)).unwrap_or_else(|| written.clone());
        Some(crate::core::rql::pg_spelling::default_of(&shown, self.base_of(d).0).unwrap_or(shown))
    }

    /// The default `written` of a column of the type `oid` as PostgreSQL's
    /// deparser prints a constant: a string with the column's type, which a
    /// dump and an ORM's scaffolding read it by. `None` for any other
    /// expression, which is shown as it was written.
    pub(crate) fn constant_shown(&self, written: &str, oid: i64) -> Option<String> {
        let text = crate::core::rql::column_default::peel_enclosing_parens(written);
        let oid = self.domain(oid).map_or(oid, |d| self.base_of(d).0);
        if crate::core::rql::expr::is_one_literal(text) {
            let inner = &text[1..text.len() - 1];
            // Bare are an `integer` and a `numeric` with a point; a number of
            // another type is quoted, for without it it reads as one of those.
            let digits = inner.bytes().all(|b| b.is_ascii_digit() || b == b'.');
            if digits && matches!((oid, inner.contains('.')), (23, false) | (1700, true)) && inner.parse::<f64>().is_ok() {
                let number = inner.parse::<i32>().map_or_else(|_| inner.to_string(), |n| n.to_string());
                return Some(if number.starts_with('.') { format!("0{number}") } else { number });
            }
            if oid == 16 {
                match inner.trim().to_ascii_lowercase().as_str() {
                    "t" | "true" => return Some("true".to_string()),
                    "f" | "false" => return Some("false".to_string()),
                    _ => {}
                }
            }
            let ty = match oid {
                // `character` and `bit` alone are of one character or bit.
                1042 => "bpchar".to_string(),
                1560 => "\"bit\"".to_string(),
                _ => self.display(oid).or_else(|| type_display(oid))?,
            };
            return Some(format!("{text}::{ty}"));
        }
        let whole_part;
        let (sign, unsigned) = text.strip_prefix('-').map_or(("", text), |rest| ("-", rest));
        let text = match unsigned.strip_prefix('.') {
            Some(rest) if rest.starts_with(|c: char| c.is_ascii_digit()) => {
                whole_part = format!("{sign}0{unsigned}");
                whole_part.as_str()
            }
            _ => text,
        };
        let digits = text.strip_prefix('-').unwrap_or(text);
        if digits.starts_with(|c: char| c.is_ascii_digit()) && digits.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
            let negative = digits.len() < text.len();
            let whole = !digits.contains('.');
            // A leading zero is dropped, as the number is what is kept.
            let number = if whole { text.parse::<i128>().ok()?.to_string() } else { text.to_string() };
            let ty = match number.parse::<i64>() {
                _ if !whole => "numeric",
                Ok(n) if i32::try_from(n).is_ok() => "integer",
                Ok(_) => "bigint",
                Err(_) => "numeric",
            };
            let bare = !negative && (ty == "integer" || !whole);
            return Some(if bare { number } else { format!("'{number}'::{ty}") });
        }
        let word = text.to_ascii_uppercase();
        match word.as_str() {
            "TRUE" | "FALSE" => Some(word.to_ascii_lowercase()),
            "CURRENT_DATE" | "CURRENT_TIMESTAMP" | "CURRENT_TIME" | "LOCALTIME" | "LOCALTIMESTAMP" | "CURRENT_USER" | "SESSION_USER"
            | "CURRENT_ROLE" => Some(word),
            _ => None,
        }
    }

    /// Gives each of a table's columns that is of an enum or a domain that
    /// type, off the check that keeps it to it.
    pub(crate) fn apply(&self, schema: &TableSchema, columns: &mut [Column]) {
        if self.is_empty() {
            return;
        }
        for check in schema.checks.iter().filter(|c| !c.is_deleted && is_type_check(&c.name)) {
            if let Some((ty, column)) = user_types::constraint_parts(&check.name, &check.expression) {
                let Some(e) = self.enums.iter().find(|e| e.name == ty) else { continue };
                let Some(c) = columns.iter_mut().find(|c| same_name(&c.name, &column)) else { continue };
                let array = is_array_type(c.type_oid);
                c.type_oid = e.oid() + i64::from(array);
                c.typmod = -1;
                (c.len, c.collation) = self.storage(c.type_oid);
                if let Some(label) = c.default.as_deref().filter(|_| c.generated.is_empty()).and_then(|d| self.labelled(d, c.type_oid)) {
                    c.default = Some(label);
                }
                continue;
            }
            let Some(rest) = check.name.strip_prefix(domains::CONSTRAINT_PREFIX) else { continue };
            // `<domain>__<column>[__<check>]`. Either name may hold `__`:
            // the longest pair that fits is the one that was written.
            let mut found: Option<(usize, &Domain, usize)> = None;
            for d in &self.domains {
                let Some(rest) = rest.strip_prefix(d.name.as_str()).and_then(|r| r.strip_prefix("__")) else { continue };
                for (i, c) in columns.iter().enumerate() {
                    let fits = rest.strip_prefix(c.name.as_str()).is_some_and(|r| r.is_empty() || r.starts_with("__"));
                    let length = d.name.len() + c.name.len();
                    if fits && found.is_none_or(|(best, _, _)| length > best) {
                        found = Some((length, d, i));
                    }
                }
            }
            let Some((_, domain, i)) = found else { continue };
            let c = &mut columns[i];
            c.type_oid = user_types::oid_of(&domain.name);
            c.typmod = -1;
            // The domain's own NOT NULL and default are the type's, not the
            // column's, which `pg_attribute` lists apart.
            if domain.not_null {
                let marker = domains::own_not_null_marker(&domain.name, &c.name);
                c.not_null = schema.checks.iter().any(|k| !k.is_deleted && k.name == marker);
            }
            if domain.default.is_some() && c.default == domain.default {
                c.default = None;
            }
        }
    }

    /// `oid` with `typmod`, as `information_schema` describes a type.
    pub(crate) fn described(&self, oid: i64, typmod: i64) -> Described {
        if let Some(d) = self.domain(oid) {
            let (base, base_typmod) = self.base_of(d);
            if base != oid {
                return Described { domain: Some(d.name.clone()), ..self.described(base, base_typmod) };
            }
        }
        if let Some(e) = self.enums.iter().find(|e| e.oid() == oid || e.oid() + 1 == oid) {
            let array = e.oid() != oid;
            return Described {
                data_type: if array { "ARRAY" } else { "USER-DEFINED" }.to_string(),
                udt_schema: "public",
                udt_name: if array { format!("_{}", e.name) } else { e.name.clone() },
                ..Described::default()
            };
        }
        if let Some(element) = BUILTIN_TYPES.iter().find(|b| b.5 != 0 && b.5 == oid) {
            return Described {
                data_type: "ARRAY".to_string(),
                udt_schema: "pg_catalog",
                udt_name: format!("_{}", element.1),
                ..Described::default()
            };
        }
        let Some(builtin) = BUILTIN_TYPES.iter().find(|b| b.0 == oid) else {
            return Described { data_type: "text".to_string(), udt_schema: "pg_catalog", udt_name: "text".to_string(), ..Described::default() };
        };
        let modifier = (typmod >= 0).then_some(typmod);
        let mut out = Described {
            data_type: match builtin.1 {
                "vector" | "halfvec" | "sparsevec" => "USER-DEFINED".to_string(),
                _ => type_display(oid).unwrap_or_else(|| builtin.1.to_string()),
            },
            udt_schema: "pg_catalog",
            udt_name: builtin.1.to_string(),
            ..Described::default()
        };
        let binary = |bits: i64, scale: Option<i64>| (Some(bits), Some(2), scale);
        match oid {
            21 => (out.precision, out.radix, out.scale) = binary(16, Some(0)),
            23 => (out.precision, out.radix, out.scale) = binary(32, Some(0)),
            20 => (out.precision, out.radix, out.scale) = binary(64, Some(0)),
            700 => (out.precision, out.radix, out.scale) = binary(24, None),
            701 => (out.precision, out.radix, out.scale) = binary(53, None),
            1700 => {
                let declared = modifier.map(|m| m - 4);
                out.precision = declared.map(|m| (m >> 16) & 0xffff);
                out.radix = Some(10);
                out.scale = declared.map(|m| m & 0xffff);
            }
            25 | 1042 | 1043 => {
                out.character_length = modifier.map(|m| m - 4).filter(|n| *n > 0);
                out.octet_length = Some(out.character_length.map_or(1_073_741_824, |n| n * 4));
            }
            1560 | 1562 => out.character_length = modifier,
            1082 => out.datetime = Some(0),
            1083 | 1114 | 1184 | 1186 | 1266 => out.datetime = Some(modifier.unwrap_or(6)),
            _ => {}
        }
        out
    }
}

/// A table's columns with their enum and domain types.
pub(crate) fn typed_columns(schema: &TableSchema, types: &UserTypes) -> Vec<Column> {
    let mut columns = table_columns(schema);
    types.apply(schema, &mut columns);
    for c in columns.iter_mut().filter(|c| c.generated.is_empty()) {
        if let Some(shown) = c.default.as_deref().and_then(|d| types.constant_shown(d, c.type_oid)) {
            c.default = Some(shown);
        }
    }
    crate::core::rql::pg_spelling::print_defaults(&mut columns);
    columns
}

// ------------------------------------------------------------------- views

/// Each view's columns (a materialized view's are its table's): what its
/// query is described as, with the type, modifier, length and collation of
/// the table column where an item is one, as PostgreSQL's view has them. A
/// `varchar(80)` read through a view was `text`, a `numeric(10,2)` one
/// `numeric`.
pub(crate) async fn view_columns(database: &Arc<Database>, views: &[ViewDef], types: &UserTypes) -> Vec<(String, Vec<Column>)> {
    // A view that joins `pg_class` is described over that catalogue, which
    // lists the views' columns: those are not asked for again.
    if DESCRIBING.try_with(|_| ()).is_ok() {
        return views.iter().filter(|v| v.kind != ViewKind::Materialized).map(|v| (v.name.clone(), Vec::new())).collect();
    }
    DESCRIBING.scope((), view_columns_in(database, views, types, None)).await
}

tokio::task_local! {
    /// Set while the views are described for a catalogue ([`view_columns`]).
    static DESCRIBING: ();
}

/// [`view_columns`] as the transaction `tx` sees the views, which may have
/// made them.
pub(crate) async fn view_columns_in(
    database: &Arc<Database>,
    views: &[ViewDef],
    types: &UserTypes,
    tx: Option<crate::core::mvcc::transaction::TxId>,
) -> Vec<(String, Vec<Column>)> {
    let mut out: Vec<(String, Vec<Column>)> = Vec::new();
    for view in views.iter().filter(|v| v.kind != ViewKind::Materialized) {
        let mut select = format!("SELECT * FROM {}", quote_ident(&view.name));
        // A description sees what is committed alone: a view of the
        // transaction's own is written out for it.
        if tx.is_some()
            && let Ok(Some(expanded)) = Box::pin(crate::core::rql::views::expand(database, &select, tx, Default::default())).await
        {
            select = expanded;
        }
        let fields = match Box::pin(crate::pgwire::describe_query(database, &select)).await {
            Ok(Some((fields, exact))) if exact || tx.is_some() => fields,
            _ => Vec::new(),
        };
        let columns = fields
            .iter()
            .enumerate()
            .map(|(i, (name, ty))| {
                let oid = ty.pg_oid() as i64;
                let (len, collation) = types.storage(oid);
                // The describe keeps the view's own columns in their order.
                let default = view.columns.get(i).and_then(|own| view.settings.defaults.iter().find(|(column, _)| column == own));
                Column {
                    attnum: i as i64 + 1,
                    name: name.clone(),
                    type_oid: oid,
                    typmod: ty.pg_typmod() as i64,
                    len,
                    not_null: false,
                    default: default.map(|(_, value)| types.constant_shown(value, oid).unwrap_or_else(|| value.clone())),
                    identity: "",
                    generated: "",
                    collation,
                    // A view stores nothing.
                    compression: String::new(),
                }
            })
            .collect();
        out.push((view.name.clone(), columns));
    }
    settle_views(database, views, types, &mut out);
    out
}

/// Gives the columns `done` holds of each view the types of the columns they
/// show. A view over a view waits for that one's: again until nothing
/// changes, once for each level at most.
fn settle_views(database: &Database, views: &[ViewDef], types: &UserTypes, done: &mut [(String, Vec<Column>)]) {
    for _ in 0..done.len().min(16) {
        let mut changed = false;
        for i in 0..done.len() {
            let Some(view) = views.iter().find(|v| v.name == done[i].0) else { continue };
            let sources = Sources { database, views, types, done: &*done };
            let origins = origins_over(&view.definition, &|name| sources.columns(name, 0));
            let mut columns = done[i].1.clone();
            settle(&mut columns, origins.as_deref(), types, false);
            sources.settle_enums(view, &mut columns, 0);
            let same = columns.iter().zip(&done[i].1).all(|(a, b)| (a.type_oid, a.typmod) == (b.type_oid, b.typmod));
            if !same {
                done[i].1 = columns;
                changed = true;
            }
        }
        if !changed {
            return;
        }
    }
}

/// A materialized view's columns as PostgreSQL types them. Its table keeps
/// a computed `sum(total)` as `numeric(38,2)`; the reference's `sum` is a
/// plain `numeric`.
pub(super) fn settle_materialized(
    database: &Database,
    view: &ViewDef,
    views: &[ViewDef],
    done: &[(String, Vec<Column>)],
    types: &UserTypes,
    columns: &mut [Column],
) {
    let sources = Sources { database, views, types, done };
    let origins = origins_over(&view.definition, &|name| sources.columns(name, 0));
    settle(columns, origins.as_deref(), types, true);
    sources.settle_enums(view, columns, 0);
}

/// The columns a query's `FROM` list may show.
struct Sources<'a> {
    database: &'a Database,
    views: &'a [ViewDef],
    types: &'a UserTypes,
    done: &'a [(String, Vec<Column>)],
}

impl Sources<'_> {
    fn columns(&self, name: &str, depth: usize) -> Option<(i64, Vec<OriginColumn>)> {
        let cut = |columns: &[Column]| {
            columns
                .iter()
                .map(|c| OriginColumn { attnum: c.attnum, name: c.name.clone(), type_oid: c.type_oid, typmod: c.typmod })
                .collect::<Vec<_>>()
        };
        if let Some((name, columns)) = self.done.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)) {
            return Some((oid_of(name), cut(columns)));
        }
        let relation = self.database.relation(name)?;
        let schema = relation.schema();
        let mut columns = typed_columns(&schema, self.types);
        // A materialized view read through another view.
        if depth < 8 && let Some(view) = self.views.iter().find(|v| v.kind == ViewKind::Materialized && v.name.eq_ignore_ascii_case(name)) {
            let origins = origins_over(&view.definition, &|n| self.columns(n, depth + 1));
            settle(&mut columns, origins.as_deref(), self.types, true);
            self.settle_enums(view, &mut columns, depth);
        }
        Some((oid_of(name), cut(&columns)))
    }

    /// The enum type of each of `view`'s columns that computes a value of
    /// one (`'ok'::mood`, a `CASE` of its labels), which the engine has as
    /// `text`.
    fn settle_enums(&self, view: &ViewDef, columns: &mut [Column], depth: usize) {
        let enums = &self.types.enums;
        if enums.is_empty() || !columns.iter().any(|c| matches!(c.type_oid, 25 | 1009)) {
            return;
        }
        use crate::core::rql::enum_order::ARRAY;
        // An enum's array type is the one after it.
        let of = |oid: i64| {
            enums.iter().position(|e| e.oid() == oid).or_else(|| enums.iter().position(|e| e.oid() + 1 == oid).map(|at| at | ARRAY))
        };
        let known = |name: &str| -> Option<crate::core::rql::enum_order::Columns> {
            let (_, columns) = self.columns(name, depth + 1)?;
            Some(columns.into_iter().map(|c| (c.name, of(c.type_oid))).collect())
        };
        let Some(found) = crate::core::rql::enum_order::columns_of(&view.definition, enums, &known) else { return };
        if found.len() != columns.len() {
            return;
        }
        for (column, (_, ty)) in columns.iter_mut().zip(found) {
            if let Some(ty) = ty
                && column.type_oid == if ty & ARRAY == 0 { 25 } else { 1009 }
            {
                column.type_oid = enums[ty & !ARRAY].oid() + i64::from(ty & ARRAY != 0);
                column.typmod = -1;
                (column.len, column.collation) = self.types.storage(column.type_oid);
            }
        }
    }
}

/// Writes the origins' types into `columns`, where the two line up.
/// `stored`: the columns are a materialized view's table's.
fn settle(columns: &mut [Column], origins: Option<&[Option<ColumnOrigin>]>, types: &UserTypes, stored: bool) {
    let origins = origins.filter(|o| o.len() == columns.len());
    for (i, column) in columns.iter_mut().enumerate() {
        match origins.and_then(|o| o[i].as_ref()) {
            Some(origin) => {
                column.type_oid = i64::from(origin.type_oid);
                column.typmod = i64::from(origin.typmod);
                (column.len, column.collation) = types.storage(column.type_oid);
            }
            // 38 digits is what the engine keeps a computed NUMERIC in.
            None if stored && column.type_oid == 1700 && column.typmod >= 4 && ((column.typmod - 4) >> 16) == 38 => {
                column.typmod = -1;
            }
            None => {}
        }
    }
}

// ---------------------------------------------------------------- routines

/// A user's function or procedure, as `pg_proc` lists it.
#[derive(Debug, Clone)]
pub(crate) struct ProcRow {
    pub oid: i64,
    pub name: String,
    /// The session's own, in `pg_temp`.
    pub temporary: bool,
    /// The key its privileges are kept under (`@function:f`).
    pub key: String,
    pub owner: i64,
    /// `proacl`; empty, listed as NULL, for the default.
    pub acl: Vec<String>,
    /// `f` or `p`.
    pub kind: &'static str,
    /// `pg_get_function_result`: `integer`, `SETOF text`, `TABLE(a integer)`.
    pub result: String,
    pub result_oid: i64,
    /// `pg_get_function_arguments`.
    pub arguments: String,
    /// `pg_get_function_identity_arguments`: without the defaults.
    pub identity: String,
    /// The defaults of the last parameters, as PostgreSQL shows them.
    pub defaults: Vec<String>,
    /// What a `VARIADIC` parameter gathers: its array's element, or 0.
    pub variadic: i64,
    /// Every parameter as it is declared, a function's `OUT` ones too: its
    /// mode (`functions::Declared::mode`), name and type.
    pub declared: Vec<(char, String, i64)>,
    pub arg_oids: Vec<i64>,
    pub arg_names: Vec<String>,
    /// `Routine::arg_modes`: empty when every parameter is `IN`.
    pub arg_modes: String,
    /// The columns of `RETURNS TABLE (…)`: name and type.
    pub table_columns: Vec<(String, i64)>,
    pub returns_set: bool,
    pub language: String,
    pub body: String,
    pub strict: bool,
    pub definer: bool,
    pub volatility: char,
    /// `proconfig`: `Routine::settings`.
    pub settings: Vec<String>,
    pub planning: crate::core::rql::functions::Planning,
}

/// What a parameter of `mode` is written with before its name: a function's
/// `IN` is not said.
pub(crate) fn mode_word(mode: char, procedure: bool) -> &'static str {
    match mode {
        'o' => "OUT ",
        'b' => "INOUT ",
        'v' => "VARIADIC ",
        _ if procedure => "IN ",
        _ => "",
    }
}

/// `parameter_mode` of `information_schema.parameters`.
pub(crate) fn mode_name(mode: char) -> &'static str {
    match mode {
        'o' => "OUT",
        'b' => "INOUT",
        _ => "IN",
    }
}

/// The default `written` of a parameter whose type is printed `ty`, as
/// PostgreSQL's deparser shows it.
fn shown_default(written: &str, ty: &str) -> String {
    let bytes = written.as_bytes();
    let literal = bytes.first() == Some(&b'\'') && crate::core::sql_scan::string_literal_end(bytes, 0, false) == bytes.len();
    if literal {
        let inner = &written[1..written.len() - 1];
        let number = matches!(ty, "integer" | "bigint" | "smallint" | "numeric" | "real" | "double precision");
        return if number && inner.parse::<f64>().is_ok() { inner.to_string() } else { format!("{written}::{ty}") };
    }
    let word = written.to_ascii_uppercase();
    match word.as_str() {
        "NULL" => format!("NULL::{ty}"),
        "TRUE" | "FALSE" => word.to_ascii_lowercase(),
        "CURRENT_DATE" | "CURRENT_TIMESTAMP" | "CURRENT_TIME" | "LOCALTIME" | "LOCALTIMESTAMP" | "CURRENT_USER" | "SESSION_USER" | "CURRENT_ROLE" => word,
        _ => crate::core::rql::sequence_catalog::as_catalogued(written),
    }
}

impl ProcRow {
    /// The schema it is in.
    pub(crate) fn schema(&self) -> (i64, &'static str) {
        use crate::core::rql::own_temporaries;
        match self.temporary {
            true => (own_temporaries::SCHEMA_OID, own_temporaries::SCHEMA),
            false => (super::NS_PUBLIC, "public"),
        }
    }

    /// The types of the parameters a call gives a value: not the `OUT` ones.
    pub(crate) fn given_oids(&self) -> Vec<i64> {
        let given = |n: usize| self.arg_modes.as_bytes().get(n) != Some(&b'o');
        self.arg_oids.iter().enumerate().filter(|(n, _)| given(*n)).map(|(_, oid)| *oid).collect()
    }

    pub(crate) fn language_oid(&self) -> i64 {
        if self.language.eq_ignore_ascii_case("plpgsql") {
            PLPGSQL
        } else if self.language.eq_ignore_ascii_case(crate::core::js::LANGUAGE) {
            JAVASCRIPT
        } else {
            14
        }
    }

    /// `pg_get_functiondef`: the statement that makes the routine again.
    pub(crate) fn definition(&self) -> String {
        let (word, tag) = if self.kind == "p" { ("PROCEDURE", "$procedure") } else { ("FUNCTION", "$function") };
        let mut out = format!("CREATE OR REPLACE {word} {}.{}({})\n", self.schema().1, quote_ident(&self.name), self.arguments);
        if self.kind != "p" {
            out.push_str(&format!(" RETURNS {}\n", self.result));
        }
        out.push_str(&format!(" LANGUAGE {}\n", self.language.to_ascii_lowercase()));
        let attributes = self.attributes();
        if !attributes.is_empty() {
            out.push_str(&format!(" {attributes}\n"));
        }
        for setting in &self.settings {
            out.push_str(&format!(" {}\n", crate::core::rql::routine_settings::as_clause(setting)));
        }
        // A quote the body does not hold, as PostgreSQL makes one.
        let mut quote = tag.to_string();
        while self.body.contains(&quote) {
            quote.push('x');
        }
        quote.push('$');
        out.push_str(&format!("AS {quote}{}{quote}\n", self.body));
        out
    }

    /// `procost`.
    pub(crate) fn cost(&self) -> String {
        self.planning.cost.clone().unwrap_or_else(|| "100".to_string())
    }

    /// `prorows`: 0 for one that returns no set.
    pub(crate) fn rows(&self) -> String {
        match &self.planning.rows {
            _ if !self.returns_set => "0".to_string(),
            Some(rows) => rows.clone(),
            None => "1000".to_string(),
        }
    }

    /// `proparallel`.
    pub(crate) fn parallel(&self) -> char {
        self.planning.parallel.unwrap_or('u')
    }

    /// `IMMUTABLE STRICT SECURITY DEFINER`: what is not the default.
    pub(crate) fn attributes(&self) -> String {
        let mut words = Vec::new();
        match self.volatility {
            'i' => words.push("IMMUTABLE"),
            's' => words.push("STABLE"),
            _ => {}
        }
        match self.planning.parallel {
            Some('s') => words.push("PARALLEL SAFE"),
            Some('r') => words.push("PARALLEL RESTRICTED"),
            _ => {}
        }
        if self.strict {
            words.push("STRICT");
        }
        if self.definer {
            words.push("SECURITY DEFINER");
        }
        if self.planning.leakproof {
            words.push("LEAKPROOF");
        }
        let mut out = words.join(" ");
        for (word, number) in [("COST", &self.planning.cost), ("ROWS", &self.planning.rows)] {
            if let Some(number) = number {
                out.push_str(&format!(" {word} {number}"));
            }
        }
        out.trim_start().to_string()
    }
}

/// `proacl` of the routine kept under `key`: PUBLIC's default EXECUTE and
/// the owner's own, then each grant; empty while both stand alone.
fn routine_acl(acl: &[AclRow], key: &str) -> Vec<String> {
    let key: &str = &crate::core::rql::routine_rights::kept_under(acl, key);
    let rows: Vec<&AclRow> = acl.iter().filter(|a| a.relation == key).collect();
    let closed = rows.iter().any(|a| a.privilege == privileges::NOEXECUTE);
    let grants: Vec<&&AclRow> = rows.iter().filter(|a| a.privilege == "EXECUTE" && a.grantee != "public").collect();
    if !closed && grants.is_empty() {
        return Vec::new();
    }
    let holder = privileges::owner_of(acl, key).unwrap_or("postgres");
    let owner = acl_name(holder);
    let mut out = Vec::new();
    if !closed {
        out.push(format!("=X/{owner}"));
    }
    out.push(format!("{owner}=X/{owner}"));
    // (What the owner was granted besides is in its own item.)
    for g in grants.into_iter().filter(|g| g.grantee != holder) {
        out.push(format!("{}=X{}/{}", acl_name(&g.grantee), if g.grantable { "*" } else { "" }, acl_name(&g.grantor)));
    }
    out
}

pub(super) async fn procs(
    database: &Arc<Database>,
    tx: Option<crate::core::mvcc::transaction::TxId>,
    types: &UserTypes,
    acl: &[AclRow],
    roles: &[RoleRow],
) -> Vec<ProcRow> {
    let session = crate::core::rql::own_temporaries::session();
    let routines = Box::pin(crate::core::rql::functions::load(database, None, tx)).await.unwrap_or_default();
    routines
        .into_iter()
        // (Another session's own in `pg_temp` is listed to nobody.)
        .filter(|r| crate::core::rql::temp_views::session_of(&r.name).is_none_or(|of| session == Some(of)))
        .map(|r| {
            let procedure = matches!(r.kind, crate::core::rql::functions::RoutineKind::Procedure);
            // Every parameter, as declared: mode, name, type.
            let every: Vec<(char, String, String)> = match r.declared.is_empty() {
                false => r.declared.iter().map(|p| (p.mode, p.name.clone(), p.ty.clone())).collect(),
                true => {
                    let last = r.arg_types.len().saturating_sub(1);
                    let mode = |n: usize| match r.arg_modes.as_bytes().get(n) {
                        _ if r.variadic && n == last => 'v',
                        Some(mode) => char::from(*mode),
                        None => 'i',
                    };
                    r.arg_names.iter().cloned().zip(r.arg_types.iter().cloned()).enumerate().map(|(n, (name, ty))| (mode(n), name, ty)).collect()
                }
            };
            let first = r.arg_types.len().saturating_sub(r.arg_defaults.len());
            let shown: Vec<String> =
                r.arg_defaults.iter().zip(r.arg_types.iter().skip(first)).map(|(d, ty)| types.labelled(d, types.oid_named(ty)).unwrap_or_else(|| shown_default(d, &types.printed(ty)))).collect();
            let list = |with_defaults: bool| {
                let mut given = 0;
                let mut out = Vec::with_capacity(every.len());
                for (mode, name, ty) in &every {
                    let name = if name.is_empty() { String::new() } else { format!("{} ", quote_ident(name)) };
                    let mut one = format!("{}{name}{}", mode_word(*mode, procedure), types.printed(ty));
                    if *mode != 'o' || procedure {
                        if with_defaults && let Some(default) = usize::checked_sub(given, first).and_then(|n| shown.get(n)) {
                            one.push_str(&format!(" DEFAULT {default}"));
                        }
                        given += 1;
                    }
                    out.push(one);
                }
                out.join(", ")
            };
            let (arguments, identity) = (list(true), list(false));
            let lower = r.return_type.trim().to_ascii_lowercase();
            // (The type of several `OUT` parameters is `record`, and they are in
            // the list of all.)
            let record = !r.declared.is_empty() && lower.starts_with("table(");
            let table: Option<Vec<(String, String)>> = (lower.starts_with("table(") && !record).then(|| {
                // The last `)` alone closes the list: `numeric(10,2)` keeps its own.
                let list = &r.return_type.trim()["table(".len()..];
                let list = list.strip_suffix(')').unwrap_or(list);
                crate::core::sql_scan::split_top_level(list, b',')
                    .into_iter()
                    .filter_map(|c| {
                        let c = c.trim();
                        let end = if c.starts_with('"') {
                            crate::core::sql_scan::quoted_end(c.as_bytes(), 0, b'"')
                        } else {
                            c.find(char::is_whitespace)?
                        };
                        Some((user_types::fold(&c[..end]), c.get(end..)?.trim().to_string()))
                    })
                    .collect()
            });
            let result = match &table {
                Some(columns) => format!(
                    "TABLE({})",
                    columns.iter().map(|(n, ty)| format!("{} {}", quote_ident(n), types.printed(ty))).collect::<Vec<_>>().join(", ")
                ),
                None if record => if r.returns_set { "SETOF record" } else { "record" }.to_string(),
                None if r.returns_set => format!("SETOF {}", types.printed(&r.return_type)),
                None => types.printed(&r.return_type),
            };
            let table_columns: Vec<(String, i64)> =
                table.unwrap_or_default().into_iter().map(|(n, ty)| (n, types.oid_named(&ty))).collect();
            let key = crate::core::rql::routine_rights::key(&r);
            ProcRow {
                oid: routine_oid(&r.name, &r.arg_types),
                owner: privileges::owner_of(acl, &key)
                    .and_then(|o| roles.iter().find(|r| r.name == o).map(|r| r.oid))
                    .unwrap_or(BOOTSTRAP_ROLE),
                acl: routine_acl(acl, &key),
                definer: privileges::is_definer(acl, &key),
                key,
                name: crate::core::rql::temp_views::shown_name(&r.name).unwrap_or(&r.name).to_string(),
                temporary: crate::core::rql::temp_views::session_of(&r.name).is_some(),
                kind: if procedure { "p" } else { "f" },
                result,
                result_oid: match table_columns.as_slice() {
                    // `record`, of what it answers with.
                    _ if procedure && !r.arg_modes.is_empty() => 2249,
                    _ if procedure => 0,
                    _ if record => 2249,
                    [] => types.oid_named(&r.return_type),
                    [(_, only)] => *only,
                    // `record`.
                    _ => 2249,
                },
                arguments,
                identity,
                defaults: shown,
                variadic: match r.arg_types.last().filter(|_| r.variadic) {
                    Some(ty) => types.oid_named(ty.trim_end_matches(']').trim_end_matches('[')),
                    None => 0,
                },
                declared: every.iter().map(|(mode, name, ty)| (*mode, name.clone(), types.oid_named(ty))).collect(),
                arg_oids: r.arg_types.iter().map(|t| types.oid_named(t)).collect(),
                arg_names: r.arg_names.clone(),
                arg_modes: r.arg_modes.clone(),
                table_columns,
                returns_set: r.returns_set || lower.starts_with("table(") && !record,
                language: r.language.clone(),
                body: r.source(),
                strict: r.strict,
                volatility: r.volatility,
                settings: r.settings,
                planning: r.planning,
            }
        })
        .collect()
}

// ---------------------------------------------------------------- triggers

/// `pg_trigger.tgtype`: PostgreSQL's bits for the level, the timing and the
/// events.
pub(super) fn trigger_type(t: &TriggerDef) -> i64 {
    let mut bits = i64::from(t.row_level);
    bits |= match t.timing {
        Timing::Before => 2,
        Timing::After => 0,
        Timing::Instead => 64,
    };
    for event in &t.events {
        bits |= match event {
            Event::Insert => 4,
            Event::Delete => 8,
            Event::Update => 16,
            Event::Truncate => 32,
        };
    }
    bits
}

pub(super) fn timing_word(t: &TriggerDef) -> &'static str {
    match t.timing {
        Timing::Before => "BEFORE",
        Timing::After => "AFTER",
        Timing::Instead => "INSTEAD OF",
    }
}

/// `EXECUTE FUNCTION touch('a')`: what the trigger does.
pub(super) fn trigger_action(t: &TriggerDef, qualified: bool) -> String {
    format!(
        "EXECUTE FUNCTION {}{}({})",
        if qualified { "public." } else { "" },
        quote_ident(&t.function),
        t.args.iter().map(|a| crate::auth::quote(a)).collect::<Vec<_>>().join(", ")
    )
}

/// `pg_get_triggerdef`: the `CREATE TRIGGER` that makes it again. `pretty`
/// leaves the table's schema off, as PostgreSQL does; `qualified` names the
/// function's too, as it does under the empty `search_path` of a dump.
pub(crate) fn trigger_definition(t: &TriggerDef, pretty: bool, qualified: bool) -> String {
    // PostgreSQL's order, whatever order they were written in.
    let events: Vec<String> = [Event::Insert, Event::Delete, Event::Update, Event::Truncate]
        .into_iter()
        .filter(|e| t.events.contains(e))
        .map(|e| {
            if e == Event::Update && !t.update_columns.is_empty() {
                let columns: Vec<String> = t.update_columns.iter().map(|c| quote_ident(c)).collect();
                format!("UPDATE OF {}", columns.join(", "))
            } else {
                e.word().to_string()
            }
        })
        .collect();
    // As PostgreSQL writes them, the old rows first.
    let mut referencing = String::new();
    for (which, name) in [("OLD", &t.old_table), ("NEW", &t.new_table)] {
        if let Some(name) = name {
            referencing.push_str(&format!(" {which} TABLE AS {}", quote_ident(name)));
        }
    }
    if !referencing.is_empty() {
        referencing.insert_str(0, " REFERENCING");
    }
    let (schema, table) = match crate::core::rql::temp_views::shown_name(&t.table) {
        Some(shown) => ("pg_temp.", shown),
        None => ("public.", t.table.as_str()),
    };
    format!(
        "CREATE TRIGGER {} {} {} ON {}{}{referencing} FOR EACH {}{} {}",
        quote_ident(&t.name),
        timing_word(t),
        events.join(" OR "),
        if pretty { "" } else { schema },
        quote_ident(table),
        if t.row_level { "ROW" } else { "STATEMENT" },
        if t.when.is_empty() { String::new() } else { format!(" WHEN ({})", crate::core::sql_scan::in_own_parentheses(&crate::core::rql::overloads::uncoded(&t.when))) },
        trigger_action(t, qualified)
    )
}
