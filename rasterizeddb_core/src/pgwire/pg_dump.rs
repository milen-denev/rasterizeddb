//! PostgreSQL's `pg_dump` against this server.
//!
//! `pg_dump` learns what to dump from about fifty catalogue queries, each
//! written for one server version and read back by column name
//! (`PQfnumber`). Most of them join catalogues this engine has no rows for
//! (`pg_opclass`, `pg_ts_config`, `pg_init_privs`, …) through shapes the
//! statement path does not read (`unnest('{…}'::oid[]) AS src(tbloid)`,
//! `acldefault(…)`, `pg_options_to_table(…)`). They are answered here
//! instead, from the same catalogue model `pg_class` and `pg_attribute` are
//! built from (`catalog_model`), when the session is `pg_dump`'s and the
//! statement is one of its catalogue queries ([`recognize`]). Everything
//! else it sends (`BEGIN`, the `SET`s, `LOCK TABLE`, `COPY … TO stdout`)
//! runs as any client's would.
//!
//! **The session.** `pg_dump` always sends `SET synchronize_seqscans TO off`
//! before its first catalogue query, whatever its options and its
//! `application_name`; nothing else here sets it. A session that did is
//! answered here ([`is_dump_session`]); any other reads the catalogue as
//! before, `psql`'s `\d` included.
//!
//! **Partitioned tables.** `pg_dump` dumps no rows for a relkind `'p'`
//! table: it expects them in the leaf partitions it finds through
//! `pg_inherits` (`makeTableDataInfo`, "data in partitions"), and the
//! partitions here are not relations a client can name. Answered as
//! `pg_class` answers everyone else, every partitioned table's rows would be
//! silently missing from the dump. So to `pg_dump` alone a partitioned table
//! is the table its rows are read from: relkind `'r'`, whose data step is
//! `COPY t TO stdout` over every partition, and its partitioning is the
//! engine's own spelling of the conversion, a post-data index
//! `CREATE INDEX t_partition_key ON public.t USING partition (k, …) WITH
//! (partitions = n)` (docs/partitioning.md, "Conversion as built"). A
//! restore into this server creates the table, loads its rows and then
//! converts it, key, partition count and all; PostgreSQL has no access method
//! `partition`, so a restore there fails that one statement and keeps a plain
//! table with every row (docs/postgres-import.md, "pg_dump").
//!
//! A declared parent (`PARTITION BY RANGE`, an analytics table) is dumped as
//! PostgreSQL dumps one: its own `CREATE TABLE … PARTITION BY`, each
//! partition a table with its rows, then `ATTACH PARTITION`. A primary key
//! or a UNIQUE constraint is the parent's and each partition's own, joined
//! by `ALTER INDEX … ATTACH PARTITION`; a plain index a partition has from
//! its parent is left to the parent's, whose `CREATE INDEX` makes both.
//!
//! **Functions, procedures, triggers, domains, row-level security and
//! comments** are dumped as PostgreSQL dumps them. What is left out is said
//! in a notice (`DumpModel::not_dumped`): MAINTAIN, which PostgreSQL 16 does
//! not have, and rights on a broker's topics and exchanges.
//!
//! **Names.** A dump sets `search_path` to `''` before it creates anything,
//! so every relation an expression names must be schema-qualified as
//! PostgreSQL's own deparser qualifies it then: a sequence default is
//! `nextval('public.s'::regclass)`, a foreign key `REFERENCES public.t(…)`,
//! a view's `FROM public.t`.

use std::collections::HashMap;
use std::io;
use std::sync::Arc as StdArc;

use rclite::Arc;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::core::database::Database;
use crate::core::database::relation::Relation;
use crate::core::db_type::DbType;
use crate::core::rql::catalog_model::{self, Model, Rel};
use crate::core::rql::collation::{self, Strength};

use super::SessionState;

/// `pg_class`'s oid, the `tableoid` of every relation and index.
const PG_CLASS: i64 = 1259;
/// `pg_attrdef`'s.
const PG_ATTRDEF: i64 = 2604;
/// `pg_constraint`'s.
const PG_CONSTRAINT: i64 = 2606;
/// `pg_namespace`'s.
const PG_NAMESPACE: i64 = 2615;
/// `pg_collation`'s.
const PG_COLLATION: i64 = 3456;
/// `pg_type`'s.
const PG_TYPE: i64 = 1247;
/// `pg_enum`'s.
const PG_ENUM: i64 = 3501;
/// `pg_proc`'s.
const PG_PROC: i64 = 1255;
/// `pg_trigger`'s.
const PG_TRIGGER: i64 = 2620;
/// `pg_default_acl`'s.
const PG_DEFAULT_ACL: i64 = 826;
/// `pg_policy`'s.
const PG_POLICY: i64 = 3256;

/// Whether this session is `pg_dump`'s: it turned `synchronize_seqscans`
/// off, which `pg_dump` does as it connects (`setup_connection`) and before
/// its first catalogue query.
pub(super) fn is_dump_session(state: &SessionState) -> bool {
    state
        .settings
        .get("synchronize_seqscans")
        .is_some_and(|v| matches!(v.trim().trim_matches('\'').to_ascii_lowercase().as_str(), "off" | "false" | "0" | "no"))
}

/// One of `pg_dump`'s catalogue queries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Kind {
    /// A catalogue that holds nothing here: extensions, operators, casts,
    /// text-search objects, publications, …
    Empty,
    Roles,
    Namespaces,
    /// `getTables`: every relation `pg_dump` may dump.
    Tables,
    /// `getTypes`: the enum types and the domains.
    Types,
    /// `getCollations`: the ones a client made.
    Collations,
    /// `dumpCollation`: what one of them is made of.
    Collation(i64),
    /// `getTableAttrs`: the columns of the listed tables.
    Attributes,
    /// Their defaults (`pg_attrdef`).
    Defaults,
    /// Their `CHECK` constraints.
    Checks,
    /// `getIndexes`: indexes, primary and unique keys.
    Indexes,
    /// `getConstraints`: foreign keys.
    ForeignKeys,
    /// `getDependencies`: what orders the dump.
    Dependencies,
    /// `collectSequences`: every sequence's definition.
    Sequences,
    /// One sequence's definition, as `dumpSequence` reads it before
    /// `pg_dump` 18 (`… FROM pg_sequence WHERE seqrelid = '<oid>'::oid`): no
    /// `seqrelid` column, and exactly one row.
    Sequence(i64),
    /// `SELECT last_value, is_called FROM <sequence>`.
    SequenceData(String),
    /// `pg_get_viewdef(<oid>)`.
    ViewDefinition(i64),
    /// `pg_get_partkeydef(<oid>)` of a declared parent.
    PartitionKey(i64),
    /// `pg_get_expr(relpartbound, …)` of one partition.
    PartitionBound(i64),
    /// Which tables are partitions of which.
    Inherits,
    /// An enum type's labels.
    EnumLabels(i64),
    /// `getDomainConstraints`: one domain's checks.
    DomainChecks(i64),
    /// `dumpDomain`: one domain's base type, NOT NULL and default.
    Domain(i64),
    /// `getFuncs`: every function and procedure.
    Functions,
    /// `dumpFunc`: what one of them is made of.
    Function(i64),
    /// `getTriggers`: the triggers of the listed tables.
    Triggers,
    /// `getPolicies`: the row-level security policies of the listed tables.
    Policies,
    /// `format_type(<oid>, NULL)`: an argument's type in a routine's tag.
    TypeName(i64),
    /// `collectComments`: every comment.
    Descriptions,
    /// `getTableAttrs`' companion: the relations with rights on a column.
    ColumnAcls,
    /// `getColumnACLs`: one relation's columns with rights of their own.
    ColumnAcl(i64),
    /// `getDefaultACLs`: every role's default privileges.
    DefaultAcls,
    /// `dumpDatabase`: the database's own row of `pg_database`.
    Database,
}

/// The statement as one lowercase line, `pg_catalog.` taken out: what the
/// recognisers match.
fn flatten(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut space = false;
    for ch in sql.chars() {
        if ch.is_whitespace() {
            space = true;
            continue;
        }
        if space && !out.is_empty() {
            out.push(' ');
        }
        space = false;
        out.extend(ch.to_lowercase());
    }
    out.replace("pg_catalog.", "")
}

/// The first number after `marker` in `flat`: `'16431'::oid`, or
/// `CAST('16431' AS oid)` as an `EXECUTE` binds a prepared statement's
/// parameter (`sql_prepare::bind`).
fn quoted_number_after(flat: &str, marker: &str) -> Option<i64> {
    let at = flat.find(marker)? + marker.len();
    let rest = flat[at..].trim_start();
    let rest = rest.strip_prefix("cast(").unwrap_or(rest);
    let rest = rest.trim_start_matches(['(', ' ', '\'']);
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().ok()
}

/// Which of `pg_dump`'s catalogue queries `sql` is; `None` for anything
/// else, which runs as written.
pub(super) fn recognize(sql: &str) -> Option<Kind> {
    let flat = flatten(sql);
    let f = flat.trim_end_matches(';').trim_end();
    if !(f.starts_with("select ") || f.starts_with("with ")) {
        return None;
    }
    let has = |s: &str| f.contains(s);
    if f.starts_with("select last_value, is_called from ") {
        let name = sql.trim().trim_end_matches(';').split_whitespace().last()?;
        return Some(Kind::SequenceData(unqualified(name)));
    }
    if f.starts_with("select pg_get_viewdef(") {
        return quoted_number_after(f, "pg_get_viewdef(").map(Kind::ViewDefinition);
    }
    if f.starts_with("select pg_get_partkeydef(") {
        return quoted_number_after(f, "pg_get_partkeydef(").map(Kind::PartitionKey);
    }
    if f.starts_with("select pg_get_expr(c.relpartbound, c.oid) from pg_class c where c.oid =") {
        return quoted_number_after(f, "where c.oid =").map(Kind::PartitionBound);
    }
    if f.starts_with("select inhrelid, inhparent from pg_inherits") {
        return Some(Kind::Inherits);
    }
    if has("from pg_enum where enumtypid") {
        return quoted_number_after(f, "enumtypid =").map(Kind::EnumLabels);
    }
    if f.starts_with("select oid, rolname from pg_roles") {
        return Some(Kind::Roles);
    }
    if has("from pg_namespace n") && has("nspacl") {
        return Some(Kind::Namespaces);
    }
    if has("from pg_class c") && has("relkind in (") && has("relpersistence") {
        return Some(Kind::Tables);
    }
    if has("from pg_collation c where c.oid =") {
        return quoted_number_after(f, "where c.oid =").map(Kind::Collation);
    }
    if has("from pg_collation") {
        return Some(Kind::Collations);
    }
    if has("from pg_type") && has("typrelkind") {
        return Some(Kind::Types);
    }
    if f.starts_with("select format_type('") && f.ends_with(", null)") {
        return quoted_number_after(f, "format_type(").map(Kind::TypeName);
    }
    if has("from pg_type t left join pg_type u") && has("typbasetype") {
        return quoted_number_after(f, "where t.oid =").map(Kind::Domain);
    }
    if has("from pg_constraint where contypid =") {
        return quoted_number_after(f, "contypid =").map(Kind::DomainChecks);
    }
    if has("from pg_proc p, pg_language l") {
        return quoted_number_after(f, "where p.oid =").map(Kind::Function);
    }
    // `getAggregates` asks for the name as `aggname`: none exists here.
    if has("from pg_proc p") && has("proname") && !has("aggname") {
        return Some(Kind::Functions);
    }
    if has("join pg_trigger t on (src.tbloid = t.tgrelid)") {
        return Some(Kind::Triggers);
    }
    if has("join pg_policy pol on (src.tbloid = pol.polrelid)") {
        return Some(Kind::Policies);
    }
    if has("join pg_attribute a on (src.tbloid = a.attrelid)") {
        return Some(Kind::Attributes);
    }
    if has("join pg_attrdef a on (src.tbloid = a.adrelid)") {
        return Some(Kind::Defaults);
    }
    if has("join pg_constraint c on (src.tbloid = c.conrelid)") {
        if has("contype = 'c'") {
            return Some(Kind::Checks);
        }
        if has("contype = 'f'") {
            return Some(Kind::ForeignKeys);
        }
    }
    if has("join pg_index i on (src.tbloid = i.indrelid)") {
        return Some(Kind::Indexes);
    }
    if has("from pg_depend where deptype != 'p'") {
        return Some(Kind::Dependencies);
    }
    if has("from pg_sequence ") && has("seqrelid =") {
        return quoted_number_after(f, "seqrelid =").map(Kind::Sequence);
    }
    if has("from pg_sequence ") && has("seqrelid") {
        return Some(Kind::Sequences);
    }
    if has("from pg_description") {
        return Some(Kind::Descriptions);
    }
    if has("from pg_database where datname = current_database()") && has("datdba") {
        return Some(Kind::Database);
    }
    if has("select distinct attrelid from pg_attribute where attacl is not null") {
        return Some(Kind::ColumnAcls);
    }
    if has("from pg_attribute") && has("attacl") && has("attrelid = ") {
        return quoted_number_after(f, "where at.attrelid =").or_else(|| quoted_number_after(f, "where attrelid =")).map(Kind::ColumnAcl);
    }
    if has("from pg_default_acl") {
        return Some(Kind::DefaultAcls);
    }
    const EMPTY: &[&str] = &[
        "from pg_settings where name = 'restrict_nonsystem_relation_kind'",
        "from pg_extension x",
        "refclassid = 'pg_extension'::regclass",
        "from pg_proc p",
        "from pg_language",
        "from pg_operator",
        "from pg_am",
        "from pg_opclass",
        "from pg_opfamily",
        "from pg_ts_parser",
        "from pg_ts_template",
        "from pg_ts_dict",
        "from pg_ts_config",
        "from pg_foreign_data_wrapper",
        "from pg_foreign_server",
        "from pg_conversion",
        "from pg_cast",
        "from pg_transform",
        "from pg_inherits",
        "from pg_event_trigger",
        "from pg_partitioned_table",
        "from pg_statistic_ext",
        "from pg_rewrite",
        "from pg_publication",
        "from pg_publication_rel",
        "from pg_publication_namespace",
        "from pg_subscription",
        "with recursive w as",
        "from pg_largeobject_metadata",
        "from pg_init_privs",
        "join pg_init_privs pip",
        "from pg_seclabels",
        "from pg_shseclabel",
        "from pg_db_role_setting",
    ];
    EMPTY.iter().any(|m| has(m)).then_some(Kind::Empty)
}

/// `public.s`, `"S"` or `s`, as the name it is (`s`, `S`).
fn unqualified(name: &str) -> String {
    let last = crate::core::sql_scan::split_top_level(name, b'.')
        .last()
        .map(|s| s.to_string())
        .unwrap_or_else(|| name.to_string());
    match last.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None => last.to_ascii_lowercase(),
    }
}

// ------------------------------------------------------------------ names

/// Where the top-level `FROM` of a `SELECT` starts, past quotes and
/// parentheses; the end of the text when it has none.
fn top_level_from(text: &str) -> usize {
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth = depth.saturating_sub(1),
            _ if depth == 0
                && bytes[i..].len() >= 4
                && bytes[i..i + 4].eq_ignore_ascii_case(b"from")
                && (i == 0 || !crate::core::sql_scan::is_identifier_byte(bytes[i - 1]))
                && bytes.get(i + 4).is_none_or(|b| !crate::core::sql_scan::is_identifier_byte(*b)) =>
            {
                return i;
            }
            _ => {}
        }
        i += 1;
    }
    bytes.len()
}

/// The output column names of a `SELECT`, as PostgreSQL names them: an
/// alias, else a column's or a function's own name past any cast, else
/// `?column?`. `pg_dump` finds every column it reads by these names.
fn select_names(sql: &str) -> Vec<String> {
    let items = select_items(sql);
    if items.is_empty() {
        return vec!["?column?".to_string()];
    }
    items.into_iter().map(item_name).collect()
}

/// The items of a `SELECT`'s list; none for any other statement.
fn select_items(sql: &str) -> Vec<&str> {
    let text = sql.trim().trim_end_matches(';');
    if !text.get(..6).is_some_and(|h| h.eq_ignore_ascii_case("select")) {
        return Vec::new();
    }
    let body = &text[6..];
    let list = body[..top_level_from(body)].trim_start();
    let list = match list.get(..9) {
        Some(w) if w.eq_ignore_ascii_case("distinct ") => &list[9..],
        _ => list,
    };
    crate::core::sql_scan::split_top_level(list, b',')
}

/// Whether a `SELECT`'s every item is a `count(…)`: an aggregate over no
/// rows is one row of zeros, not no row. `pg_dump` counts the
/// subscriptions it may not read (`getSubscriptions`, when the session is
/// no superuser) and reads that row's first cell.
fn counts_only(sql: &str) -> bool {
    let items = select_items(sql);
    !items.is_empty() && items.iter().all(|i| i.trim().get(..6).is_some_and(|h| h.eq_ignore_ascii_case("count(")))
}

/// The top-level position of the last ` AS ` in `item`.
fn top_level_as(item: &str) -> Option<usize> {
    let bytes = item.as_bytes();
    let mut depth = 0usize;
    let mut found = None;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth = depth.saturating_sub(1),
            b if depth == 0 && b.is_ascii_whitespace() => {
                if bytes.len() > i + 3
                    && bytes[i + 1..i + 3].eq_ignore_ascii_case(b"as")
                    && bytes[i + 3].is_ascii_whitespace()
                {
                    found = Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    found
}

fn item_name(item: &str) -> String {
    let item = item.trim();
    if let Some(at) = top_level_as(item) {
        let alias = item[at + 4..].trim();
        return match alias.strip_prefix('"').and_then(|a| a.strip_suffix('"')) {
            Some(quoted) => quoted.replace("\"\"", "\""),
            None => alias.to_ascii_lowercase(),
        };
    }
    // Past a cast: `oprcode::oid` is `oprcode`.
    let expr = match item.find("::") {
        Some(at) if !item[..at].contains('\'') || item.starts_with('\'') => &item[..at],
        _ => item,
    };
    let expr = expr.trim();
    let head = expr.split('(').next().unwrap_or(expr).trim();
    let is_name = !head.is_empty()
        && head
            .bytes()
            .all(|b| crate::core::sql_scan::is_identifier_byte(b) || b == b'.' || b == b'"')
        && !head.as_bytes()[0].is_ascii_digit();
    if !is_name || head.eq_ignore_ascii_case("null") || head.eq_ignore_ascii_case("true") || head.eq_ignore_ascii_case("false") {
        return "?column?".to_string();
    }
    let last = head.rsplit('.').next().unwrap_or(head);
    match last.strip_prefix('"').and_then(|a| a.strip_suffix('"')) {
        Some(quoted) => quoted.to_string(),
        None if last.eq_ignore_ascii_case("case") => "case".to_string(),
        None => last.to_ascii_lowercase(),
    }
}

// ------------------------------------------------------------------ model

/// A sequence, as `pg_sequence` and the sequence's own row give it.
struct Sequence {
    oid: i64,
    name: String,
    data_type: String,
    start: i64,
    increment: i64,
    min: i64,
    max: i64,
    cache: i64,
    cycle: bool,
    last: Option<i64>,
    /// A `SERIAL`'s or an identity column's, which has no counter of its
    /// own until an insert after a restart seeds it from the column.
    implicit: bool,
    /// The column it belongs to (`OWNED BY`, a `SERIAL`'s or an identity
    /// column's): table oid, attnum, and whether it is an identity's.
    owner: Option<(i64, i64, bool)>,
}

/// What a dump session is answered from: the catalogue model, and what
/// `pg_dump` reads that `pg_class` does not hold.
pub(super) struct DumpModel {
    model: Model,
    sequences: Vec<Sequence>,
    /// A view's or materialized view's query by oid, its relations
    /// schema-qualified; and the oids of the relations it reads.
    views: HashMap<i64, (String, Vec<i64>)>,
    /// A partitioned table's declared partition count, by oid (`None`:
    /// unknown, its map did not replay).
    partitions: HashMap<i64, Option<u32>>,
    /// A declared parent's key as `pg_get_partkeydef` prints it, by oid.
    parents: HashMap<i64, (String, Vec<String>)>,
    /// A declared partition's parent and bound, by oid.
    attached: HashMap<i64, (i64, String)>,
    /// A settling table's rule as an option of its `CREATE TABLE`, by oid.
    settling: HashMap<i64, Vec<String>>,
    /// The collation of the engine's own a column was declared with, by its
    /// table's oid and its name.
    engine_collations: HashMap<(i64, String), &'static EngineCollation>,
    /// The database's name.
    database: String,
    /// What this database holds that a dump from here leaves out: rights
    /// PostgreSQL 16, which `pg_dump` takes the server for, does not have.
    not_dumped: Vec<String>,
}

/// A collation the engine has and no client made (`rql::collation`). It is
/// listed under `pg_catalog`, so that a dump names it and does not make it.
#[derive(Debug, PartialEq)]
struct EngineCollation {
    strength: Strength,
    name: &'static str,
    locale: &'static str,
}

static ENGINE_COLLATIONS: [EngineCollation; 3] = [
    EngineCollation { strength: Strength::CaseInsensitive, name: collation::CI_NAME, locale: "und-u-ks-level2" },
    EngineCollation { strength: Strength::CaseAccentInsensitive, name: collation::CIA_NAME, locale: "und-u-ks-level1" },
    EngineCollation { strength: Strength::GuidOrder, name: collation::GUID_NAME, locale: collation::GUID_NAME },
];

impl EngineCollation {
    fn oid(&self) -> i64 {
        catalog_model::collation_oid(self.name)
    }
}

/// PostgreSQL's collations a column is given by name: `"C"` and `"POSIX"`.
fn named_collations() -> impl Iterator<Item = (i64, &'static str)> {
    catalog_model::COLLATIONS.iter().copied().filter(|(_, name)| *name != "default")
}

/// The columns of `model`'s tables under a collation of the engine's own, not
/// one that a client made, which is held in the same way.
fn engine_collations(database: &Database, model: &Model) -> HashMap<(i64, String), &'static EngineCollation> {
    let made: Vec<i64> = model.types.collations.iter().map(|c| catalog_model::collation_oid(&c.name)).collect();
    let mut found = HashMap::new();
    for rel in model.rels.iter().filter(|r| matches!(r.kind, "r" | "p")) {
        let Some(view) = database.schema_view(&rel.name) else { continue };
        for field in view.schema().fields.iter().filter(|f| !f.is_deleted) {
            if let Some((column, strength)) = collation::companion_of(&field.name)
                && let Some(of) = ENGINE_COLLATIONS.iter().find(|c| c.strength == strength)
                && !rel.columns.iter().any(|c| c.name.eq_ignore_ascii_case(column) && made.contains(&c.collation))
            {
                found.insert((rel.oid, column.to_ascii_lowercase()), of);
            }
        }
    }
    found
}

/// `owner`'s name as the items of an ACL spell it.
fn own_item(items: &[String], owner: &str) -> bool {
    items.iter().any(|i| i.strip_prefix(owner).is_some_and(|rest| rest.starts_with('=')))
}

/// Aclitems as `pg_dump` is to read them, an array literal: `None` for none.
/// Without MAINTAIN, which PostgreSQL 16 does not have, and every right
/// given by the owner: a restore gives another's through `SET SESSION
/// AUTHORIZATION`, which this server refuses.
fn acl_text(items: &[String], owner: &str) -> Option<String> {
    if items.is_empty() {
        return None;
    }
    // An object no owner is recorded for is written as `postgres`'s.
    let unowned = !own_item(items, owner) && own_item(items, "postgres");
    let mut out = Vec::new();
    for item in items {
        let end = if item.ends_with('"') { item.rfind("/\"") } else { item.rfind('/') }.unwrap_or(item.len());
        let Some(eq) = item[..end].rfind('=') else { continue };
        let letters = item[eq + 1..end].replace("m*", "").replace('m', "");
        let grantee = if unowned && &item[..eq] == "postgres" { owner } else { &item[..eq] };
        if letters.is_empty() && grantee != owner {
            continue;
        }
        let item = format!("{grantee}={letters}/{owner}");
        out.push(if item.contains([',', '{', '}', ' ', '"', '\\']) {
            format!("\"{}\"", item.replace('\\', "\\\\").replace('"', "\\\""))
        } else {
            item
        });
    }
    Some(format!("{{{}}}", out.join(",")))
}

#[cfg(test)]
mod acl_tests {
    use super::{acl_text, default_acl_text};

    #[test]
    fn an_acl_is_written_for_postgresql_16() {
        let items = |list: &[&str]| list.iter().map(|i| i.to_string()).collect::<Vec<_>>();
        assert_eq!(acl_text(&[], "o"), None);
        assert_eq!(
            acl_text(&items(&["o=arwdDxtm/o", "a=r*m*w/o", "b=m/o", "=r/a"]), "o").as_deref(),
            Some("{o=arwdDxt/o,a=r*w/o,=r/o}")
        );
        // Without an owner of record, it is the role `pg_class` names.
        assert_eq!(acl_text(&items(&["postgres=rwU/postgres", "a=U/x"]), "o").as_deref(), Some("{o=rwU/o,a=U/o}"));
        assert_eq!(
            acl_text(&items(&["\"o-1\"=X/\"o-1\"", "\"m/n\"=X/\"o-1\""]), "\"o-1\"").as_deref(),
            Some(r#"{"\"o-1\"=X/\"o-1\"","\"m/n\"=X/\"o-1\""}"#)
        );
        assert_eq!(default_acl_text("r", "o").as_deref(), Some("{o=arwdDxt/o}"));
    }
}

/// `acldefault(kind, owner)`, as [`acl_text`] writes an ACL.
fn default_acl_text(kind: &str, owner: &str) -> Option<String> {
    catalog_model::default_grants(kind, owner).map(|d| d.replace("=arwdDxtm/", "=arwdDxt/"))
}

impl DumpModel {
    /// The role's name as an aclitem spells it.
    fn role_text(&self, oid: i64) -> String {
        let name = self.model.role_name(oid).unwrap_or_else(|| catalog_model::user_by_id(oid));
        catalog_model::acl_name(&name)
    }

    /// The names of the columns of `rel` with rights of their own.
    fn column_acls(&self, rel: &Rel) -> Vec<(String, String)> {
        let owner = self.role_text(rel.owner);
        rel.columns
            .iter()
            .filter_map(|c| Some((c.name.clone(), acl_text(&self.model.column_acl(&rel.name, &c.name), &owner)?)))
            .collect()
    }

    /// Those of the engine's own collations that a column has.
    fn used_engine_collations(&self) -> impl Iterator<Item = &'static EngineCollation> + '_ {
        ENGINE_COLLATIONS.iter().filter(|c| self.engine_collations.values().any(|used| used == c))
    }

    fn rel(&self, oid: i64) -> Option<&Rel> {
        self.model.rels.iter().find(|r| r.oid == oid)
    }

    fn sequence_named(&self, name: &str) -> Option<&Sequence> {
        self.sequences.iter().find(|q| q.name == name || q.name.eq_ignore_ascii_case(name))
    }

    fn rel_named(&self, name: &str) -> Option<&Rel> {
        self.model
            .rels
            .iter()
            .find(|r| r.name == name)
            .or_else(|| self.model.rels.iter().find(|r| r.name.eq_ignore_ascii_case(name)))
    }

    /// The enum type or domain `oid` is, or is the array of.
    fn user_type(&self, oid: i64) -> Option<(&str, bool)> {
        let types = &self.model.types;
        let names = types.enums.iter().map(|e| e.name.as_str()).chain(types.domains.iter().map(|d| d.name.as_str()));
        names.into_iter().find_map(|name| match oid - oid_of_type(name) {
            0 => Some((name, false)),
            1 => Some((name, true)),
            _ => None,
        })
    }

    fn domain(&self, oid: i64) -> Option<&crate::core::rql::domains::Domain> {
        self.model.types.domains.iter().find(|d| oid_of_type(&d.name) == oid)
    }
}

/// `proconfig` as an array prints; NULL for a routine with no settings.
fn settings_text(settings: &[String]) -> Option<String> {
    let quoted = |s: &String| format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""));
    (!settings.is_empty()).then(|| format!("{{{}}}", settings.iter().map(quoted).collect::<Vec<_>>().join(",")))
}

fn oid_of_type(name: &str) -> i64 {
    crate::core::rql::user_types::oid_of(name)
}

async fn build(database: &Arc<Database>, tx: crate::core::mvcc::transaction::TxId) -> Result<DumpModel, String> {
    use crate::core::rql::{catalog_views, sequence_catalog, views};
    let view_tx = (tx != crate::core::mvcc::transaction::FROZEN_TX).then_some(tx);
    // The model lists nothing for a catalogue it could not read, and a dump
    // must not leave out what is there: each is read here first, and the
    // dump fails where one cannot be.
    Box::pin(crate::core::rql::user_types::load(database, None, view_tx)).await?;
    Box::pin(crate::core::rql::domains::load(database, None, view_tx)).await?;
    Box::pin(crate::core::rql::collations::load(database, None, view_tx)).await?;
    Box::pin(crate::core::rql::comments::collated(database, view_tx)).await?;
    Box::pin(crate::core::rql::functions::load(database, None, view_tx)).await?;
    Box::pin(crate::core::rql::triggers::load(database, None, view_tx)).await?;
    Box::pin(crate::core::rql::policies::load(database, None, view_tx)).await?;
    let acl = Box::pin(crate::core::rql::privileges::load(database, view_tx)).await?;
    let model = catalog_views::model_for(database, tx).await?;
    let defs = views::load(database, None, view_tx).await?;
    let explicit = sequence_catalog::load(database, None, view_tx).await?;
    let implicit = sequence_catalog::implicit_sequences(database);
    let column_of = |table: &str, column: &str| -> Option<(i64, i64, bool)> {
        let rel = model.rels.iter().find(|r| r.name.eq_ignore_ascii_case(table))?;
        let col = rel.columns.iter().find(|c| c.name.eq_ignore_ascii_case(column))?;
        Some((rel.oid, col.attnum, !col.identity.is_empty()))
    };
    let mut sequences = Vec::new();
    for row in catalog_views::sequence_rows(database, view_tx).await? {
        let is_implicit = !explicit.iter().any(|d| d.name == row.name);
        let owner = match explicit.iter().find(|d| d.name == row.name) {
            Some(def) => def
                .owned_by
                .rsplit_once('.')
                .and_then(|(table, column)| column_of(unqualified(table).as_str(), column)),
            None => implicit
                .iter()
                .find(|(s, _, _)| *s == row.name)
                .and_then(|(_, table, column)| column_of(table, column)),
        };
        sequences.push(Sequence {
            oid: catalog_model::oid_of(&row.name),
            name: row.name,
            data_type: row.data_type,
            start: row.start,
            increment: row.increment,
            min: row.min,
            max: row.max,
            cache: row.cache,
            cycle: row.cycle,
            last: row.last,
            implicit: is_implicit,
            owner,
        });
    }
    let names: Vec<String> = model.rels.iter().map(|r| r.name.clone()).collect();
    let functions = function_names(&model);
    let enums = &model.types.enums;
    let mut view_map = HashMap::new();
    for def in &defs {
        let deps = def
            .deps
            .iter()
            .filter_map(|d| model.rels.iter().find(|r| r.name.eq_ignore_ascii_case(d)).map(|r| r.oid))
            .collect();
        let definition = crate::core::rql::overloads::uncoded(&def.definition);
        let typed = match enums.is_empty() {
            true => definition,
            false => std::borrow::Cow::Owned(crate::core::rql::user_types::qualify_types(&definition, enums)),
        };
        view_map.insert(catalog_model::oid_of(&def.name), (qualify_routines(&qualify_relations(&typed, &names), &functions), deps));
    }
    let mut partitions = HashMap::new();
    for rel in model.rels.iter().filter(|r| r.kind == "p") {
        if let Some(Relation::Partitioned(pt)) = database.relation(&rel.name) {
            partitions.insert(rel.oid, pt.declared());
        }
    }
    let mut parents = HashMap::new();
    let mut attached = HashMap::new();
    if database.has_table(crate::core::rql::declared_partitions::PART_TABLE) {
        use crate::core::rql::declared_partitions as dp;
        for name in dp::parent_names(database, view_tx).await? {
            let Some(schema) = database.schema_view(&name) else { continue };
            let kinds: Vec<(String, Option<dp::Kind>)> =
                schema.schema().fields.iter().filter(|f| !f.is_deleted).map(|f| (f.name.clone(), dp::Kind::of(f))).collect();
            drop(schema);
            let kind_of = |key: &str| kinds.iter().find(|(n, _)| n.eq_ignore_ascii_case(key)).and_then(|(_, k)| *k);
            let Some(parent) = dp::load(database, &name, kind_of, view_tx).await? else { continue };
            let oid = catalog_model::oid_of(&name);
            let keys: Vec<String> = parent.keys.iter().map(|k| ident(k)).collect();
            let settings = parent.analytics.as_ref().map(|o| o.listed()).unwrap_or_default();
            parents.insert(oid, (format!("{} ({})", parent.strategy.word().to_ascii_uppercase(), keys.join(", ")), settings));
            for p in &parent.partitions {
                attached.insert(catalog_model::oid_of(&p.name), (oid, p.written.clone()));
            }
        }
    }
    #[allow(unused_mut)]
    let mut settling = HashMap::new();
    #[cfg(feature = "columnar")]
    for (name, options) in super::declared_partition_statements::settling::dumped(database, view_tx).await? {
        if let Some(rel) = model.rels.iter().find(|r| r.name.eq_ignore_ascii_case(&name)) {
            settling.insert(rel.oid, options);
        }
    }
    let mut not_dumped: Vec<String> = Vec::new();
    for a in acl.iter().filter(|a| a.privilege != "OWNER") {
        let gives_up = crate::core::rql::privileges::gives_up(a);
        let of_broker = a.relation.starts_with("@topic:") || a.relation.starts_with("@exchange:");
        if of_broker || a.privilege == "MAINTAIN" || gives_up.is_some_and(|p| p == "MAINTAIN") {
            not_dumped.push(match gives_up {
                Some(privilege) => format!("REVOKE {privilege} ON {} FROM its owner", a.relation),
                None => format!("GRANT {} ON {} TO {}", a.privilege, a.relation, a.grantee),
            });
        }
    }
    let engine_collations = engine_collations(database, &model);
    Ok(DumpModel { model, sequences, views: view_map, partitions, parents, attached, settling, engine_collations, database: database.name.clone(), not_dumped })
}

/// The model this session's transaction sees, built once per transaction:
/// `pg_dump` reads the catalogue some fifty times inside one `REPEATABLE
/// READ` block.
async fn dump_model(database: &Arc<Database>, state: &mut SessionState) -> Result<StdArc<DumpModel>, String> {
    let tx = state.current_tx();
    if let (Some(tx), Some((held, model))) = (tx, &state.dump_model)
        && *held == tx
    {
        return Ok(model.clone());
    }
    let mut model = build(database, tx.unwrap_or(crate::core::mvcc::transaction::FROZEN_TX)).await?;
    // A `SERIAL`'s counter after a restart is seeded by the table's first
    // insert, from the column's largest value or the table's record of the
    // counter, whichever is larger; until then the catalogue reports no value.
    // Dumped as such, the restored sequence would start again at its first
    // value, under rows that already hold it. So the value is the one the next
    // insert would seed from.
    for i in 0..model.sequences.len() {
        let q = &model.sequences[i];
        let (true, None, Some((table, attnum, _))) = (q.implicit, q.last, q.owner) else {
            continue;
        };
        let Some(rel) = model.rel(table) else { continue };
        let Some(column) = rel.columns.iter().find(|c| c.attnum == attnum) else { continue };
        let sql = format!("SELECT max({}) FROM {}", ident(&column.name), ident(&rel.name));
        let max = scalar(database, state, &sql).await?.and_then(|v| v.parse::<i64>().ok());
        let floor = crate::core::rql::sequence_catalog::implicit_floor(database, &rel.name, &q.name);
        if let Some(last) = max.max(floor) {
            model.sequences[i].last = Some(last);
        }
    }
    #[cfg(feature = "columnar")]
    list_imported_files(database, state, &mut model).await?;
    let model = StdArc::new(model);
    state.dump_model = tx.map(|tx| (tx, model.clone()));
    Ok(model)
}

/// Lists the files `IMPORT CRDB` has taken as a table of the dump's, when
/// there are some: its rows are written by [`imported_files`], as data, so
/// that a dump of the schema alone does not say a file was taken. Restored
/// without them, a database took every file again.
#[cfg(feature = "columnar")]
async fn list_imported_files(database: &Arc<Database>, state: &SessionState, dm: &mut DumpModel) -> Result<(), String> {
    use super::declared_partition_statements::crdb;
    if crdb::is_restored_list(database) || crdb::files_for_dump(database, state).await?.is_empty() {
        return Ok(());
    }
    if dm.rel_named(crdb::RESTORED_TABLE).is_some() {
        dm.not_dumped.push(format!("the list of files IMPORT CRDB has taken (a table named \"{}\" is in its place)", crdb::RESTORED_TABLE));
        return Ok(());
    }
    // The role's that dumps: what it restores is believed where it owns the
    // tables too.
    let owner = dm.model.roles.iter().find(|r| r.name == state.principal.name).map_or(catalog_model::BOOTSTRAP_ROLE, |r| r.oid);
    let columns = crdb::FILES_COLUMNS
        .iter()
        .enumerate()
        .map(|(at, (name, ty))| {
            let (type_oid, len) = match *ty {
                "BIGINT" => (20, 8),
                "TIMESTAMPTZ" => (1184, 8),
                _ => (25, -1),
            };
            catalog_model::Column {
                attnum: at as i64 + 1,
                name: name.to_string(),
                type_oid,
                typmod: -1,
                len,
                not_null: true,
                default: None,
                identity: "",
                generated: "",
                collation: 0,
                compression: String::new(),
            }
        })
        .collect();
    dm.model.rels.push(Rel {
        oid: catalog_model::oid_of(crdb::RESTORED_TABLE),
        name: crdb::RESTORED_TABLE.to_string(),
        kind: "r",
        owner,
        columns,
        indexes: Vec::new(),
        constraints: Vec::new(),
        bytes: 0,
        index_bytes: 0,
        tuples: 0,
        partition_key: Vec::new(),
        options: Vec::new(),
        acl: Vec::new(),
        rls: (false, false),
        replica: ("d", Vec::new(), String::new()),
        search: Vec::new(),
        columnar: false,
        column_only: false,
    });
    Ok(())
}

/// The rows of the list of imported files, for the `COPY` of `table` with
/// `columns` by which a dump reads it; `None` for any other table.
#[cfg(feature = "columnar")]
pub(super) async fn imported_files(
    database: &Arc<Database>,
    state: &SessionState,
    table: &str,
    columns: &[String],
) -> Result<Option<Vec<Vec<Option<String>>>>, String> {
    use super::declared_partition_statements::crdb;
    if table != crdb::RESTORED_TABLE || !is_dump_session(state) || (database.has_table(table) && !crdb::is_restored_list(database)) {
        return Ok(None);
    }
    let at: Vec<usize> = if columns.is_empty() {
        (0..crdb::FILES_COLUMNS.len()).collect()
    } else {
        columns.iter().filter_map(|c| crdb::FILES_COLUMNS.iter().position(|(name, _)| name == c)).collect()
    };
    if !columns.is_empty() && at.len() != columns.len() {
        return Ok(None);
    }
    let files = crdb::files_for_dump(database, state).await?;
    Ok(Some(files.into_iter().map(|row| at.iter().map(|i| row.get(*i).cloned()).collect()).collect()))
}

/// The `SELECT` of the same list, by which a dump with `--inserts` reads it
/// (the query of its cursor), over its rows; `None` for any other statement.
#[cfg(feature = "columnar")]
pub(super) async fn select_imported_files(database: &Arc<Database>, state: &SessionState, stmt: &str) -> Result<Option<String>, String> {
    use super::declared_partition_statements::crdb;
    let Some(columns) = listed_columns(stmt, crdb::RESTORED_TABLE) else { return Ok(None) };
    let Some(rows) = imported_files(database, state, crdb::RESTORED_TABLE, &columns).await? else { return Ok(None) };
    Ok(Some(rows_as_query(crdb::RESTORED_TABLE, &columns, &rows)))
}

/// `SELECT a, b FROM ONLY public.name`: its columns.
#[cfg(feature = "columnar")]
fn listed_columns(stmt: &str, name: &str) -> Option<Vec<String>> {
    let list = stmt.trim_end().trim_end_matches(';').trim_end().strip_suffix(name)?.strip_suffix("FROM ONLY public.")?;
    let list = list.trim_start().strip_prefix("SELECT ")?;
    Some(list.split(',').map(|c| c.trim().trim_matches('"').to_string()).collect())
}

/// A query that gives `rows`, columns of the list of files, in its types.
#[cfg(feature = "columnar")]
fn rows_as_query(name: &str, columns: &[String], rows: &[Vec<Option<String>>]) -> String {
    use super::declared_partition_statements::crdb;
    let ty = |i: usize| crdb::FILES_COLUMNS.iter().find(|(c, _)| columns.get(i).is_some_and(|n| n == c)).map_or("TEXT", |(_, ty)| *ty);
    let cell = |i: usize, value: Option<&str>| match value {
        Some(value) => format!("CAST({} AS {})", crate::auth::quote(value), ty(i)),
        None => format!("CAST(NULL AS {})", ty(i)),
    };
    let listed = columns.join(", ");
    if rows.is_empty() {
        let nulls: Vec<String> = columns.iter().enumerate().map(|(i, c)| format!("{} AS {c}", cell(i, None))).collect();
        return format!("SELECT {} WHERE FALSE", nulls.join(", "));
    }
    let rows: Vec<String> = rows
        .iter()
        .map(|row| format!("({})", row.iter().enumerate().map(|(i, v)| cell(i, v.as_deref())).collect::<Vec<_>>().join(", ")))
        .collect();
    format!("SELECT {listed} FROM (VALUES {}) AS {name}({listed})", rows.join(", "))
}

/// The `LOCK TABLE` of a dump without the table [`list_imported_files`]
/// lists, which is none to lock; empty when it names no other. `None` for
/// any other statement.
#[cfg(feature = "columnar")]
pub(super) fn without_imported_files(database: &Database, state: &SessionState, stmt: &str) -> Option<String> {
    use super::declared_partition_statements::crdb::RESTORED_TABLE;
    // (Asked of every statement: the words of this one first.)
    let lock = stmt.trim_start().get(..4).is_some_and(|w| w.eq_ignore_ascii_case("LOCK"));
    if !lock || !is_dump_session(state) || database.has_table(RESTORED_TABLE) {
        return None;
    }
    unlisted(stmt, &format!("public.{RESTORED_TABLE}"))
}

/// `LOCK TABLE a, b IN … MODE` without `name`; empty when there is no other.
#[cfg(feature = "columnar")]
fn unlisted(stmt: &str, name: &str) -> Option<String> {
    let at = stmt.match_indices(name).map(|(at, _)| at).find(|at| {
        let end = stmt.as_bytes().get(at + name.len());
        end.is_none_or(|b| !crate::core::sql_scan::is_identifier_byte(*b)) && !stmt[..*at].ends_with(['"', '.'])
    })?;
    let (before, after) = (stmt[..at].trim_end(), stmt[at + name.len()..].trim_start());
    Some(if let Some(before) = before.strip_suffix(',') {
        format!("{before} {after}")
    } else if let Some(after) = after.strip_prefix(',') {
        format!("{before}{after}")
    } else {
        String::new()
    })
}

/// The first cell of what `sql` returns, run through this session's own
/// statement path (inside its transaction); `None` for no row or NULL.
pub(super) async fn scalar(database: &Arc<Database>, state: &mut SessionState, sql: &str) -> Result<Option<String>, String> {
    let mut sink = std::io::Cursor::new(Vec::<u8>::new());
    let was_internal = std::mem::replace(&mut state.view_internal, true);
    let was_client = std::mem::replace(&mut state.client_text, false);
    let was_capturing = std::mem::replace(&mut state.native_capture, false);
    let kept_result = state.native_result.take();
    let ran = super::internal_run(Box::pin(super::execute_single_statement(database, state, &mut sink, sql, &[], true))).await;
    state.native_capture = was_capturing;
    state.native_result = kept_result;
    state.view_internal = was_internal;
    state.client_text = was_client;
    ran.map_err(|e| e.to_string())?;
    if state.statement_failed {
        return Err(state.statement_error.clone().unwrap_or_else(|| format!("{sql} failed")));
    }
    let bytes = sink.into_inner();
    let mut at = 0usize;
    while at + 5 <= bytes.len() {
        let len = u32::from_be_bytes([bytes[at + 1], bytes[at + 2], bytes[at + 3], bytes[at + 4]]) as usize;
        let end = (at + 1 + len).min(bytes.len());
        if bytes[at] == b'D' && end >= at + 11 {
            let cell = i32::from_be_bytes([bytes[at + 7], bytes[at + 8], bytes[at + 9], bytes[at + 10]]);
            if cell < 0 {
                return Ok(None);
            }
            let start = at + 11;
            let stop = (start + cell as usize).min(end);
            return Ok(Some(String::from_utf8_lossy(&bytes[start..stop]).into_owned()));
        }
        at = end.max(at + 5);
    }
    Ok(None)
}

// ------------------------------------------------------------- rendering

/// An identifier as PostgreSQL's deparser writes it: bare when it is a
/// lowercase name that is no reserved word, quoted otherwise.
fn ident(name: &str) -> String {
    const RESERVED: &[&str] = &[
        "all", "analyse", "analyze", "and", "any", "array", "as", "asc", "asymmetric", "both", "case", "cast", "check",
        "collate", "column", "constraint", "create", "current_catalog", "current_date", "current_role", "current_time",
        "current_timestamp", "current_user", "default", "deferrable", "desc", "distinct", "do", "else", "end", "except",
        "false", "fetch", "for", "foreign", "from", "grant", "group", "having", "in", "initially", "intersect", "into",
        "lateral", "leading", "limit", "localtime", "localtimestamp", "not", "null", "offset", "on", "only", "or",
        "order", "placing", "primary", "references", "returning", "select", "session_user", "some", "symmetric",
        "system_user", "table", "then", "to", "trailing", "true", "union", "unique", "user", "using", "variadic", "when",
        "where", "window", "with",
    ];
    let name = &*crate::core::sql_scan::shown_spaces(name);
    let simple = name.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
        && matches!(crate::core::sql_scan::shown_spaces(name), std::borrow::Cow::Borrowed(_))
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'$');
    if simple && !RESERVED.contains(&name) {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

fn qualified(name: &str) -> String {
    format!("public.{}", ident(name))
}

/// A column default as PostgreSQL's deparser gives it with an empty
/// `search_path`: each `nextval('s')` as `nextval('public.s'::regclass)`.
fn pg_default(expression: &str) -> String {
    let bytes = expression.as_bytes();
    let mut out = String::with_capacity(expression.len() + 24);
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
            continue;
        }
        let starts = i == 0 || !crate::core::sql_scan::is_identifier_byte(bytes[i - 1]);
        if starts && bytes.len() >= i + 8 && bytes[i..i + 8].eq_ignore_ascii_case(b"nextval(") {
            let open = i + 7;
            if let Some(close) = crate::core::sql_scan::matching_close(expression, open) {
                let inner = expression[open + 1..close].trim();
                let inner = inner.split("::").next().unwrap_or(inner).trim();
                if let Some(name) = inner.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
                    let name = name.replace("''", "'");
                    let target = if name.contains('.') { name.clone() } else { qualified(&unqualified(&name)) };
                    out.push_str(&expression[copied..i]);
                    out.push_str(&format!("nextval('{}'::regclass)", target.replace('\'', "''")));
                    copied = close + 1;
                    i = close + 1;
                    continue;
                }
            }
        }
        i += 1;
    }
    out.push_str(&expression[copied..]);
    out
}

/// [`pg_default`], with the database's own types under their schema.
fn typed_default(dm: &DumpModel, expression: &str) -> String {
    let enums = &dm.model.types.enums;
    let text = pg_default(expression);
    if enums.is_empty() { text } else { crate::core::rql::user_types::qualify_types(&text, enums) }
}

/// A foreign key's definition with its referenced table schema-qualified.
fn qualified_references(definition: &str, table: &str) -> String {
    let upper = definition.to_ascii_uppercase();
    let Some(at) = upper.find(" REFERENCES ") else {
        return definition.to_string();
    };
    let start = at + " REFERENCES ".len();
    let rest = &definition[start..];
    let end = if rest.starts_with('"') {
        rest[1..].find('"').map_or(rest.len(), |e| e + 2)
    } else {
        rest.find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$' || c == '.')).unwrap_or(rest.len())
    };
    format!("{}{}{}", &definition[..start], qualified(table), &rest[end..])
}

/// A view's query with each relation it names in a `FROM` list or a
/// `JOIN` schema-qualified, as PostgreSQL's deparser writes it under an
/// empty `search_path`, which a dump sets before it creates the view.
fn qualify_relations(sql: &str, relations: &[String]) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 32);
    let mut copied = 0usize;
    // Per parenthesis depth: whether a `FROM` list is open there.
    let mut from_at: Vec<bool> = vec![false];
    // The last significant word or punctuation, lowercase.
    let mut previous = String::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(end) = crate::core::sql_scan::skip_comment(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if b == b'\'' {
            i = crate::core::sql_scan::skip_quoted(bytes, i).unwrap_or(bytes.len()).max(i + 1);
            previous = "'".to_string();
            continue;
        }
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'(' {
            from_at.push(false);
            previous = "(".to_string();
            i += 1;
            continue;
        }
        if b == b')' {
            if from_at.len() > 1 {
                from_at.pop();
            }
            previous = ")".to_string();
            i += 1;
            continue;
        }
        let quoted = b == b'"';
        if quoted || crate::core::sql_scan::is_identifier_byte(b) {
            let start = i;
            let (word, end) = if quoted {
                let mut j = i + 1;
                while j < bytes.len() {
                    if bytes[j] == b'"' {
                        if bytes.get(j + 1) == Some(&b'"') {
                            j += 2;
                            continue;
                        }
                        break;
                    }
                    j += 1;
                }
                let end = (j + 1).min(bytes.len());
                (sql[i + 1..end.saturating_sub(1).max(i + 1)].replace("\"\"", "\""), end)
            } else {
                let mut j = i;
                while j < bytes.len() && crate::core::sql_scan::is_identifier_byte(bytes[j]) {
                    j += 1;
                }
                (sql[i..j].to_string(), j)
            };
            i = end;
            let lower = word.to_ascii_lowercase();
            let in_from = *from_at.last().unwrap_or(&false);
            let qualified_before = start > 0 && bytes[start - 1] == b'.';
            let qualified_after = bytes.get(end) == Some(&b'.');
            let call = sql[end..].trim_start().starts_with('(');
            let position = previous == "from" || previous == "join" || (previous == "," && in_from);
            if !quoted && !qualified_before {
                match lower.as_str() {
                    "from" => {
                        if let Some(top) = from_at.last_mut() {
                            *top = true;
                        }
                    }
                    "where" | "group" | "having" | "order" | "limit" | "offset" | "union" | "intersect" | "except"
                    | "window" | "fetch" | "for" | "returning" | "select" => {
                        if let Some(top) = from_at.last_mut() {
                            *top = false;
                        }
                    }
                    _ => {}
                }
            }
            if position && !qualified_before && !qualified_after && !call {
                let name = if quoted { word.clone() } else { lower.clone() };
                if relations.iter().any(|r| *r == name) {
                    out.push_str(&sql[copied..start]);
                    out.push_str(&qualified(&name));
                    copied = end;
                }
            }
            previous = if quoted { "\"".to_string() } else { lower };
            continue;
        }
        previous = (b as char).to_string();
        i += 1;
    }
    out.push_str(&sql[copied..]);
    out
}

/// A column's type as `format_type` writes it with an empty `search_path`.
fn type_name(dm: &DumpModel, type_oid: i64, typmod: i64) -> String {
    known_type(dm, type_oid, Some(typmod)).unwrap_or_else(|| "text".to_string())
}

/// [`type_name`]; `None` for an oid that is no type's.
fn known_type(dm: &DumpModel, type_oid: i64, typmod: Option<i64>) -> Option<String> {
    if let Some((name, array)) = dm.user_type(type_oid) {
        return Some(format!("{}{}", qualified(name), if array { "[]" } else { "" }));
    }
    catalog_model::format_type(type_oid, typmod)
}

/// A routine's parameters as `pg_get_function_arguments` writes them with an
/// empty `search_path`: a type of the database's own is `public.mood`.
/// Its identity without `with_defaults`.
fn routine_arguments(dm: &DumpModel, p: &catalog_model::ProcRow, with_defaults: bool) -> String {
    let procedure = p.kind == "p";
    let given = |mode: char| mode != 'o' || procedure;
    let first = p.declared.iter().filter(|(mode, ..)| given(*mode)).count().saturating_sub(p.defaults.len());
    let functions = if p.defaults.is_empty() { Vec::new() } else { function_names(&dm.model) };
    let mut out = Vec::with_capacity(p.declared.len());
    let mut at = 0usize;
    for (mode, name, oid) in &p.declared {
        let Some(ty) = known_type(dm, *oid, None) else {
            return if with_defaults { p.arguments.clone() } else { p.identity.clone() };
        };
        let name = if name.is_empty() { String::new() } else { format!("{} ", ident(name)) };
        let mut one = format!("{}{name}{ty}", catalog_model::mode_word(*mode, procedure));
        if given(*mode) {
            if let Some(default) = at.checked_sub(first).and_then(|n| p.defaults.get(n)).filter(|_| with_defaults) {
                one.push_str(&format!(" DEFAULT {}", qualify_routines(&typed_default(dm, default), &functions)));
            }
            at += 1;
        }
        out.push(one);
    }
    out.join(", ")
}

/// Whether `expression` calls `name`: the word with a `(` after it. A
/// string that looks like a call counts too, which only orders the dump.
fn names_call(expression: &str, name: &str) -> bool {
    let bytes = expression.as_bytes();
    crate::core::sql_scan::contains_ignore_ascii_case(expression, name.as_bytes())
        && (0..bytes.len()).any(|at| {
            let end = at + name.len();
            bytes.get(at..end).is_some_and(|w| w.eq_ignore_ascii_case(name.as_bytes()))
                && (at == 0 || !crate::core::sql_scan::is_identifier_byte(bytes[at - 1]))
                && bytes[end..].iter().find(|b| !b.is_ascii_whitespace() && **b != b'"') == Some(&b'(')
        })
}

/// What a function returns, written the same way.
fn routine_result(dm: &DumpModel, p: &catalog_model::ProcRow) -> String {
    if !p.table_columns.is_empty() {
        let columns: Option<Vec<String>> =
            p.table_columns.iter().map(|(name, oid)| Some(format!("{} {}", ident(name), known_type(dm, *oid, None)?))).collect();
        return columns.map_or_else(|| p.result.clone(), |c| format!("TABLE({})", c.join(", ")));
    }
    // Only a type of the database's own is written otherwise here.
    match dm.user_type(p.result_oid) {
        Some(_) => {
            let ty = type_name(dm, p.result_oid, -1);
            if p.returns_set { format!("SETOF {ty}") } else { ty }
        }
        // A table's row, by a name a restore finds under no `search_path`.
        None => match row_result(dm, p) {
            Some(rel) => format!("{}public.{}", if p.returns_set { "SETOF " } else { "" }, ident(&rel.name)),
            None => p.result.clone(),
        },
    }
}

/// The relation whose rows a function returns.
fn row_result<'a>(dm: &'a DumpModel, p: &catalog_model::ProcRow) -> Option<&'a Rel> {
    let bare = p.result.get(..6).filter(|w| w.eq_ignore_ascii_case("SETOF ")).map_or(p.result.as_str(), |_| p.result[6..].trim());
    // (A type of its own has an oid, and goes before a table of its name.)
    (p.result_oid == 0).then(|| dm.rel_named(&unqualified(bare)).filter(|r| r.kind != "S"))?
}

/// The functions an expression may call.
fn function_names(model: &catalog_model::Model) -> Vec<String> {
    model.procs.iter().filter(|p| p.kind == "f").map(|p| p.name.clone()).collect()
}

/// `sql` with each call of one of `functions` schema-qualified: a restore
/// runs under an empty `search_path`, where PostgreSQL finds no other.
fn qualify_routines(sql: &str, functions: &[String]) -> String {
    use crate::core::sql_scan::{is_identifier_byte, quoted_end, skip_comment, skip_quoted};
    if functions.is_empty() {
        return sql.to_string();
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 16);
    let (mut copied, mut i) = (0usize, 0usize);
    // `AS f(a, b)` names an alias.
    let mut after_as = false;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        let quoted = b == b'"';
        if !quoted && !is_identifier_byte(b) {
            let end = skip_comment(bytes, i).or_else(|| skip_quoted(bytes, i)).unwrap_or(i + 1);
            i = end.max(i + 1);
            after_as = false;
            continue;
        }
        let start = i;
        i = if quoted {
            quoted_end(bytes, i, b'"').min(bytes.len())
        } else {
            i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count()
        };
        let word = &sql[start..i];
        let name = match word.strip_prefix('"').and_then(|w| w.strip_suffix('"')) {
            Some(inner) => inner.replace("\"\"", "\""),
            None => word.to_ascii_lowercase(),
        };
        let called = bytes[i..].iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'(');
        if called && !after_as && (start == 0 || bytes[start - 1] != b'.') && functions.contains(&name) {
            out.push_str(&sql[copied..start]);
            out.push_str(&qualified(&name));
            copied = i;
        }
        after_as = !quoted && name == "as";
    }
    out.push_str(&sql[copied..]);
    out
}

/// The partition key index `pg_dump` is shown on a partitioned table: its
/// oid, name and definition.
fn partition_index(dm: &DumpModel, rel: &Rel) -> Option<(i64, String, String)> {
    if rel.kind != "p" || rel.partition_key.is_empty() {
        return None;
    }
    let mut name = format!("{}_partition_key", rel.name);
    while rel.indexes.iter().any(|i| i.name == name) || dm.model.rels.iter().any(|r| r.name == name) {
        name.push('_');
    }
    let columns: Vec<String> = rel
        .partition_key
        .iter()
        .filter_map(|a| rel.columns.iter().find(|c| c.attnum == *a))
        .map(|c| ident(&c.name))
        .collect();
    let count = match dm.partitions.get(&rel.oid).copied().flatten() {
        Some(n) => format!(" WITH (partitions = {n})"),
        None => String::new(),
    };
    let definition = format!(
        "CREATE INDEX {} ON {} USING partition ({}){}",
        ident(&name),
        qualified(&rel.name),
        columns.join(", "),
        count
    );
    Some((catalog_model::index_oid(&rel.name, "__partition_key"), name, definition))
}

// ------------------------------------------------------------------- rows

type Cell = Option<String>;

fn s(v: impl ToString) -> Cell {
    // A name stored with stand-ins (`sql_scan::stored_identifiers`) is
    // dumped as it was written, so the dump restores it.
    Some(crate::core::sql_scan::shown_sql(&v.to_string()).into_owned())
}

fn flag(v: bool) -> Cell {
    Some(if v { "t" } else { "f" }.to_string())
}

/// The answer's rows: by column name, projected onto the statement's select
/// list; or by position, for a list whose names repeat.
enum Rows {
    Named(Vec<Vec<(&'static str, Cell)>>),
    Positional(Vec<Vec<Cell>>),
}

/// The oids an `unnest('{…}'::oid[])` lists.
fn listed_oids(sql: &str) -> Vec<i64> {
    let lower = sql.to_ascii_lowercase();
    let Some(at) = lower.find("unnest('{") else {
        return Vec::new();
    };
    let rest = &sql[at + "unnest('{".len()..];
    let end = rest.find('}').unwrap_or(rest.len());
    rest[..end].split(',').filter_map(|n| n.trim().parse().ok()).collect()
}

/// The relations `oids` names, in oid order, which is the order `pg_dump`
/// reads every per-table answer in.
fn listed<'a>(dm: &'a DumpModel, oids: &[i64]) -> Vec<&'a Rel> {
    let mut rels: Vec<&Rel> = dm.model.rels.iter().filter(|r| oids.contains(&r.oid)).collect();
    rels.sort_by_key(|r| r.oid);
    rels
}

fn attrdef_oid(rel: &Rel, column: &str) -> i64 {
    catalog_model::oid_of(&format!("{}.{}.attrdef", rel.name, column))
}

/// The defaults `pg_attrdef` holds for `rel`: (attnum, column name, text).
fn defaults_of<'a>(dm: &DumpModel, rel: &'a Rel) -> Vec<(i64, &'a str, String)> {
    if !matches!(rel.kind, "r" | "p" | "v") {
        return Vec::new();
    }
    rel.columns
        .iter()
        .filter(|c| c.identity.is_empty())
        .filter_map(|c| c.default.as_ref().map(|d| (c.attnum, c.name.as_str(), typed_default(dm, d))))
        .collect()
}

fn rows_of(kind: &Kind, sql: &str, dm: &DumpModel, told: &dyn Fn(&str) -> bool) -> Rows {
    let mut rows: Vec<Vec<(&'static str, Cell)>> = Vec::new();
    match kind {
        Kind::Empty => {}
        Kind::Roles => {
            let mut roles: Vec<(i64, String)> = dm.model.roles.iter().map(|r| (r.oid, r.name.clone())).collect();
            if !roles.iter().any(|(o, _)| *o == catalog_model::DATABASE_OWNER_ROLE) {
                roles.push((catalog_model::DATABASE_OWNER_ROLE, "pg_database_owner".to_string()));
            }
            roles.sort();
            for (oid, name) in roles {
                rows.push(vec![("oid", s(oid)), ("rolname", Some(name))]);
            }
        }
        Kind::Namespaces => {
            // `public`'s ACL as it is: `pg_dump` compares it with PostgreSQL
            // 15's (`{owner=UC/owner,=U/owner}`) and writes the difference,
            // so a database whose PUBLIC may create dumps that grant.
            let (owner, items) = &dm.model.public_schema;
            let public_acl = acl_text(items, &dm.role_text(*owner)).unwrap_or_else(|| "{}".to_string());
            for (oid, name, nspowner, acl) in [
                (catalog_model::NS_CATALOG, "pg_catalog", catalog_model::BOOTSTRAP_ROLE, None),
                (catalog_model::NS_PUBLIC, "public", *owner, Some(public_acl)),
                (catalog_model::NS_INFORMATION_SCHEMA, "information_schema", catalog_model::BOOTSTRAP_ROLE, None),
            ] {
                rows.push(vec![
                    ("tableoid", s(PG_NAMESPACE)),
                    ("oid", s(oid)),
                    ("nspname", s(name)),
                    ("nspowner", s(nspowner)),
                    ("nspacl", acl),
                    ("acldefault", s("{}")),
                ]);
            }
        }
        Kind::Tables => {
            let mut rels: Vec<&Rel> = dm.model.rels.iter().collect();
            rels.sort_by_key(|r| r.oid);
            for rel in rels {
                let sequence = dm.sequences.iter().find(|q| rel.kind == "S" && q.oid == rel.oid);
                let owner = sequence.and_then(|q| q.owner);
                let checks = rel.constraints.iter().filter(|c| c.contype == "c").count();
                let has_index = !rel.indexes.is_empty() || partition_index(dm, rel).is_some();
                // A foreign key's triggers sit on both its tables, and
                // `pg_dump` before 18 reads foreign keys only off a table
                // that has triggers (`getConstraints`).
                let has_triggers = dm.model.triggers.iter().any(|t| t.table.eq_ignore_ascii_case(&rel.name))
                    || rel.constraints.iter().any(|c| c.contype == "f")
                    || dm.model.rels.iter().any(|r| r.constraints.iter().any(|c| c.contype == "f" && c.foreign_table == rel.oid));
                // A partitioned table is the table its rows are read from
                // (the module's comment says why).
                let parent = dm.parents.get(&rel.oid);
                let kind = match rel.kind {
                    _ if parent.is_some() => "p",
                    "p" => "r",
                    kind => kind,
                };
                // What makes the table more than a partitioned one, or the
                // view more than a materialized one.
                let options = match parent {
                    Some((_, settings)) => Some(settings),
                    None => matches!(rel.kind, "m" | "v").then_some(&rel.options).or_else(|| dm.settling.get(&rel.oid)),
                };
                // `pg_dump` asks for a view's check option apart from the rest.
                let checked = |o: &&String| rel.kind == "v" && o.starts_with("check_option=");
                let checkoption = options.and_then(|o| o.iter().find(checked)).map(|o| o["check_option=".len()..].to_ascii_uppercase());
                let options = options.filter(|o| !o.iter().all(|o| checked(&o))).map(|o| {
                    let quoted: Vec<String> = o.iter().filter(|o| !checked(o)).map(|o| format!("\"{}\"", o.replace('\\', "\\\\").replace('"', "\\\""))).collect();
                    format!("{{{}}}", quoted.join(","))
                });
                rows.push(vec![
                    ("tableoid", s(PG_CLASS)),
                    ("oid", s(rel.oid)),
                    ("relname", s(&rel.name)),
                    ("relnamespace", s(catalog_model::NS_PUBLIC)),
                    ("relkind", s(kind)),
                    ("reltype", s(0)),
                    ("relowner", s(rel.owner)),
                    ("relchecks", s(checks)),
                    ("relhasindex", flag(has_index)),
                    ("relhasrules", flag(false)),
                    ("relpages", s(0)),
                    ("reltuples", s(if rel.kind == "S" { -1 } else { rel.tuples })),
                    ("relallvisible", s(0)),
                    ("relallfrozen", s(0)),
                    ("relhastriggers", flag(has_triggers)),
                    ("relpersistence", s("p")),
                    ("reloftype", s(0)),
                    ("relacl", acl_text(&rel.acl, &dm.role_text(rel.owner))),
                    ("acldefault", {
                        let owner = dm.model.role_name(rel.owner).unwrap_or_else(|| catalog_model::user_by_id(rel.owner));
                        default_acl_text(if rel.kind == "S" { "s" } else { "r" }, &owner)
                    }),
                    ("foreignserver", s(0)),
                    ("relfrozenxid", s(0)),
                    ("tfrozenxid", s(0)),
                    ("toid", s(0)),
                    ("toastpages", s(0)),
                    ("toast_reloptions", None),
                    ("owning_tab", owner.map(|o| o.0.to_string())),
                    ("owning_col", owner.map(|o| o.1.to_string())),
                    ("reltablespace", None),
                    ("relhasoids", flag(false)),
                    ("relispopulated", flag(true)),
                    ("relreplident", s(rel.replica.0)),
                    ("relrowsecurity", flag(rel.rls.0)),
                    ("relforcerowsecurity", flag(rel.rls.1)),
                    ("relminmxid", s(0)),
                    ("tminmxid", s(0)),
                    ("reloptions", options),
                    ("checkoption", checkoption),
                    // A partitioned table's only when it has one of its own:
                    // `pg_dump` 17 writes it as `SET ACCESS METHOD`.
                    (
                        "amname",
                        (matches!(kind, "r" | "m") || (kind == "p" && rel.columnar))
                            .then(|| if rel.column_only { "column_only" } else if rel.columnar { "columnar" } else { "heap" }.to_string()),
                    ),
                    ("is_identity_sequence", flag(owner.is_some_and(|o| o.2))),
                    ("ispartition", flag(dm.attached.contains_key(&rel.oid))),
                ]);
            }
        }
        Kind::Types => {
            let types = &dm.model.types;
            let mut listed: Vec<(i64, &str, &str)> = types
                .enums
                .iter()
                .map(|e| (oid_of_type(&e.name), e.name.as_str(), "e"))
                .chain(types.domains.iter().map(|d| (oid_of_type(&d.name), d.name.as_str(), "d")))
                .collect();
            listed.sort_unstable();
            for (oid, name, typtype) in listed {
                rows.push(vec![
                    ("tableoid", s(PG_TYPE)),
                    ("oid", s(oid)),
                    ("typname", s(name)),
                    ("typnamespace", s(catalog_model::NS_PUBLIC)),
                    ("typacl", None),
                    ("acldefault", None),
                    ("typowner", s(catalog_model::BOOTSTRAP_ROLE)),
                    ("typelem", s(0)),
                    ("typrelid", s(0)),
                    ("typarray", s(oid + 1)),
                    ("typrelkind", s(" ")),
                    ("typtype", s(typtype)),
                    ("typisdefined", flag(true)),
                    ("isarray", flag(false)),
                ]);
            }
        }
        Kind::Domain(oid) => {
            if let Some(d) = dm.domain(*oid) {
                let (base, typmod) = dm.model.types.base_of(d);
                let default = dm.model.types.domain_default(d).map(|e| qualify_routines(&typed_default(dm, &e), &function_names(&dm.model)));
                rows.push(vec![
                    ("typnotnull", flag(d.not_null)),
                    ("typdefn", s(known_type(dm, base, Some(typmod)).unwrap_or_else(|| d.base.clone()))),
                    ("typdefaultbin", default.clone()),
                    ("typdefault", default),
                    ("typcollation", s(0)),
                ]);
            }
        }
        Kind::DomainChecks(oid) => {
            if let Some(d) = dm.domain(*oid) {
                let mut checks: Vec<&(String, String)> = d.checks.iter().collect();
                checks.sort();
                let functions = function_names(&dm.model);
                for (name, expression) in checks {
                    let valid = !d.not_valid.contains(name);
                    let not_valid = if valid { "" } else { " NOT VALID" };
                    rows.push(vec![
                        ("tableoid", s(PG_CONSTRAINT)),
                        ("oid", s(catalog_model::domain_constraint_oid(&d.name, name))),
                        ("conname", s(name)),
                        // One pair of parentheses: a second would be kept
                        // as part of the check, one more at each restore.
                        ("consrc", s(format!("CHECK ({}){not_valid}", qualify_routines(expression.trim(), &functions)))),
                        ("convalidated", flag(valid)),
                        ("contype", s("c")),
                    ]);
                }
            }
        }
        Kind::TypeName(oid) => {
            rows.push(vec![("format_type", known_type(dm, *oid, None).or_else(|| s("???")))]);
        }
        Kind::Functions => {
            let mut procs: Vec<_> = dm.model.procs.iter().collect();
            procs.sort_by_key(|p| p.oid);
            for p in procs {
                rows.push(vec![
                    ("tableoid", s(PG_PROC)),
                    ("oid", s(p.oid)),
                    ("proname", s(&p.name)),
                    ("prolang", s(p.language_oid())),
                    ("pronargs", s(p.given_oids().len())),
                    ("proargtypes", s(p.given_oids().iter().map(i64::to_string).collect::<Vec<_>>().join(" "))),
                    ("prorettype", s(p.result_oid)),
                    ("proacl", acl_text(&p.acl, &dm.role_text(p.owner))),
                    ("acldefault", {
                        let owner = dm.model.role_name(p.owner).unwrap_or_else(|| catalog_model::user_by_id(p.owner));
                        default_acl_text("f", &owner)
                    }),
                    ("pronamespace", s(catalog_model::NS_PUBLIC)),
                    ("proowner", s(p.owner)),
                ]);
            }
        }
        Kind::Function(oid) => {
            if let Some(p) = dm.model.procs.iter().find(|p| p.oid == *oid) {
                rows.push(vec![
                    ("proretset", flag(p.returns_set)),
                    ("prosrc", s(&p.body)),
                    ("probin", None),
                    ("provolatile", s(p.volatility)),
                    ("proisstrict", flag(p.strict)),
                    ("prosecdef", flag(p.definer)),
                    ("lanname", s(p.language.to_ascii_lowercase())),
                    ("proconfig", settings_text(&p.settings)),
                    ("procost", s(p.cost())),
                    ("prorows", s(p.rows())),
                    ("funcargs", s(routine_arguments(dm, p, true))),
                    ("funciargs", s(routine_arguments(dm, p, false))),
                    ("funcresult", if p.kind == "p" { None } else { s(routine_result(dm, p)) }),
                    ("proleakproof", flag(p.planning.leakproof)),
                    ("protrftypes", None),
                    ("proparallel", s(p.parallel())),
                    ("prokind", s(p.kind)),
                    ("prosupport", s("-")),
                    // NULL: the body is `prosrc`, a string.
                    ("prosqlbody", None),
                ]);
            }
        }
        Kind::Triggers => {
            for rel in listed(dm, &listed_oids(sql)) {
                let mut triggers: Vec<_> = dm.model.triggers.iter().filter(|t| t.table.eq_ignore_ascii_case(&rel.name)).collect();
                triggers.sort_by(|a, b| a.name.cmp(&b.name));
                for t in triggers {
                    rows.push(vec![
                        ("tgrelid", s(rel.oid)),
                        ("tgname", s(&t.name)),
                        ("tgdef", s(catalog_model::trigger_definition(t, false, true))),
                        ("tgenabled", s(if t.disabled { "D" } else { "O" })),
                        ("tableoid", s(PG_TRIGGER)),
                        ("oid", s(catalog_model::trigger_oid(&t.table, &t.name))),
                        ("tgispartition", flag(false)),
                    ]);
                }
            }
        }
        Kind::Policies => {
            let names: Vec<String> = dm.model.rels.iter().map(|r| r.name.clone()).collect();
            let functions = function_names(&dm.model);
            let written = |e: &String| qualify_routines(&qualify_relations(e, &names), &functions);
            for rel in listed(dm, &listed_oids(sql)) {
                let mut policies: Vec<_> = dm.model.policies.iter().filter(|p| p.table.eq_ignore_ascii_case(&rel.name)).collect();
                policies.sort_by(|a, b| a.name.cmp(&b.name));
                for p in policies {
                    // NULL for PUBLIC, which `pg_dump` then leaves out.
                    let to_all = p.roles.is_empty() || p.roles.iter().any(|r| r.eq_ignore_ascii_case("public"));
                    let roles: Vec<String> = p
                        .roles
                        .iter()
                        .map(|r| match r.to_ascii_lowercase().as_str() {
                            "current_user" | "current_role" | "session_user" => r.clone(),
                            _ => ident(r),
                        })
                        .collect();
                    let command = match p.command.as_str() {
                        "SELECT" => "r",
                        "INSERT" => "a",
                        "UPDATE" => "w",
                        "DELETE" => "d",
                        _ => "*",
                    };
                    rows.push(vec![
                        ("oid", s(catalog_model::policy_oid(&p.table, &p.name))),
                        ("tableoid", s(PG_POLICY)),
                        ("polrelid", s(rel.oid)),
                        ("polname", s(&p.name)),
                        ("polcmd", s(command)),
                        ("polpermissive", flag(p.permissive)),
                        ("polroles", if to_all { None } else { s(roles.join(", ")) }),
                        ("polqual", p.using.as_ref().and_then(|e| s(written(e)))),
                        ("polwithcheck", p.check.as_ref().and_then(|e| s(written(e)))),
                    ]);
                }
            }
        }
        Kind::EnumLabels(oid) => {
            if let Some(e) = dm.model.types.enums.iter().find(|e| e.oid() == *oid) {
                for label in &e.labels {
                    rows.push(vec![
                        ("oid", s(catalog_model::oid_of(&format!("{}.{label}", e.name)))),
                        ("enumlabel", Some(label.clone())),
                        ("tableoid", s(PG_ENUM)),
                    ]);
                }
            }
        }
        Kind::Collations => {
            for c in &dm.model.types.collations {
                rows.push(vec![
                    ("tableoid", s(PG_COLLATION)),
                    ("oid", s(catalog_model::collation_oid(&c.name))),
                    ("collname", s(&c.name)),
                    ("collnamespace", s(catalog_model::NS_PUBLIC)),
                    ("collowner", s(catalog_model::collation_owner(&dm.model, &c.name))),
                    ("collencoding", s(-1)),
                ]);
            }
            let of_columns = |oid: i64| dm.model.rels.iter().any(|r| r.columns.iter().any(|c| c.collation == oid));
            for (oid, name) in named_collations().filter(|(oid, _)| of_columns(*oid)) {
                rows.push(vec![
                    ("tableoid", s(PG_COLLATION)),
                    ("oid", s(oid)),
                    ("collname", s(name)),
                    ("collnamespace", s(catalog_model::NS_CATALOG)),
                    ("collowner", s(catalog_model::BOOTSTRAP_ROLE)),
                    ("collencoding", s(-1)),
                ]);
            }
            for c in dm.used_engine_collations() {
                rows.push(vec![
                    ("tableoid", s(PG_COLLATION)),
                    ("oid", s(c.oid())),
                    ("collname", s(c.name)),
                    ("collnamespace", s(catalog_model::NS_CATALOG)),
                    ("collowner", s(catalog_model::BOOTSTRAP_ROLE)),
                    ("collencoding", s(-1)),
                ]);
            }
        }
        Kind::Collation(oid) => {
            if let Some(c) = dm.used_engine_collations().find(|c| c.oid() == *oid) {
                rows.push(vec![
                    ("collprovider", s("i")),
                    ("collversion", None),
                    ("collisdeterministic", flag(c.strength == Strength::GuidOrder)),
                    ("colllocale", s(c.locale)),
                    ("collicurules", None),
                    ("collcollate", None),
                    ("collctype", None),
                ]);
            } else if let Some(c) = dm.model.types.collations.iter().find(|c| catalog_model::collation_oid(&c.name) == *oid) {
                let of = |provided: bool| provided.then(|| c.dumped_locale().to_string());
                rows.push(vec![
                    ("collprovider", s(c.provider)),
                    ("collversion", None),
                    ("collisdeterministic", flag(c.strength.is_binary())),
                    ("colllocale", of(c.provider != "c")),
                    ("collicurules", None),
                    ("collcollate", of(c.provider == "c")),
                    ("collctype", of(c.provider == "c")),
                ]);
            }
        }
        Kind::Attributes => {
            let made = dm.model.types.collations.iter().map(|c| catalog_model::collation_oid(&c.name));
            let own_collations: Vec<i64> = made.chain(named_collations().map(|(oid, _)| oid)).collect();
            for rel in listed(dm, &listed_oids(sql)) {
                for c in &rel.columns {
                    let storage = if c.len == -1 { "x" } else { "p" };
                    rows.push(vec![
                        ("attrelid", s(rel.oid)),
                        ("attnum", s(c.attnum)),
                        ("attname", s(&c.name)),
                        // The default. `pg_dump` before 17 reads the number, and
                        // of a NULL a 0: no statistics are to be kept.
                        ("attstattarget", s(-1)),
                        ("attstorage", s(storage)),
                        ("typstorage", s(storage)),
                        ("atthasdef", flag(c.identity.is_empty() && c.default.is_some() && matches!(rel.kind, "r" | "p" | "v"))),
                        ("attisdropped", flag(false)),
                        ("attlen", s(c.len)),
                        ("attalign", s("i")),
                        ("attislocal", flag(true)),
                        ("atttypname", s(type_name(dm, c.type_oid, c.typmod))),
                        ("attoptions", s("")),
                        ("attversion", None),
                        // 0 for the type's own; one a client made by its oid.
                        // (`citext` is text under one of the engine's own.)
                        ("attcollation", s(if own_collations.contains(&c.collation) {
                            c.collation
                        } else {
                            dm.engine_collations.get(&(rel.oid, c.name.to_ascii_lowercase())).map_or(0, |of| of.oid())
                        })),
                        ("attfdwoptions", s("")),
                        // `pg_dump` before 18 reads NOT NULL here; 18 off
                        // `notnull_name`.
                        ("attnotnull", flag(c.not_null)),
                        ("notnull_name", c.not_null.then(String::new)),
                        ("notnull_comment", None),
                        ("notnull_invalidoid", None),
                        ("notnull_noinherit", flag(false)),
                        ("notnull_islocal", flag(true)),
                        ("attcompression", s("")),
                        ("attidentity", s(c.identity)),
                        ("attmissingval", None),
                        ("attgenerated", s(c.generated)),
                    ]);
                }
            }
        }
        Kind::Defaults => {
            for rel in listed(dm, &listed_oids(sql)) {
                for (attnum, column, text) in defaults_of(dm, rel) {
                    rows.push(vec![
                        ("tableoid", s(PG_ATTRDEF)),
                        ("oid", s(attrdef_oid(rel, column))),
                        ("adrelid", s(rel.oid)),
                        ("adnum", s(attnum)),
                        ("adsrc", Some(text)),
                    ]);
                }
            }
        }
        Kind::Checks => {
            for rel in listed(dm, &listed_oids(sql)) {
                let mut checks: Vec<_> = rel.constraints.iter().filter(|c| c.contype == "c").collect();
                checks.sort_by(|a, b| a.name.cmp(&b.name));
                for c in checks {
                    rows.push(vec![
                        ("tableoid", s(PG_CONSTRAINT)),
                        ("oid", s(c.oid)),
                        ("conrelid", s(rel.oid)),
                        ("conname", s(&c.name)),
                        ("consrc", s(&c.definition)),
                        ("conislocal", flag(true)),
                        ("convalidated", flag(c.validated())),
                    ]);
                }
            }
        }
        Kind::Indexes => {
            for rel in listed(dm, &listed_oids(sql)) {
                let mut entries: Vec<Vec<(&'static str, Cell)>> = Vec::new();
                let mut names: Vec<String> = Vec::new();
                // A partition's, when the parent has it too.
                let above = dm.attached.get(&rel.oid).and_then(|(parent, _)| dm.rel(*parent));
                let named = |r: &Rel, keys: &[i64]| -> Vec<String> {
                    keys.iter().filter_map(|k| r.columns.iter().find(|c| c.attnum == *k)).map(|c| c.name.to_ascii_lowercase()).collect()
                };
                for index in &rel.indexes {
                    let mine = named(rel, &index.keys);
                    let constraint = rel
                        .constraints
                        .iter()
                        .find(|c| matches!(c.contype, "p" | "u" | "x") && c.index == index.oid);
                    // The parent's key this one is a part of: `pg_dump` adds
                    // a constraint to the parent `ONLY`.
                    let part_of = above.zip(constraint).and_then(|(p, own)| {
                        let theirs = p.constraints.iter().filter(|c| c.contype == own.contype);
                        theirs.filter_map(|c| p.indexes.iter().find(|i| i.oid == c.index)).find(|i| named(p, &i.keys) == mine)
                    });
                    if part_of.is_none() && above.is_some_and(|p| p.indexes.iter().any(|i| named(p, &i.keys) == mine)) {
                        continue;
                    }
                    let keys = index.keys.iter().chain(&index.included).map(i64::to_string).collect::<Vec<_>>().join(" ");
                    names.push(index.name.clone());
                    entries.push(index_row(
                        rel,
                        index.oid,
                        &index.name,
                        &index.definition,
                        &keys,
                        index.keys.len(),
                        constraint.map(|c| (c.contype, c.name.as_str(), c.oid, c.definition.as_str(), c.deferral)),
                        part_of.map_or(0, |i| i.oid),
                        index.nulls_equal,
                    ));
                }
                if let Some((oid, name, definition)) = partition_index(dm, rel) {
                    let keys = rel.partition_key.iter().map(i64::to_string).collect::<Vec<_>>().join(" ");
                    names.push(name.clone());
                    entries.push(index_row(rel, oid, &name, &definition, &keys, rel.partition_key.len(), None, 0, false));
                }
                let mut order: Vec<usize> = (0..entries.len()).collect();
                order.sort_by(|a, b| names[*a].cmp(&names[*b]));
                let mut entries: Vec<Option<Vec<(&'static str, Cell)>>> = entries.into_iter().map(Some).collect();
                for at in order {
                    if let Some(row) = entries[at].take() {
                        rows.push(row);
                    }
                }
            }
        }
        Kind::ForeignKeys => {
            for rel in listed(dm, &listed_oids(sql)) {
                let mut keys: Vec<_> = rel.constraints.iter().filter(|c| c.contype == "f").collect();
                keys.sort_by(|a, b| a.name.cmp(&b.name));
                for c in keys {
                    let parent = dm.rel(c.foreign_table).map(|r| r.name.clone()).unwrap_or_default();
                    rows.push(vec![
                        ("tableoid", s(PG_CONSTRAINT)),
                        ("oid", s(c.oid)),
                        ("conrelid", s(rel.oid)),
                        ("conname", s(&c.name)),
                        ("confrelid", s(c.foreign_table)),
                        // (`pg_dump` has one to a partitioned table wait for
                        // the partitions of this index.)
                        ("conindid", s(c.index)),
                        ("condef", s(qualified_references(&c.definition, &parent))),
                    ]);
                }
            }
        }
        Kind::Dependencies => {
            let mut deps: Vec<(i64, i64, i64, i64, &'static str)> = Vec::new();
            for (view, (_, reads)) in &dm.views {
                for dep in reads {
                    deps.push((PG_CLASS, *view, PG_CLASS, *dep, "n"));
                }
            }
            for rel in &dm.model.rels {
                for (_, column, text) in defaults_of(dm, rel) {
                    for name in crate::core::rql::sequence_catalog::named_in(&text) {
                        if let Some(seq) = dm.rel_named(&unqualified(&name)).filter(|r| r.kind == "S") {
                            deps.push((PG_ATTRDEF, attrdef_oid(rel, column), PG_CLASS, seq.oid, "n"));
                        }
                    }
                }
            }
            // A type or a function another needs made first: a domain over an
            // enum, a check that calls a function, a function's own types.
            let own_type = |oid: i64| dm.user_type(oid).map(|(name, _)| oid_of_type(name));
            for d in &dm.model.types.domains {
                let oid = oid_of_type(&d.name);
                if let Some(base) = own_type(dm.model.types.base_of(d).0) {
                    deps.push((PG_TYPE, oid, PG_TYPE, base, "n"));
                }
                for expression in d.checks.iter().map(|(_, e)| e).chain(&d.default) {
                    for p in dm.model.procs.iter().filter(|p| names_call(expression, &p.name)) {
                        deps.push((PG_TYPE, oid, PG_PROC, p.oid, "n"));
                    }
                }
            }
            for p in &dm.model.procs {
                // What a parameter's default calls or reads the next value of.
                for default in &p.defaults {
                    for called in dm.model.procs.iter().filter(|other| other.oid != p.oid && names_call(default, &other.name)) {
                        deps.push((PG_PROC, p.oid, PG_PROC, called.oid, "n"));
                    }
                    for name in crate::core::rql::sequence_catalog::named_in(default) {
                        if let Some(seq) = dm.rel_named(&unqualified(&name)).filter(|r| r.kind == "S") {
                            deps.push((PG_PROC, p.oid, PG_CLASS, seq.oid, "n"));
                        }
                    }
                }
                let columns = p.table_columns.iter().map(|(_, oid)| *oid).chain(p.declared.iter().map(|(.., oid)| *oid));
                for ty in [p.result_oid].into_iter().chain(columns).filter_map(own_type) {
                    deps.push((PG_PROC, p.oid, PG_TYPE, ty, "n"));
                }
                // One that returns a table's rows waits for the table, and
                // the views that call it wait with it.
                if let Some(rel) = row_result(dm, p) {
                    deps.push((PG_PROC, p.oid, PG_CLASS, rel.oid, "n"));
                    for (view, (text, _)) in &dm.views {
                        if *view != rel.oid && names_call(text, &p.name) {
                            deps.push((PG_CLASS, *view, PG_PROC, p.oid, "n"));
                        }
                    }
                }
            }
            for rel in &dm.model.rels {
                for ty in rel.columns.iter().filter_map(|c| own_type(c.type_oid)) {
                    deps.push((PG_CLASS, rel.oid, PG_TYPE, ty, "n"));
                }
                // A parallel restore goes by these alone: a key's index is
                // there with its constraint, and a foreign key waits for the
                // index it refers to.
                for c in rel.constraints.iter().filter(|c| c.index != 0) {
                    match c.contype {
                        "p" | "u" | "x" => deps.push((PG_CLASS, c.index, PG_CONSTRAINT, c.oid, "i")),
                        "f" => deps.push((PG_CONSTRAINT, c.oid, PG_CLASS, c.index, "n")),
                        _ => {}
                    }
                }
            }
            for seq in &dm.sequences {
                if let Some((table, _, identity)) = seq.owner {
                    deps.push((PG_CLASS, seq.oid, PG_CLASS, table, if identity { "i" } else { "a" }));
                }
            }
            deps.sort();
            deps.dedup();
            for (classid, objid, refclassid, refobjid, deptype) in deps {
                rows.push(vec![
                    ("classid", s(classid)),
                    ("objid", s(objid)),
                    ("refclassid", s(refclassid)),
                    ("refobjid", s(refobjid)),
                    ("deptype", s(deptype)),
                ]);
            }
        }
        Kind::Sequences => {
            // By position: the list ends `NULL, 'f'` (no value read with the
            // definition) or `last_value, is_called`.
            let names = select_names(sql);
            let with_values = names.iter().any(|n| n == "last_value");
            let mut sequences: Vec<&Sequence> = dm.sequences.iter().collect();
            sequences.sort_by_key(|q| q.oid);
            return Rows::Positional(
                sequences
                    .into_iter()
                    .map(|q| {
                        // (Neither, as `pg_get_sequence_data` answers it.)
                        let hidden = with_values && !told(&q.name);
                        vec![
                            s(q.oid),
                            s(&q.data_type),
                            s(q.start),
                            s(q.increment),
                            s(q.max),
                            s(q.min),
                            s(q.cache.max(1)),
                            flag(q.cycle),
                            if with_values && !hidden { s(q.last.unwrap_or(q.start)) } else { None },
                            if hidden { None } else if with_values { flag(q.last.is_some()) } else { s("f") },
                        ]
                    })
                    .collect(),
            );
        }
        Kind::Sequence(oid) => {
            if let Some(q) = dm.sequences.iter().find(|q| q.oid == *oid) {
                rows.push(vec![
                    ("format_type", s(&q.data_type)),
                    ("seqstart", s(q.start)),
                    ("seqincrement", s(q.increment)),
                    ("seqmax", s(q.max)),
                    ("seqmin", s(q.min)),
                    ("seqcache", s(q.cache.max(1))),
                    ("seqcycle", flag(q.cycle)),
                ]);
            }
        }
        Kind::SequenceData(name) => {
            if let Some(q) = dm.sequence_named(name) {
                rows.push(vec![("last_value", s(q.last.unwrap_or(q.start))), ("is_called", flag(q.last.is_some()))]);
            }
        }
        Kind::ColumnAcls => {
            for rel in dm.model.rels.iter().filter(|r| !dm.column_acls(r).is_empty()) {
                rows.push(vec![("attrelid", s(rel.oid))]);
            }
        }
        Kind::ColumnAcl(oid) => {
            for (name, acl) in dm.rel(*oid).map(|r| dm.column_acls(r)).unwrap_or_default() {
                rows.push(vec![("attname", s(name)), ("attacl", s(acl)), ("acldefault", s("{}")), ("privtype", None), ("initprivs", None)]);
            }
        }
        Kind::DefaultAcls => {
            for (oid, role, schema, kind, items) in dm.model.default_acl_rows() {
                let owner = dm.model.role_name(role).unwrap_or_else(|| catalog_model::user_by_id(role));
                rows.push(vec![
                    ("oid", s(oid)),
                    ("tableoid", s(PG_DEFAULT_ACL)),
                    ("defaclrole", s(role)),
                    ("defaclnamespace", s(schema)),
                    ("defaclobjtype", s(kind)),
                    ("defaclacl", acl_text(items, &dm.role_text(role))),
                    ("acldefault", if schema == 0 { default_acl_text(if kind == "S" { "s" } else { kind }, &owner) } else { s("{}") }),
                ]);
            }
        }
        Kind::Database => {
            // As `pg_database` lists it (`catalog_views`).
            rows.push(vec![
                ("tableoid", s(1262)),
                ("oid", s(catalog_model::oid_of(&dm.database))),
                ("datname", s(&dm.database)),
                ("datdba", s(catalog_model::BOOTSTRAP_ROLE)),
                ("encoding", s("UTF8")),
                ("datcollate", s("en_US.UTF-8")),
                ("datctype", s("en_US.UTF-8")),
                ("datfrozenxid", s(0)),
                ("datacl", {
                    let items = crate::core::rql::privileges::database_acl(&dm.model.acl, "postgres");
                    acl_text(&items, &dm.role_text(catalog_model::BOOTSTRAP_ROLE))
                }),
                ("acldefault", {
                    let owner = dm.model.role_name(catalog_model::BOOTSTRAP_ROLE).unwrap_or_else(|| "postgres".to_string());
                    default_acl_text("d", &owner)
                }),
                ("datistemplate", flag(false)),
                ("datconnlimit", s(-1)),
                ("datminmxid", s(0)),
                ("datlocprovider", s("c")),
                ("datlocale", None),
                ("datcollversion", None),
                ("daticurules", None),
                ("tablespace", s("pg_default")),
                ("description", None),
            ]);
        }
        Kind::Descriptions => {
            // Sorted, as `pg_dump` searches them: by class, then object.
            // `public`'s is among them as `initdb` sets it, which `pg_dump`
            // leaves out of a dump; with none, it would write `COMMENT ON
            // SCHEMA public IS ''` to clear the target's.
            let mut comments: Vec<&(i64, i64, i32, String)> = dm.model.descriptions.iter().collect();
            comments.sort_by_key(|c| (c.1, c.0, c.2));
            for (object, class, column, text) in comments {
                rows.push(vec![
                    ("description", Some(text.clone())),
                    ("classoid", s(class)),
                    ("objoid", s(object)),
                    ("objsubid", s(column)),
                ]);
            }
        }
        Kind::Inherits => {
            let mut pairs: Vec<(i64, i64)> = dm.attached.iter().map(|(child, (parent, _))| (*child, *parent)).collect();
            pairs.sort();
            for (child, parent) in pairs {
                rows.push(vec![("inhrelid", s(child)), ("inhparent", s(parent))]);
            }
        }
        Kind::PartitionKey(oid) => {
            rows.push(vec![("pg_get_partkeydef", dm.parents.get(oid).map(|p| p.0.clone()))]);
        }
        Kind::PartitionBound(oid) => {
            rows.push(vec![("pg_get_expr", dm.attached.get(oid).map(|(_, bound)| bound.clone()))]);
        }
        Kind::ViewDefinition(oid) => {
            if let Some((definition, _)) = dm.views.get(oid) {
                let text = definition.trim().trim_end_matches(';').trim_end();
                rows.push(vec![("viewdef", s(format!("{text};")))]);
            }
        }
    }
    Rows::Named(rows)
}

#[allow(clippy::too_many_arguments)]
fn index_row(
    rel: &Rel,
    oid: i64,
    name: &str,
    definition: &str,
    keys: &str,
    count: usize,
    constraint: Option<(&str, &str, i64, &str, crate::core::rql::foreign_key::Deferral)>,
    part_of: i64,
    nulls_equal: bool,
) -> Vec<(&'static str, Cell)> {
    vec![
        ("tableoid", s(PG_CLASS)),
        ("oid", s(oid)),
        ("indrelid", s(rel.oid)),
        ("indexname", s(name)),
        ("relpages", s(0)),
        ("reltuples", s(0)),
        ("relallvisible", s(0)),
        ("relallfrozen", s(0)),
        ("indexdef", s(definition)),
        ("indkey", s(keys)),
        ("indisclustered", flag(false)),
        ("contype", constraint.map(|c| c.0.to_string())),
        ("conname", constraint.and_then(|c| s(c.1))),
        ("condeferrable", constraint.and_then(|c| flag(c.4.deferrable()))),
        ("condeferred", constraint.and_then(|c| flag(c.4.initially_deferred()))),
        ("contableoid", constraint.map(|_| PG_CONSTRAINT.to_string())),
        ("conoid", constraint.map(|c| c.2.to_string())),
        ("condef", constraint.and_then(|c| s(c.3))),
        ("indattnames", None),
        ("tablespace", None),
        ("indreloptions", None),
        ("indisreplident", flag(rel.replica_index() == Some(oid))),
        ("parentidx", s(part_of)),
        ("indnkeyatts", s(count)),
        ("indnatts", s(keys.split(' ').count())),
        ("indstatcols", None),
        ("indstatvals", None),
        ("indnullsnotdistinct", flag(nulls_equal)),
        ("conperiod", None),
    ]
}

/// The answer to `sql` as text cells, under the statement's own column
/// names. `told`: whether the role may be told the value a sequence is at.
fn answer_rows(kind: &Kind, sql: &str, dm: &DumpModel, told: &dyn Fn(&str) -> bool) -> (Vec<String>, Vec<Vec<Cell>>) {
    let mut names = select_names(sql);
    match rows_of(kind, sql, dm, told) {
        Rows::Named(rows) => {
            let rows = rows
                .into_iter()
                .map(|row| {
                    names
                        .iter()
                        .map(|n| row.iter().find(|(k, _)| k.eq_ignore_ascii_case(n)).and_then(|(_, v)| v.clone()))
                        .collect()
                })
                .collect();
            (names, rows)
        }
        Rows::Positional(rows) => {
            let width = rows.first().map_or(names.len(), Vec::len);
            names.resize(width, "?column?".to_string());
            (names, rows)
        }
    }
}

/// Answers one of `pg_dump`'s catalogue queries ([`recognize`]).
pub(super) async fn answer<S>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    sql: &str,
    kind: Kind,
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let (names, rows) = if kind == Kind::Empty {
        let names = select_names(sql);
        let rows = if counts_only(sql) { vec![vec![s(0); names.len()]] } else { Vec::new() };
        (names, rows)
    } else {
        let dm = match dump_model(database, state).await {
            Ok(dm) => dm,
            Err(e) => return super::fail_statement(state, stream, super::sqlstate_for(&e), &e).await,
        };
        // What the dump leaves out, said once, as it lists the relations.
        // `pg_dump` shows a server's notices only under `--verbose`;
        // docs/postgres-import.md lists them too.
        if kind == Kind::Tables && !dm.not_dumped.is_empty() {
            let message = format!(
                "this dump leaves out what pg_dump cannot read from RasterizedDB yet; recreate it after a restore: {}",
                dm.not_dumped.join(", ")
            );
            log::warn!("pg_dump of {}: {message}", dm.database);
            super::send_notice(stream, "01000", &message).await?;
        }
        // The value a sequence is at, to who may read it.
        let asked = if !state.principal.may_administer() && matches!(kind, Kind::Sequences | Kind::SequenceData(_)) {
            match crate::core::rql::privileges::load_shared(database, state.current_tx()).await {
                Ok(acl) => Some((acl, crate::core::rql::sequence_catalog::implicit_sequences(database))),
                Err(e) => return super::fail_statement(state, stream, "42501", &format!("permission denied: {e}")).await,
            }
        } else {
            None
        };
        let me = state.principal.name.clone();
        let told = |name: &str| {
            asked.as_ref().is_none_or(|(acl, columns)| crate::core::rql::sequence_rights::told(acl, &me, name, columns))
        };
        if let Kind::SequenceData(name) = &kind
            && let Some(q) = dm.sequence_named(name)
            && !told(&q.name)
        {
            return super::fail_statement(state, stream, "42501", &format!("permission denied for sequence {}", q.name)).await;
        }
        answer_rows(&kind, sql, &dm, &told)
    };
    if !omit_description {
        let fields: Vec<(String, DbType)> = names.iter().map(|n| (n.clone(), DbType::STRING)).collect();
        super::send_row_description(stream, &fields, &[]).await?;
    }
    for row in &rows {
        let cells: Vec<Option<&[u8]>> = row.iter().map(|c| c.as_deref().map(str::as_bytes)).collect();
        super::send_data_row(stream, &cells).await?;
    }
    super::send_command_complete(stream, &format!("SELECT {}", rows.len())).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_follow_postgresql() {
        let names = select_names(
            "SELECT c.tableoid, c.oid, acldefault('r'::\"char\", c.relowner) AS acldefault, 0 AS relallfrozen, \
             oprcode::oid AS oprcode, prsstart::oid, fdwhandler::pg_catalog.regproc, \
             pg_catalog.format_type(t.oid, a.atttypmod) AS atttypname, format_type(seqtypid, NULL), NULL, 'f', \
             (d.deptype = 'i') IS TRUE AS is_identity_sequence FROM pg_class c",
        );
        assert_eq!(
            names,
            [
                "tableoid",
                "oid",
                "acldefault",
                "relallfrozen",
                "oprcode",
                "prsstart",
                "fdwhandler",
                "atttypname",
                "format_type",
                "?column?",
                "?column?",
                "is_identity_sequence"
            ]
        );
        assert_eq!(select_names("SELECT pg_catalog.pg_get_viewdef('16431'::pg_catalog.oid) AS viewdef"), ["viewdef"]);
        assert_eq!(select_names("SELECT DISTINCT attrelid FROM pg_attribute WHERE attacl IS NOT NULL"), ["attrelid"]);
    }

    #[test]
    fn defaults_name_their_sequences_qualified() {
        assert_eq!(pg_default("nextval('customers_id_seq')"), "nextval('public.customers_id_seq'::regclass)");
        assert_eq!(pg_default("NEXTVAL('Odd')"), "nextval('public.odd'::regclass)");
        assert_eq!(pg_default("nextval('\"Odd\"'::regclass)"), "nextval('public.\"Odd\"'::regclass)");
        assert_eq!(pg_default("nextval('public.s'::regclass)"), "nextval('public.s'::regclass)");
        assert_eq!(pg_default("'nextval(''x'')'"), "'nextval(''x'')'");
        assert_eq!(pg_default("now()"), "now()");
    }

    #[test]
    fn view_queries_name_relations_qualified() {
        let rels = vec!["customers".to_string(), "orders".to_string(), "Mixed".to_string()];
        assert_eq!(
            qualify_relations("SELECT id, email FROM customers WHERE active", &rels),
            "SELECT id, email FROM public.customers WHERE active"
        );
        assert_eq!(
            qualify_relations(
                "SELECT c.id FROM customers c JOIN orders o ON o.customer_id = c.id, \"Mixed\" WHERE c.id IN (SELECT customer_id FROM orders)",
                &rels
            ),
            "SELECT c.id FROM public.customers c JOIN public.orders o ON o.customer_id = c.id, public.\"Mixed\" WHERE c.id IN (SELECT customer_id FROM public.orders)"
        );
        // A column or a string that happens to share a name is left alone.
        assert_eq!(
            qualify_relations("SELECT orders, 'from customers' FROM other WHERE orders > 1", &rels),
            "SELECT orders, 'from customers' FROM other WHERE orders > 1"
        );
    }

    /// Catches an expression PostgreSQL cannot restore, with no schema in
    /// its `search_path` to find the function in.
    #[test]
    fn calls_of_the_databases_functions_are_qualified() {
        let functions = ["is_mail".to_string(), "Is Mail".to_string()];
        let q = |sql: &str| qualify_routines(sql, &functions);
        assert_eq!(q("is_mail(VALUE) AND length(VALUE) > 3"), "public.is_mail(VALUE) AND length(VALUE) > 3");
        assert_eq!(q("NOT \"Is Mail\" (x)"), "NOT public.\"Is Mail\" (x)");
        for same in ["public.is_mail(VALUE)", "x = 'is_mail(1)'", "is_mail > 1", "SELECT 1 FROM t AS is_mail(a)"] {
            assert_eq!(q(same), same);
        }
    }

    #[test]
    fn a_domain_waits_for_the_functions_its_check_calls() {
        assert!(names_call("is_mail(VALUE)", "is_mail"));
        assert!(names_call("NOT public.\"Is Mail\" (VALUE)", "Is Mail"));
        assert!(!names_call("VALUE > 1", "is_mail"));
        // A longer name, and a word that is no call.
        assert!(!names_call("not_is_mail(VALUE)", "is_mail"));
        assert!(!names_call("is_mail2(VALUE)", "is_mail"));
        assert!(!names_call("VALUE = is_mail", "is_mail"));
    }

    /// The list of imported files is no table to lock.
    #[cfg(feature = "columnar")]
    #[test]
    fn a_dumps_lock_leaves_out_what_is_no_table() {
        let name = "public.rdb_imported_files";
        let q = |sql: &str| unlisted(sql, name);
        let mode = "IN ACCESS SHARE MODE";
        assert_eq!(q(&format!("LOCK TABLE public.a, {name}, public.b {mode}")).unwrap(), format!("LOCK TABLE public.a , public.b {mode}"));
        assert_eq!(q(&format!("LOCK TABLE {name}, public.b {mode}")).unwrap(), format!("LOCK TABLE public.b {mode}"));
        assert_eq!(q(&format!("LOCK TABLE public.a, {name} {mode}")).unwrap(), format!("LOCK TABLE public.a {mode}"));
        assert_eq!(q(&format!("LOCK TABLE {name} {mode}")).unwrap(), "");
        assert_eq!(q(&format!("LOCK TABLE {name}_2, public.b {mode}")), None);
    }

    /// The list of imported files, as a dump with `--inserts` reads it.
    #[cfg(feature = "columnar")]
    #[test]
    fn a_dumps_select_of_the_imported_files_is_their_rows() {
        let name = "rdb_imported_files";
        assert_eq!(listed_columns("SELECT id, row_count FROM ONLY public.rdb_imported_files", name).unwrap(), ["id", "row_count"]);
        assert_eq!(listed_columns("SELECT id FROM ONLY public.my_rdb_imported_files", name), None);
        assert_eq!(listed_columns("SELECT id FROM rdb_imported_files", name), None);
        let columns = ["id".to_string(), "row_count".to_string()];
        let rows = [vec![Some("a'b".to_string()), Some("3".to_string())], vec![Some("c".to_string()), None]];
        assert_eq!(
            rows_as_query(name, &columns, &rows),
            "SELECT id, row_count FROM (VALUES (CAST('a''b' AS TEXT), CAST('3' AS BIGINT)), (CAST('c' AS TEXT), CAST(NULL AS BIGINT))) AS \
             rdb_imported_files(id, row_count)"
        );
    }

    #[test]
    fn foreign_keys_reference_qualified_tables() {
        assert_eq!(
            qualified_references("FOREIGN KEY (\"customer_id\") REFERENCES \"customers\"(\"id\") ON DELETE CASCADE", "customers"),
            "FOREIGN KEY (\"customer_id\") REFERENCES public.customers(\"id\") ON DELETE CASCADE"
        );
        assert_eq!(
            qualified_references("FOREIGN KEY (a) REFERENCES Parent(id)", "Parent"),
            "FOREIGN KEY (a) REFERENCES public.\"Parent\"(id)"
        );
        // A composite key, its MATCH and its action's column list kept.
        assert_eq!(
            qualified_references(
                "FOREIGN KEY (\"a\", \"b\") REFERENCES \"p\"(\"x\", \"y\") MATCH FULL ON DELETE SET NULL (\"b\")",
                "p"
            ),
            "FOREIGN KEY (\"a\", \"b\") REFERENCES public.p(\"x\", \"y\") MATCH FULL ON DELETE SET NULL (\"b\")"
        );
    }

    /// Every catalogue query `pg_dump` 18 sent a PostgreSQL 17 server while
    /// dumping tables, a partitioned table, sequences and a view (its
    /// statement log), each recognised as the query it is.
    #[test]
    fn pg_dump_18_queries_are_recognised() {
        let cases: &[(&str, Kind)] = &[
            ("SELECT set_config(name, 'view, foreign-table', false) FROM pg_settings WHERE name = 'restrict_nonsystem_relation_kind'", Kind::Empty),
            ("SELECT oid, rolname FROM pg_catalog.pg_roles ORDER BY 1", Kind::Roles),
            ("SELECT x.tableoid, x.oid, x.extname, n.nspname, x.extrelocatable, x.extversion, x.extconfig, x.extcondition FROM pg_extension x JOIN pg_namespace n ON n.oid = x.extnamespace", Kind::Empty),
            ("SELECT classid, objid, refobjid FROM pg_depend WHERE refclassid = 'pg_extension'::regclass AND deptype = 'e' ORDER BY 3", Kind::Empty),
            ("SELECT n.tableoid, n.oid, n.nspname, n.nspowner, n.nspacl, acldefault('n', n.nspowner) AS acldefault FROM pg_namespace n", Kind::Namespaces),
            ("SELECT c.tableoid, c.oid, c.relname, c.relnamespace, c.relkind, c.relpersistence FROM pg_class c\nLEFT JOIN pg_depend d ON (c.relkind = 'S')\nWHERE c.relkind IN ('r', 'S', 'v', 'c', 'm', 'f', 'p')\nORDER BY c.oid", Kind::Tables),
            ("SELECT p.tableoid, p.oid, p.proname FROM pg_proc p LEFT JOIN pg_init_privs pip ON (p.oid = pip.objoid) WHERE p.prokind <> 'a'", Kind::Functions),
            ("SELECT p.tableoid, p.oid, p.proname AS aggname, p.pronamespace AS aggnamespace FROM pg_proc p LEFT JOIN pg_init_privs pip ON (p.oid = pip.objoid) WHERE p.prokind = 'a'", Kind::Empty),
            // `EXECUTE dumpFunc`, `getDomainConstraints` and `dumpDomain`.
            ("SELECT\nproretset,\nprosrc,\nlanname\nFROM pg_catalog.pg_proc p, pg_catalog.pg_language l\nWHERE p.oid = CAST('17100' AS pg_catalog.oid) AND l.oid = p.prolang", Kind::Function(17100)),
            ("SELECT tableoid, oid, conname, pg_catalog.pg_get_constraintdef(oid) AS consrc, convalidated, contype FROM pg_catalog.pg_constraint WHERE contypid = CAST('17200' AS pg_catalog.oid) AND contype IN ('c') ORDER BY conname", Kind::DomainChecks(17200)),
            ("SELECT t.typnotnull, pg_catalog.format_type(t.typbasetype, t.typtypmod) AS typdefn, t.typdefault FROM pg_catalog.pg_type t LEFT JOIN pg_catalog.pg_type u ON (t.typbasetype = u.oid) WHERE t.oid = CAST('17200' AS pg_catalog.oid)", Kind::Domain(17200)),
            ("SELECT pg_catalog.format_type('1700'::pg_catalog.oid, NULL)", Kind::TypeName(1700)),
            ("SELECT tableoid, oid, typname, typnamespace, typacl, CASE WHEN typrelid = 0 THEN ' '::\"char\" ELSE (SELECT relkind FROM pg_class WHERE oid = typrelid) END AS typrelkind, typtype FROM pg_type", Kind::Types),
            ("SELECT tableoid, oid, amname, amtype, amhandler::pg_catalog.regproc AS amhandler FROM pg_am", Kind::Empty),
            ("SELECT inhrelid, inhparent FROM pg_inherits", Kind::Inherits),
            ("SELECT tableoid, oid, collname, collnamespace, collowner, collencoding FROM pg_collation", Kind::Collations),
            ("SELECT collprovider, collversion, collisdeterministic, colliculocale AS colllocale, collicurules, collcollate, collctype FROM pg_catalog.pg_collation c WHERE c.oid = '9001'::pg_catalog.oid", Kind::Collation(9001)),
            ("SELECT pg_get_partkeydef('16431')", Kind::PartitionKey(16431)),
            ("SELECT pg_get_expr(c.relpartbound, c.oid) FROM pg_class c WHERE c.oid = CAST('16431' AS pg_catalog.oid)", Kind::PartitionBound(16431)),
            ("SELECT\na.attrelid,\na.attnum\nFROM unnest('{16391,16405}'::pg_catalog.oid[]) AS src(tbloid)\nJOIN pg_catalog.pg_attribute a ON (src.tbloid = a.attrelid) LEFT JOIN pg_catalog.pg_type t ON (a.atttypid = t.oid)\nWHERE a.attnum > 0::pg_catalog.int2\nORDER BY a.attrelid, a.attnum", Kind::Attributes),
            ("SELECT a.tableoid, a.oid, adrelid, adnum, pg_catalog.pg_get_expr(adbin, adrelid) AS adsrc\nFROM unnest('{16391,16405}'::pg_catalog.oid[]) AS src(tbloid)\nJOIN pg_catalog.pg_attrdef a ON (src.tbloid = a.adrelid)\nORDER BY a.adrelid, a.adnum", Kind::Defaults),
            ("SELECT c.tableoid, c.oid, conrelid, conname, pg_catalog.pg_get_constraintdef(c.oid) AS consrc, conislocal, convalidated FROM unnest('{16391}'::pg_catalog.oid[]) AS src(tbloid)\nJOIN pg_catalog.pg_constraint c ON (src.tbloid = c.conrelid)\nWHERE contype = 'c' ORDER BY c.conrelid, c.conname", Kind::Checks),
            ("SELECT partrelid FROM pg_partitioned_table WHERE\n(SELECT c.oid FROM pg_opclass c JOIN pg_am a ON c.opcmethod = a.oid\nWHERE opcname = 'enum_ops') = ANY(partclass)", Kind::Empty),
            ("SELECT t.tableoid, t.oid, i.indrelid FROM unnest('{16391}'::pg_catalog.oid[]) AS src(tbloid)\nJOIN pg_catalog.pg_index i ON (src.tbloid = i.indrelid) JOIN pg_catalog.pg_class t ON (t.oid = i.indexrelid)", Kind::Indexes),
            ("SELECT c.tableoid, c.oid, conrelid, conname, confrelid, conindid, pg_catalog.pg_get_constraintdef(c.oid) AS condef\nFROM unnest('{16389}'::pg_catalog.oid[]) AS src(tbloid)\nJOIN pg_catalog.pg_constraint c ON (src.tbloid = c.conrelid)\nWHERE contype = 'f' AND conparentid = 0 ORDER BY conrelid, conname", Kind::ForeignKeys),
            ("SELECT t.tgrelid, t.tgname FROM unnest('{16391}'::pg_catalog.oid[]) AS src(tbloid)\nJOIN pg_catalog.pg_trigger t ON (src.tbloid = t.tgrelid)", Kind::Triggers),
            // `getPolicies`.
            ("SELECT pol.oid, pol.tableoid, pol.polrelid, pol.polname, pol.polcmd, pol.polpermissive, CASE WHEN pol.polroles = '{0}' THEN NULL ELSE    pg_catalog.array_to_string(ARRAY(SELECT pg_catalog.quote_ident(rolname) from pg_catalog.pg_roles WHERE oid = ANY(pol.polroles)), ', ') END AS polroles FROM unnest('{16391}'::pg_catalog.oid[]) AS src(tbloid)\nJOIN pg_catalog.pg_policy pol ON (src.tbloid = pol.polrelid)", Kind::Policies),
            ("SELECT classid, objid, refclassid, refobjid, deptype FROM pg_depend WHERE deptype != 'p' AND deptype != 'e'\nUNION ALL\nSELECT 'pg_opfamily'::regclass AS classid FROM pg_depend d, pg_amop o", Kind::Dependencies),
            ("SELECT DISTINCT attrelid FROM pg_attribute WHERE attacl IS NOT NULL", Kind::ColumnAcls),
            ("SELECT description, classoid, objoid, objsubid FROM pg_catalog.pg_description ORDER BY classoid, objoid, objsubid", Kind::Descriptions),
            ("SELECT seqrelid, format_type(seqtypid, NULL), seqstart, seqincrement, seqmax, seqmin, seqcache, seqcycle, NULL, 'f' FROM pg_catalog.pg_sequence ORDER BY seqrelid", Kind::Sequences),
            // `pg_dump` 16 and 17: one sequence at a time, one row back.
            ("SELECT format_type(seqtypid, NULL), seqstart, seqincrement, seqmax, seqmin, seqcache, seqcycle FROM pg_catalog.pg_sequence WHERE seqrelid = '1607504362'::oid", Kind::Sequence(1607504362)),
            ("SELECT at.attname, at.attacl, '{}' AS acldefault, pip.privtype, pip.initprivs FROM pg_catalog.pg_attribute at LEFT JOIN pg_catalog.pg_init_privs pip ON (at.attrelid = pip.objoid) WHERE at.attrelid = '6100'", Kind::ColumnAcl(6100)),
            ("SELECT pg_catalog.pg_get_viewdef('16431'::pg_catalog.oid) AS viewdef", Kind::ViewDefinition(16431)),
            ("SELECT last_value, is_called FROM public.customers_id_seq", Kind::SequenceData("customers_id_seq".to_string())),
            ("SELECT oid, enumlabel FROM pg_catalog.pg_enum WHERE enumtypid = '17000'::pg_catalog.oid ORDER BY enumsortorder", Kind::EnumLabels(17000)),
            // As `EXECUTE dumpEnumType('17000')` binds its `PREPARE`.
            ("SELECT oid, enumlabel FROM pg_catalog.pg_enum WHERE enumtypid = CAST('17000' AS pg_catalog.oid) ORDER BY enumsortorder", Kind::EnumLabels(17000)),
        ];
        for (sql, kind) in cases {
            assert_eq!(recognize(sql).as_ref(), Some(kind), "{sql}");
        }
        // What every other client sends runs as written.
        for sql in [
            "SELECT * FROM pg_class",
            "SELECT relname FROM pg_class c WHERE c.relkind IN ('r', 'p')",
            "SELECT pg_catalog.current_schemas(false)",
            "COPY public.t (a) TO stdout;",
            "LOCK TABLE public.t IN ACCESS SHARE MODE",
            "SELECT id FROM sales",
        ] {
            assert_eq!(recognize(sql), None, "{sql}");
        }
        assert_eq!(listed_oids("FROM unnest('{16391,16405, 7}'::pg_catalog.oid[]) AS src"), [16391, 16405, 7]);
    }
}
