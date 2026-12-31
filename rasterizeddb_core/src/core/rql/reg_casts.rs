//! A literal cast to `regclass` or `regtype` outside a catalogue statement:
//! `SELECT 'items'::regclass`, `'items'::regclass::oid`, `to_regclass('x')`,
//! `'int4'::regtype`. Each failed ("cast to 'regclass' is not supported
//! yet"); a catalogue statement's casts were read (`catalog_views`).
//!
//! PostgreSQL's `regclass` is an oid that prints as the relation's name. So a
//! cast that is shown (a whole select item, or cast on to `text`) is the name
//! as `regclass` prints it, and one that is compared or cast on to `oid` is
//! the oid the catalogue views give the relation (`catalog_model::oid_of`).
//! `regtype` likewise: the type's name as `format_type` writes it shown,
//! the oid otherwise.
//!
//! Left as written: a cast inside the calls that read the literal
//! themselves (`nextval('s'::regclass)`, `rdb_index_check('t'::regclass)`,
//! the size functions) and every DDL statement, whose `DEFAULT
//! nextval('t_id_seq'::regclass)` is kept as text. A name no relation has
//! is not refused here (a sequence's name is not known without reading its
//! table), and nor is an index's. Such a name is left as a call,
//! [`OID_OF`] or its kin, for [`resolve`], which has the statement's
//! transaction and reads the catalogue: an index's or a sequence's oid is
//! the one `pg_class` lists, and a name nothing has is 42P01. It was a
//! number no relation has.
//!
//! `'f'::regproc` and `'f(int)'::regprocedure` are the function's name,
//! which is what `pg_type.typinput` and its kin hold here; 42883 for a name
//! no function has.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::sql_scan::{is_identifier_byte, matching_close, quoted_end, skip_comment, skip_quoted};

/// The calls a name [`rewrite_literals`] could not place is left as. They
/// are no functions a client has: [`resolve`] writes each as its value
/// before the statement runs.
const OID_OF: &str = "__pg_reg_oid";
const TEXT_OF: &str = "__pg_reg_text";
/// `to_regclass`: NULL for a name nothing has.
const OID_OR_NULL: &str = "__pg_reg_oid_or_null";
const TEXT_OR_NULL: &str = "__pg_reg_text_or_null";
/// `to_regtype` of an enum or a domain: NULL once it is dropped.
const TYPE_OID_OR_NULL: &str = "__pg_reg_type_oid_or_null";
const TYPE_TEXT_OR_NULL: &str = "__pg_reg_type_text_or_null";
/// `'f'::regproc::oid`.
const ROUTINE_OID: &str = "__pg_reg_routine_oid";
/// `'1299'::regproc`, shown: the name of the function that has the oid, and
/// `'1299'::regprocedure`.
const ROUTINE_NAME: &str = "__pg_reg_routine_name";
const ROUTINE_SIGNATURE: &str = "__pg_reg_routine_signature";
/// `'r'::regrole`, and shown.
const ROLE_OID: &str = "__pg_reg_role_oid";
const ROLE_TEXT: &str = "__pg_reg_role_text";
/// `to_regproc`, `to_regprocedure` and `to_regrole`: NULL for no such name.
const ROUTINE_OID_OR_NULL: &str = "__pg_reg_routine_oid_or_null";
const ROUTINE_SIGNATURE_OR_NULL: &str = "__pg_reg_routine_signature_or_null";
const ROLE_OID_OR_NULL: &str = "__pg_reg_role_oid_or_null";
const ROLE_TEXT_OR_NULL: &str = "__pg_reg_role_text_or_null";
/// `'c'::regcollation` of a collation a client made, and `to_regcollation`.
const COLLATION_OID: &str = "__pg_reg_collation_oid";
const COLLATION_TEXT: &str = "__pg_reg_collation_text";
const COLLATION_OID_OR_NULL: &str = "__pg_reg_collation_oid_or_null";
const COLLATION_TEXT_OR_NULL: &str = "__pg_reg_collation_text_or_null";

/// The types whose casts are read here.
pub(super) const REG_TYPES: [&str; 10] = [
    "regclass", "regtype", "regprocedure", "regproc", "regnamespace", "regrole", "regoperator", "regoper", "regcollation", "regdictionary",
];

/// Calls whose `regclass` argument is read off the text by their own code.
const READS_ITS_ARGUMENT: &[&str] = &[
    "nextval",
    "currval",
    "setval",
    "rdb_index_checkpoint",
    "rdb_index_check",
    "pg_relation_size",
    "pg_total_relation_size",
    "pg_table_size",
    "pg_indexes_size",
    "pg_get_serial_sequence",
];

/// A relation name as `regclass` reads a literal: `public.Items` is `items`,
/// `"Items"` is `Items`; `None` for a schema other than `public` or
/// `pg_catalog`, or for no name at all.
pub(crate) fn relation_name(text: &str) -> Option<String> {
    let parts: Vec<String> = split_name(text.trim())?;
    let (schema, name) = match parts.as_slice() {
        [name] => (None, name.clone()),
        [schema, name] => (Some(schema.clone()), name.clone()),
        _ => return None,
    };
    match schema.as_deref() {
        None | Some("public") | Some("pg_catalog") | Some("information_schema") => Some(name),
        Some(_) => None,
    }
}

/// The text of `'a'`, `'a' || 'b'`, `('a' || 'b')::text`: string literals
/// joined by `||` and nothing else. `None` for anything computed.
fn joined_literals(expr: &str) -> Option<String> {
    crate::core::stack_limit::must();
    let mut rest = expr.trim();
    for cast in ["::text", "::name", "::varchar"] {
        // Bytes, not a slice of the text: the cut may fall inside a
        // character of more than one byte, which a text slice panics on.
        let cut = rest.len().saturating_sub(cast.len());
        if rest.len() > cast.len() && rest.as_bytes()[cut..].eq_ignore_ascii_case(cast.as_bytes()) {
            rest = rest[..cut].trim_end();
        }
    }
    if rest.starts_with('(') && matching_close(rest, 0) == Some(rest.len() - 1) {
        return joined_literals(&rest[1..rest.len() - 1]);
    }
    let mut out = String::new();
    loop {
        let bytes = rest.as_bytes();
        if bytes.first() != Some(&b'\'') {
            return None;
        }
        let end = quoted_end(bytes, 0, b'\'');
        if end < 2 || end > rest.len() || bytes[end - 1] != b'\'' {
            return None;
        }
        out.push_str(&rest[1..end - 1].replace("''", "'"));
        rest = rest[end..].trim_start();
        for cast in ["::text", "::name", "::varchar"] {
            if rest.len() >= cast.len() && rest.as_bytes()[..cast.len()].eq_ignore_ascii_case(cast.as_bytes()) && !rest.as_bytes().get(cast.len()).is_some_and(|b| is_identifier_byte(*b)) {
                rest = rest[cast.len()..].trim_start();
            }
        }
        if rest.is_empty() {
            return Some(out);
        }
        rest = rest.strip_prefix("||")?.trim_start();
    }
}

/// [`joined_literals`], or the word `NULL`, which is `Some(None)`.
fn nullable_literal(expr: &str) -> Option<Option<String>> {
    if expr.trim().eq_ignore_ascii_case("NULL") {
        return Some(None);
    }
    joined_literals(expr).map(Some)
}

/// `a.b` and `"A"."b"` into their parts, folded as PostgreSQL folds them.
pub(crate) fn split_name(text: &str) -> Option<Vec<String>> {
    let bytes = text.as_bytes();
    let mut parts = Vec::new();
    let mut i = 0;
    loop {
        if bytes.get(i) == Some(&b'"') {
            let end = quoted_end(bytes, i, b'"');
            if end < i + 2 || bytes.get(end - 1) != Some(&b'"') {
                return None;
            }
            // As the name is stored (`sql_scan::stored_identifier`).
            parts.push(crate::core::sql_scan::stored_identifier(&text[i + 1..end - 1].replace("\"\"", "\"")).into_owned());
            i = end;
        } else {
            let end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
            if end == i {
                return None;
            }
            parts.push(text[i..end].to_ascii_lowercase());
            i = end;
        }
        match bytes.get(i) {
            None => return Some(parts),
            Some(b'.') => i += 1,
            Some(_) => return None,
        }
    }
}

/// A name as `regclass` prints it: bare when it needs no quotes.
pub fn regclass_text(name: &str) -> String {
    // (A reserved word is quoted, and a stored space is the space it is.)
    crate::core::rql::catalog_views::pg_ident(name)
}

/// A function name as `to_regproc` reads its argument: `pg_catalog.now` and
/// `now(timestamptz)` are `now`, `"Mixed"` is `Mixed`, an unquoted name is
/// lowercased; `None` for a schema other than `public` or `pg_catalog`.
fn function_name(text: &str) -> Option<String> {
    let text = text.trim();
    let text = match text.find('(') {
        Some(at) => text[..at].trim_end(),
        None => text,
    };
    // The last `.` outside double quotes separates the schema.
    let mut dot = None;
    let mut quoted = false;
    for (k, b) in text.bytes().enumerate() {
        match b {
            b'"' => quoted = !quoted,
            b'.' if !quoted => dot = Some(k),
            _ => {}
        }
    }
    let (schema, name) = match dot {
        Some(at) => (Some(text[..at].trim()), text[at + 1..].trim()),
        None => (None, text),
    };
    if let Some(schema) = schema
        && !matches!(schema.trim_matches('"').to_ascii_lowercase().as_str(), "pg_catalog" | "public")
    {
        return None;
    }
    let name = match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
        Some(quoted) => crate::core::sql_scan::stored_identifier(&quoted.replace("\"\"", "\"")).into_owned(),
        None => name.to_ascii_lowercase(),
    };
    (!name.is_empty()).then_some(name)
}

/// Whether PostgreSQL 17 has a `pg_catalog` function by this name.
fn pg_catalog_function(name: &str) -> bool {
    static NAMES: std::sync::OnceLock<Vec<&'static str>> = std::sync::OnceLock::new();
    NAMES
        .get_or_init(|| include_str!("../../pgwire/pg17_function_names.txt").lines().collect())
        .binary_search(&name)
        .is_ok()
}

/// The name listed for `oid` in `text`, whose lines are an oid and a name, in
/// the order of the oids. Read by halves: it is asked for one constant.
pub(super) fn listed(text: &'static str, oid: i64) -> Option<&'static str> {
    let mut rest = text;
    while !rest.is_empty() {
        let middle = rest.as_bytes()[..rest.len() / 2].iter().rposition(|b| *b == b'\n').map_or(0, |at| at + 1);
        let end = rest[middle..].find('\n').map_or(rest.len(), |at| middle + at);
        let (number, name) = rest[middle..end].split_once(' ')?;
        match number.parse::<i64>().ok()?.cmp(&oid) {
            std::cmp::Ordering::Equal => return Some(name.trim_end()),
            std::cmp::Ordering::Less => rest = rest.get(end + 1..).unwrap_or(""),
            std::cmp::Ordering::Greater => rest = &rest[..middle],
        }
    }
    None
}

/// The name `regproc` prints for the built-in function with the oid `oid`, as
/// PostgreSQL 18 numbers them: `now`, and `pg_catalog.abs` for one of several.
pub(crate) fn pg_catalog_function_of(oid: i64) -> Option<&'static str> {
    listed(include_str!("../../pgwire/pg18_function_oids.txt"), oid)
}

/// The same for the catalogues and their indexes, `pg_class` for 1259.
pub(crate) fn pg_catalog_relation_of(oid: i64) -> Option<&'static str> {
    listed(include_str!("../../pgwire/pg18_relation_oids.txt"), oid)
}

/// Whether `initdb` gives out `oid` itself, to the views and functions of the
/// information schema among others: what has it is not known here.
fn given_by_initdb(oid: i64) -> bool {
    (12_000..16_384).contains(&oid)
}

/// Whether `name` is a type's of the database: an enum's, a domain's, or that
/// of the rows of a table or a view.
pub(crate) fn names_a_type(database: &Database, name: &str) -> bool {
    database.types.contains(name) || database.domains.contains(name) || database.schema_view(name).is_some() || database.names_a_view(name)
}

/// An enum's or a domain's name as `regtype` reads it, `mood`, `public.mood`
/// or `mood[]`: the name, and whether an array of it is meant.
pub(super) fn user_type_name(text: &str) -> Option<(String, bool)> {
    let text = text.trim();
    match text.strip_suffix("[]") {
        Some(element) => relation_name(element.trim_end()).map(|name| (name, true)),
        None => relation_name(text).map(|name| (name, false)),
    }
}

/// The oid of the built-in type `text` names (`int4`, `pg_catalog.int4[]`),
/// or the number it is; 0 for none.
pub(super) fn type_oid(text: &str) -> i64 {
    let text = text.trim();
    let bare = match text.get(..11) {
        Some(schema) if schema.eq_ignore_ascii_case("pg_catalog.") => &text[11..],
        _ => text,
    };
    text.parse::<i64>().unwrap_or_else(|_| crate::core::rql::catalog_model::type_oid_by_name(bare))
}

/// Whether `text` is how PostgreSQL writes a type that is none, the oid 0:
/// `-` or digits alone. It refuses ` 0 ` and `+0`.
fn no_type(text: &str) -> bool {
    text == "-" || (!text.is_empty() && text.bytes().all(|b| b == b'0'))
}

/// The value of `to_regtype(text)`: the type's name, or its oid.
fn to_regtype(text: &str, as_oid: bool, user_type: &dyn Fn(&str) -> bool, runs: bool) -> String {
    use crate::core::rql::catalog_model;
    if no_type(text) {
        return if as_oid { "0".to_string() } else { "'-'".to_string() };
    }
    let oid = type_oid(text);
    if oid != 0 {
        if as_oid {
            return oid.to_string();
        }
        return sql_literal(&catalog_model::format_type(oid, None).unwrap_or_else(|| oid.to_string()));
    }
    match user_type_name(text) {
        Some((name, array)) if user_type(&name) => match (runs, as_oid) {
            (true, true) => format!("{TYPE_OID_OR_NULL}({})", sql_literal(text)),
            (true, false) => format!("{TYPE_TEXT_OR_NULL}({})", sql_literal(text)),
            (false, true) => (crate::core::rql::user_types::oid_of(&name) + i64::from(array)).to_string(),
            (false, false) => sql_literal(&regtype_text(&name, array)),
        },
        _ => "NULL".to_string(),
    }
}

/// An enum's or a domain's name as `regtype` prints it.
pub(super) fn regtype_text(name: &str, array: bool) -> String {
    format!("{}{}", regclass_text(name), if array { "[]" } else { "" })
}

fn sql_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The word of the call whose argument list encloses `at`, if any.
fn enclosing_call(sql: &str, at: usize) -> Option<&str> {
    let bytes = sql.as_bytes();
    let mut depth = 0i32;
    let mut i = at;
    while i > 0 {
        i -= 1;
        match bytes[i] {
            b')' => depth += 1,
            b'(' if depth == 0 => {
                crate::core::cancel::text_read(at - i);
                let before = sql[..i].trim_end();
                let start = before.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
                return Some(&before[start..]);
            }
            b'(' => depth -= 1,
            _ => {}
        }
    }
    crate::core::cancel::text_read(at);
    None
}

/// `sql` with its literal `regclass` / `regtype` casts and `to_regclass`
/// calls written as the engine reads them; `None` when it has none.
/// `relation_exists` answers for `to_regclass`.
pub(crate) fn rewrite(
    sql: &str,
    relation_exists: &dyn Fn(&str) -> bool,
    user_type: &dyn Fn(&str) -> bool,
) -> Result<Option<String>, (&'static str, String)> {
    // Described, not run: whether a name is a function's or a relation's is
    // the execution's to say, and every answer has the one type.
    rewrite_as(sql, relation_exists, user_type, &|_| true, false)
}

/// [`rewrite`], with `user_function` answering for `to_regproc` and
/// `to_regprocedure` beside PostgreSQL's own `pg_catalog` functions.
pub(crate) fn rewrite_with_functions(
    sql: &str,
    relation_exists: &dyn Fn(&str) -> bool,
    user_type: &dyn Fn(&str) -> bool,
    user_function: &dyn Fn(&str) -> bool,
) -> Result<Option<String>, (&'static str, String)> {
    rewrite_as(sql, relation_exists, user_type, user_function, true)
}

fn rewrite_as(
    sql: &str,
    relation_exists: &dyn Fn(&str) -> bool,
    user_type: &dyn Fn(&str) -> bool,
    user_function: &dyn Fn(&str) -> bool,
    runs: bool,
) -> Result<Option<String>, (&'static str, String)> {
    if let Some(plain) = plain_constants(sql) {
        let read = rewrite_as(&plain, relation_exists, user_type, user_function, runs)?;
        return Ok(Some(read.unwrap_or(plain)));
    }
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("reg") {
        return Ok(None);
    }
    let head = lower.trim_start();
    if ["create", "alter", "comment", "drop"].iter().any(|k| head.starts_with(k)) {
        return Ok(None);
    }
    // `'{a,b}'::regclass[]`, as the array of its elements' casts.
    let arrays = if sql.contains('[') { reg_arrays(sql)? } else { None };
    let sql = arrays.as_deref().unwrap_or(sql);
    // (`catalog_views` reads some of these of a statement on the catalogue.)
    let catalogue = crate::core::rql::catalog_views::may_name_a_view(sql);
    let ordered = super::reg_order::rewrite(sql, catalogue)?;
    let sql = ordered.as_deref().unwrap_or(sql);
    // `23::regtype`: an oid written as a number, read as the quoted form
    // below reads it. It was "cast to 'regtype' is not supported yet".
    let numbered = quote_numeric_operands(sql);
    let rewritten = rewrite_literals(numbered.as_deref().unwrap_or(sql), relation_exists, user_type, user_function, runs)?.or(numbered);
    // What is left is a cast of something other than a literal.
    let mut named = rewritten;
    for cast in REG_TYPES {
        if lower.contains(cast)
            && (!matches!(cast, "regclass" | "regnamespace") || !catalogue)
            && let Some(text) = column_casts(named.as_deref().unwrap_or(sql), cast, catalogue && cast == "regrole")?
        {
            named = Some(text);
        }
    }
    Ok(named.or(ordered).or(arrays))
}

/// `sql` with each constant of [`REG_TYPES`] as `'t'::regclass` and what it
/// is cast on to: without parentheses around it, nor a second cast to its own
/// type. `None` where they are so already. A function's argument and a
/// variable are put into a statement in them, `CAST(('t') AS regclass)`, and
/// what is beside the constant tells whether it is a name or an oid.
pub(crate) fn plain_constants(sql: &str) -> Option<String> {
    use crate::core::sql_scan::{contains_ignore_ascii_case, starts_with_keyword};
    if !contains_ignore_ascii_case(sql, b"reg") {
        return None;
    }
    let head = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    if ["CREATE", "ALTER", "COMMENT", "DROP"].iter().any(|word| starts_with_keyword(head, word)) {
        return None;
    }
    let bytes = sql.as_bytes();
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let from = i;
        let after_a_word = i > 0 && (is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'.');
        if bytes[i] == b'\'' && !after_a_word {
            i = quoted_end(bytes, i, b'\'').max(i + 1).min(bytes.len());
        } else if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        } else if bytes[i].is_ascii_digit() && !after_a_word {
            i += bytes[i..].iter().take_while(|b| b.is_ascii_digit()).count();
            if bytes.get(i).is_some_and(|b| is_identifier_byte(*b) || *b == b'.') {
                continue;
            }
        } else {
            i += 1;
            continue;
        }
        if let Some((span, text)) = plain_constant(sql, from, i) {
            i = span.end.max(i);
            edits.push((span, text));
        }
    }
    (!edits.is_empty()).then(|| crate::core::sql_scan::put_in(sql, edits))
}

/// The value the literal at `from..to` is the constant of, and how it is
/// written plainly, where it is not ([`plain_constants`]).
fn plain_constant(sql: &str, from: usize, to: usize) -> Option<(std::ops::Range<usize>, String)> {
    use crate::core::sql_scan::starts_with_keyword;
    const NUMBERS: [&str; 6] = ["oid", "bigint", "int8", "integer", "int4", "int"];
    /// What a value in parentheses stands behind, and no call's name or list.
    const BEFORE: [&str; 12] = ["SELECT", "AND", "OR", "NOT", "WHEN", "THEN", "ELSE", "CASE", "WHERE", "BY", "HAVING", "LIKE"];
    let bytes = sql.as_bytes();
    let (mut start, mut end) = (from, to);
    let mut kind: Option<&'static str> = None;
    let mut on = String::new();
    let mut changed = false;
    let same = |text: &str| REG_TYPES.into_iter().find(|ty| text.trim().eq_ignore_ascii_case(ty));
    let is_text = |text: &str| ["text", "varchar", "character", "char", "bpchar", "name"].iter().any(|word| starts_with_keyword(text, word));
    // (`char` alone is of one.)
    let has_length = |text: &str| match ["text", "varchar", "name"].iter().find(|word| starts_with_keyword(text, word)) {
        Some(word) => text[word.len()..].trim_start().starts_with('('),
        None => true,
    };
    loop {
        let after = sql[end..].trim_start();
        if let Some(ty) = after.strip_prefix("::").map(str::trim_start) {
            let word = ty.bytes().take_while(|b| is_identifier_byte(*b)).count();
            let past = sql.len() - ty.len() + word;
            match same(&ty[..word]) {
                Some(ty) if array_mark(&sql[past..]) == 0 && kind.is_none_or(|kind| kind == ty) => {
                    changed |= kind.is_some();
                    kind = Some(ty);
                    end = past;
                    continue;
                }
                // `'t'::text::regclass`.
                None if kind.is_none() && bytes[from] == b'\'' && ["text", "varchar"].iter().any(|word| starts_with_keyword(ty, word)) => {
                    let next = sql[past..].trim_start().strip_prefix("::").map(str::trim_start);
                    let next = next.map(|ty| &ty[..ty.bytes().take_while(|b| is_identifier_byte(*b)).count()]);
                    if next.is_some_and(|word| same(word).is_some()) {
                        changed = true;
                        end = past;
                        continue;
                    }
                }
                // Cut to its length, it is the name that is cut.
                None if kind.is_some() && is_text(ty) && has_length(ty) => {
                    on = "::text".to_string();
                    changed = true;
                }
                _ => {}
            }
            break;
        }
        let Some(before) = sql[..start].trim_end().strip_suffix('(') else { break };
        if strip_word(before, "CAST").is_some() {
            if !starts_with_keyword(after, "AS") {
                break;
            }
            let Some(close) = matching_close(sql, before.len()) else { break };
            let ty = sql[sql.len() - after.len() + 2..close].trim();
            match (same(ty), kind) {
                (Some(ty), None) => kind = Some(ty),
                (Some(ty), Some(kind)) if ty == kind => changed = true,
                (None, Some(_)) if NUMBERS.iter().any(|word| ty.eq_ignore_ascii_case(word)) => {
                    on = format!("::{ty}");
                    changed = true;
                }
                (None, Some(_)) if is_text(ty) && !ty.ends_with(']') => {
                    on = if has_length(ty) { format!("::text::{ty}") } else { format!("::{ty}") };
                    changed = true;
                }
                _ => break,
            }
            start = before.trim_end().len() - "CAST".len();
            end = close + 1;
            if !on.is_empty() {
                break;
            }
            continue;
        }
        let Some(rest) = after.strip_prefix(')') else { break };
        let operand = || rest.trim_start().starts_with("::") || rest.trim_start().starts_with("||");
        let alone = match before.trim_end().bytes().last() {
            None | Some(b')' | b']' | b'"' | b'\'') => false,
            Some(b',') => operand(),
            Some(b) if is_identifier_byte(b) => BEFORE.iter().any(|word| strip_word(before, word).is_some()),
            Some(_) => true,
        };
        if !alone {
            break;
        }
        changed = true;
        start = before.len();
        end = sql.len() - rest.len();
    }
    let kind = kind.filter(|_| changed)?;
    let literal = &sql[from..to];
    let word = |at: Option<&u8>| at.is_some_and(|b| is_identifier_byte(*b));
    let left = if start > 0 && word(bytes.get(start - 1)) { " " } else { "" };
    let right = if word(bytes.get(end)) { " " } else { "" };
    Some((start..end, format!("{left}{literal}::{kind}{on}{right}")))
}

/// The label of the select item that is the call at `start..end`: the
/// function's name, whatever the value is cast on to.
fn under_its_name(sql: &str, start: usize, end: usize, name: &str) -> Option<(usize, usize, String)> {
    let mut at = end;
    while let Some(ty) = sql[at..].trim_start().strip_prefix("::").map(str::trim_start) {
        at = sql.len() - ty.len() + ty.bytes().take_while(|b| is_identifier_byte(*b)).count();
    }
    crate::core::sql_scan::whole_select_item(sql, start, at).then(|| (at, at, format!(" AS {name}")))
}

/// Whether the value at `start..end` is what the statement puts out: a whole
/// item of a select list, or one of the statement's own list under a name
/// (`'t'::regclass AS c`). A named item of a subquery is read by what is
/// around it, as the oid, and so is a branch of a set operation, and a
/// statement of a function's body (`WHERE oid = r.c` over its record).
pub(crate) fn put_out(sql: &str, start: usize, end: usize) -> bool {
    if crate::core::sql_scan::whole_select_item(sql, start, end) {
        return !in_a_compared_query(sql, start);
    }
    let Some(named_end) = past_a_name(sql, end) else { return false };
    if crate::pgwire::keeps_oids() || !crate::core::sql_scan::whole_select_item(sql, start, named_end) || !starts_its_query(sql, start) {
        return false;
    }
    !["UNION", "INTERSECT", "EXCEPT"].iter().any(|word| crate::core::rql::join::find_keyword(sql, word, named_end).is_some())
}

/// Whether `at` is in a subquery something is compared with, as the oid it
/// is: `oid = (SELECT 't'::regclass FROM …)`, `oid IN (SELECT …)`.
fn in_a_compared_query(sql: &str, at: usize) -> bool {
    let bytes = sql.as_bytes();
    let mut open: Vec<usize> = Vec::new();
    let mut i = 0usize;
    while i < at {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => open.push(i),
            b')' => drop(open.pop()),
            _ => {}
        }
        i += 1;
    }
    let Some(before) = open.last().map(|open| sql[..*open].trim_end()) else { return false };
    before.ends_with(['=', '<', '>']) || ["IN", "ANY", "SOME", "ALL"].iter().any(|word| strip_word(before, word).is_some())
}

/// Where the ` AS name` that follows `at` ends.
fn past_a_name(sql: &str, at: usize) -> Option<usize> {
    let rest = sql[at..].trim_start();
    let name = strip_leading_word(rest, "AS")?;
    let bytes = name.as_bytes();
    let length = match bytes.first()? {
        b'"' => quoted_end(bytes, 0, b'"'),
        _ => bytes.iter().take_while(|b| is_identifier_byte(**b)).count(),
    };
    (length > 0).then(|| sql.len() - name.len() + length)
}

fn strip_leading_word<'a>(text: &'a str, word: &str) -> Option<&'a str> {
    crate::core::sql_scan::starts_with_keyword(text, word).then(|| text[word.len()..].trim_start())
}

/// Whether `at` is in the select list of the statement itself, a query: not
/// in parentheses, and before any set operation.
fn starts_its_query(sql: &str, at: usize) -> bool {
    let head = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    if !["SELECT", "WITH"].iter().any(|word| crate::core::sql_scan::starts_with_keyword(head, word)) {
        return false;
    }
    let bytes = sql.as_bytes();
    let (mut i, mut depth, mut lists) = (0usize, 0usize, 0usize);
    while i < at {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b's' | b'S' if depth == 0 && (i == 0 || !is_identifier_byte(bytes[i - 1])) => {
                lists += usize::from(bytes[i..].get(..6).is_some_and(|w| w.eq_ignore_ascii_case(b"SELECT")));
            }
            _ => {}
        }
        i += 1;
    }
    depth == 0 && lists == 1
}

/// The type of [`REG_TYPES`] that `text` begins with.
pub(super) fn reg_type(text: &str) -> Option<&'static str> {
    REG_TYPES.into_iter().find(|ty| crate::core::sql_scan::starts_with_keyword(text, ty))
}

/// The bytes of `[]`, or `[3]`, that `text` begins with; 0 for none.
fn array_mark(text: &str) -> usize {
    let open = text.len() - text.trim_start().len();
    let digits = text[open..].strip_prefix('[').map_or(0, |rest| rest.bytes().take_while(|b| b.is_ascii_digit() || *b == b' ').count());
    if text[open..].starts_with('[') && text.as_bytes().get(open + 1 + digits) == Some(&b']') { open + digits + 2 } else { 0 }
}

/// `sql` with each array cast to an array of one of [`REG_TYPES`] as the
/// `ARRAY[…]` of its elements' casts, which the passes after this one read:
/// `'{a,b}'::regclass[]`, `ARRAY['a', 'b']::regclass[]`, `CAST('{23}' AS
/// regtype[])`, and `ARRAY['a'::regclass]` where it is shown. An element is
/// cast on to `oid` where the array is compared, and to the text it prints as
/// where it is shown. Elsewhere it might be either, and is refused.
fn reg_arrays(sql: &str) -> Result<Option<String>, (&'static str, String)> {
    use crate::core::sql_scan::{split_top_level, starts_with_keyword};
    let bytes = sql.as_bytes();
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let start = i;
        let word = i == 0 || !(is_identifier_byte(bytes[i - 1]) || matches!(bytes[i - 1], b'.' | b'"'));
        let list = if word && starts_with_keyword(&sql[i..], "ARRAY") {
            let open = i + 5 + (sql[i + 5..].len() - sql[i + 5..].trim_start().len());
            i += 5;
            let Some(close) = (bytes.get(open) == Some(&b'[')).then(|| matching_close(sql, open)).flatten() else { continue };
            Some((open + 1..close, close + 1))
        } else if bytes[i] == b'\'' {
            i = quoted_end(bytes, i, b'\'').max(i + 1).min(bytes.len());
            None
        } else if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        } else {
            i += sql[i..].chars().next().map_or(1, char::len_utf8);
            continue;
        };
        let value_end = list.as_ref().map_or(i, |(_, end)| *end);
        // The cast after it, past one to `oid[]`.
        let mut end = value_end;
        let mut from = start;
        let mut ty = None;
        while let Some(after) = sql[end..].trim_start().strip_prefix("::").map(str::trim_start) {
            let word = after.bytes().take_while(|b| is_identifier_byte(*b)).count();
            let mark = array_mark(&after[word..]);
            if mark == 0 || ty.is_some() {
                break;
            }
            ty = reg_type(after);
            if ty.is_none() && !["oid", "bigint", "text"].iter().any(|t| after[..word].eq_ignore_ascii_case(t)) {
                break;
            }
            end = sql.len() - after.len() + word + mark;
        }
        // A cast of the elements' own `regclass` on to `oid[]` is made below.
        if ty.is_none() {
            end = value_end;
        }
        if ty.is_none()
            && let Some(rest) = sql[value_end..].trim_start().get(2..).filter(|_| starts_with_keyword(sql[value_end..].trim_start(), "AS"))
            && let Some(named) = reg_type(rest.trim_start())
            && let Some(open) = sql[..start].trim_end().strip_suffix('(')
            && strip_word(open, "CAST").is_some()
        {
            let mark = array_mark(&rest.trim_start()[named.len()..]);
            let close = sql.len() - rest.trim_start().len() + named.len() + mark;
            let after = sql[close..].trim_start();
            if mark > 0 && after.starts_with(')') {
                ty = Some(named);
                from = open.trim_end().len() - 4;
                end = sql.len() - after.len() + 1;
            }
        }
        let elements: Vec<Option<String>> = match (&list, ty) {
            // Its elements are cast one by one, or are of another type.
            (Some((inner, _)), None) => {
                let elements = split_top_level(&sql[inner.clone()], b',');
                let cast = |e: &str| e.starts_with('\'') && e.rfind("::").is_some_and(|at| {
                    let ty = e[at + 2..].trim();
                    reg_type(ty).is_some_and(|known| known.len() == ty.len())
                });
                let null = |e: &str| e.trim().eq_ignore_ascii_case("NULL");
                if !elements.iter().any(|e| cast(e.trim())) || !elements.iter().all(|e| null(e) || cast(e.trim())) {
                    i = inner.start;
                    continue;
                }
                elements.into_iter().map(|e| (!null(e)).then(|| e.trim().to_string())).collect()
            }
            (None, None) => continue,
            (Some((inner, _)), Some(ty)) => split_top_level(&sql[inner.clone()], b',')
                .into_iter()
                .map(str::trim)
                .filter(|e| !e.is_empty())
                .map(|e| match e {
                    e if e.eq_ignore_ascii_case("NULL") => None,
                    e if e.bytes().all(|b| b.is_ascii_digit()) => Some(format!("'{e}'::{ty}")),
                    e if joined_literals(e).is_some() => Some(format!("{}::{ty}", sql_literal(&joined_literals(e).unwrap_or_default()))),
                    e => Some(format!("({e})::{ty}")),
                })
                .collect(),
            (None, Some(ty)) => {
                let text = sql[start + 1..value_end - 1].replace("''", "'");
                let Some(parsed) = crate::core::value_codec::parse_nested_array(&text) else {
                    return Err(("22P02", format!("malformed array literal: \"{text}\"")));
                };
                parsed.elements.into_iter().map(|e| e.map(|e| format!("{}::{ty}", sql_literal(&e)))).collect()
            }
        };
        // Compared, or cast on to its oids: `x = ANY (…)`, `(…)[1] = x`.
        let (mut left, mut right) = (sql[..from].trim_end(), sql[end..].trim_start());
        let (mut single, mut oids, mut shown) = (false, false, false);
        loop {
            if let Some(rest) = right.strip_prefix("::") {
                let ty = rest.trim_start();
                oids = ["oid", "bigint", "int8"].iter().any(|t| starts_with_keyword(ty, t));
                // One of the elements keeps its cast, and so does an array to text.
                if oids && !single {
                    let word = ty.bytes().take_while(|b| is_identifier_byte(*b)).count();
                    end = sql.len() - ty.len() + word + array_mark(&ty[word..]);
                }
                shown |= !oids;
                break;
            }
            if !single && right.starts_with('[') {
                let Some(close) = matching_close(right, 0) else { break };
                right = right[close + 1..].trim_start();
                single = true;
                continue;
            }
            let operator = |text: &str| ["=", "<", ">", "@>", "&&", "!="].iter().any(|op| text.starts_with(op));
            let quantifier = left.strip_suffix('(').and_then(|l| ["ANY", "ALL", "SOME"].iter().find_map(|w| strip_word(l, w)));
            if operator(right) || left.ends_with(['=', '<', '>', '&']) || quantifier.is_some() {
                // (`pg_typeof` answers a name here.)
                shown = quantifier.is_some_and(|l| ty.is_none_or(|ty| ty == "regtype") && compared_with_pg_typeof(sql, l.len(), end));
                oids = !shown;
                break;
            }
            match (left.strip_suffix('('), right.strip_prefix(')')) {
                // Not a call's.
                (Some(l), Some(r)) if !l.trim_end().bytes().last().is_some_and(is_identifier_byte) || strip_word(l, "SELECT").is_some() => {
                    (left, right) = (l.trim_end(), r.trim_start());
                }
                _ => {
                    let (at, to) = (left.len(), sql.len() - right.len());
                    // (`item_names` has given it its name. Under one in a
                    // subquery it is shown too: no reader wants its oids.)
                    let named = || past_a_name(sql, to).is_some_and(|to| crate::core::sql_scan::whole_select_item(sql, at, to));
                    // (`named_types` shows an element by the first two.)
                    let by_name = || left.strip_suffix('(').is_some_and(|l| {
                        ["__regclass_name", "__regtype_name"].iter().any(|call| strip_word(l, call).is_some())
                    });
                    shown = put_out(sql, at, to) || (ty.is_some() && (by_name() || named()));
                    break;
                }
            }
        }
        if !shown && !oids {
            let Some(ty) = ty else {
                i = list.as_ref().map_or(i, |(inner, _)| inner.start);
                continue;
            };
            if !enclosing_call(sql, from).is_some_and(|f| ["array_to_string", "array_length", "cardinality"].iter().any(|k| f.eq_ignore_ascii_case(k))) {
                return Err(("0A000", format!("an array of {ty} is not supported here: cast it on to oid[] or to text[]")));
            }
        }
        let on = if oids { "oid" } else { "text" };
        let mut text = String::from("ARRAY[");
        for (k, element) in elements.iter().enumerate() {
            text.push_str(if k == 0 { "" } else { ", " });
            match element {
                Some(element) => text.push_str(&format!("{element}::{on}")),
                None => text.push_str("NULL"),
            }
        }
        text.push(']');
        if elements.iter().all(Option::is_none) {
            text.push_str(if oids { "::bigint[]" } else { "::text[]" });
        }
        if list.is_none()
            && let Some(ty) = ty
            && crate::core::sql_scan::whole_select_item(sql, from, end)
        {
            text.push_str(&format!(" AS {}", if oids { "oid" } else { ty }));
        }
        edits.push((from..end, text));
        i = end.max(i);
    }
    Ok((!edits.is_empty()).then(|| crate::core::sql_scan::put_in(sql, edits)))
}

/// Why a `regtype` value, or one of its kin, cannot be an `ORDER BY` key of a
/// grouped query or a set operation that `reg_order` does not write another
/// way: PostgreSQL sorts it by the type's oid, and a key of such a query has
/// to be in its result, which carries the name. Sorted by the name it was a
/// wrong order with no error.
fn order_refusal(cast: &str) -> (&'static str, String) {
    let of = if cast == "regtype" { "the type's oid" } else { "its oid" };
    (
        "0A000",
        format!(
            "ORDER BY a {cast} value in a grouped or DISTINCT query or a set operation is not supported: it sorts by \
             {of}, which the result does not carry; select the name as text (x::{cast}::text) and sort by that"
        ),
    )
}

/// One `ORDER BY` clause: where its keys are written, and whether the query
/// it sorts is grouped or a set operation.
pub(super) struct OrderByClause {
    pub(super) keys: std::ops::Range<usize>,
    /// Grouped, `DISTINCT` or a set operation: sorted only by what its
    /// result carries.
    pub(super) grouped: bool,
    /// The statement's own, not a subquery's, a window's or an aggregate's.
    pub(super) top: bool,
    /// A query's (the statement's or a subquery's), where a bare name is an
    /// output column first; a window's and an aggregate's read the row.
    query: bool,
}

/// `operand`, the column a regtype item casts, as an `ORDER BY` key of a
/// query. A bare name there is the output column of that name first, in
/// PostgreSQL's reading, and the item itself is usually named after its
/// column (`t::regtype` is `t`), which is the type's name. Written as an
/// expression, the key reads the row's column, the oid, whichever way a
/// bare name is read.
fn order_key(operand: &str) -> String {
    let name = operand.bytes().all(|b| is_identifier_byte(b) || b == b'.' || b == b'"');
    if name { format!("{operand} + 0") } else { operand.to_string() }
}

/// Every `ORDER BY` of `sql`, at any depth: a query's, a window's
/// (`OVER (ORDER BY …)`) and an aggregate's (`array_agg(x ORDER BY y)`).
pub(super) fn order_by_clauses(sql: &str) -> Vec<OrderByClause> {
    use crate::core::rql::join::find_keyword;
    const ENDS: [&str; 10] = ["LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "ROWS", "RANGE", "GROUPS"];
    let bytes = sql.as_bytes();
    // Open parentheses, and the clauses still open: (depth, keys start).
    let mut parens: Vec<usize> = Vec::new();
    let mut open: Vec<(usize, usize)> = Vec::new();
    // (depth, the parenthesis the clause is in, keys).
    let mut found: Vec<(usize, Option<usize>, std::ops::Range<usize>)> = Vec::new();
    let close_at = |open: &mut Vec<(usize, usize)>, found: &mut Vec<(usize, Option<usize>, std::ops::Range<usize>)>, parens: &[usize], at: usize| {
        while open.last().is_some_and(|(depth, _)| *depth == parens.len()) {
            let (depth, start) = open.pop().expect("checked");
            found.push((depth, parens.last().copied(), start..at));
        }
    };
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => parens.push(i),
            b')' => {
                close_at(&mut open, &mut found, &parens, i);
                parens.pop();
            }
            b';' => close_at(&mut open, &mut found, &parens, i),
            b if is_identifier_byte(b) && (i == 0 || !is_identifier_byte(bytes[i - 1])) => {
                let end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
                let word = &sql[i..end];
                if word.eq_ignore_ascii_case("ORDER") {
                    let rest = sql[end..].trim_start();
                    if crate::core::sql_scan::starts_with_keyword(rest, "BY") {
                        open.push((parens.len(), sql.len() - rest.len() + 2));
                    }
                } else if ENDS.iter().any(|k| word.eq_ignore_ascii_case(k)) {
                    close_at(&mut open, &mut found, &parens, i);
                }
                i = end;
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    while let Some((depth, start)) = open.pop() {
        found.push((depth, None, start..sql.len()));
    }
    found
        .into_iter()
        .map(|(depth, paren, keys)| {
            // The query the clause sorts: what its parenthesis holds, or the
            // whole statement.
            let region = match paren {
                Some(at) if depth > 0 => &sql[at + 1..matching_close(sql, at).unwrap_or(sql.len())],
                _ => sql,
            };
            // `SELECT DISTINCT` too: its keys have to be in its result.
            let distinct = find_keyword(region, "SELECT", 0)
                .is_some_and(|at| crate::core::sql_scan::starts_with_keyword(region[at + 6..].trim_start(), "DISTINCT"));
            let grouped =
                distinct || ["GROUP", "UNION", "INTERSECT", "EXCEPT"].iter().any(|kw| find_keyword(region, kw, 0).is_some());
            let head = region.trim_start();
            let query = depth == 0
                || head.starts_with('(')
                || ["SELECT", "WITH"].iter().any(|kw| crate::core::sql_scan::starts_with_keyword(head, kw));
            OrderByClause { keys, grouped, top: depth == 0, query }
        })
        .collect()
}

/// Each closing parenthesis of `sql` with the one that opens it, outside
/// quotes and comments.
pub(super) fn paren_pairs(sql: &str) -> std::collections::HashMap<usize, usize> {
    let bytes = sql.as_bytes();
    let mut pairs = std::collections::HashMap::new();
    let mut open: Vec<usize> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => open.push(i),
            b')' => {
                if let Some(at) = open.pop() {
                    pairs.insert(i, at);
                }
            }
            _ => {}
        }
        i += 1;
    }
    pairs
}

/// Where the operand that ends at `end` starts: what a cast written at
/// `end` applies to. A name (`a`, `t.a`, `t."A b"`), a parenthesised
/// expression (`(a + 1)`), a call (`f(a)`, `CAST(a AS int)`), or any of them
/// under earlier casts (`a::int`, `x::numeric(10,2)`). `None` for anything
/// else: a literal, a number, an operator.
pub(super) fn operand_start(sql: &str, end: usize, pairs: &std::collections::HashMap<usize, usize>) -> Option<usize> {
    crate::core::stack_limit::must();
    let bytes = sql.as_bytes();
    let before = sql[..end].trim_end();
    let name_before = |at: usize| -> Option<usize> {
        // A name ending at `at`, part by part from its last.
        let mut p = at;
        loop {
            let part_end = p;
            if p > 0 && bytes[p - 1] == b'"' {
                p = sql[..p - 1].rfind('"')?;
            } else {
                p = bytes[..p].iter().rposition(|b| !is_identifier_byte(*b)).map_or(0, |q| q + 1);
                if p == part_end || bytes[p].is_ascii_digit() {
                    return None;
                }
            }
            if p > 0 && bytes[p - 1] == b'.' {
                p -= 1;
                continue;
            }
            return Some(p);
        }
    };
    let mut start = if before.ends_with(')') {
        let open = *pairs.get(&(before.len() - 1))?;
        // A call's name, written against its parenthesis.
        name_before(open).unwrap_or(open)
    } else {
        name_before(before.len())?
    };
    // An earlier cast: its operand is this one's too.
    while let Some(inner) = sql[..start].trim_end().strip_suffix("::") {
        start = operand_start(sql, inner.len(), pairs)?;
    }
    Some(start)
}

/// The name PostgreSQL gives a column that is `operand` cast: a column's
/// own (`t.a::regtype` is `a`), a call's function (`f(a)::regtype` is `f`),
/// through any earlier cast, and the type's for an expression
/// (`(a + 1)::regtype` is `regtype`).
pub(crate) fn cast_column_name(operand: &str) -> String {
    let bytes = operand.as_bytes();
    // What the first cast applies to.
    let mut depth = 0usize;
    let mut i = 0usize;
    let mut base = operand;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b':' if depth == 0 && bytes.get(i + 1) == Some(&b':') => {
                base = operand[..i].trim_end();
                break;
            }
            _ => {}
        }
        i += 1;
    }
    let name_of = |text: &str| -> Option<String> {
        let last = text.rsplit('.').next().unwrap_or(text);
        let plain = last.starts_with(|c: char| c.is_alphabetic() || c == '_') && last.bytes().all(is_identifier_byte);
        let quoted = last.len() >= 2 && last.starts_with('"') && last.ends_with('"');
        (plain || quoted).then(|| last.to_string())
    };
    if let Some(name) = name_of(base) {
        return name;
    }
    match base.find('(') {
        // `CAST(a AS int)` is a cast like `a::int`: named by what it casts.
        Some(open) if base.ends_with(')') && base[..open].trim_end().eq_ignore_ascii_case("CAST") => {
            let inner = &base[open + 1..base.len() - 1];
            match crate::core::rql::join::find_keyword(inner, "AS", 0) {
                Some(at) => cast_column_name(inner[..at].trim()),
                None => "regtype".to_string(),
            }
        }
        Some(open) if base.ends_with(')') && open > 0 => {
            name_of(&base[..open]).map(|n| n.to_ascii_lowercase()).unwrap_or_else(|| "regtype".to_string())
        }
        _ => "regtype".to_string(),
    }
}

/// `sql` with each key of its own `ORDER BY` that names a `regtype` item of
/// its select list, by position (`ORDER BY 1`) or by alias (`ORDER BY n`),
/// written as the column that item casts: the oid, which is what PostgreSQL
/// sorts a `regtype` by. `Ok(None)` when it has none; refused in a grouped
/// query or a set operation ([`order_refusal`]). `cast_to` is `regtype` or
/// another such type.
pub(super) fn order_keys(sql: &str, cast_to: &'static str) -> Result<Option<String>, (&'static str, String)> {
    use crate::core::rql::join::find_keyword;
    use crate::core::sql_scan::{split_top_level, starts_with_keyword};
    let Some(select) = find_keyword(sql, "SELECT", 0) else {
        return Ok(None);
    };
    let Some(order) = order_by_clauses(sql).into_iter().filter(|c| c.top && c.keys.start > select).last() else {
        return Ok(None);
    };
    let list_start = select + "SELECT".len();
    let list_end = find_keyword(sql, "FROM", list_start).filter(|at| *at < order.keys.start).unwrap_or(order.keys.start);
    // The select list's regtype items: position, the column cast, its name.
    let mut items: Vec<(usize, &str, String)> = Vec::new();
    for (at, item) in split_top_level(&sql[list_start..list_end], b',').into_iter().enumerate() {
        let item = if at == 0 && starts_with_keyword(item, "DISTINCT") { item[8..].trim_start() } else { item };
        // `<operand>::regtype [[AS] alias]`: the item's last cast, over the
        // whole of what is before it.
        let Some(cast) = item.rfind("::") else {
            continue;
        };
        let rest = item[cast + 2..].trim_start();
        if !starts_with_keyword(rest, cast_to) {
            continue;
        }
        let item = item.trim_start();
        let cast = item.rfind("::").expect("found above");
        if operand_start(item, cast, &paren_pairs(item)) != Some(0) {
            continue;
        }
        let operand = item[..cast].trim_end();
        let tail = rest[cast_to.len()..].trim();
        let alias = if starts_with_keyword(tail, "AS") { tail[2..].trim() } else { tail };
        let alias = if alias.is_empty() { cast_column_name(operand) } else { alias.to_string() };
        items.push((at + 1, operand, alias));
    }
    if items.is_empty() {
        return Ok(None);
    }
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    for key in split_top_level(&sql[order.keys.clone()], b',') {
        // The key without its direction.
        let mut core = key.trim_end();
        while let Some(at) = core.rfind(|c: char| c.is_ascii_whitespace()) {
            let word = &core[at + 1..];
            if ["ASC", "DESC", "NULLS", "FIRST", "LAST"].iter().any(|w| word.eq_ignore_ascii_case(w)) {
                core = core[..at].trim_end();
            } else {
                break;
            }
        }
        let item = match core.parse::<usize>() {
            Ok(position) => items.iter().find(|(at, _, _)| *at == position),
            Err(_) => items.iter().find(|(_, _, alias)| alias.trim_matches('"').eq_ignore_ascii_case(core.trim_matches('"'))),
        };
        let Some((_, operand, _)) = item else {
            continue;
        };
        if order.grouped {
            return Err(order_refusal(cast_to));
        }
        let start = core.as_ptr() as usize - sql.as_ptr() as usize;
        edits.push((start..start + core.len(), order_key(operand)));
    }
    if edits.is_empty() {
        return Ok(None);
    }
    let mut out = String::with_capacity(sql.len() + 16);
    let mut copied = 0usize;
    for (range, operand) in edits {
        out.push_str(&sql[copied..range.start]);
        out.push_str(&operand);
        copied = range.end;
    }
    out.push_str(&sql[copied..]);
    Ok(Some(out))
}

/// `sql` with each `regtype` cast of a column or an expression as the type's
/// name, `None` when it has none: `atttypid::regtype`,
/// `t.oid_col::regtype::text`, `(a + 1)::regtype`, `f(a)::regtype`,
/// `a::int::regtype`. With `::oid` after
/// it the value is the column itself. It was "cast to 'regtype' is not
/// supported yet" outside a catalogue statement. A whole select item keeps
/// the column's name, as PostgreSQL names a cast column.
///
/// `cast` is `regtype` or another such type; each is the name its function
/// gives ([`name_call`]). `own_role_only`: no cast but the one of
/// `current_user` and its kin to `regrole`.
fn column_casts(sql: &str, cast: &'static str, own_role_only: bool) -> Result<Option<String>, (&'static str, String)> {
    // A key that names a regtype item by position or alias, as the column.
    let keyed = if own_role_only { None } else { order_keys(sql, cast)? };
    let sql = keyed.as_deref().unwrap_or(sql);
    let order_by = order_by_clauses(sql);
    let pairs = paren_pairs(sql);
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 32);
    let (mut copied, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        // By bytes: `i` may be inside a character wider than one.
        if !bytes[i..].starts_with(b"::") {
            i += 1;
            continue;
        }
        let after = sql[i + 2..].trim_start();
        if !crate::core::sql_scan::starts_with_keyword(after, cast) {
            i += 2;
            continue;
        }
        let cast_end = sql.len() - after.len() + cast.len();
        // The operand: a name, an expression in parentheses, a call, or
        // one of them under earlier casts (`operand_start`). A literal's
        // cast was read before this.
        let before = sql[..i].trim_end();
        let Some(start) = operand_start(sql, i, &pairs).filter(|start| *start >= copied) else {
            i = cast_end;
            continue;
        };
        let operand = &before[start..];
        // `proargtypes::regtype[]`: the names of the types it lists.
        let mark = array_mark(&sql[cast_end..]);
        if mark > 0 {
            let end = cast_end + mark;
            let next = sql[end..].trim_start();
            let left = before[..start].trim_end();
            let on = next.strip_prefix("::").map(str::trim_start);
            let as_oids = on.is_some_and(|ty| ["oid", "bigint", "int8"].iter().any(|word| crate::core::sql_scan::starts_with_keyword(ty, word)))
                || next.starts_with(['=', '<', '>', '@', '&', '!'])
                || left.ends_with(['=', '<', '>', '@', '&'])
                || left.strip_suffix('(').is_some_and(|l| ["ANY", "ALL", "SOME"].iter().any(|word| strip_word(l, word).is_some()));
            if cast != "regtype" || as_oids {
                return Err(("0A000", format!("an array of {cast} made of a column is not supported here: cast it on to text[]")));
            }
            out.push_str(&sql[copied..start]);
            out.push_str(&format!("__regtype_names({operand})"));
            if crate::core::sql_scan::whole_select_item(sql, start, end) {
                out.push_str(&format!(" AS {}", cast_column_name(operand)));
            }
            copied = end;
            i = end;
            continue;
        }
        // The session's own role, a name and no oid.
        let own_role = cast == "regrole" && ["current_user", "current_role", "session_user", "user"].iter().any(|w| operand.eq_ignore_ascii_case(w));
        if own_role_only && !own_role {
            i = cast_end;
            continue;
        }
        let as_oid = || match own_role {
            true => format!("(SELECT oid FROM pg_catalog.pg_roles WHERE rolname = {operand})"),
            false => operand.to_string(),
        };
        let as_name = || if own_role { format!("quote_ident({operand})") } else { name_call(cast, operand) };
        // `::oid` after it, or a cast to an integer (an earlier pass writes
        // `oid` as one): the column is the oid. So it is when it is compared
        // with another type, which the literal pass has made an oid too
        // (`t::regtype = 'integer'::regtype`).
        let next = sql[cast_end..].trim_start();
        let keyword = |text: &str, words: &[&str]| words.iter().any(|w| crate::core::sql_scan::starts_with_keyword(text, w));
        // The order of two regtypes is their oids' too (`<`, `>=`).
        let compared = ["=", "<", ">", "!="].iter().any(|op| next.starts_with(op) || before[..start].trim_end().ends_with(op))
            || keyword(next, &["IN"])
            || (keyword(next, &["NOT"]) && keyword(next[3..].trim_start(), &["IN"]));
        // A function's name is compared as one with a name in quotes, which
        // the literal pass leaves beside anything but a column of oids.
        let named = cast.starts_with("regproc") && {
            let after = next.trim_start_matches(['=', '<', '>', '!']).trim_start();
            let after = after.get(..2).filter(|w| w.eq_ignore_ascii_case("IN")).map_or(after, |_| after[2..].trim_start().trim_start_matches('('));
            after.trim_start().starts_with('\'')
                || before[..start].trim_end().trim_end_matches(['=', '<', '>', '!']).trim_end().ends_with('\'')
        };
        if named && next.starts_with(['<', '>']) && !next.starts_with("<>") {
            return Err(("0A000", format!("the order of a {cast} value and a name is not supported here: cast both on to oid")));
        }
        // An `ORDER BY` key, a query's, a window's or an aggregate's:
        // PostgreSQL sorts a regtype by its oid. As the name it sorted
        // `99999`, `boolean`, `integer`, where PostgreSQL has `boolean`
        // (16), `integer` (23), … `99999`.
        let sorted = order_by.iter().find(|clause| clause.keys.contains(&start));
        let (replacement, end) = match next.strip_prefix("::").map(str::trim_start) {
            // (A column of a function is its name: the cast on stays, and
            // `catalog_model::with_oids` reads it.)
            Some(rest) if keyword(rest, &["oid"]) && holds_a_function(operand) => (as_oid(), cast_end),
            Some(rest) if keyword(rest, &["oid"]) => (as_oid(), sql.len() - rest.len() + 3),
            Some(rest) if keyword(rest, &["bigint", "int8", "integer", "int4", "int"]) => (as_oid(), cast_end),
            Some(_) => (as_name(), cast_end),
            None if compared && named => (as_name(), cast_end),
            None if compared => (as_oid(), cast_end),
            None if own_role => (as_name(), cast_end),
            None if sorted.is_some_and(|clause| clause.grouped) => return Err(order_refusal(cast)),
            None if sorted.is_some_and(|clause| clause.query) => (order_key(operand), cast_end),
            None if sorted.is_some() => (operand.to_string(), cast_end),
            None => (as_name(), cast_end),
        };
        // Named only where the cast ends the item: under a later cast
        // (`x::regtype::text`) an alias `x` would shadow the column, which
        // an `ORDER BY 1` then reads instead of the item.
        let alias = if crate::core::sql_scan::whole_select_item(sql, start, end) {
            let name = cast_column_name(operand);
            format!(" AS {}", if name == "regtype" { cast } else { name.as_str() })
        } else {
            String::new()
        };
        out.push_str(&sql[copied..start]);
        out.push_str(&replacement);
        out.push_str(&alias);
        copied = end;
        i = end;
    }
    if copied == 0 {
        return Ok(keyed);
    }
    out.push_str(&sql[copied..]);
    Ok(Some(out))
}

/// `operand`, an oid, as the name the type `cast` prints.
fn name_call(cast: &str, operand: &str) -> String {
    use crate::core::rql::catalog_model::{NS_CATALOG, NS_INFORMATION_SCHEMA, NS_PUBLIC};
    match cast {
        "regnamespace" => format!(
            "CASE {operand} WHEN 0 THEN '-' WHEN {NS_CATALOG} THEN 'pg_catalog' WHEN {NS_PUBLIC} THEN 'public' \
             WHEN {NS_INFORMATION_SCHEMA} THEN 'information_schema' ELSE ({operand})::text END"
        ),
        // (`pg_get_userbyid` has words of its own for an oid of no role.)
        "regrole" => format!(
            "CASE WHEN {operand} = 0 THEN '-' WHEN pg_get_userbyid({operand}) = 'unknown (OID=' || {operand} || ')' THEN ({operand})::text \
             ELSE quote_ident(pg_get_userbyid({operand})) END"
        ),
        _ => format!("__{cast}_name({operand})"),
    }
}

/// `sql` with each bare integer cast to `regtype`, `regclass`, `regproc` and
/// the like quoted
/// (`23::regtype` as `'23'::regtype`), `None` when it has none.
fn quote_numeric_operands(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 8);
    let (mut copied, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let starts = bytes[i].is_ascii_digit() && (i == 0 || !(is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'.'));
        if !starts {
            i += 1;
            continue;
        }
        let end = i + bytes[i..].iter().take_while(|b| b.is_ascii_digit()).count();
        let names_reg = |c: &str| REG_TYPES.iter().any(|word| crate::core::sql_scan::starts_with_keyword(c, word));
        let after = sql[end..].trim_start();
        // `23::regtype`, or `CAST(23 AS regtype)`.
        let reg = after.strip_prefix("::").map(str::trim_start).is_some_and(names_reg)
            || (crate::core::sql_scan::starts_with_keyword(after, "AS")
                && names_reg(after[2..].trim_start())
                && sql[..i].trim_end().strip_suffix('(').is_some_and(|head| strip_word(head, "CAST").is_some()));
        if reg {
            out.push_str(&sql[copied..i]);
            out.push('\'');
            out.push_str(&sql[i..end]);
            out.push('\'');
            copied = end;
        }
        i = end.max(i + 1);
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&sql[copied..]);
    Some(out)
}

/// Whether the value at `start..end` is compared with a column that holds
/// oids (`c.oid = …`, `indrelid = …`, `attrelid IN (…, …)`): what PostgreSQL
/// reads as an oid there, however it prints.
fn compared_with_an_oid(sql: &str, start: usize, end: usize) -> bool {
    // `CAST(to_regclass('t') AS oid)`.
    let cast = || {
        let after = sql[end..].trim_start();
        crate::core::sql_scan::starts_with_keyword(after, "AS")
            && ["oid", "int8", "bigint"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(after[2..].trim_start(), w))
            && sql[..start].trim_end().strip_suffix('(').is_some_and(|before| strip_word(before, "CAST").is_some())
    };
    cast()
        || compared_with(sql, start, end, &|word, _| {
            let word = word.trim_end_matches('"').to_ascii_lowercase();
            ["oid", "relid", "classid", "objid"].iter().any(|w| word.ends_with(w))
        })
}

/// The columns of the catalogue that hold a function's name here, where
/// PostgreSQL's are of the type `regproc`. The oid is beside it
/// (`catalog_model::with_oids`).
pub(crate) const HOLD_A_FUNCTION: &[&str] = &[
    "typinput", "typoutput", "typreceive", "typsend", "typmodin", "typmodout", "typanalyze", "typsubscript", "amhandler", "aggfnoid",
    "aggtransfn", "aggfinalfn", "aggcombinefn", "aggserialfn", "aggdeserialfn", "aggmtransfn", "aggminvtransfn", "aggmfinalfn", "oprcode",
    "oprrest", "oprjoin", "amproc", "prosupport", "rngcanonical", "rngsubdiff",
];

/// Whether `operand` is one of [`HOLD_A_FUNCTION`].
fn holds_a_function(operand: &str) -> bool {
    let name = operand.rsplit('.').next().unwrap_or(operand).trim_matches('"');
    HOLD_A_FUNCTION.iter().any(|known| name.eq_ignore_ascii_case(known))
}

/// Whether the value at `start..end` is compared with a column that holds a
/// function's name.
fn compared_with_a_function(sql: &str, start: usize, end: usize) -> bool {
    compared_with(sql, start, end, &|word, _| holds_a_function(word))
}

/// Whether what stands at `start` is the argument of a function that takes a
/// routine's oid: `pg_get_functiondef('f'::regproc)`.
fn given_to_a_catalogue_function(sql: &str, start: usize) -> bool {
    let Some(before) = sql[..start].trim_end().strip_suffix('(').map(str::trim_end) else { return false };
    let word = before.bytes().rev().take_while(|b| is_identifier_byte(*b)).count();
    let name = before[before.len() - word..].to_ascii_lowercase();
    matches!(
        name.as_str(),
        "pg_get_functiondef"
            | "pg_get_function_result"
            | "pg_get_function_arguments"
            | "pg_get_function_identity_arguments"
            | "obj_description"
            | "shobj_description"
    )
}

/// Whether the `regproc` at `start..end` is compared with a number or a
/// column, which is an oid: any but those of [`HOLD_A_FUNCTION`]. (A `regproc`
/// made by a cast or a call is its name on both sides, and so is a column that
/// a subquery makes of one, `o::regproc AS f`.)
fn compared_with_a_column(sql: &str, start: usize, end: usize) -> bool {
    compared_with(sql, start, end, &|word, rest| {
        let name = word.rsplit('.').next().unwrap_or(word).trim_matches('"');
        let names = |known: &&str| name.eq_ignore_ascii_case(known);
        !name.is_empty()
            && !rest.trim_start().starts_with(['(', ':'])
            && !HOLD_A_FUNCTION.iter().any(names)
            && !["regproc", "regproc as", "regprocedure", "regprocedure as"]
                .iter()
                .any(|cast| crate::core::sql_scan::contains_ignore_ascii_case(sql, format!("::{cast} {name}").as_bytes()))
            && !["regproc", "regprocedure", "text", "name", "varchar", "any", "all", "some", "select", "null"].iter().any(names)
    })
}

/// Whether `is` holds for the word the value at `start..end` is compared with,
/// given what follows that word where it stands on the right.
fn compared_with(sql: &str, start: usize, end: usize, is: &dyn Fn(&str, &str) -> bool) -> bool {
    let last_word = |text: &str| {
        let text = text.trim_end();
        let from = text.bytes().rposition(|b| !(is_identifier_byte(b) || b == b'"')).map_or(0, |p| p + 1);
        text[from..].to_string()
    };
    let before = sql[..start].trim_end();
    if let Some(left) = before.strip_suffix("<>").or_else(|| before.strip_suffix("!=")).or_else(|| before.strip_suffix('=')) {
        return is(&last_word(left), "");
    }
    let after = sql[end..].trim_start();
    if let Some(right) = ["=", "<>", "!="].iter().find_map(|op| after.strip_prefix(op)) {
        let right = right.trim_start();
        let to = right.bytes().take_while(|b| is_identifier_byte(*b) || matches!(b, b'.' | b'"')).count();
        return is(&right[..to], &right[to..]);
    }
    // An item of an `IN` list, past the items before it.
    let list = before.trim_end_matches(|c: char| c != '(' && c != ')');
    list.strip_suffix('(').and_then(|head| strip_word(head, "IN")).is_some_and(|head| {
        is(&last_word(strip_word(head, "NOT").unwrap_or(head)), "")
    })
}

/// Whether a cast on to `oid` or an integer follows `at`, and where the
/// value ends: past the cast on to `oid`, which is one already.
fn cast_to_oid(sql: &str, at: usize) -> (bool, usize) {
    let Some(ty) = sql[at..].trim_start().strip_prefix("::").map(str::trim_start) else { return (false, at) };
    let is = |word: &str| crate::core::sql_scan::starts_with_keyword(ty, word);
    if is("oid") {
        return (true, sql.len() - ty.len() + 3);
    }
    (["int8", "bigint", "int4", "integer", "int"].into_iter().any(is), at)
}

/// The schema `name` names, or has the oid it is.
fn schema_named(name: &str) -> Option<(&'static str, i64)> {
    use crate::core::rql::catalog_model::{NS_CATALOG, NS_INFORMATION_SCHEMA, NS_PUBLIC};
    let number = name.parse::<i64>().ok();
    [("pg_catalog", NS_CATALOG), ("public", NS_PUBLIC), ("information_schema", NS_INFORMATION_SCHEMA)]
        .into_iter()
        .find(|(known, oid)| *known == name || number == Some(*oid))
}

/// The value of a `to_reg…` of an oid, or of `-`, which names nothing: the oid
/// itself, whether or not anything has it. `shows` is the call that names it.
fn to_reg_of_an_oid(text: &str, as_oid: bool, shows: &str, runs: bool) -> Option<String> {
    let oid = match text.trim() {
        "-" if as_oid => return Some("0".to_string()),
        "-" => return Some("'-'".to_string()),
        text if text.bytes().all(|b| b.is_ascii_digit()) => text.parse::<u32>().ok()?,
        _ => return None,
    };
    Some(match (as_oid, runs) {
        (true, _) => oid.to_string(),
        (false, true) => format!("{shows}('{oid}')"),
        (false, false) => format!("'{oid}'"),
    })
}

/// The value of `to_regproc(text)`: NULL for a name of no function, or of
/// several.
fn to_regproc(text: &str, as_oid: bool, user_function: &dyn Fn(&str) -> bool, runs: bool) -> String {
    let none = || "NULL".to_string();
    if let Some(value) = to_reg_of_an_oid(text, as_oid, ROUTINE_NAME, runs) {
        return value;
    }
    if text.contains('(') {
        return none();
    }
    let Some(name) = function_name(text) else { return none() };
    let own = user_function(&name);
    match (crate::core::rql::routine_names::built_in(&name), as_oid) {
        ([(oid, _)], true) if !own => oid.to_string(),
        ([_], false) if !own => sql_literal(&regclass_text(&name)),
        (_, true) if own && runs => format!("{ROUTINE_OID_OR_NULL}({})", sql_literal(text)),
        (_, true) if own => "0".to_string(),
        (_, false) if own => sql_literal(&regclass_text(&name)),
        // One this engine has and the list has not.
        ([], false) if pg_catalog_function(&name) => sql_literal(&name),
        _ => none(),
    }
}

/// The value of `to_regprocedure(text)`.
fn to_regprocedure(
    text: &str,
    as_oid: bool,
    user_type: &dyn Fn(&str) -> bool,
    user_function: &dyn Fn(&str) -> bool,
    runs: bool,
) -> Result<String, (&'static str, String)> {
    use crate::core::rql::routine_names;
    if let Some(value) = to_reg_of_an_oid(text, as_oid, ROUTINE_SIGNATURE, runs) {
        return Ok(value);
    }
    let read = match routine_names::signature(text, user_type) {
        Ok(read) => read,
        Err(_) => return Ok("NULL".to_string()),
    };
    Ok(match routine_names::built_in_of(&read.name, &read.arguments) {
        Some(oid) if as_oid => oid.to_string(),
        Some(_) => sql_literal(&read.printed()),
        None if !user_function(&read.name) => "NULL".to_string(),
        None if !runs && as_oid => "0".to_string(),
        None if !runs => sql_literal(&read.printed()),
        None => format!("{}({})", if as_oid { ROUTINE_OID_OR_NULL } else { ROUTINE_SIGNATURE_OR_NULL }, sql_literal(text)),
    })
}

/// The collation `text` names, as `regcollation` reads it: its name, or its
/// oid. `None` for one that only the database can say.
fn collation_value(text: &str, as_oid: bool, runs: bool) -> Result<Option<String>, (&'static str, String)> {
    use crate::core::rql::catalog_model;
    let text = text.trim();
    let of = |oid: i64| if as_oid { oid.to_string() } else { sql_literal(&catalog_model::collation_name(oid)) };
    if text == "-" {
        return Ok(Some(of(0)));
    }
    if let Ok(oid) = text.parse::<u32>() {
        // (A client's own by its oid is shown by the database.)
        let known = as_oid || oid == 0 || !runs || catalog_model::COLLATIONS.iter().any(|(known, _)| *known == i64::from(oid));
        return Ok(known.then(|| of(oid.into())));
    }
    let name = match split_name(text).as_deref() {
        Some([name]) => name.clone(),
        Some([schema, name]) if matches!(schema.as_str(), "pg_catalog" | "public") => name.clone(),
        Some([schema, _]) => return Err(("3F000", format!("schema \"{schema}\" does not exist"))),
        _ => return Err(("42602", "invalid name syntax".to_string())),
    };
    match catalog_model::COLLATIONS.iter().find(|(_, known)| *known == name) {
        Some((oid, _)) => Ok(Some(of(*oid))),
        // Described, not run: whichever it is.
        None if !runs => Ok(Some(if as_oid { "0".to_string() } else { sql_literal(text) })),
        None => Ok(None),
    }
}

/// The oid of the text search dictionary `text` names.
fn dictionary_oid(text: &str) -> Result<i64, (&'static str, String)> {
    let text = text.trim();
    if text == "-" {
        return Ok(0);
    }
    if let Ok(oid) = text.parse::<u32>() {
        return Ok(oid.into());
    }
    let name = match split_name(text).as_deref() {
        Some([name]) => Some(name.clone()),
        Some([schema, name]) if schema == "pg_catalog" => Some(name.clone()),
        _ => None,
    };
    let all = crate::core::text_search::dictionaries();
    let found = name.and_then(|name| all.into_iter().find(|(_, known)| *known == name));
    found.map(|(oid, _)| oid).ok_or_else(|| ("42704", format!("text search dictionary \"{text}\" does not exist")))
}

/// The value of `to_regoper('=')`, `to_regoperator('=(int,int)')` or
/// `to_regcollation('c')`; NULL for a name nothing has.
fn to_named(
    word: &str,
    text: &str,
    as_oid: bool,
    user_type: &dyn Fn(&str) -> bool,
    runs: bool,
) -> Result<String, (&'static str, String)> {
    use crate::core::rql::catalog_model;
    if word == "to_regcollation" {
        let asked = || format!("{}({})", if as_oid { COLLATION_OID_OR_NULL } else { COLLATION_TEXT_OR_NULL }, sql_literal(text));
        return Ok(collation_value(text, as_oid, runs)?.unwrap_or_else(asked));
    }
    let with_arguments = word == "to_regoperator";
    Ok(match catalog_model::operator_oid(text, with_arguments, user_type) {
        Ok(oid) if as_oid => oid.to_string(),
        Ok(oid) => sql_literal(&catalog_model::operator_name(oid, with_arguments)),
        Err(_) => "NULL".to_string(),
    })
}

/// Whether the value at `start..end`, one cast to the type `kind`, is read
/// as the name it prints: joined by `||`, an argument of a call that makes
/// text or a document of it, or of a whole item's `coalesce` of such values.
fn read_as_text(sql: &str, start: usize, end: usize, kind: &str) -> bool {
    const SHOWS: &[&str] = &[
        "format", "concat", "concat_ws", "to_json", "to_jsonb", "json_build_object", "jsonb_build_object", "json_build_array",
        "jsonb_build_array", "row", "json_agg", "jsonb_agg", "quote_ident", "quote_literal",
    ];
    let (before, after) = (sql[..start].trim_end(), sql[end..].trim_start());
    if before.ends_with("||") || after.starts_with("||") {
        return true;
    }
    if !before.ends_with(['(', ',']) || !after.starts_with([')', ',']) {
        return false;
    }
    let Some(call) = enclosing_call(sql, start) else { return false };
    if SHOWS.iter().any(|name| call.eq_ignore_ascii_case(name)) {
        return true;
    }
    if !call.eq_ignore_ascii_case("coalesce") {
        return false;
    }
    let at = call.as_ptr() as usize - sql.as_ptr() as usize;
    let open = at + sql[at..].find('(').unwrap_or(0);
    let Some(close) = matching_close(sql, open) else { return false };
    crate::core::sql_scan::whole_select_item(sql, at, close + 1)
        && crate::core::sql_scan::split_top_level(&sql[open + 1..close], b',').into_iter().all(|value| {
            let value = value.trim();
            let cast = value.rfind("::").map(|at| value[at + 2..].trim());
            value.eq_ignore_ascii_case("NULL") || (value.starts_with('\'') && cast.is_some_and(|ty| ty.eq_ignore_ascii_case(kind)))
        })
}

fn rewrite_literals(
    sql: &str,
    relation_exists: &dyn Fn(&str) -> bool,
    user_type: &dyn Fn(&str) -> bool,
    user_function: &dyn Fn(&str) -> bool,
    // Whether the statement runs, so [`resolve`] follows.
    runs: bool,
) -> Result<Option<String>, (&'static str, String)> {
    let bytes = sql.as_bytes();
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        // `to_regproc('name')`, `to_regprocedure('name(args)')`: the name
        // when there is such a function, else NULL. Keycloak probes
        // `to_regproc('pg_catalog.aurora_version') IS NOT NULL` at every
        // start; refused ("trailing text"), it took the server for Aurora
        // and turned its asynchronous-commit path off.
        if (i == 0 || !is_identifier_byte(bytes[i - 1]))
            && let Some(word_len) = ["to_regprocedure", "to_regproc"]
                .iter()
                .find(|w| {
                    bytes.len() >= i + w.len()
                        && bytes[i..i + w.len()].eq_ignore_ascii_case(w.as_bytes())
                        && !bytes.get(i + w.len()).is_some_and(|b| is_identifier_byte(*b))
                })
                .map(|w| w.len())
        {
            let open = i + word_len + (sql[i + word_len..].len() - sql[i + word_len..].trim_start().len());
            if bytes.get(open) == Some(&b'(')
                && let Some(close) = matching_close(sql, open)
            {
                let inner = sql[open + 1..close].trim();
                let inner_at = open + 1 + (sql[open + 1..close].len() - sql[open + 1..close].trim_start().len());
                if inner.starts_with('\'') && quoted_end(bytes, inner_at, b'\'') == inner_at + inner.len() {
                    let text = inner[1..inner.len() - 1].replace("''", "'");
                    let (as_oid, end) = cast_to_oid(sql, close + 1);
                    let as_oid = as_oid || compared_with_an_oid(sql, i, close + 1);
                    let value = if word_len == "to_regprocedure".len() {
                        to_regprocedure(&text, as_oid, user_type, user_function, runs)?
                    } else {
                        to_regproc(&text, as_oid, user_function, runs)
                    };
                    edits.push((i, end, value));
                    edits.extend(under_its_name(sql, i, end, &sql[i..i + word_len].to_ascii_lowercase()));
                    i = end;
                    continue;
                }
            }
        }
        // `to_regrole('name')` and `to_regnamespace('name')`.
        if (i == 0 || !is_identifier_byte(bytes[i - 1]))
            && let Some(word) = ["to_regrole", "to_regnamespace", "to_regoperator", "to_regoper", "to_regcollation"].into_iter().find(|w| {
                bytes[i..].get(..w.len()).is_some_and(|b| b.eq_ignore_ascii_case(w.as_bytes()))
                    && !bytes.get(i + w.len()).is_some_and(|b| is_identifier_byte(*b))
            })
        {
            let open = i + word.len() + (sql[i + word.len()..].len() - sql[i + word.len()..].trim_start().len());
            if bytes.get(open) == Some(&b'(')
                && let Some(close) = matching_close(sql, open)
                && let Some(text) = nullable_literal(&sql[open + 1..close])
            {
                let (as_oid, end) = cast_to_oid(sql, close + 1);
                let as_oid = as_oid || compared_with_an_oid(sql, i, close + 1);
                let value = match text {
                    None => "NULL".to_string(),
                    Some(text) if word.starts_with("to_regoper") || word == "to_regcollation" => to_named(word, &text, as_oid, user_type, runs)?,
                    Some(text) if word == "to_regrole" => match (runs, as_oid) {
                        (true, _) => format!("{}({})", if as_oid { ROLE_OID_OR_NULL } else { ROLE_TEXT_OR_NULL }, sql_literal(&text)),
                        (false, true) => "0".to_string(),
                        (false, false) => sql_literal(&text),
                    },
                    Some(text) => match split_name(text.trim()).as_deref() {
                        Some([name]) => schema_named(name).map_or_else(
                            || "NULL".to_string(),
                            |(name, oid)| if as_oid { oid.to_string() } else { sql_literal(name) },
                        ),
                        _ => return Err(("42602", "invalid name syntax".to_string())),
                    },
                };
                edits.push((i, end, value));
                edits.extend(under_its_name(sql, i, end, word));
                i = end;
                continue;
            }
        }
        // `to_regtype('name')`, which asks whether there is such a type.
        const TO_REGTYPE: &[u8] = b"to_regtype";
        if (i == 0 || !is_identifier_byte(bytes[i - 1]))
            && bytes.len() > i + TO_REGTYPE.len()
            && bytes[i..i + TO_REGTYPE.len()].eq_ignore_ascii_case(TO_REGTYPE)
        {
            let name_end = i + TO_REGTYPE.len();
            let open = name_end + (sql[name_end..].len() - sql[name_end..].trim_start().len());
            if bytes.get(open) == Some(&b'(')
                && let Some(close) = matching_close(sql, open)
                && let Some(text) = nullable_literal(&sql[open + 1..close])
            {
                let after = sql[close + 1..].trim_start();
                let cast = after.strip_prefix("::").map(str::trim_start).filter(|t| {
                    ["oid", "int8", "bigint", "int4", "integer", "int"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(t, w))
                });
                let word = cast.map_or(0, |t| t.bytes().take_while(|b| is_identifier_byte(*b)).count());
                let end = cast.map_or(close + 1, |t| sql.len() - t.len() + word);
                let as_oid = cast.is_some() || compared_with_an_oid(sql, i, close + 1) || beside_a_regtype(sql, i, close + 1);
                let value = text.map_or_else(|| "NULL".to_string(), |text| to_regtype(&text, as_oid, user_type, runs));
                edits.push((i, end, value));
                edits.extend(under_its_name(sql, i, end, "to_regtype"));
                i = end;
                continue;
            }
        }
        // `to_regclass('name')`.
        if (i == 0 || !is_identifier_byte(bytes[i - 1]))
            && bytes.len() >= i + 11
            && bytes[i..i + 11].eq_ignore_ascii_case(b"to_regclass")
        {
            let open = i + 11 + (sql[i + 11..].len() - sql[i + 11..].trim_start().len());
            if bytes.get(open) == Some(&b'(')
                && let Some(close) = matching_close(sql, open)
            {
                // One literal, or literals joined by `||`: a PL/pgSQL block's
                // `to_regclass('public.' || name)` arrives with its
                // variable written as a literal.
                if let Some(text) = joined_literals(&sql[open + 1..close]) {
                    // `to_regclass('t')::oid`, which is a `::bigint` by
                    // now, or compared with an oid.
                    let (as_oid, end) = cast_to_oid(sql, close + 1);
                    let as_oid = as_oid || compared_with_an_oid(sql, i, close + 1);
                    let value = match relation_name(&text) {
                        _ if let Some(value) = to_reg_of_an_oid(&text, as_oid, TEXT_OF, runs) => value,
                        Some(name) if relation_exists(&name) && as_oid => {
                            crate::core::rql::catalog_model::regclass_oid(&name).to_string()
                        }
                        Some(name) if relation_exists(&name) => sql_literal(&regclass_text(&name)),
                        // An index, a sequence, or nothing.
                        _ if runs && (relation_name(&text).is_some() || temporary_name(&text).is_some()) => {
                            format!("{}({})", if as_oid { OID_OR_NULL } else { TEXT_OR_NULL }, sql_literal(&text))
                        }
                        _ => "NULL".to_string(),
                    };
                    edits.push((i, end, value));
                    edits.extend(under_its_name(sql, i, end, "to_regclass"));
                    i = end;
                    continue;
                }
                // Of a column or an expression, a row at a time. The name is
                // what brings the statement its catalogue.
                let inner = sql[open + 1..close].trim();
                if !inner.is_empty() && !inner.contains('$') {
                    let (as_oid, end) = cast_to_oid(sql, close + 1);
                    let name = format!("__regclass_name(rdb_regclass({inner}, false))");
                    let value = if as_oid || compared_with_an_oid(sql, i, close + 1) { format!("rdb_regclass({name})") } else { name };
                    edits.push((i, end, value));
                    edits.extend(under_its_name(sql, i, end, "to_regclass"));
                    i = end;
                    continue;
                }
            }
        }
        if bytes[i] != b'\'' {
            if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
                i = end.max(i + 1);
            } else {
                i += 1;
            }
            continue;
        }
        let lit_end = quoted_end(bytes, i, b'\'');
        let lit_start = i;
        i = lit_end.max(i + 1);
        // `'x'::regclass` or `CAST('x' AS regclass)`.
        let after = &sql[lit_end..];
        let (kind, cast_end, span_start) = if let Some(rest) = after.trim_start().strip_prefix("::") {
            let rest_t = rest.trim_start();
            let at = sql.len() - rest_t.len();
            let word: String = rest_t.bytes().take_while(|b| is_identifier_byte(*b)).map(|b| b as char).collect();
            (word.to_ascii_lowercase(), at + word.len(), lit_start)
        } else if let Some(call) = cast_call(sql, lit_start, lit_end) {
            call
        } else {
            continue;
        };
        if !REG_TYPES.contains(&kind.as_str()) {
            continue;
        }
        if enclosing_call(sql, span_start).is_some_and(|f| READS_ITS_ARGUMENT.iter().any(|r| f.eq_ignore_ascii_case(r))) {
            continue;
        }
        let text = sql[lit_start + 1..lit_end - 1].replace("''", "'");
        // A cast on to `oid` (dropped: the value is one) or to `text`.
        let next = sql[cast_end..].trim_start();
        // Whether the value is shown, where the casts end, and the column
        // name PostgreSQL gives the last of them.
        let (shown, end, column) = match next.strip_prefix("::") {
            Some(rest) => {
                let t = rest.trim_start();
                let word: String = t.bytes().take_while(|b| is_identifier_byte(*b)).map(|b| b as char).collect();
                let w = word.to_ascii_lowercase();
                let word_end = sql.len() - t.len() + word.len();
                match w.as_str() {
                    "oid" => (false, word_end, w),
                    "text" | "varchar" | "name" => (true, word_end, w),
                    _ => (false, cast_end, kind.clone()),
                }
            }
            None => (put_out(sql, span_start, cast_end), cast_end, kind.clone()),
        };
        // `pg_typeof(x) = 'date'::regtype`: `pg_typeof` answers the type's
        // name here, so the type it is compared with is its name too. As an
        // oid it was "operator does not exist: text = integer".
        let shown = shown || (kind == "regtype" && compared_with_pg_typeof(sql, span_start, end));
        let cast_on = next.starts_with("::");
        let shown = shown || (end == cast_end && !cast_on && read_as_text(sql, span_start, end, &kind));
        let replacement = if kind == "regclass" {
            let known = |name: &str| relation_exists(name) || crate::core::rql::catalog_model::catalogue_relation_oid(name).is_some();
            let name = match relation_name(&text) {
                Some(name) => name,
                // Another schema's: refused when it runs.
                None if runs => String::new(),
                None => continue,
            };
            if let Ok(n) = text.trim().parse::<i64>() {
                if shown && runs { format!("{TEXT_OF}('{n}')") } else { n.to_string() }
            } else if text.trim() == "-" {
                // No relation, which has the oid 0.
                if shown { "'-'".to_string() } else { "0".to_string() }
            } else if runs && !known(&name) {
                // An index, a sequence, a catalogue view, or no relation at
                // all, which is refused. It was a hash of the text.
                format!("{}({})", if shown { TEXT_OF } else { OID_OF }, sql_literal(&text))
            } else if shown {
                sql_literal(&regclass_text(&name))
            } else {
                crate::core::rql::catalog_model::regclass_oid(&name).to_string()
            }
        } else if kind == "regnamespace" {
            let name = match split_name(text.trim()).as_deref() {
                Some([name]) => name.clone(),
                _ => return Err(("42602", "invalid name syntax".to_string())),
            };
            let number = text.trim().parse::<i64>().ok();
            match schema_named(&name) {
                Some((known, _)) if shown => sql_literal(known),
                Some((_, oid)) => oid.to_string(),
                None if number == Some(0) && shown => "'-'".to_string(),
                None if number.is_some() && shown => sql_literal(&name),
                None if number.is_some() => name,
                None => return Err(("3F000", format!("schema \"{name}\" does not exist"))),
            }
        } else if kind == "regrole" {
            match (runs, shown) {
                (true, true) => format!("{ROLE_TEXT}({})", sql_literal(&text)),
                (true, false) => format!("{ROLE_OID}({})", sql_literal(&text)),
                (false, true) => sql_literal(&text),
                (false, false) => "0".to_string(),
            }
        } else if kind.starts_with("regoper") {
            use crate::core::rql::catalog_model;
            let with_arguments = kind == "regoperator";
            let oid = catalog_model::operator_oid(&text, with_arguments, user_type)?;
            if shown { sql_literal(&catalog_model::operator_name(oid, with_arguments)) } else { oid.to_string() }
        } else if kind == "regcollation" {
            collation_value(&text, !shown, runs)?.unwrap_or_else(|| {
                format!("{}({})", if shown { COLLATION_TEXT } else { COLLATION_OID }, sql_literal(&text))
            })
        } else if kind == "regdictionary" {
            let oid = dictionary_oid(&text)?;
            if shown { sql_literal(&crate::core::rql::catalog_model::dictionary_name(oid)) } else { oid.to_string() }
        } else if kind.starts_with("regproc") {
            // (An earlier pass writes `oid` as `bigint`.)
            let cast_on = next.strip_prefix("::").map(str::trim_start).is_some_and(|t| {
                ["oid", "int8", "bigint", "int4", "integer", "int"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(t, w))
            });
            let wants_oid = cast_on
                || compared_with_an_oid(sql, span_start, end)
                || compared_with_a_column(sql, span_start, end)
                || given_to_a_catalogue_function(sql, span_start);
            // No function, which is oid 0 and prints as `-`.
            let none = matches!(text.trim(), "-" | "0");
            let number = text.trim().parse::<i64>().ok().filter(|n| !none && *n >= 0);
            if number.is_some_and(|n| u32::try_from(n).is_err()) {
                return Err(("22003", format!("value \"{text}\" is out of range for type oid")));
            }
            // With its arguments there is one function of the name.
            if kind == "regprocedure" && !none && number.is_none() {
                // (`oprcode = 'int4eq(int4,int4)'::regprocedure`.)
                let wants_oid = wants_oid || compared_with_a_function(sql, span_start, end);
                use crate::core::rql::routine_names;
                let read = routine_names::signature(&text, user_type)?;
                let replacement = match routine_names::built_in_of(&read.name, &read.arguments) {
                    Some(oid) if wants_oid => oid.to_string(),
                    Some(_) => sql_literal(&read.printed()),
                    None if !user_function(&read.name) => return Err(routine_names::none(&text)),
                    None if !runs && wants_oid => "0".to_string(),
                    None if !runs => sql_literal(&read.printed()),
                    None => format!("{}({})", if wants_oid { ROUTINE_OID } else { ROUTINE_SIGNATURE }, sql_literal(&text)),
                };
                let whole = crate::core::sql_scan::whole_select_item(sql, span_start, end);
                let alias = if whole { format!(" AS {column}") } else { String::new() };
                edits.push((span_start, end, replacement + &alias));
                i = end;
                continue;
            }
            // (An argument list belongs to `regprocedure`.)
            if number.is_none() && text.contains('(') && !text.contains('"') {
                return Err(crate::core::rql::routine_names::none(&text));
            }
            let name = function_name(&text).unwrap_or_default();
            let built_in = crate::core::rql::routine_names::built_in(&name);
            if !none && number.is_none() && built_in.len() > 1 && !user_function(&name) {
                return Err(crate::core::rql::routine_names::several(&text));
            }
            if !none && number.is_none() && !pg_catalog_function(&name) && !user_function(&name) {
                return Err(("42883", format!("function \"{}\" does not exist", text.trim())));
            }
            if none {
                if wants_oid { "0".to_string() } else { "'-'".to_string() }
            } else if let Some(number) = number {
                match (wants_oid, runs) {
                    (true, _) => number.to_string(),
                    (false, true) => {
                        let shows = if kind == "regprocedure" { ROUTINE_SIGNATURE } else { ROUTINE_NAME };
                        format!("{shows}('{number}')")
                    }
                    (false, false) => format!("'{number}'"),
                }
            } else if wants_oid
                && let [(oid, _)] = built_in
                && !user_function(&name)
            {
                oid.to_string()
            } else if wants_oid && !cast_on && !user_function(&name) {
                // No row here holds the oid of such a function.
                "NULL".to_string()
            } else if wants_oid && runs {
                format!("{ROUTINE_OID}({})", sql_literal(&text))
            } else if wants_oid {
                "0".to_string()
            } else {
                sql_literal(&regclass_text(&name))
            }
        } else if no_type(&text) {
            if shown { "'-'" } else { "0" }.to_string()
        } else {
            let oid = type_oid(&text);
            // An enum or a domain: its own name, or the oid it is listed
            // under. `user_type` answers for every name the database has
            // had, so a dropped type still reads as one here.
            let named = user_type_name(&text).filter(|(name, _)| oid == 0 && user_type(name));
            // A name no type has: PostgreSQL's 42704. Left as written, it
            // was "cast to 'regtype' is not supported yet", naming the cast.
            if oid == 0 && named.is_none() {
                return Err(("42704", format!("type \"{}\" does not exist", text.trim())));
            }
            if let Some((name, array)) = named {
                if shown {
                    sql_literal(&regtype_text(&name, array))
                } else {
                    (crate::core::rql::user_types::oid_of(&name) + i64::from(array)).to_string()
                }
            } else if shown {
                // An oid no type has is shown as the number, as PostgreSQL
                // shows it.
                sql_literal(&crate::core::rql::catalog_model::format_type(oid, None).unwrap_or_else(|| oid.to_string()))
            } else {
                oid.to_string()
            }
        };
        // A whole select item keeps PostgreSQL's column name.
        let alias = if crate::core::sql_scan::whole_select_item(sql, span_start, end) {
            format!(" AS {column}")
        } else {
            String::new()
        };
        edits.push((span_start, end, format!("{replacement}{alias}")));
        i = end;
    }
    if edits.is_empty() {
        return Ok(None);
    }
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0;
    for (start, end, text) in edits {
        if start < copied {
            return Ok(None);
        }
        out.push_str(&sql[copied..start]);
        out.push_str(&text);
        copied = end;
    }
    out.push_str(&sql[copied..]);
    Ok(Some(out))
}

/// `sql` with each call [`rewrite_with_functions`] left for a name it could
/// not place written as its value; `None` when it has none, which is one
/// search of the text. A relation is any `pg_class` lists: a table, a view,
/// a sequence, an index. A session's own temporary table counts, though no
/// catalogue lists one.
pub(crate) async fn resolve(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
) -> Result<Option<String>, (&'static str, String)> {
    if memchr::memmem::find(sql.as_bytes(), b"__pg_reg_").is_none() {
        return Ok(None);
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let (mut copied, mut i) = (0usize, 0usize);
    // Read once for the statement.
    let mut indexes: Option<Vec<(String, String)>> = None;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if !bytes[i..].starts_with(b"__pg_reg_") || (i > 0 && is_identifier_byte(bytes[i - 1])) {
            i += 1;
            continue;
        }
        let word_end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
        let call = &sql[i..word_end];
        let argument = (bytes.get(word_end) == Some(&b'(')).then(|| matching_close(sql, word_end)).flatten();
        let Some((close, text)) = argument.and_then(|close| Some((close, joined_literals(&sql[word_end + 1..close])?))) else {
            i = word_end;
            continue;
        };
        // `'f(int)'::regprocedure` or `'f'::regproc::oid` of the database's own.
        let named = matches!(call, ROUTINE_OID | ROUTINE_OID_OR_NULL | ROUTINE_SIGNATURE_OR_NULL)
            || (call == ROUTINE_SIGNATURE && text.contains('('));
        let value = if named {
            use crate::core::rql::routine_names;
            let arguments = match text.contains('(') {
                true => Some(routine_names::signature(&text, &|_| true)?.arguments),
                false => None,
            };
            let name = function_name(&text).unwrap_or_default();
            let mut routines = Box::pin(crate::core::rql::functions::load(database, Some(&name), tx)).await.map_err(|e| ("XX000", e))?;
            if let Some(arguments) = &arguments {
                routines.retain(|r| routine_names::printed_types(&r.arg_types) == *arguments);
            }
            match routines.as_slice() {
                [r] if matches!(call, ROUTINE_SIGNATURE | ROUTINE_SIGNATURE_OR_NULL) => {
                    sql_literal(&format!("{}({})", regclass_text(&r.name), arguments.unwrap_or_default().join(",")))
                }
                [r] => crate::core::rql::catalog_model::routine_oid(&r.name, &r.arg_types).to_string(),
                _ if matches!(call, ROUTINE_OID_OR_NULL | ROUTINE_SIGNATURE_OR_NULL) => "NULL".to_string(),
                [] if pg_catalog_function(&name) && arguments.is_none() => {
                    return Err(("0A000", format!("the oid of the built-in function \"{name}\" is not known here")));
                }
                [] => return Err(routine_names::none(&text)),
                _ => return Err(routine_names::several(&text)),
            }
        } else if call == ROUTINE_NAME || call == ROUTINE_SIGNATURE {
            let number = text.trim().parse::<i64>().unwrap_or_default();
            let named = pg_catalog_function_of(number).is_some() || given_by_initdb(number);
            let routines = match named {
                true => Vec::new(),
                false => Box::pin(crate::core::rql::functions::load(database, None, tx)).await.map_err(|e| ("XX000", e))?,
            };
            let own = routines.iter().find(|r| crate::core::rql::catalog_model::routine_oid(&r.name, &r.arg_types) == number);
            match (pg_catalog_function_of(number), own) {
                (Some(name), _) if call == ROUTINE_NAME => sql_literal(name),
                (_, Some(own)) if call == ROUTINE_NAME => sql_literal(&regclass_text(&own.name)),
                (Some(_), _) if crate::core::rql::routine_names::signature_of(number).is_some() => {
                    sql_literal(crate::core::rql::routine_names::signature_of(number).unwrap_or_default())
                }
                (_, Some(own)) => {
                    let arguments = crate::core::rql::routine_names::printed_types(&own.arg_types);
                    sql_literal(&format!("{}({})", regclass_text(&own.name), arguments.join(",")))
                }
                (None, None) if !named => sql_literal(&number.to_string()),
                _ => return Err(("0A000", format!("the function with the oid {number} cannot be shown as a {}", if call == ROUTINE_NAME { "regproc" } else { "regprocedure" }))),
            }
        } else if matches!(call, ROLE_OID | ROLE_TEXT | ROLE_OID_OR_NULL | ROLE_TEXT_OR_NULL) {
            let as_oid = matches!(call, ROLE_OID | ROLE_OID_OR_NULL);
            let roles = Box::pin(crate::core::rql::catalog_model::role_oids(database)).await;
            let (name, number) = (split_name(text.trim()), text.trim().parse::<i64>().ok());
            let name = match (name.as_deref(), number) {
                (Some([name]), _) => name.clone(),
                _ => return Err(("42602", "invalid name syntax".to_string())),
            };
            let found = roles.iter().find(|(oid, role)| if let Some(n) = number { *oid == n } else { *role == name });
            match (found, number) {
                (Some((oid, _)), _) if as_oid => oid.to_string(),
                (Some((_, role)), _) => sql_literal(&regclass_text(role)),
                (None, Some(n)) if as_oid => n.to_string(),
                (None, Some(0)) => "'-'".to_string(),
                (None, Some(n)) => sql_literal(&n.to_string()),
                (None, None) if matches!(call, ROLE_OID_OR_NULL | ROLE_TEXT_OR_NULL) => "NULL".to_string(),
                (None, None) => return Err(("42704", format!("role \"{name}\" does not exist"))),
            }
        } else if matches!(call, COLLATION_OID | COLLATION_TEXT | COLLATION_OID_OR_NULL | COLLATION_TEXT_OR_NULL) {
            let as_oid = matches!(call, COLLATION_OID | COLLATION_OID_OR_NULL);
            let all = Box::pin(crate::core::rql::collations::load(database, None, tx)).await.map_err(|e| ("XX000", e))?;
            let number = text.trim().parse::<i64>().ok();
            let name = split_name(text.trim()).and_then(|mut parts| parts.pop()).unwrap_or_default();
            let of = |c: &crate::core::rql::collations::Collation| crate::core::rql::catalog_model::collation_oid(&c.name);
            match (all.iter().find(|c| if let Some(n) = number { of(c) == n } else { c.name == name }), number) {
                (Some(found), _) if as_oid => of(found).to_string(),
                (Some(found), _) => sql_literal(&regclass_text(&found.name)),
                (None, Some(n)) => sql_literal(&n.to_string()),
                (None, None) if matches!(call, COLLATION_OID_OR_NULL | COLLATION_TEXT_OR_NULL) => "NULL".to_string(),
                (None, None) => {
                    return Err(("42704", format!("collation \"{}\" for encoding \"UTF8\" does not exist", text.trim().replace('"', ""))));
                }
            }
        } else if call == TYPE_OID_OR_NULL || call == TYPE_TEXT_OR_NULL {
            match user_type_name(&text) {
                Some((name, array))
                    if database.schema_view(&name).is_some()
                        || database.names_a_view(&name)
                        || type_exists(database, &name, tx).await.map_err(|e| ("XX000", e))? =>
                {
                    if call == TYPE_OID_OR_NULL {
                        (crate::core::rql::user_types::oid_of(&name) + i64::from(array)).to_string()
                    } else {
                        sql_literal(&regtype_text(&name, array))
                    }
                }
                _ => "NULL".to_string(),
            }
        } else if call == TEXT_OF
            && let Ok(number) = text.parse::<i64>()
        {
            // The relation's name by its oid, or the number for one no
            // relation has.
            if number == 0 {
                "'-'".to_string()
            } else if let Some(name) = pg_catalog_relation_of(number) {
                sql_literal(name)
            } else if given_by_initdb(number) {
                return Err(("0A000", format!("the relation with the oid {number} is not known here")));
            } else {
                let tx = tx.unwrap_or(crate::core::mvcc::transaction::FROZEN_TX);
                let model = Box::pin(crate::core::rql::catalog_views::model_for(database, tx)).await.map_err(|e| ("XX000", e))?;
                sql_literal(&model.relation_name(number).map_or_else(|| number.to_string(), |name| regclass_text(&name)))
            }
        } else {
            // (`public.t` is no temporary table.)
            let qualified = split_name(text.trim()).is_some_and(|parts| parts.len() > 1);
            let own = if qualified { None } else { crate::core::rql::own_temporaries::all() };
            let found = match (relation_name(&text), temporary_name(&text)) {
                (Some(name), _) => match own.and_then(|own| temporary_oid(database, &own, &database.stored_name_of(&crate::core::sql_scan::shown_spaces(&name)))) {
                    Some(oid) => Some((oid, name)),
                    None => relation_oid(database, &name, tx, &mut indexes).await.map(|oid| (oid, name)),
                },
                (None, Some(name)) => {
                    let own = crate::core::rql::own_temporaries::all();
                    let stored = database.stored_name_of(&crate::core::sql_scan::shown_spaces(&name));
                    own.and_then(|own| temporary_oid(database, &own, &stored)).map(|oid| (oid, name))
                }
                (None, None) => None,
            };
            match (call, found) {
                (OID_OF | OID_OR_NULL, Some((oid, _))) => oid.to_string(),
                // (With its schema where a temporary one is before it.)
                (TEXT_OF | TEXT_OR_NULL, Some((_, name))) if qualified && temporary_name(&text).is_none() && crate::core::rql::own_temporaries::holds(&name) => {
                    sql_literal(&format!("public.{}", regclass_text(&name)))
                }
                (TEXT_OF | TEXT_OR_NULL, Some((_, name))) => sql_literal(&regclass_text(&name)),
                (OID_OR_NULL | TEXT_OR_NULL, None) => "NULL".to_string(),
                _ => return Err(("42P01", format!("relation \"{}\" does not exist", text.trim().replace('"', "")))),
            }
        };
        out.push_str(&sql[copied..i]);
        out.push_str(&value);
        copied = close + 1;
        i = close + 1;
    }
    if copied == 0 {
        return Ok(None);
    }
    out.push_str(&sql[copied..]);
    Ok(Some(out))
}

/// The refusal of the type `written` for a routine, one that does not exist;
/// `None` for any other, and for a spelling that is no name alone.
/// `returned` for its result, which PostgreSQL names in quotes.
pub(crate) async fn no_type_of_a_routine(
    database: &Arc<Database>,
    written: &str,
    returned: bool,
    tx: Option<TxId>,
) -> Result<Option<(&'static str, String)>, String> {
    use crate::core::rql::{catalog_model, expr, overloads, own_temporaries};
    let element = written.split('[').next().unwrap_or(written).trim_end();
    let plain = |part: &str| match part.strip_prefix('"').and_then(|p| p.strip_suffix('"')) {
        Some(inner) => (!inner.contains('"')).then(|| inner.to_string()),
        None => (!part.is_empty() && part.bytes().all(|b| b == b'_' || b == b'$' || b.is_ascii_alphanumeric() || !b.is_ascii())).then(|| part.to_string()),
    };
    let (schema, name) = match element.split_once('.') {
        Some((schema, name)) => (plain(schema), plain(name)),
        None => (None, plain(element)),
    };
    let Some(name) = name.filter(|_| schema.is_some() || !element.contains('.')) else { return Ok(None) };
    let built_in = type_oid(element) != 0
        || type_oid(&name) != 0
        || expr::cast_target(element).is_some()
        || overloads::is_polymorphic(&name)
        || ["record", "void", "trigger", "event_trigger", "internal", "citext"].contains(&name.as_str());
    let known = built_in
        || names_a_type(database, &name)
        || database.is_partitioned(&name)
        || catalog_model::catalogue_relation_oid(&name).is_some()
        || own_temporaries::all().is_some_and(|own| own.iter().any(|(own, _)| *own == name));
    if known || type_exists(database, &name, tx).await? {
        return Ok(None);
    }
    if let Some(schema) = schema.as_deref().filter(|s| !["public", "pg_catalog", "information_schema", "pg_temp"].contains(s)) {
        return Ok(Some(("3F000", format!("schema \"{schema}\" does not exist"))));
    }
    let schema = schema.map(|s| s + ".").unwrap_or_default();
    let array = if written.contains('[') { "[]" } else { "" };
    let quote = if returned { "\"" } else { "" };
    Ok(Some(("42704", format!("type {quote}{schema}{name}{array}{quote} does not exist"))))
}

/// Whether `tx` sees an enum or a domain called `name`.
async fn type_exists(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<bool, String> {
    let names = [name.to_string()];
    Ok(!Box::pin(crate::core::rql::user_types::load(database, Some(&names), tx)).await?.is_empty()
        || !Box::pin(crate::core::rql::domains::load(database, Some(&names), tx)).await?.is_empty())
}

/// The oid `pg_class` lists `name`, no temporary table of the session's,
/// under; `None` for a name no relation has.
async fn relation_oid(
    database: &Arc<Database>,
    name: &str,
    tx: Option<TxId>,
    indexes: &mut Option<Vec<(String, String)>>,
) -> Option<i64> {
    use crate::core::rql::{catalog_model, catalog_views, own_temporaries, sequence_catalog, views};
    if name.is_empty() {
        return None;
    }
    let stored = database.stored_name_of(&crate::core::sql_scan::shown_spaces(name));
    let name = stored.as_str();
    let own = own_temporaries::all();
    let named = database.schema_view(name).is_some()
        || database.is_partitioned(name)
        || matches!(Box::pin(views::lookup(database, name, tx)).await, Ok(Some(_)))
        || database.declared_partitions.contains(name)
        || catalog_views::is_catalog_view(&format!("information_schema.{name}"))
        || Box::pin(sequence_catalog::exists(database, name, tx)).await;
    if named {
        return Some(catalog_model::regclass_oid(name));
    }
    if indexes.is_none() {
        *indexes = Some(Box::pin(catalog_model::table_index_names(database, tx)).await);
    }
    if let Some((table, index)) = indexes.iter().flatten().find(|(_, index)| index == name) {
        return Some(catalog_model::index_oid(table, index));
    }
    // `__cte_tmp_<session>_<name>` (`pgwire::temp_tables`), any session's
    // where nothing says which one asks: a statement only described.
    if own.is_some() {
        return None;
    }
    let own = format!("_{name}");
    let temporary = database.relation_names().iter().any(|n| n.starts_with("__cte_tmp_") && n.ends_with(&own));
    (temporary || database.views.temporary.any_called(name)).then(|| catalog_model::oid_of(name))
}

/// The oid of the session's temporary table `name`, or of an index of one, as
/// the catalogues list it to the session: its real name's, which is what a
/// result's columns name their table by.
fn temporary_oid(database: &Database, own: &[(String, String)], name: &str) -> Option<i64> {
    use crate::core::rql::{catalog_model, own_temporaries, sequence_catalog};
    let there = |real: &str| {
        database.has_table(real) || database.views.temporary.holds(real) || sequence_catalog::temporary_def(database, real).is_some()
    };
    if let Some((_, real)) = own.iter().find(|(n, real)| n == name && there(real)) {
        return Some(catalog_model::oid_of(real));
    }
    own.iter().find_map(|(n, real)| {
        let counters = crate::core::rql::sequence_catalog::temporary_counters(database, real);
        if let Some((counter, _)) = counters.iter().find(|(c, _)| crate::core::rql::temp_views::shown_name(c) == Some(name)) {
            return Some(catalog_model::oid_of(counter));
        }
        let (_, indexes, _) = catalog_model::table_parts(database, real)?;
        indexes.iter().find(|i| own_temporaries::as_written(&i.name, n, real) == name).map(|i| i.oid)
    })
}

/// The name in `pg_temp.name`, the session's own temporary schema.
fn temporary_name(text: &str) -> Option<String> {
    match split_name(text.trim())?.as_slice() {
        [schema, name] if schema == "pg_temp" || schema == crate::core::rql::own_temporaries::SCHEMA => Some(name.clone()),
        _ => None,
    }
}

/// `pg_partition_tree('t'::regclass)` in a FROM list, as the rows it
/// answers here: a table's partitions are not relations of their own in this
/// engine, so every table, partitioned or not, is its own one leaf, which is
/// what PostgreSQL answers for a table with no partitions. `relid` is the
/// relation's oid, as a comparison with `pg_class.oid` needs it.
///
/// Before [`rewrite`], which would make the argument an oid and lose the
/// name: a relation that does not exist is 42P01, as the cast's failure is.
/// An argument that is no literal is left as written.
pub(crate) fn partition_tree(
    sql: &str,
    relation_exists: &dyn Fn(&str) -> bool,
) -> Result<Option<String>, (&'static str, String)> {
    const NAME: &[u8] = b"pg_partition_tree";
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, NAME) {
        return Ok(None);
    }
    // What may follow a FROM item that is no alias for it.
    const NOT_AN_ALIAS: &[&str] = &[
        "WHERE", "ON", "JOIN", "LEFT", "RIGHT", "INNER", "CROSS", "FULL", "NATURAL", "GROUP", "ORDER", "LIMIT", "OFFSET",
        "UNION", "INTERSECT", "EXCEPT", "HAVING", "WINDOW", "FETCH", "FOR", "USING", "LOOP", "RETURNING",
    ];
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 64);
    let (mut copied, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let at_word = (i == 0 || !(is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'.'))
            && bytes.len() >= i + NAME.len()
            && bytes[i..i + NAME.len()].eq_ignore_ascii_case(NAME);
        if !at_word {
            i += 1;
            continue;
        }
        let open = i + NAME.len() + (sql[i + NAME.len()..].len() - sql[i + NAME.len()..].trim_start().len());
        let Some(close) = (bytes.get(open) == Some(&b'(')).then(|| matching_close(sql, open)).flatten() else {
            i += NAME.len();
            continue;
        };
        // `'name'`, `'name'::regclass`, `CAST('name' AS regclass)`, or an oid.
        let argument = sql[open + 1..close].trim();
        let argument = argument
            .strip_prefix("CAST(")
            .or_else(|| argument.strip_prefix("cast("))
            .and_then(|inner| inner.strip_suffix(')'))
            .map(|inner| inner.rsplit_once(" AS ").or_else(|| inner.rsplit_once(" as ")).map_or(inner, |(v, _)| v).trim())
            .unwrap_or(argument);
        let oid = if let Ok(oid) = argument.parse::<i64>() {
            oid
        } else if argument.starts_with('\'') {
            let end = quoted_end(argument.as_bytes(), 0, b'\'');
            let rest = argument[end..].trim();
            if !(rest.is_empty() || rest.eq_ignore_ascii_case("::regclass")) {
                i = close + 1;
                continue;
            }
            let text = argument[1..end - 1].replace("''", "'");
            let name = relation_name(&text).filter(|name| relation_exists(name));
            let Some(name) = name else {
                return Err(("42P01", format!("relation \"{text}\" does not exist")));
            };
            crate::core::rql::catalog_model::regclass_oid(&name)
        } else {
            i = close + 1;
            continue;
        };
        let after = sql[close + 1..].trim_start();
        let word: String = after.bytes().take_while(|b| is_identifier_byte(*b)).map(|b| b as char).collect();
        let aliased = !word.is_empty() && !NOT_AN_ALIAS.iter().any(|k| word.eq_ignore_ascii_case(k));
        out.push_str(&sql[copied..i]);
        out.push_str(&format!(
            "(SELECT {oid} AS relid, CAST(NULL AS integer) AS parentrelid, TRUE AS isleaf, 0 AS level){}",
            if aliased { "" } else { " AS pg_partition_tree" }
        ));
        copied = close + 1;
        i = close + 1;
    }
    if copied == 0 {
        return Ok(None);
    }
    out.push_str(&sql[copied..]);
    Ok(Some(out))
}

/// Whether the value at `start..end` is compared with a number or with a
/// value cast to `regtype`, which is an oid there.
fn beside_a_regtype(sql: &str, start: usize, end: usize) -> bool {
    let operator = |text: &str| ["=", "<>", "!="].into_iter().find(|op| text.starts_with(*op)).map(str::len);
    if let Some(at) = operator(sql[end..].trim_start()) {
        let right = sql[end..].trim_start()[at..].trim_start();
        let literal = right.bytes().next().filter(|b| *b == b'\'').map(|_| quoted_end(right.as_bytes(), 0, b'\''));
        let cast = literal.and_then(|to| right.get(to..)).and_then(|rest| rest.trim_start().strip_prefix("::"));
        return right.starts_with(|c: char| c.is_ascii_digit())
            || cast.is_some_and(|rest| crate::core::sql_scan::starts_with_keyword(rest.trim_start(), "regtype"));
    }
    let before = sql[..start].trim_end();
    let Some(left) = before.strip_suffix('=').or_else(|| before.strip_suffix("<>")) else { return false };
    let left = left.trim_end().trim_end_matches('!').trim_end().to_ascii_lowercase();
    let word = left.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
    left[word..].bytes().next().is_some_and(|b| b.is_ascii_digit()) || (&left[word..] == "regtype" && left[..word].ends_with("::"))
}

/// Whether the value at `start..end` is compared with a `pg_typeof(…)`
/// call: `pg_typeof(x) = <value>`, `<value> <> pg_typeof(x)`, or an item of
/// `pg_typeof(x) [NOT] IN (…, <value>, …)`.
fn compared_with_pg_typeof(sql: &str, start: usize, end: usize) -> bool {
    const OPERATORS: [&str; 3] = ["<>", "!=", "="];
    // The text before `text`'s closing parenthesis, when `text` ends in a
    // call of `pg_typeof`.
    let ends_in_the_call = |text: &str| -> bool {
        let text = text.trim_end();
        if !text.ends_with(')') {
            return false;
        }
        let mut depth = 0usize;
        for (at, byte) in text.bytes().enumerate().rev() {
            match byte {
                b')' => depth += 1,
                b'(' => {
                    depth -= 1;
                    if depth == 0 {
                        let name = text[..at].trim_end();
                        let word = name.len() - name.bytes().rev().take_while(|b| is_identifier_byte(*b)).count();
                        return name[word..].eq_ignore_ascii_case("pg_typeof");
                    }
                }
                _ => {}
            }
        }
        false
    };
    let before = sql[..start].trim_end();
    if OPERATORS.iter().any(|op| before.strip_suffix(op).is_some_and(ends_in_the_call)) {
        return true;
    }
    let after = sql[end..].trim_start();
    if OPERATORS.iter().any(|op| {
        after.strip_prefix(op).is_some_and(|rest| {
            let rest = rest.trim_start();
            // By bytes: `rest` may open with a character wider than one.
            rest.as_bytes().get(..9).is_some_and(|word| word.eq_ignore_ascii_case(b"pg_typeof"))
                && rest[9..].trim_start().starts_with('(')
        })
    }) {
        return true;
    }
    // An item of an `IN` list: the list's opening parenthesis, then `IN`.
    let mut depth = 0usize;
    for (at, byte) in before.bytes().enumerate().rev() {
        match byte {
            b')' => depth += 1,
            b'(' if depth > 0 => depth -= 1,
            b'(' => {
                let head = before[..at].trim_end();
                let Some(head) = strip_word(head, "IN") else {
                    return false;
                };
                return ends_in_the_call(strip_word(head, "NOT").unwrap_or(head));
            }
            _ => {}
        }
    }
    false
}

/// `text` without the keyword `word` it ends in.
fn strip_word<'a>(text: &'a str, word: &str) -> Option<&'a str> {
    let text = text.trim_end();
    let at = text.len().checked_sub(word.len())?;
    (text.is_char_boundary(at)
        && text[at..].eq_ignore_ascii_case(word)
        && !text[..at].bytes().last().is_some_and(is_identifier_byte))
    .then(|| text[..at].trim_end())
}

/// `CAST('x' AS regclass)` around the literal at `lit_start..lit_end`: the
/// type, where the call ends, and where it begins.
fn cast_call(sql: &str, lit_start: usize, lit_end: usize) -> Option<(String, usize, usize)> {
    let before = sql[..lit_start].trim_end();
    let open = before.len().checked_sub(1)?;
    if !before.ends_with('(') {
        return None;
    }
    let word_end = sql[..open].trim_end().len();
    let word_start = word_end.checked_sub(4)?;
    if !sql.as_bytes()[word_start..word_end].eq_ignore_ascii_case(b"CAST") || (word_start > 0 && is_identifier_byte(sql.as_bytes()[word_start - 1])) {
        return None;
    }
    let close = matching_close(sql, open)?;
    let rest = sql[lit_end..close].trim();
    let ty = rest.strip_prefix("AS ").or_else(|| rest.strip_prefix("as "))?.trim();
    if !ty.bytes().all(is_identifier_byte) {
        return None;
    }
    Some((ty.to_ascii_lowercase(), close + 1, word_start))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_number_a_modifier_and_an_enum_are_read_and_an_unknown_name_refused() {
        assert_eq!(r("SELECT 23::regtype").as_deref(), Some("SELECT 'integer' AS regtype"));
        assert_eq!(r("SELECT 1082::regtype::text, 16 :: regtype::oid").as_deref(), Some("SELECT 'date' AS text, 16 AS oid"));
        assert_eq!(r("SELECT CAST(20 AS regtype)").as_deref(), Some("SELECT 'bigint' AS regtype"));
        assert_eq!(r("SELECT 'numeric(10,2)'::regtype").as_deref(), Some("SELECT 'numeric' AS regtype"));
        assert_eq!(
            r("SELECT 'timestamp(3) with time zone'::regtype").as_deref(),
            Some("SELECT 'timestamp with time zone' AS regtype")
        );
        // An oid no type has is shown as the number.
        assert_eq!(r("SELECT 99999::regtype").as_deref(), Some("SELECT '99999' AS regtype"));
        // No type: `-`, but not by a spelling PostgreSQL does not read.
        assert_eq!(r("SELECT '-'::regtype, '00'::regtype::oid").as_deref(), Some("SELECT '-' AS regtype, 0 AS oid"));
        for text in ["+0", "-0", " 0 ", " - "] {
            let sql = format!("SELECT '{text}'::regtype");
            assert!(rewrite(&sql, &|_| false, &|_| false).is_err(), "{sql}");
        }
        // An enum: its name shown, its own oid compared.
        assert_eq!(r("SELECT 'mood'::regtype").as_deref(), Some("SELECT 'mood' AS regtype"));
        let oid = crate::core::rql::user_types::oid_of("mood");
        assert_eq!(r("SELECT 1 WHERE t = 'public.mood'::regtype").as_deref(), Some(format!("SELECT 1 WHERE t = {oid}").as_str()));
        // Numbers that are not cast to one of the two are left alone.
        assert_eq!(r("SELECT 23::int, 1.5::regtype, '23::regtype' FROM regs"), None);
        // A column's cast is the type's name, under the column's own name.
        assert_eq!(
            r("SELECT x1::regtype, t.\"Ty\"::regtype::text, y::regtype::oid FROM regs t WHERE y::regtype = 'integer'").as_deref(),
            Some("SELECT __regtype_name(x1) AS x1, __regtype_name(t.\"Ty\")::text, y AS y FROM regs t WHERE y = 'integer'")
        );
        // Compared with a type, both sides are the oid.
        assert_eq!(
            r("SELECT 1 FROM regs WHERE y::regtype = 'integer'::regtype AND 'text'::regtype <> x1::regtype AND y::regtype IN (23, 25)").as_deref(),
            Some("SELECT 1 FROM regs WHERE y = 23 AND 25 <> x1 AND y IN (23, 25)")
        );
        assert_eq!(r("SELECT y::regtype::bigint FROM regs").as_deref(), Some("SELECT y::bigint FROM regs"));
        // Sorted, a regtype is its oid: as a key, by position, by alias, in
        // a window and in an aggregate; the name where it is shown.
        assert_eq!(
            r("SELECT id, y::regtype FROM regs ORDER BY y::regtype DESC NULLS LAST, id LIMIT 2").as_deref(),
            Some("SELECT id, __regtype_name(y) AS y FROM regs ORDER BY y + 0 DESC NULLS LAST, id LIMIT 2")
        );
        assert_eq!(
            r("SELECT t.y::regtype AS n, id FROM regs t ORDER BY 1 DESC, 2").as_deref(),
            Some("SELECT __regtype_name(t.y) AS n, id FROM regs t ORDER BY t.y + 0 DESC, 2")
        );
        assert_eq!(
            r("SELECT y::regtype AS n FROM regs ORDER BY N").as_deref(),
            Some("SELECT __regtype_name(y) AS n FROM regs ORDER BY y + 0")
        );
        assert_eq!(
            r("SELECT rank() OVER (PARTITION BY g ORDER BY y::regtype), array_agg(id ORDER BY y::regtype) FROM regs").as_deref(),
            Some("SELECT rank() OVER (PARTITION BY g ORDER BY y), array_agg(id ORDER BY y) FROM regs")
        );
        assert_eq!(
            r("SELECT 1 FROM regs WHERE y::regtype < 'text'::regtype AND 'bool'::regtype <= y::regtype").as_deref(),
            Some("SELECT 1 FROM regs WHERE y < 25 AND 16 <= y")
        );
        // By its name where that is asked for, and other keys untouched.
        assert_eq!(
            r("SELECT y::regtype::text AS n, id FROM regs ORDER BY 1, id").as_deref(),
            Some("SELECT __regtype_name(y)::text AS n, id FROM regs ORDER BY 1, id")
        );
        assert_eq!(
            r("SELECT id, y::regtype FROM regs ORDER BY 1 LIMIT 3").as_deref(),
            Some("SELECT id, __regtype_name(y) AS y FROM regs ORDER BY 1 LIMIT 3")
        );
        // Grouped, or a set operation: over a query that carries the oids.
        for sql in [
            "SELECT y::regtype, count(*) FROM regs GROUP BY y::regtype ORDER BY 1",
            "SELECT y::regtype AS n, count(*) FROM regs GROUP BY 1 ORDER BY n",
            "SELECT y::regtype, count(*) FROM regs GROUP BY y::regtype ORDER BY y::regtype",
            "SELECT y::regtype FROM regs UNION SELECT x1::regtype FROM regs ORDER BY 1",
            "SELECT DISTINCT y::regtype FROM regs ORDER BY 1",
            "SELECT DISTINCT y::regtype AS n FROM regs ORDER BY y::regtype",
        ] {
            let written = r(sql).unwrap_or_default();
            assert!(written.starts_with("SELECT __regtype_name(__s.__k1) AS ") && written.contains(" ORDER BY __s.__k1"), "{sql}: {written}");
        }
        // Refused rather than sorted by the name.
        let on = rewrite("SELECT DISTINCT ON (y) y::regtype FROM regs ORDER BY y::regtype", &|_| true, &|_| false);
        assert_eq!(on.map_err(|(code, _)| code), Err("0A000"));
        // A grouped query sorted by something else is not.
        assert!(rewrite("SELECT y::regtype, count(*) FROM regs GROUP BY y::regtype ORDER BY 2", &|_| true, &|_| false).is_ok());
        // Characters wider than a byte around the cast.
        assert_eq!(
            r("SELECT 'é', y::regtype AS \"ü\" FROM regs WHERE n = 'ß€' AND 7::regtype = 7").as_deref(),
            Some("SELECT 'é', __regtype_name(y) AS \"ü\" FROM regs WHERE n = 'ß€' AND 7 = 7")
        );
        // A name in another script is a name.
        assert_eq!(
            r("SELECT é::regtype::text, ünï::regtype FROM regs").as_deref(),
            Some("SELECT __regtype_name(é)::text, __regtype_name(ünï) AS ünï FROM regs")
        );
        // An expression, a call, an earlier cast, a quoted name: each is
        // an operand, named as PostgreSQL names a cast column.
        assert_eq!(
            r("SELECT (a + 1)::regtype, f(a)::regtype, \"my ty\"::regtype, t.\"A b\"::regtype FROM regs t").as_deref(),
            Some(
                "SELECT __regtype_name((a + 1)) AS regtype, __regtype_name(f(a)) AS f, __regtype_name(\"my ty\") AS \"my ty\", \
                 __regtype_name(t.\"A b\") AS \"A b\" FROM regs t"
            )
        );
        assert_eq!(
            r("SELECT a::int::regtype, x::numeric(10,0)::int::regtype::text, CAST(a AS int)::regtype, COALESCE(a, 23)::regtype AS n FROM regs").as_deref(),
            Some(
                "SELECT __regtype_name(a::int) AS a, __regtype_name(x::numeric(10,0)::int)::text, __regtype_name(CAST(a AS int)) AS a, \
                 __regtype_name(COALESCE(a, 23)) AS n FROM regs"
            )
        );
        assert_eq!(
            r("SELECT (a + 1)::regtype AS n FROM regs WHERE (a + 1)::regtype = 'integer'::regtype ORDER BY n DESC, f(a)::regtype").as_deref(),
            Some("SELECT __regtype_name((a + 1)) AS n FROM regs WHERE (a + 1) = 23 ORDER BY (a + 1) DESC, f(a)")
        );
        // Not an operand: an operator before the cast, a number.
        assert_eq!(r("SELECT 1 FROM regs WHERE a + ::regtype IS NULL"), None);
        let refused = rewrite("SELECT 'nosuchtype'::regtype", &|_| true, &|_| false);
        assert_eq!(refused, Err(("42704", "type \"nosuchtype\" does not exist".to_string())));
    }

    fn r(sql: &str) -> Option<String> {
        rewrite(sql, &|name| name == "items" || name == "Items", &|name| name == "mood").unwrap()
    }

    #[test]
    fn an_array_of_names_is_one_of_oids_or_of_text() {
        let items = crate::core::rql::catalog_model::regclass_oid("items");
        assert_eq!(r("SELECT '{items, Items}'::regclass[]").as_deref(), Some("SELECT ARRAY['items', 'items'] AS regclass"));
        assert_eq!(r("SELECT ('{23,NULL}'::regtype[])[1]").as_deref(), Some("SELECT (ARRAY['integer', NULL])[1]"));
        assert_eq!(r("SELECT '{23}'::bigint[]::regtype[]").as_deref(), Some("SELECT ARRAY['integer'] AS regtype"));
        assert_eq!(r("SELECT ARRAY['items'::regclass, 'items'::regclass, 'items'::regclass], 1").as_deref(), Some("SELECT ARRAY['items', 'items', 'items'], 1"));
        assert_eq!(r("SELECT CAST('{}' AS regclass[])").as_deref(), Some("SELECT ARRAY[]::text[] AS regclass"));
        let read = format!("SELECT 1 FROM c WHERE oid IN (SELECT {items} AS regclass FROM t)");
        assert_eq!(r("SELECT 1 FROM c WHERE oid IN (SELECT 'items'::regclass FROM t)").as_deref(), Some(read.as_str()));
        // Under a name, as `item_names` writes one; a subquery's is an oid.
        assert_eq!(r("SELECT '{items}'::regclass[] AS \"regclass\", 'items'::regclass AS c").as_deref(), Some("SELECT ARRAY['items'] AS \"regclass\", 'items' AS c"));
        let read = format!("SELECT 1 FROM (SELECT {items} AS c) s WHERE c = {items}");
        assert_eq!(r("SELECT 1 FROM (SELECT 'items'::regclass AS c) s WHERE c = 'items'::regclass").as_deref(), Some(read.as_str()));
        assert_eq!(r("SELECT ARRAY['items'::regclass]::oid[]"), Some(format!("SELECT ARRAY[{items}]")));
        assert_eq!(r("SELECT ARRAY['items'::regclass]::text[]").as_deref(), Some("SELECT ARRAY['items']::text[]"));
        let compared = format!("SELECT 1 FROM c WHERE oid = ANY (ARRAY[{items}])");
        assert_eq!(r("SELECT 1 FROM c WHERE oid = ANY ('{items}'::regclass[])").as_deref(), Some(compared.as_str()));
        assert_eq!(r("SELECT 1 FROM c WHERE oid = ANY (ARRAY['items']::regclass[])").as_deref(), Some(compared.as_str()));
        assert_eq!(r("SELECT '{public}'::regnamespace[]::bigint[]").as_deref(), Some("SELECT ARRAY[2200] AS oid"));
        assert_eq!(
            r("SELECT pg_typeof(a) = ANY ('{int4}'::regtype[]) FROM t").as_deref(),
            Some("SELECT pg_typeof(a) = ANY (ARRAY['integer']) FROM t")
        );
        let refused = |sql: &str| rewrite(sql, &|_| true, &|_| false).unwrap_err().0;
        assert_eq!(refused("SELECT * FROM unnest('{items}'::regclass[])"), "0A000");
        assert_eq!(r("SELECT x::regtype[], array_to_string(x::regtype[], ',') FROM p").as_deref(), Some("SELECT __regtype_names(x) AS x, array_to_string(__regtype_names(x), ',') FROM p"));
        assert_eq!((refused("SELECT x::regclass[] FROM p"), refused("SELECT 1 FROM p WHERE 23 = ANY (x::regtype[])")), ("0A000", "0A000"));
        // An element, as `named_types` writes it.
        assert_eq!(
            r("SELECT __regclass_name(('{items}'::regclass[])[1]) AS \"regclass\"").as_deref(),
            Some("SELECT __regclass_name((ARRAY['items'])[1]) AS \"regclass\"")
        );
        assert_eq!(refused("SELECT '{nosuch}'::regtype[]"), "42704");
        assert_eq!(refused("SELECT 'nosuch'::regnamespace"), "3F000");
        assert_eq!(r("SELECT regs[1], ARRAY[a] FROM t"), None);
    }

    #[test]
    fn operators_collations_and_dictionaries_are_named() {
        assert_eq!(
            r("SELECT '||/'::regoper, '=(int4,int4)'::regoperator, 96::regoper, 96::regoperator::oid, 0::regoper").as_deref(),
            Some("SELECT '||/' AS regoper, '=(integer,integer)' AS regoperator, 'pg_catalog.=' AS regoper, 96 AS oid, '0' AS regoper")
        );
        assert_eq!(
            r("SELECT '\"C\"'::regcollation, 100::regcollation, 'simple'::regdictionary, o::regoperator FROM t WHERE c = 'default'::regcollation").as_deref(),
            Some("SELECT '\"C\"' AS regcollation, '\"default\"' AS regcollation, 'simple' AS regdictionary, __regoperator_name(o) AS o FROM t WHERE c = 100")
        );
        let f = |sql: &str| rewrite_with_functions(sql, &|_| false, &|_| false, &|_| false);
        assert_eq!(f("SELECT 'mine'::regcollation").unwrap().as_deref(), Some("SELECT __pg_reg_collation_text('mine') AS regcollation"));
        assert_eq!(f("SELECT to_regoper('='), to_regoperator('=(int,int)')").unwrap().as_deref(), Some("SELECT NULL AS to_regoper, '=(integer,integer)' AS to_regoperator"));
        for (sql, code) in [("SELECT '='::regoper", "42725"), ("SELECT '!!!'::regoper", "42883"), ("SELECT 'x'::regdictionary", "42704")] {
            assert_eq!(f(sql).map_err(|(code, _)| code), Err(code), "{sql}");
        }
        // A function's column keeps its cast on, and is compared by its oid.
        assert_eq!(r("SELECT typinput::regproc::oid FROM pg_type").as_deref(), Some("SELECT typinput::oid FROM pg_type"));
        let oid = f("SELECT 1 FROM pg_operator WHERE oprcode = 'int4eq(int4,int4)'::regprocedure").unwrap();
        assert_eq!(oid.as_deref(), Some("SELECT 1 FROM pg_operator WHERE oprcode = 65"));
    }

    #[test]
    fn to_regproc_is_the_name_or_null() {
        let oid = rewrite_with_functions("SELECT pg_get_functiondef('now'::regproc)", &|_| false, &|_| false, &|_| false).unwrap().unwrap();
        assert!(oid.trim_end_matches(')').ends_with(|c: char| c.is_ascii_digit()), "{oid}");
        let f = |sql: &str| rewrite_with_functions(sql, &|_| false, &|_| false, &|n| n == "my_fn").unwrap();
        assert_eq!(
            f("SELECT to_regproc('pg_catalog.aurora_version') IS NOT NULL").as_deref(),
            Some("SELECT NULL IS NOT NULL")
        );
        assert_eq!(f("SELECT to_regproc('pg_catalog.now')").as_deref(), Some("SELECT 'now' AS to_regproc"));
        assert_eq!(f("SELECT to_regprocedure('now()'), TO_REGPROC('my_fn')").as_deref(), Some("SELECT 'now()' AS to_regprocedure, 'my_fn' AS to_regproc"));
        assert_eq!(
            f("SELECT to_regproc('now')::oid, to_regproc('abs'), to_regprocedure('abs(int)'), to_regprocedure('abs')").as_deref(),
            Some("SELECT 1299 AS to_regproc, NULL AS to_regproc, 'abs(integer)' AS to_regprocedure, NULL AS to_regprocedure")
        );
        assert_eq!(
            f("SELECT to_regnamespace('public'), to_regnamespace('x'), 1 WHERE oid = to_regrole('r')").as_deref(),
            Some("SELECT 'public' AS to_regnamespace, NULL AS to_regnamespace, 1 WHERE oid = __pg_reg_role_oid_or_null('r')")
        );
        assert_eq!(f("SELECT to_regproc('other.now')").as_deref(), Some("SELECT NULL AS to_regproc"));
    }

    #[test]
    fn a_shown_cast_is_the_name_a_compared_one_the_oid() {
        let oid = crate::core::rql::catalog_model::oid_of("items");
        assert_eq!(r("SELECT 'items'::regclass").as_deref(), Some("SELECT 'items' AS regclass"));
        assert_eq!(r("SELECT 'public.ITEMS'::regclass::text, 1").as_deref(), Some("SELECT 'items' AS text, 1"));
        assert_eq!(r("SELECT '\"Items\"'::regclass").as_deref(), Some("SELECT '\"Items\"' AS regclass"));
        assert_eq!(r("SELECT 'items'::regclass::oid").as_deref(), Some(format!("SELECT {oid} AS oid").as_str()));
        assert_eq!(
            r("SELECT 1 FROM t WHERE rel = 'items'::regclass").as_deref(),
            Some(format!("SELECT 1 FROM t WHERE rel = {oid}").as_str())
        );
        assert_eq!(r("SELECT CAST('items' AS regclass)").as_deref(), Some("SELECT 'items' AS regclass"));
        assert_eq!(r("SELECT 'int4'::regtype, 'integer'::regtype::oid").as_deref(), Some("SELECT 'integer' AS regtype, 23 AS oid"));
    }

    #[test]
    fn to_regclass_beside_a_wide_character_does_not_panic() {
        // The argument is not a literal, so the call is left as written.
        for sql in ["SELECT to_regclass(😀't')", "SELECT to_regclass('t'😀)", "SELECT to_regclass(Δ't')", "SELECT to_regclass('t'Δ::text)", "SELECT to_regclass('t' || 😀)", "SELECT to_regclass('t'::te😀)"] {
            let _ = rewrite(sql, &|n| n == "t", &|_| false);
        }
        // A 2-, 3- and 4-byte character at every position of statements
        // that wake each branch of the pass.
        for base in [
            "SELECT ARRAY(SELECT a FROM t), 't'::regclass, to_regclass('t')",
            "SELECT to_regclass(('public.' || 'it' || 'ems')::text), 'items'::regclass::oid, CAST('int4' AS regtype)::text",
            "SELECT pg_typeof(x) = 'date'::regtype, 'public.items'::regclass::name FROM items WHERE c = 'a'::regclass",
        ] {
            for at in (0..=base.len()).filter(|&i| base.is_char_boundary(i)) {
                for ch in ["Δ", "€", "😀"] {
                    // An error is an answer (an unknown type, say); only a
                    // panic fails this.
                    let _ = rewrite(&format!("{}{}{}", &base[..at], ch, &base[at..]), &|n| n == "items", &|_| false);
                }
            }
        }
        assert_eq!(super::joined_literals("😀't'"), None);
        assert_eq!(super::joined_literals("'t'😀"), None);
    }

    #[test]
    fn to_regclass_is_the_name_or_null() {
        assert_eq!(r("SELECT to_regclass('items'), to_regclass('nosuch')").as_deref(), Some("SELECT 'items' AS to_regclass, NULL AS to_regclass"));
        // A name put together from literals, as a PL/pgSQL block sends it.
        assert_eq!(r("SELECT to_regclass('public.' || 'items') IS NOT NULL").as_deref(), Some("SELECT 'items' IS NOT NULL"));
        assert_eq!(r("SELECT to_regclass(('public.' || 'no' || 'such')::text)").as_deref(), Some("SELECT NULL AS to_regclass"));
        assert_eq!(r("SELECT to_regclass('pub' || 'lic.it''ems')").as_deref(), Some("SELECT NULL AS to_regclass"));
        // Computed from a column: left for the executor.
        assert_eq!(
            r("SELECT to_regclass('public.' || n) FROM t").as_deref(),
            Some("SELECT __regclass_name(rdb_regclass('public.' || n, false)) AS to_regclass FROM t")
        );
        assert_eq!(
            r("SELECT 1 FROM t JOIN pg_class c ON c.oid = to_regclass(t.n)").as_deref(),
            Some("SELECT 1 FROM t JOIN pg_class c ON c.oid = rdb_regclass(__regclass_name(rdb_regclass(t.n, false)))")
        );
        assert_eq!(r("SELECT to_regclass('nosuch')::bigint, CAST(to_regclass('1259') AS bigint)").as_deref(), Some("SELECT NULL::bigint AS to_regclass, CAST(1259 AS bigint)"));
        assert_eq!(r("SELECT to_regclass($1)"), None);
    }

    #[test]
    fn to_regtype_is_the_type_or_null() {
        let run = |sql: &str| {
            super::rewrite_with_functions(sql, &|_| false, &|n| n == "mood", &|_| false).unwrap().unwrap_or_else(|| sql.to_string())
        };
        assert_eq!(
            run("SELECT to_regtype('int4'), to_regtype('pg_catalog.int4[]')::text, to_regtype('hstore'), to_regtype(NULL)"),
            "SELECT 'integer' AS to_regtype, 'integer[]'::text AS to_regtype, NULL AS to_regtype, NULL AS to_regtype"
        );
        assert_eq!(run("SELECT to_regtype('int4')::oid"), "SELECT 23 AS to_regtype");
        assert_eq!(run("SELECT 1 FROM pg_type t WHERE t.oid = to_regtype('jsonb') ORDER BY t.oid"), "SELECT 1 FROM pg_type t WHERE t.oid = 3802 ORDER BY t.oid");
        assert_eq!(run("SELECT to_regtype('int4') = 23, 23 = to_regtype('int4')"), "SELECT 23 = 23, 23 = 23");
        assert_eq!(run("SELECT to_regtype('int4') = 'int8'::regtype"), "SELECT 23 = 20");
        assert_eq!(run("SELECT to_regtype('hstore') IS NULL"), "SELECT NULL IS NULL");
        // The database's own: looked up as the statement runs.
        assert_eq!(run("SELECT to_regtype('public.mood[]')"), "SELECT __pg_reg_type_text_or_null('public.mood[]') AS to_regtype");
        assert_eq!(run("SELECT 1 WHERE oid = to_regtype('mood')"), "SELECT 1 WHERE oid = __pg_reg_type_oid_or_null('mood')");
        assert_eq!(run("SELECT 'mood[]'::regtype"), "SELECT 'mood[]' AS regtype");
        // Computed from a column: left as written.
        assert_eq!(run("SELECT to_regtype(typname) FROM pg_type"), "SELECT to_regtype(typname) FROM pg_type");
    }

    /// What runs, not what is described: a name no table or view has is left
    /// for [`resolve`]. Catches the hash of the text it was.
    #[test]
    fn a_name_that_is_no_table_is_left_to_be_looked_up() {
        let run = |sql: &str| super::rewrite_with_functions(sql, &|n| n == "items", &|_| false, &|n| n == "add_vat");
        let ok = |sql: &str| run(sql).unwrap().unwrap_or_else(|| sql.to_string());
        assert_eq!(ok("SELECT 'items_i'::regclass::oid"), "SELECT __pg_reg_oid('items_i') AS oid");
        assert_eq!(ok("SELECT 'nosuch'::regclass::text"), "SELECT __pg_reg_text('nosuch') AS text");
        assert_eq!(ok("SELECT 1 WHERE x = 'other.items'::regclass"), "SELECT 1 WHERE x = __pg_reg_oid('other.items')");
        assert_eq!(ok("SELECT to_regclass('items_i')"), "SELECT __pg_reg_text_or_null('items_i') AS to_regclass");
        assert_eq!(ok("SELECT to_regclass('items_i')::oid"), "SELECT __pg_reg_oid_or_null('items_i') AS to_regclass");
        // A table's and a system catalogue's stay numbers, at no cost.
        assert_eq!(ok("SELECT 1 WHERE classid = 'pg_class'::regclass"), "SELECT 1 WHERE classid = 1259");
        assert!(!ok("SELECT 1 WHERE c.oid = 'items'::regclass").contains("__pg_reg"));
        // Functions: the name, 42883 for none, the oid beside an oid.
        assert_eq!(ok("SELECT 'add_vat'::regproc"), "SELECT 'add_vat' AS regproc");
        assert_eq!(ok("SELECT 1 WHERE typinput = 'array_in'::regproc"), "SELECT 1 WHERE typinput = 'array_in'");
        assert_eq!(ok("SELECT ('add_vat'::regproc::bigint)::text"), "SELECT (__pg_reg_routine_oid('add_vat')::bigint)::text");
        assert_eq!(ok("SELECT 1 WHERE p.oid = 'add_vat'::regproc"), "SELECT 1 WHERE p.oid = __pg_reg_routine_oid('add_vat')");
        assert_eq!(run("SELECT 'nosuch'::regproc").unwrap_err().0, "42883");
        // An oid: the name of what has it, asked for where it is shown.
        assert_eq!(ok("SELECT '5'::regproc, 5::regproc::oid"), "SELECT __pg_reg_routine_name('5') AS regproc, 5 AS oid");
        assert_eq!(ok("SELECT 1259::regclass, '-'::regclass"), "SELECT __pg_reg_text('1259') AS regclass, '-' AS regclass");
        assert_eq!(super::pg_catalog_function_of(1299), Some("now"));
        assert_eq!(super::pg_catalog_function_of(3), Some("heap_tableam_handler"));
        assert_eq!((super::pg_catalog_function_of(5), super::pg_catalog_function_of(0), super::pg_catalog_function_of(99_999)), (None, None, None));
        assert_eq!(super::pg_catalog_relation_of(1259), Some("pg_class"));
        // No function, which was refused as one called `-`.
        assert_eq!(ok("SELECT 1 WHERE oprcode <> '-'::regproc"), "SELECT 1 WHERE oprcode <> '-'");
        assert_eq!(ok("SELECT '-'::regproc::oid"), "SELECT 0 AS oid");
        assert_eq!(ok("SELECT 'now'::regproc::oid, 'abs(int)'::regprocedure"), "SELECT 1299 AS oid, 'abs(integer)' AS regprocedure");
        assert_eq!(run("SELECT 'abs'::regproc").unwrap_err().0, "42725");
        assert_eq!(run("SELECT 'abs(text)'::regprocedure").unwrap_err().0, "42883");
        assert_eq!(ok("SELECT 'items'::regclass || 'x', format('%s', 'items'::regclass)"), "SELECT 'items' || 'x', format('%s', 'items')");
        assert_eq!(ok("SELECT coalesce('items'::regclass, NULL)"), "SELECT coalesce('items', NULL)");
        // A column's: the function that prints it, and the oid beside another.
        assert_eq!(ok("SELECT o::regproc, o::regclass::text FROM t"), "SELECT __regproc_name(o) AS o, __regclass_name(o)::text FROM t");
        assert_eq!(ok("SELECT 1 FROM t WHERE o::regproc = 'now'::regproc"), "SELECT 1 FROM t WHERE __regproc_name(o) = 'now'");
        assert_eq!(ok("SELECT 1 FROM t WHERE o = 'now'::regproc AND 'now()'::regprocedure <> t.o"), "SELECT 1 FROM t WHERE o = 1299 AND 1299 <> t.o");
        let named = "SELECT f FROM (SELECT o::regproc AS f FROM t) x WHERE f = 'now'::regproc";
        assert_eq!(ok(named), "SELECT f FROM (SELECT __regproc_name(o) AS f FROM t) x WHERE f = 'now'");
        assert_eq!(ok("SELECT 1 FROM t WHERE 'now'::regproc = o::regproc"), "SELECT 1 FROM t WHERE 'now' = __regproc_name(o)");
        assert_eq!(ok("SELECT 1 FROM t WHERE o::regclass = 1259"), "SELECT 1 FROM t WHERE o = 1259");
        assert_eq!(ok("SELECT current_user::regrole"), "SELECT quote_ident(current_user) AS current_user");
        assert_eq!(run("SELECT 1 FROM t WHERE o::regproc < 'now'::regproc").unwrap_err().0, "0A000");
    }

    #[test]
    fn calls_and_ddl_that_read_the_literal_are_left() {
        assert_eq!(r("SELECT nextval('s'::regclass)"), None);
        assert_eq!(r("SELECT pg_total_relation_size('items'::regclass)"), None);
        assert_eq!(r("CREATE TABLE t (id int DEFAULT nextval('t_id_seq'::regclass))"), None);
        assert_eq!(r("SELECT 'x::regclass'"), None);
        assert_eq!(r("SELECT 'other.items'::regclass"), None);
    }
}

#[cfg(test)]
mod pg_typeof_tests {
    use super::rewrite;

    /// Compared with `pg_typeof(…)`, a regtype is the name that call
    /// answers; anywhere else compared, the oid it was.
    #[test]
    fn a_regtype_beside_pg_typeof_is_the_type_name() {
        let r = |sql: &str| rewrite(sql, &|_| true, &|_| false).unwrap().unwrap_or_else(|| sql.to_string());
        assert_eq!(r("SELECT 1 WHERE pg_typeof(d) = 'date'::regtype"), "SELECT 1 WHERE pg_typeof(d) = 'date'");
        assert_eq!(r("SELECT 1 WHERE 'int4'::regtype <> PG_TYPEOF (n + (1))"), "SELECT 1 WHERE 'integer' <> PG_TYPEOF (n + (1))");
        assert_eq!(
            r("SELECT 1 WHERE pg_typeof(n) NOT IN ('bigint'::regtype, 'int4'::regtype)"),
            "SELECT 1 WHERE pg_typeof(n) NOT IN ('bigint', 'integer')"
        );
        assert_eq!(r("SELECT 1 WHERE typ = 'date'::regtype"), "SELECT 1 WHERE typ = 1082");
        assert_eq!(r("SELECT 1 WHERE x IN ('date'::regtype)"), "SELECT 1 WHERE x IN (1082)");
        // A character wider than a byte right after the operator.
        assert_eq!(r("SELECT 1 WHERE 'date'::regtype = é"), "SELECT 1 WHERE 1082 = é");
    }
}
