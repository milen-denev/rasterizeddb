//! The settings a function or a procedure runs under: `CREATE FUNCTION … SET
//! name { TO | = } value | SET name FROM CURRENT`, and what `ALTER FUNCTION`
//! changes of them.
//!
//! Each is kept as `pg_proc.proconfig` has it, `name=value` (`search_path=public,
//! pg_temp`), in the routine's own row. The session takes them for the call
//! (`pgwire::function_settings`).

use crate::core::rql::catalog_views::pg_ident;
use crate::core::sql_scan;

type Refusal = (&'static str, String);

/// What one `SET` or `RESET` clause does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Change {
    /// As `name=value`; `name` alone for `FROM CURRENT`, whose value is the
    /// session's to say.
    Set(String),
    Reset(String),
    ResetAll,
}

/// The settings whose value is a list of names, each kept quoted as a name.
const OF_NAMES: [&str; 4] = ["search_path", "temp_tablespaces", "session_preload_libraries", "local_preload_libraries"];
/// Those that take a list of words.
const OF_WORDS: [&str; 4] = ["datestyle", "createrole_self_grant", "restrict_nonsystem_relation_kind", "log_destination"];

/// `name` as PostgreSQL spells the parameter.
fn canonical(name: &str) -> String {
    match name.to_ascii_lowercase().as_str() {
        "timezone" => "TimeZone".to_string(),
        "datestyle" => "DateStyle".to_string(),
        "intervalstyle" => "IntervalStyle".to_string(),
        other => other.to_string(),
    }
}

/// The name and the value of an entry.
pub(crate) fn parts(entry: &str) -> (&str, &str) {
    entry.split_once('=').unwrap_or((entry, ""))
}

fn is_of(entry: &str, name: &str) -> bool {
    parts(entry).0.eq_ignore_ascii_case(name)
}

/// The word `text` starts with, in lowercase, and where it ends.
fn word(text: &str) -> (String, usize) {
    let end = text.bytes().take_while(|b| sql_scan::is_identifier_byte(*b)).count();
    (text[..end].to_ascii_lowercase(), end)
}

fn near(text: &str) -> Refusal {
    match text.split_whitespace().next() {
        Some(word) => ("42601", format!("syntax error at or near \"{word}\"")),
        None => ("42601", "syntax error at end of input".to_string()),
    }
}

/// The clause `text` starts with, a `SET …` or a `RESET …`, and how much of
/// `text` it is.
pub(crate) fn clause(text: &str) -> Result<(Change, usize), Refusal> {
    let at = |rest: &str| text.len() - rest.len();
    let (verb, end) = word(text);
    let rest = text[end..].trim_start();
    if verb == "reset" {
        let (name, rest) = name(rest)?;
        return Ok((if name == "all" { Change::ResetAll } else { Change::Reset(canonical(&name)) }, at(rest)));
    }
    let (mut name, mut rest) = name(rest)?;
    // The forms of `SET` that have words of their own for the parameter.
    let (after, end) = word(rest);
    let form = match name.as_str() {
        "time" if after == "zone" => Some(("timezone", end)),
        "session" if after == "authorization" => Some(("session_authorization", end)),
        "role" if after != "to" && after != "from" && !rest.starts_with('=') => Some(("role", 0)),
        "schema" if rest.starts_with('\'') => Some(("search_path", 0)),
        "names" => Some(("client_encoding", 0)),
        _ => None,
    };
    let needs_sign = form.is_none();
    if let Some((parameter, end)) = form {
        name = parameter.to_string();
        rest = rest[end..].trim_start();
    }
    let (sign, end) = word(rest);
    let rest = match rest.strip_prefix('=') {
        _ if needs_sign && sign == "from" => {
            let after = rest[end..].trim_start();
            let (current, end) = word(after);
            if current != "current" {
                return Err(near(after));
            }
            return Ok((Change::Set(canonical(&name)), at(&after[end..])));
        }
        Some(rest) => rest.trim_start(),
        None if sign == "to" => rest[end..].trim_start(),
        None if needs_sign => return Err(near(rest)),
        None => rest,
    };
    if word(rest).0 == "default" {
        return Ok((Change::Reset(canonical(&name)), at(&rest["default".len()..])));
    }
    let (values, rest) = values(rest)?;
    let list = OF_NAMES.contains(&name.as_str()) || OF_WORDS.contains(&name.as_str());
    if values.len() > 1 && !list {
        return Err(("22023", format!("SET {} takes only one argument", canonical(&name))));
    }
    let value = match OF_NAMES.contains(&name.as_str()) {
        true => values.iter().map(|v| pg_ident(v)).collect::<Vec<_>>().join(", "),
        false => values.join(", "),
    };
    Ok((Change::Set(format!("{}={value}", canonical(&name))), at(rest)))
}

/// A parameter's name, plain or quoted, in lowercase, and what is after it.
fn name(text: &str) -> Result<(String, &str), Refusal> {
    let bytes = text.as_bytes();
    let (mut name, mut i) = (String::new(), 0);
    loop {
        if bytes.get(i) == Some(&b'"') {
            let end = sql_scan::quoted_end(bytes, i, b'"');
            if end < i + 3 || !text[..end].ends_with('"') {
                return Err(near(&text[i..]));
            }
            name.push_str(&text[i + 1..end - 1]);
            i = end;
        } else {
            let (_, len) = word(&text[i..]);
            if len == 0 {
                return Err(near(&text[i..]));
            }
            name.push_str(&text[i..i + len]);
            i += len;
        }
        if bytes.get(i) != Some(&b'.') {
            break;
        }
        name.push('.');
        i += 1;
    }
    let plain = name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.');
    if !plain {
        return Err(("42602", format!("invalid configuration parameter name \"{name}\"")));
    }
    Ok((name.to_ascii_lowercase(), text[i..].trim_start()))
}

/// The values between commas `text` starts with, without their quotes, and
/// what is after the last.
fn values(text: &str) -> Result<(Vec<String>, &str), Refusal> {
    let mut out = Vec::new();
    let mut rest = text;
    loop {
        let bytes = rest.as_bytes();
        let (value, end) = match bytes.first() {
            Some(q @ (b'\'' | b'"')) => {
                let end = match q {
                    b'\'' => sql_scan::string_literal_end(bytes, 0, false),
                    _ => sql_scan::quoted_end(bytes, 0, b'"'),
                };
                if end < 2 || bytes[end - 1] != *q {
                    return Err(near(rest));
                }
                let quote = char::from(*q);
                (rest[1..end - 1].replace(&format!("{quote}{quote}"), &quote.to_string()), end)
            }
            _ => {
                let sign = usize::from(matches!(bytes.first(), Some(b'-' | b'+')));
                let end = sign + bytes[sign..].iter().take_while(|b| sql_scan::is_identifier_byte(**b) || **b == b'.').count();
                if end == sign {
                    return Err(near(rest));
                }
                (rest[..end].to_ascii_lowercase(), end)
            }
        };
        out.push(value);
        let after = rest[end..].trim_start();
        match after.strip_prefix(',') {
            Some(more) => rest = more.trim_start(),
            None => return Ok((out, &rest[end..])),
        }
    }
}

/// Makes `change` to `settings`: a parameter set again keeps its place.
pub(crate) fn change(settings: &mut Vec<String>, change: Change) {
    match change {
        Change::Set(entry) => match settings.iter_mut().find(|held| is_of(held, parts(&entry).0)) {
            Some(held) => *held = entry,
            None => settings.push(entry),
        },
        Change::Reset(name) => settings.retain(|held| !is_of(held, &name)),
        Change::ResetAll => settings.clear(),
    }
}

/// The `SET LOCAL` that gives the session the setting `entry`.
pub(crate) fn as_statement(entry: &str) -> String {
    let (name, value) = parts(entry);
    match OF_NAMES.contains(&name) {
        // Its names are quoted as names already.
        true => format!("SET LOCAL {name} TO {value}"),
        false => format!("SET LOCAL {name} = '{}'", value.replace('\'', "''")),
    }
}

/// `entry` as `pg_get_functiondef` writes it.
pub(crate) fn as_clause(entry: &str) -> String {
    let (name, value) = parts(entry);
    let literal = |v: &str| format!("'{}'", v.replace('\'', "''"));
    let value = match OF_NAMES.contains(&name) {
        true => names(value).iter().map(|n| literal(n)).collect::<Vec<_>>().join(", "),
        false => literal(value),
    };
    format!("SET {} TO {value}", pg_ident(name))
}

/// The names of a list kept as `public, "Foo"`.
fn names(list: &str) -> Vec<String> {
    sql_scan::split_top_level(list, b',')
        .into_iter()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(|name| match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
            Some(quoted) => quoted.replace("\"\"", "\""),
            None => name.to_ascii_lowercase(),
        })
        .collect()
}

/// Whether the `search_path` among `settings` names `pg_temp` after a schema
/// of the database's own: a permanent relation goes before a temporary one of
/// its name then. Not named, `pg_temp` is searched first. (Every schema but
/// the system's is the one that `public` is.)
pub(crate) fn temporaries_last(settings: &[String]) -> bool {
    let Some(entry) = settings.iter().find(|entry| is_of(entry, "search_path")) else { return false };
    let path = names(parts(entry).1);
    let temporary = |name: &String| name == "pg_temp" || name == crate::core::rql::own_temporaries::SCHEMA;
    let Some(own) = path.iter().position(temporary) else { return false };
    path[..own].iter().any(|name| !matches!(name.as_str(), "" | "pg_catalog" | "information_schema" | "$user"))
}

/// Whether what a body answers may differ by `settings`: put into the
/// statement that calls it, it would be read under the caller's. Not for those
/// that bound or plan a statement, unless the body reads settings.
pub(crate) fn tell_in(settings: &[String], body: &str) -> bool {
    if settings.is_empty() {
        return false;
    }
    let plans = |name: &str| {
        matches!(
            name,
            "search_path" | "statement_timeout" | "lock_timeout" | "idle_in_transaction_session_timeout" | "work_mem"
                | "maintenance_work_mem" | "temp_buffers" | "hash_mem_multiplier" | "client_min_messages" | "effective_cache_size"
                | "effective_io_concurrency" | "constraint_exclusion" | "plan_cache_mode" | "cursor_tuple_fraction"
                | "from_collapse_limit" | "join_collapse_limit" | "synchronous_commit" | "statement_memory" | "row_security"
                | "check_function_bodies" | "temp_file_limit"
        ) || ["enable_", "jit", "geqo", "max_parallel_", "parallel_", "log_", "debug_", "plpgsql."].iter().any(|start| name.starts_with(start))
            || name.ends_with("_cost")
    };
    settings.iter().any(|entry| !plans(parts(entry).0))
        || ["setting", "current_schema", "set_config", "pg_is_in"].iter().any(|word| sql_scan::contains_ignore_ascii_case(body, word.as_bytes()))
}

/// Why a routine may not set `name`, whatever the value.
pub(crate) fn refused(name: &str) -> Option<Refusal> {
    match name.to_ascii_lowercase().as_str() {
        "transaction_isolation" | "transaction_read_only" | "transaction_deferrable" => {
            Some(("0A000", format!("parameter \"{name}\" cannot be set locally in functions")))
        }
        "server_version" | "server_version_num" | "server_encoding" | "block_size" | "wal_block_size" | "segment_size"
        | "max_index_keys" | "max_identifier_length" | "max_function_args" | "integer_datetimes" | "data_checksums" | "is_superuser"
        | "lc_collate" | "lc_ctype" => Some(("55P02", format!("parameter \"{name}\" cannot be changed"))),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_clause_is_kept_as_postgresql_keeps_it() {
        for (sql, want, rest) in [
            ("SET search_path = public, pg_temp AS $$", "search_path=public, pg_temp", " AS $$"),
            ("set search_path to \"$user\", 'Foo'", "search_path=\"$user\", \"Foo\"", ""),
            ("SET search_path = ''", "search_path=\"\"", ""),
            ("SET timezone = 'America/New_York' STABLE", "TimeZone=America/New_York", " STABLE"),
            ("SET TIME ZONE 'UTC'", "TimeZone=UTC", ""),
            ("SET statement_timeout=5000", "statement_timeout=5000", ""),
            ("SET my.x = 'a b'", "my.x=a b", ""),
            ("SET \"my.x\" TO -1.5", "my.x=-1.5", ""),
            ("SET DateStyle = iso, DMY", "DateStyle=iso, dmy", ""),
            ("SET ROLE bob", "role=bob", ""),
            ("SET work_mem FROM CURRENT LANGUAGE sql", "work_mem", " LANGUAGE sql"),
        ] {
            let (change, used) = clause(sql).unwrap();
            assert_eq!((change, &sql[used..]), (Change::Set(want.to_string()), rest), "{sql}");
        }
        assert_eq!(clause("RESET ALL").unwrap().0, Change::ResetAll);
        assert_eq!(clause("SET timezone TO DEFAULT").unwrap().0, Change::Reset("TimeZone".to_string()));
        for sql in ["SET", "SET work_mem", "SET work_mem = ", "SET work_mem = '1MB', '2MB'", "SET a b", "SET x FROM y"] {
            assert!(clause(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn a_setting_is_written_for_the_session_and_for_a_dump() {
        assert_eq!(as_statement("search_path=public, pg_temp"), "SET LOCAL search_path TO public, pg_temp");
        assert_eq!(as_statement("my.x=it's"), "SET LOCAL my.x = 'it''s'");
        assert_eq!(as_clause("search_path=\"$user\", \"Foo\""), "SET search_path TO '$user', 'Foo'");
        assert_eq!(as_clause("search_path=\"\""), "SET search_path TO ''");
        assert_eq!(as_clause("TimeZone=UTC"), "SET \"TimeZone\" TO 'UTC'");
        let mut held = vec!["work_mem=1MB".to_string(), "TimeZone=UTC".to_string()];
        change(&mut held, Change::Set("work_mem=2MB".to_string()));
        change(&mut held, Change::Reset("timezone".to_string()));
        assert_eq!(held, ["work_mem=2MB"]);
    }

    #[test]
    fn a_path_says_where_temporary_relations_are_looked_for() {
        let last = |path: &str| temporaries_last(&[format!("search_path={path}")]);
        assert!(last("public, pg_temp"));
        assert!(last("pg_catalog, public, pg_temp"));
        assert!(last("admin, pg_temp"));
        for path in ["public", "pg_temp, public", "pg_catalog, pg_temp", "\"$user\", pg_temp", "\"\""] {
            assert!(!last(path), "{path}");
        }
        assert!(!tell_in(&["search_path=public".to_string()], "SELECT 1"));
        assert!(tell_in(&["search_path=public".to_string()], "SELECT current_setting('search_path')"));
        assert!(tell_in(&["TimeZone=UTC".to_string()], "SELECT 1"));
    }
}
