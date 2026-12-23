//! Arguments given by name. `f(a := 1)` is `f(a => 1)`, PostgreSQL's older
//! spelling of it, and a call of one of the functions listed here is written
//! with its arguments in their places: `make_date(year => 2024, …)`. The
//! functions a user made are `functions::named_calls`'.

use crate::core::sql_scan::{is_identifier_byte, matching_close, quoted_end, skip_comment, skip_quoted, split_top_level};

/// PostgreSQL's names for the parameters of its own functions, one entry for
/// each form of a function.
const PARAMETERS: &[(&str, &[&str])] = &[
    ("make_date", &["year", "month", "day"]),
    ("make_time", &["hour", "min", "sec"]),
    ("make_timestamp", &["year", "month", "mday", "hour", "min", "sec"]),
    ("make_timestamptz", &["year", "month", "mday", "hour", "min", "sec", "timezone"]),
    ("regexp_replace", &["string", "pattern", "replacement", "flags"]),
    ("regexp_replace", &["string", "pattern", "replacement", "start", "n", "flags"]),
    ("regexp_match", &["string", "pattern", "flags"]),
    ("regexp_matches", &["string", "pattern", "flags"]),
    ("regexp_like", &["string", "pattern", "flags"]),
    ("regexp_count", &["string", "pattern", "start", "flags"]),
    ("regexp_split_to_array", &["string", "pattern", "flags"]),
    ("regexp_split_to_table", &["string", "pattern", "flags"]),
    ("jsonb_set", &["jsonb_in", "path", "replacement", "create_if_missing"]),
    ("jsonb_insert", &["jsonb_in", "path", "replacement", "insert_after"]),
    ("jsonb_path_exists", &["target", "path", "vars", "silent"]),
    ("jsonb_path_match", &["target", "path", "vars", "silent"]),
    ("jsonb_path_query", &["target", "path", "vars", "silent"]),
    ("jsonb_path_query_array", &["target", "path", "vars", "silent"]),
    ("jsonb_path_query_first", &["target", "path", "vars", "silent"]),
];

/// `sql` with its named arguments as this module says; `None` when there are
/// none to change.
pub fn rewrite(sql: &str) -> Option<String> {
    let assigned = sql.contains(":=");
    if !assigned && !sql.contains("=>") {
        return None;
    }
    let arrows = if assigned { with_arrows(sql) } else { None };
    let text = arrows.as_deref().unwrap_or(sql);
    in_their_places(text).or(arrows)
}

/// The name of an argument written `name => value`, and the value.
fn named(arg: &str) -> Option<(&str, &str)> {
    let arg = arg.trim();
    let end = arg.bytes().position(|b| !is_identifier_byte(b))?;
    let value = arg[end..].trim_start().strip_prefix("=>")?;
    (end > 0 && !arg.as_bytes()[0].is_ascii_digit()).then(|| (&arg[..end], value.trim()))
}

/// Each `:=` after a name that opens an argument, as `=>`. An assignment (`x
/// := 1`, MySQL's `@a := 1`) follows no parenthesis or comma and its name.
fn with_arrows(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    let mut out: Option<String> = None;
    let mut copied = 0usize;
    let mut depth = 0usize;
    // Whether an argument opens here, and then whether its name was read.
    let (mut opens, mut name) = (false, false);
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_comment(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'"' || is_identifier_byte(bytes[i]) {
            let end = match bytes[i] {
                b'"' => quoted_end(bytes, i, b'"'),
                _ => i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count(),
            };
            (name, opens) = (opens, false);
            i = end.max(i + 1);
            continue;
        }
        if let Some(end) = skip_quoted(bytes, i) {
            (name, opens) = (false, false);
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b if b.is_ascii_whitespace() => {
                i += 1;
                continue;
            }
            b':' if name && bytes.get(i + 1) == Some(&b'=') => {
                let o = out.get_or_insert_with(|| String::with_capacity(sql.len()));
                o.push_str(&sql[copied..i]);
                o.push_str("=>");
                copied = i + 2;
                i += 1;
            }
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ => {}
        }
        opens = matches!(bytes[i], b'(' | b',') && depth > 0;
        name = false;
        i += 1;
    }
    out.map(|mut o| {
        o.push_str(&sql[copied..]);
        o
    })
}

/// The calls of the functions in [`PARAMETERS`] with named arguments, those
/// in their places. One whose names are not the function's, or leave a place
/// before the last one empty, is left as it is written.
fn in_their_places(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    // Where a listed function's name starts and its parenthesis opens.
    let mut calls: Vec<(usize, usize)> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
        let open = end + bytes[end..].iter().take_while(|b| b.is_ascii_whitespace()).count();
        if bytes.get(open) == Some(&b'(') && PARAMETERS.iter().any(|(f, _)| f.eq_ignore_ascii_case(&sql[i..end])) {
            calls.push((i, open));
        }
        i = end;
    }
    let mut out: Option<String> = None;
    // From the last: what a call holds is written before the call is.
    for (start, open) in calls.into_iter().rev() {
        let text = out.as_deref().unwrap_or(sql);
        crate::core::cancel::text_read(text.len());
        let Some(close) = matching_close(text, open) else { continue };
        let args = split_top_level(&text[open + 1..close], b',');
        let Some(first) = args.iter().position(|a| named(a).is_some()) else { continue };
        let Some(given) = args[first..].iter().map(|a| named(a)).collect::<Option<Vec<_>>>() else { continue };
        let function = text[start..open].trim_end();
        let placed = PARAMETERS.iter().filter(|(f, _)| f.eq_ignore_ascii_case(function)).find_map(|(_, names)| {
            let value = |parameter: &&str| given.iter().find(|(n, _)| n.eq_ignore_ascii_case(parameter)).map(|(_, v)| *v);
            let values: Vec<&str> = names.get(first..args.len())?.iter().map(value).collect::<Option<_>>()?;
            Some(args[..first].iter().map(|a| a.trim()).chain(values).collect::<Vec<_>>().join(", "))
        });
        if let Some(placed) = placed {
            let written = format!("{}{placed}{}", &text[..open + 1], &text[close..]);
            out = Some(written);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::rewrite;

    #[test]
    fn named_arguments_are_arrows_or_in_their_places() {
        for (sql, written) in [
            ("SELECT make_interval(days := k)", "SELECT make_interval(days => k)"),
            ("SELECT f(1, \"My B\" := 'a := b', c:=g(d := 2))", "SELECT f(1, \"My B\" => 'a := b', c=>g(d => 2))"),
            ("SELECT make_date(day := 3, month => 2, year := 2024)", "SELECT make_date(2024, 2, 3)"),
            (
                "SELECT regexp_replace(string => regexp_replace('a', pattern := 'b', replacement := 'c'), pattern := 'x', replacement := '')",
                "SELECT regexp_replace(regexp_replace('a', 'b', 'c'), 'x', '')",
            ),
            ("SELECT regexp_replace('a', 'b', flags := 'g', replacement := 'c')", "SELECT regexp_replace('a', 'b', 'c', 'g')"),
        ] {
            assert_eq!(rewrite(sql).as_deref(), Some(written), "{sql}");
        }
        for sql in [
            "SELECT 1",
            "SELECT 'a := b', $$x := 1$$",
            "x := (1 + 2)",
            "SELECT @a := 1",
            "SELECT (@a := 1)",
            "SELECT f(a => 1)",
            "SELECT make_date(years => 1, month => 2, day => 3)",
            "SELECT a >= 1, make_date(2024, 1, 2) => 3",
        ] {
            assert_eq!(rewrite(sql), None, "{sql}");
        }
    }
}
