//! Reading the PL/pgSQL statements that have a syntax of their own: `RAISE`,
//! `GET DIAGNOSTICS`, `ASSERT`, a variable's declaration, and the empty
//! blocks and branches `rql::triggers` reads as `NULL;`.

use std::ops::Range;

use crate::core::rql::triggers::{PlStmt, Refusal, copied_type, head, keyword_at, name_of, sign_at, target_name};
use crate::core::sql_scan;

/// The pieces of a body (its text split at `;`) with each block and branch
/// that holds no statement given a `NULL`: `BEGIN END` has no `;` between its
/// words, so both stood in one piece, and `END` was read as the block's first
/// statement. `IF c THEN ELSE x := 1` is two pieces for the same reason.
pub(crate) fn opened(items: Vec<String>) -> Vec<String> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        // `start..at` is what opens blocks and branches, one inside another.
        let (mut start, mut at) = (0, 0);
        loop {
            let Some(length) = opening(&item[at..]) else {
                out.push(item[start..].to_string());
                break;
            };
            let after = at + length;
            let tail = item[after..].trim_start();
            if tail.is_empty() {
                out.push(item[start..].to_string());
                break;
            }
            let next = item.len() - tail.len();
            if head(&item[at..]) == "DECLARE" {
                // `DECLARE BEGIN`: a section with nothing in it.
                if head(tail) != "BEGIN" {
                    out.push(item[start..].to_string());
                    break;
                }
                out.push(item[start..after].to_string());
                start = next;
            } else if closes(tail) {
                out.push(format!("{} NULL", &item[start..after]));
                start = next;
            }
            at = next;
        }
    }
    out
}

/// How much of `text` opens a block, a loop or a branch; `None` when it opens
/// with a plain statement.
fn opening(text: &str) -> Option<usize> {
    if text.starts_with("<<") {
        return text.find(">>").map(|at| at + 2);
    }
    let word = head(text);
    if text[word.len()..].trim_start().starts_with([':', '=']) {
        return None;
    }
    let past = |keyword: &str, from: usize| crate::core::rql::join::find_keyword(text, keyword, from).map(|at| at + keyword.len());
    match word.as_str() {
        "BEGIN" | "ELSE" | "LOOP" | "DECLARE" => Some(word.len()),
        "IF" | "ELSIF" | "ELSEIF" | "WHEN" | "EXCEPTION" => past("THEN", 0),
        "CASE" => past("THEN", past("WHEN", 0)?),
        "WHILE" | "FOR" | "FOREACH" => past("LOOP", 0),
        _ => None,
    }
}

/// Whether `text` ends the block or branch it stands in, rather than being
/// its first statement.
fn closes(text: &str) -> bool {
    let word = head(text);
    ["END", "ELSIF", "ELSEIF", "ELSE", "WHEN", "EXCEPTION"].contains(&word.as_str())
        && !text[word.len()..].trim_start().starts_with([':', '='])
}

/// What PostgreSQL refuses of a body that is read here all the same: a `;`
/// with no statement before it, and a label after an `END` that is not its
/// block's or loop's. Of a body that parses, without its comments and options.
pub(crate) fn out_of_shape(body: &str) -> Option<String> {
    let empty = || Some("syntax error at or near \";\"".to_string());
    let body = body.trim_end();
    // The blocks and loops that are open, each with its label.
    let mut open: Vec<Option<String>> = Vec::new();
    let mut label = None;
    for piece in between_semicolons(body.strip_suffix(';').unwrap_or(body)) {
        let mut rest = piece.trim();
        loop {
            if rest.is_empty() {
                return empty();
            }
            let Some(length) = opening(rest) else { break };
            if rest.starts_with("<<") {
                label = Some(name_of(&rest[2..length - 2]));
            } else {
                match head(rest).as_str() {
                    "BEGIN" | "LOOP" | "WHILE" | "FOR" | "FOREACH" => open.push(label.take()),
                    // (The label before it is the block's.)
                    "DECLARE" => {}
                    _ => label = None,
                }
            }
            rest = rest[length..].trim_start();
        }
        if head(rest) != "END" || !closes(rest) {
            continue;
        }
        let after = rest[3..].trim();
        let named = match head(after).as_str() {
            "IF" | "CASE" => continue,
            "LOOP" => after[4..].trim(),
            _ => after,
        };
        let block = open.pop()?;
        if named.is_empty() {
            continue;
        }
        let named = name_of(named);
        match block {
            None => return Some(format!("end label \"{named}\" specified for unlabeled block")),
            Some(block) if block != named => {
                return Some(format!("end label \"{named}\" differs from block's label \"{block}\""));
            }
            Some(_) => {}
        }
    }
    None
}

/// `text` split at each `;` outside quotes, the empty pieces too.
fn between_semicolons(text: &str) -> Vec<&str> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let (mut start, mut i) = (0, 0);
    while i < bytes.len() {
        if bytes[i] == b'"' {
            i = sql_scan::quoted_end(bytes, i, b'"').max(i + 1);
        } else if let Some(end) = sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
        } else {
            if bytes[i] == b';' {
                out.push(&text[start..i]);
                start = i + 1;
            }
            i += 1;
        }
    }
    out.push(&text[start..]);
    out
}

/// The name of the declaration that marks where the variables of a labelled
/// block begin, its label standing as the type: no variable is called so.
pub(crate) const LABEL: &str = "#label";

/// PostgreSQL's name of the variable of a function's result, and the type it
/// is declared with until the function is known (`Routine::parse_to_run`).
pub(crate) const RESULT: &str = "$0";

/// Whether a body asked for `PG_CONTEXT`: only then does each statement of a
/// body say where it is before it runs (`plpgsql_context::enter`).
pub(crate) static ASKS_CONTEXT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The name a declaration begins with, which may be quoted and hold a space,
/// and what follows it.
pub(crate) fn declared_name(decl: &str) -> Option<(String, &str)> {
    let decl = decl.trim();
    let end = if decl.starts_with('"') { sql_scan::quoted_end(decl.as_bytes(), 0, b'"') } else { decl.find(char::is_whitespace)? };
    Some((name_of(&decl[..end]), decl[end..].trim_start()))
}

/// What follows the word `ALIAS FOR` where `rest`, what a declaration has
/// after its name, begins with it.
fn after_alias_for(rest: &str) -> Option<&str> {
    let of = Some(rest).filter(|rest| head(rest) == "ALIAS")?["ALIAS".len()..].trim_start();
    Some(of).filter(|of| head(of) == "FOR").map(|of| of["FOR".len()..].trim())
}

/// `x ALIAS FOR y`: the two names, the second as written.
pub(crate) fn alias(decl: &str) -> Option<(String, String)> {
    let (new, rest) = declared_name(decl)?;
    let old = after_alias_for(rest)?;
    target_name(old).map(|_| (new, old.to_string()))
}

/// Whether a block or a loop in `stmts` has a variable `name` of its own.
pub(crate) fn declares(stmts: &[PlStmt], name: &str) -> bool {
    crate::core::stack_limit::must();
    stmts.iter().any(|stmt| match stmt {
        PlStmt::Scoped { declarations, block } => {
            declarations.iter().any(|(declared, ..)| declared == name) || declares(std::slice::from_ref(&**block), name)
        }
        PlStmt::ForRange { var, body, .. } => var == name || declares(body, name),
        // (One over a cursor has its own record.)
        PlStmt::ForQuery { targets, query, dynamic, array, body } => {
            let of_a_cursor = !dynamic && array.is_none() && super::plpgsql_cursors::looped(query).is_some();
            of_a_cursor && targets.iter().any(|target| target == name) || declares(body, name)
        }
        PlStmt::While { body, .. } | PlStmt::Named { body, .. } => declares(body, name),
        PlStmt::If { branches, otherwise } | PlStmt::Case { branches, otherwise, .. } => {
            branches.iter().any(|(_, run)| declares(run, name)) || declares(otherwise, name)
        }
        PlStmt::Block { body, handlers } => declares(body, name) || handlers.iter().any(|(_, run)| declares(run, name)),
        _ => false,
    })
}

/// The places of the columns the statements of `text` write
/// ([`written_names`]), which no alias stands for.
fn written_places(text: &str) -> Vec<Range<usize>> {
    let bytes = text.as_bytes();
    let mut places = Vec::new();
    let (mut from, mut i) = (0, 0);
    while i <= bytes.len() {
        if i == bytes.len() || bytes[i] == b';' {
            places.extend(written_names(&text[from..i]).places.into_iter().map(|at| at.start + from..at.end + from));
            i += 1;
            from = i;
        } else {
            i = sql_scan::skip_quoted(bytes, i).or_else(|| sql_scan::skip_comment(bytes, i)).map_or(i + 1, |end| end.clamp(i + 1, bytes.len()));
        }
    }
    places
}

/// `text` with each of the new names of `aliases` as the one it stands for.
pub(crate) fn without_aliases(text: &str, aliases: &[(String, String)]) -> String {
    if aliases.is_empty() {
        return text.to_string();
    }
    let columns = written_places(text);
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let (mut copied, mut i, mut depth) = (0, 0, 0usize);
    let mut before = "";
    while i < bytes.len() {
        let start = i;
        if bytes[i] == b'"' {
            i = sql_scan::quoted_end(bytes, i, b'"').max(i + 1);
        } else if let Some(end) = sql_scan::skip_quoted(bytes, i).or_else(|| sql_scan::skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        } else if sql_scan::is_identifier_byte(bytes[i]) {
            i += bytes[i..].iter().take_while(|b| sql_scan::is_identifier_byte(**b)).count();
        } else {
            depth = match bytes[i] {
                b'(' => depth + 1,
                b')' => depth.saturating_sub(1),
                b';' => 0,
                _ => depth,
            };
            i += 1;
            continue;
        }
        let end = i.min(bytes.len());
        let word = &text[start..end];
        let said = std::mem::replace(&mut before, word);
        let after = text[end..].trim_start();
        // (`f(x => 1)`, `f(x := 1)`: the name of an argument.)
        let argument = after.starts_with("=>") || depth > 0 && after.starts_with(":=");
        if (start > 0 && matches!(bytes[start - 1], b'.' | b'$'))
            || said.eq_ignore_ascii_case("AS")
            || after.starts_with(['(', '\''])
            || argument
            || columns.iter().any(|at| at.contains(&start))
        {
            continue;
        }
        let named = name_of(word);
        if let Some((_, old)) = aliases.iter().find(|(new, _)| *new == named) {
            out.push_str(&text[copied..start]);
            out.push_str(old);
            copied = end;
        }
    }
    out.push_str(&text[copied..]);
    out
}

/// One variable's declaration: its name, its type and its first value. The
/// type keeps `CONSTANT` before it and `NOT NULL` after it ([`plain_type`]).
pub(crate) fn declaration(decl: &str) -> Result<(String, String, Option<String>), Refusal> {
    let decl = decl.trim();
    let bad = || ("42601", format!("bad declaration: {decl}"));
    let (name, rest) = declared_name(decl).ok_or_else(bad)?;
    if let Some(cursor) = super::plpgsql_cursors::declared(rest) {
        return Ok((name, cursor?, None));
    }
    // (Those of the body's own block are written out already.)
    if alias(decl).is_some() {
        return Err(("0A000", "ALIAS FOR in a block inside the body is not supported".to_string()));
    }
    // (One for what is no name is not a type of these words.)
    if after_alias_for(rest).is_some() {
        return Err(bad());
    }
    // `:=`, `=` or `DEFAULT`, whichever comes first.
    let sign = rest.find('=').map(|at| if rest[..at].ends_with(':') { (at - 1, 2) } else { (at, 1) });
    let word = keyword_at(rest, "DEFAULT").map(|at| (at, 7));
    let (ty, init) = match [sign, word].into_iter().flatten().min() {
        Some((at, len)) => (rest[..at].trim(), Some(rest[at + len..].trim().to_string())),
        None => (rest, None),
    };
    // A `record` takes the shape of the row assigned to it (`trigger_exec`).
    // `t.c%TYPE` and `t%ROWTYPE` are kept as written, and read from the
    // catalogue when the body runs.
    let ty = if ty.contains('%') {
        let constant = head(ty) == "CONSTANT";
        let ty = if constant { ty["CONSTANT".len()..].trim_start() } else { ty };
        let (ty, not_null) = match keyword_at(ty, "NOT") {
            Some(at) if head(ty[at + 3..].trim()) == "NULL" => (ty[..at].trim_end(), true),
            _ => (ty, false),
        };
        format!("{}{}{}", if constant { "constant " } else { "" }, copied_type(ty)?, if not_null { " not null" } else { "" })
    } else {
        ty.split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_lowercase()
    };
    if plain_type(&ty).0.is_empty() {
        return Err(bad());
    }
    Ok((name, ty, init))
}

/// A declared type without its `CONSTANT` and `NOT NULL`, and whether it has
/// each of them.
pub(crate) fn plain_type(ty: &str) -> (&str, bool, bool) {
    let (ty, constant) = match ty.strip_prefix("constant ") {
        Some(ty) => (ty.trim(), true),
        None => (ty, ty == "constant"),
    };
    match ty.strip_suffix(" not null") {
        Some(ty) => (ty.trim(), constant, true),
        None => (if ty == "constant" { "" } else { ty }, constant, false),
    }
}

/// The options `RAISE … USING` takes.
const OPTIONS: [&str; 9] = ["MESSAGE", "DETAIL", "HINT", "ERRCODE", "COLUMN", "CONSTRAINT", "DATATYPE", "TABLE", "SCHEMA"];

/// `RAISE [level] ['format' [, args] | condition | SQLSTATE '…'] [USING
/// option = value, …]`, or `RAISE` alone, which raises a handler's error
/// again.
pub(crate) fn raise(item: &str) -> Result<PlStmt, Refusal> {
    let syntax = |near: &str| ("42601", format!("syntax error at or near \"{near}\""));
    let rest = item[5..].trim();
    if rest.is_empty() {
        return Ok(PlStmt::Reraise);
    }
    let first = head(rest);
    let (level, rest) = match ["EXCEPTION", "NOTICE", "WARNING", "INFO", "LOG", "DEBUG"].iter().find(|l| **l == first) {
        Some(level) => (level.to_string(), rest[level.len()..].trim()),
        None => ("EXCEPTION".to_string(), rest),
    };
    let (main, using) = match keyword_at(rest, "USING") {
        Some(at) => (rest[..at].trim(), Some(rest[at + 5..].trim())),
        None if head(rest) == "USING" => ("", Some(rest[5..].trim())),
        None => (rest, None),
    };
    let mut options = Vec::new();
    for option in using.map(|u| sql_scan::split_top_level(u, b',')).unwrap_or_default() {
        let option = option.trim();
        let at = option.find('=').ok_or_else(|| syntax(option))?;
        let key = option[..at].trim_end_matches(':').trim().to_ascii_uppercase();
        if !OPTIONS.contains(&key.as_str()) {
            return Err(("42601", format!("unrecognized RAISE statement option at or near \"{}\"", option[..at].trim_end_matches(':').trim())));
        }
        options.push((key, option[at + 1..].trim().to_string()));
    }
    let none = |condition| PlStmt::Raise { level: level.clone(), format: None, args: Vec::new(), condition, options: options.clone() };
    if main.is_empty() {
        return if options.is_empty() { Err(syntax(";")) } else { Ok(none(None)) };
    }
    if head(main) == "SQLSTATE" {
        let code = main[8..].trim();
        let code = code.strip_prefix('\'').and_then(|c| c.strip_suffix('\'')).unwrap_or("");
        if !crate::core::rql::plpgsql_conditions::is_sqlstate(code) {
            return Err(("42601", "invalid SQLSTATE code".to_string()));
        }
        return Ok(none(Some(code.to_string())));
    }
    // The format is a literal; one in any of PostgreSQL's quotes is read as
    // `'…'`.
    let quoted = main.starts_with(['\'', '$']) || (main.starts_with(['e', 'E']) && main[1..].starts_with('\''));
    if !quoted {
        let name = name_of(main);
        if !main.starts_with('"') && !main.bytes().all(sql_scan::is_identifier_byte) {
            return Err(syntax(main));
        }
        return Ok(none(Some(name)));
    }
    let main = sql_scan::normalize_string_literals(main).map_err(|e| ("42601", e))?;
    let end = sql_scan::string_literal_end(main.as_bytes(), 0, false);
    let tail = main[end.min(main.len())..].trim_start();
    if end < 2 || !(tail.is_empty() || tail.starts_with(',')) {
        return Err(syntax(tail));
    }
    let format = main[1..end - 1].replace("''", "'");
    let args: Vec<String> = match tail.strip_prefix(',') {
        Some(list) => sql_scan::split_top_level(list, b',').iter().map(|a| a.trim().to_string()).collect(),
        None => Vec::new(),
    };
    let places = pieces(&format).len() - 1;
    if places != args.len() {
        let many = if places > args.len() { "few" } else { "many" };
        return Err(("42601", format!("too {many} parameters specified for RAISE")));
    }
    Ok(PlStmt::Raise { level, format: Some(format), args, condition: None, options })
}

/// A `RAISE` format's text around its `%` places, `%%` read as a `%`: one
/// piece more than it has places.
pub(crate) fn pieces(format: &str) -> Vec<String> {
    let mut out = vec![String::new()];
    let mut chars = format.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '%' {
            out.last_mut().expect("never empty").push(c);
        } else if chars.next_if_eq(&'%').is_some() {
            out.last_mut().expect("never empty").push('%');
        } else {
            out.push(String::new());
        }
    }
    out
}

/// `GET [CURRENT | STACKED] DIAGNOSTICS variable = item, …`.
pub(crate) fn diagnostics(item: &str) -> Result<PlStmt, Refusal> {
    let syntax = || ("42601", format!("syntax error in PL/pgSQL: {item}"));
    let mut rest = item[3..].trim_start();
    let stacked = head(rest) == "STACKED";
    if stacked || head(rest) == "CURRENT" {
        rest = rest[7..].trim_start();
    }
    if head(rest) != "DIAGNOSTICS" {
        return Err(syntax());
    }
    let mut items = Vec::new();
    for piece in sql_scan::split_top_level(&rest["DIAGNOSTICS".len()..], b',') {
        let (at, len) = sign_at(piece).ok_or_else(syntax)?;
        let target = target_name(&piece[..at]).ok_or_else(syntax)?;
        let item = piece[at + len..].trim();
        let what = item.to_ascii_uppercase();
        let of_error = [
            "RETURNED_SQLSTATE", "MESSAGE_TEXT", "COLUMN_NAME", "CONSTRAINT_NAME", "PG_DATATYPE_NAME", "TABLE_NAME", "SCHEMA_NAME",
            "PG_EXCEPTION_DETAIL", "PG_EXCEPTION_HINT", "PG_EXCEPTION_CONTEXT",
        ]
        .contains(&what.as_str());
        let of_statement = ["ROW_COUNT", "PG_ROUTINE_OID"].contains(&what.as_str());
        if what == "PG_CONTEXT" {
            ASKS_CONTEXT.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        let known = what == "PG_CONTEXT" || if stacked { of_error } else { of_statement };
        match what.as_str() {
            _ if known => {}
            _ if of_error || of_statement => {
                let which = if stacked { "STACKED" } else { "CURRENT" };
                return Err(("42601", format!("diagnostics item {what} is not allowed in GET {which} DIAGNOSTICS")));
            }
            _ => return Err(("42601", format!("unrecognized GET DIAGNOSTICS item at or near \"{item}\""))),
        }
        items.push((target, what));
    }
    Ok(PlStmt::Diagnostics { stacked, items })
}

/// `ASSERT condition [, message]`.
pub(crate) fn assert(item: &str) -> Result<PlStmt, Refusal> {
    let parts = sql_scan::split_top_level(&item["ASSERT".len()..], b',');
    let part = |n: usize| parts.get(n).map(|p| p.trim().to_string()).filter(|p| !p.is_empty());
    match (part(0), parts.len()) {
        (Some(condition), 1 | 2) => Ok(PlStmt::Assert { condition, message: part(1) }),
        _ => Err(("42601", format!("syntax error in PL/pgSQL: {item}"))),
    }
}

/// The names a statement writes to, which no variable of the same name
/// stands for: the columns of an `INSERT` and of an `ON CONFLICT`, and each
/// column an `UPDATE`'s `SET` assigns. `INSERT INTO t (id) VALUES (id)` puts
/// the variable `id` into the column `id`. In the order they stand.
#[derive(Default)]
pub(crate) struct Written {
    pub places: Vec<Range<usize>>,
    /// The columns `SET` assigns, lowercase: a bare name that is a variable's
    /// and one of these is ambiguous beside them, as PostgreSQL says.
    pub assigned: Vec<String>,
}

impl Written {
    pub(crate) fn holds(&self, at: usize) -> bool {
        self.places.iter().any(|p| p.contains(&at))
    }
}

pub(crate) fn written_names(text: &str) -> Written {
    let mut written = Written::default();
    if !["INSERT", "SET", "CONFLICT"].iter().any(|w| sql_scan::contains_ignore_ascii_case(text, w.as_bytes())) {
        return written;
    }
    // Words, quoted names and marks, each with how deep in parentheses it is.
    let bytes = text.as_bytes();
    let mut tokens: Vec<(Range<usize>, usize)> = Vec::new();
    let (mut i, mut depth) = (0, 0usize);
    while i < bytes.len() {
        let start = i;
        if let Some(end) = sql_scan::skip_comment(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'"' {
            i = sql_scan::quoted_end(bytes, i, b'"').max(i + 1);
        } else if let Some(end) = sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
        } else if sql_scan::is_identifier_byte(bytes[i]) {
            while i < bytes.len() && sql_scan::is_identifier_byte(bytes[i]) {
                i += 1;
            }
        } else {
            i += 1;
            if bytes[start].is_ascii_whitespace() {
                continue;
            }
            if bytes[start] == b')' {
                depth = depth.saturating_sub(1);
            }
        }
        tokens.push((start..i.min(bytes.len()), depth));
        if bytes[start] == b'(' {
            depth += 1;
        }
    }
    let word = |n: usize| tokens.get(n).map_or("", |(r, _)| &text[r.clone()]);
    let is = |n: usize, w: &str| word(n).eq_ignore_ascii_case(w);
    let named = |n: usize| word(n).bytes().next().is_some_and(|b| b == b'"' || sql_scan::is_identifier_byte(b));
    // The parenthesis that closes the one at `n`.
    let closing = |n: usize| (n + 1..tokens.len()).find(|m| word(*m) == ")" && tokens[*m].1 == tokens[n].1);
    for n in 0..tokens.len() {
        if is(n, "INSERT") {
            let mut at = n + 1;
            if is(at, "INTO") {
                at += 1;
                while named(at) || word(at) == "." {
                    at += 1;
                }
            }
            if word(at) == "("
                && let Some(close) = closing(at)
                && ["VALUES", "SELECT", "OVERRIDING", "DEFAULT", "WITH", "TABLE", "("].iter().any(|w| is(close + 1, w))
            {
                written.places.push(tokens[at].0.start..tokens[close].0.end);
            }
        } else if is(n, "CONFLICT") && word(n + 1) == "(" {
            if let Some(close) = closing(n + 1) {
                written.places.push(tokens[n + 1].0.start..tokens[close].0.end);
            }
        } else if is(n, "SET") && n > 0 {
            let depth = tokens[n].1;
            let mut target = true;
            let mut at = n + 1;
            // (`CASE WHEN …` and `IS DISTINCT FROM` are of an expression.)
            let mut cases = 0usize;
            while let Some((range, deep)) = tokens.get(at) {
                if *deep < depth {
                    break;
                }
                if *deep == depth && !target {
                    if is(at, "CASE") {
                        cases += 1;
                    } else if is(at, "END") {
                        cases = cases.saturating_sub(1);
                    }
                }
                if *deep == depth
                    && cases == 0
                    && (["WHERE", "RETURNING", "WHEN"].iter().any(|w| is(at, w)) || (is(at, "FROM") && !is(at - 1, "DISTINCT")))
                {
                    break;
                }
                if *deep == depth && target {
                    target = false;
                    if word(at) == "(" {
                        let close = closing(at).unwrap_or(at);
                        written.places.push(range.start..tokens[close].0.end);
                        written.assigned.extend((at + 1..close).filter(|m| named(*m)).map(|m| name_of(word(m))));
                        at = close;
                    } else if named(at) {
                        written.places.push(range.clone());
                        written.assigned.push(name_of(word(at)));
                    }
                } else if *deep == depth && word(at) == "," {
                    target = true;
                }
                at += 1;
            }
        }
    }
    written
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::rql::triggers::parse_plpgsql;

    #[test]
    fn an_end_label_is_its_blocks_and_no_statement_is_empty() {
        let near = "syntax error at or near \";\"";
        for (body, said) in [
            ("BEGIN PERFORM 1;; END", near),
            ("BEGIN ; END", near),
            ("BEGIN NULL; ; NULL; END", near),
            ("BEGIN IF true THEN ; END IF; END", near),
            ("DECLARE x int;; BEGIN NULL; END", near),
            ("BEGIN NULL; END;;", near),
            ("BEGIN NULL; END;", ""),
            ("BEGIN PERFORM ';;', \";;\"; END ", ""),
            ("BEGIN END", ""),
            ("<<a>> BEGIN NULL; END b", "end label \"b\" differs from block's label \"a\""),
            ("BEGIN NULL; END b", "end label \"b\" specified for unlabeled block"),
            ("<<a>> DECLARE x int; BEGIN NULL; END a", ""),
            ("<<\"A b\">> BEGIN NULL; END \"A b\"", ""),
            ("BEGIN <<l>> LOOP EXIT l; END LOOP m; END", "end label \"m\" differs from block's label \"l\""),
            ("BEGIN LOOP EXIT; END LOOP m; END", "end label \"m\" specified for unlabeled block"),
            ("BEGIN FOR i IN 1..2 LOOP NULL; END LOOP i; END", "end label \"i\" specified for unlabeled block"),
            ("BEGIN <<L>> WHILE true LOOP IF true THEN EXIT; ELSE NULL; END IF; END LOOP l; END", ""),
            ("BEGIN BEGIN END x; END", "end label \"x\" specified for unlabeled block"),
            ("BEGIN CASE 1 WHEN 1 THEN <<b>> BEGIN NULL; END b; ELSE NULL; END CASE; EXCEPTION WHEN others THEN NULL; END", ""),
        ] {
            assert_eq!(out_of_shape(body).unwrap_or_default(), said, "{body}");
        }
    }

    #[test]
    fn an_alias_is_written_out() {
        let block = parse_plpgsql("DECLARE x ALIAS FOR $1; n ALIAS FOR new; k int := x; y ALIAS FOR x; BEGIN x := k + y; SELECT a AS x INTO n.b FROM t WHERE t.x = 'x'; END").unwrap();
        assert_eq!(block.declarations, [("k".to_string(), "int".to_string(), Some("$1".to_string()))]);
        assert_eq!(block.body[0], PlStmt::Assign { target: "$1".into(), expr: "k + $1".into() });
        let PlStmt::SelectInto { targets, query, .. } = &block.body[1] else { panic!("{:?}", block.body[1]) };
        assert_eq!((targets.as_slice(), query.contains("a AS x"), query.contains("t.x = 'x'")), (&["new.b".to_string()][..], true, true));
        assert_eq!(parse_plpgsql("BEGIN DECLARE x ALIAS FOR y; BEGIN NULL; END; END").unwrap_err().0, "0A000");
        // The result is a variable, under the first of its names.
        let block = parse_plpgsql("DECLARE r ALIAS FOR $0; q ALIAS FOR $0; BEGIN q := 1; RETURN r; END").unwrap();
        assert_eq!(block.declarations, [("r".to_string(), RESULT.to_string(), None)]);
        assert_eq!(block.body[0], PlStmt::Assign { target: "r".into(), expr: "1".into() });
        assert_eq!(parse_plpgsql("BEGIN DECLARE \"X y\" ALIAS FOR y; BEGIN NULL; END; END").unwrap_err().0, "0A000");
    }

    #[test]
    fn a_quoted_alias_is_written_out() {
        let block = parse_plpgsql("DECLARE \"C d\" ALIAS FOR a; \"E\" alias  for \"C d\"; f ALIAS FOR \"My Var\"; BEGIN \"C d\" := \"E\" + e; f := 1; END").unwrap();
        assert!(block.declarations.is_empty());
        let to = |target: &str, expr: &str| PlStmt::Assign { target: target.into(), expr: expr.into() };
        assert_eq!(block.body, [to("a", "a + e"), to("My Var", "1")]);
    }

    #[test]
    fn an_alias_stands_for_what_follows_it() {
        // Each for what the other's name was where it is declared.
        let block = parse_plpgsql("DECLARE k int := x; x ALIAS FOR y; y ALIAS FOR x; BEGIN x := y; END").unwrap();
        assert_eq!(block.declarations, [("k".to_string(), "int".to_string(), Some("x".to_string()))]);
        assert_eq!(block.body, [PlStmt::Assign { target: "y".into(), expr: "y".into() }]);
        for body in ["DECLARE x int; x ALIAS FOR y; BEGIN END", "DECLARE x ALIAS FOR y; x int; BEGIN END", "DECLARE x ALIAS FOR y; \"x\" ALIAS FOR z; BEGIN END"] {
            assert_eq!(parse_plpgsql(body).unwrap_err(), ("42601", "duplicate declaration at or near \"x\"".to_string()), "{body}");
        }
        // One of the name inside would be written to in its place.
        for body in [
            "DECLARE x ALIAS FOR a; BEGIN DECLARE a int; BEGIN x := 1; END; END",
            "DECLARE x ALIAS FOR $1; BEGIN IF b THEN DECLARE x int; BEGIN x := 1; END; END IF; END",
            "DECLARE x ALIAS FOR a; BEGIN FOR a IN 1..2 LOOP x := a; END LOOP; END",
        ] {
            assert_eq!(parse_plpgsql(body).unwrap_err().0, "0A000", "{body}");
        }
        assert!(parse_plpgsql("DECLARE x ALIAS FOR a; BEGIN FOR a IN SELECT 1 LOOP x := a; END LOOP; END").is_ok());
        assert_eq!(parse_plpgsql("DECLARE x ALIAS FOR 'a'; BEGIN END").unwrap_err().0, "42601");
    }

    #[test]
    fn an_alias_is_no_column_and_no_argument() {
        let aliases = [("x".to_string(), "a".to_string())];
        let written = |text: &str| without_aliases(text, &aliases);
        assert_eq!(written("INSERT INTO t (x, b) VALUES (x, 1); x := 2"), "INSERT INTO t (x, b) VALUES (a, 1); a := 2");
        assert_eq!(written("UPDATE t SET x = x + 1; b := 1, x"), "UPDATE t SET x = a + 1; b := 1, a");
        assert_eq!(written("x := f(x := x, x => \"x\")"), "a := f(x := a, x => a)");
    }

    #[test]
    fn a_label_and_an_option_are_read() {
        use crate::core::rql::triggers::Conflict;
        let block = parse_plpgsql("\n#variable_conflict use_column\n<<o>> DECLARE a int; BEGIN o.a := 1; <<i>> FOR n IN 1..2 LOOP a := i.n; END LOOP; END").unwrap();
        assert_eq!(block.conflict, Conflict::Column);
        assert_eq!(block.declarations[0], (LABEL.to_string(), "o".to_string(), None));
        let PlStmt::Scoped { declarations, block } = &block.body[1] else { panic!("{:?}", block.body[1]) };
        assert_eq!(declarations[0].1, "i");
        assert!(matches!(&**block, PlStmt::Named { label, .. } if label == "i"));
        assert_eq!(parse_plpgsql("#variable_conflict maybe\nBEGIN END").unwrap_err().1, "syntax error at or near \"maybe\"");
    }

    #[test]
    fn an_empty_block_or_branch_is_a_null() {
        let pieces = |text: &str| opened(crate::pgwire::split_statements(text));
        assert_eq!(pieces("BEGIN END"), ["BEGIN NULL", "END"]);
        assert_eq!(pieces("IF a THEN ELSE x := 1; END IF"), ["IF a THEN NULL", "ELSE x := 1", "END IF"]);
        assert_eq!(pieces("BEGIN IF a THEN END IF; END"), ["BEGIN IF a THEN NULL", "END IF", "END"]);
        assert_eq!(pieces("CASE x WHEN 1 THEN WHEN 2 THEN NULL; END CASE"), ["CASE x WHEN 1 THEN NULL", "WHEN 2 THEN NULL", "END CASE"]);
        assert_eq!(pieces("BEGIN ending := 1; END"), ["BEGIN ending := 1", "END"]);
        for body in [
            "BEGIN END",
            "DECLARE BEGIN END",
            "BEGIN LOOP END LOOP; END",
            "BEGIN FOR i IN 1..2 LOOP END LOOP; WHILE false LOOP END LOOP; END",
            "BEGIN NULL; EXCEPTION WHEN others THEN END",
            "BEGIN BEGIN END; IF true THEN ELSIF false THEN ELSE END IF; END",
            "BEGIN DECLARE BEGIN END; DECLARE x int; y int := 2; BEGIN x := y; END; END",
            "BEGIN <<a>> LOOP EXIT a; END LOOP a; <<b>> BEGIN EXIT b; END b; END",
        ] {
            assert!(parse_plpgsql(body).is_ok(), "{body}: {:?}", parse_plpgsql(body));
        }
        for body in ["BEGIN IF true THEN END; END", "BEGIN BEGIN END", "BEGIN ELSE END"] {
            assert!(parse_plpgsql(body).is_err(), "{body}");
        }
    }

    #[test]
    fn a_raise_is_read_in_each_of_its_forms() {
        let read = |text: &str| raise(text).unwrap_or_else(|e| panic!("{text}: {e:?}"));
        assert_eq!(read("RAISE"), PlStmt::Reraise);
        let PlStmt::Raise { level, format, args, condition, options } = read("raise notice 'it''s % of 100%%', f(a, 'b,c') using hint = 'x, y', ERRCODE := '22012'")
        else {
            panic!()
        };
        assert_eq!((level.as_str(), format.as_deref(), condition), ("NOTICE", Some("it's % of 100%%"), None));
        assert_eq!(args, ["f(a, 'b,c')"]);
        assert_eq!(options, [("HINT".to_string(), "'x, y'".to_string()), ("ERRCODE".to_string(), "'22012'".to_string())]);
        let condition = |text: &str| match read(text) {
            PlStmt::Raise { level, condition, format: None, .. } => (level, condition),
            other => panic!("{other:?}"),
        };
        assert_eq!(condition("RAISE division_by_zero"), ("EXCEPTION".into(), Some("division_by_zero".into())));
        assert_eq!(condition("RAISE WARNING SQLSTATE '45000'"), ("WARNING".into(), Some("45000".into())));
        assert_eq!(condition("RAISE USING message = 'm'"), ("EXCEPTION".into(), None));
        assert_eq!(condition("RAISE NOTICE USING message = 'm'"), ("NOTICE".into(), None));
        for (text, message) in [
            ("RAISE NOTICE 'a %'", "too few parameters specified for RAISE"),
            ("RAISE NOTICE 'a %%', 1", "too many parameters specified for RAISE"),
            ("RAISE 'a' USING bogus = 1", "unrecognized RAISE statement option at or near \"bogus\""),
            ("RAISE SQLSTATE '22'", "invalid SQLSTATE code"),
            ("RAISE NOTICE", "syntax error at or near \";\""),
        ] {
            assert_eq!(raise(text), Err(("42601", message.to_string())), "{text}");
        }
        assert_eq!(pieces("a%%b%c%"), ["a%b", "c", ""]);
    }

    #[test]
    fn a_declaration_keeps_what_it_says_of_its_type() {
        let read = |text: &str| declaration(text).unwrap();
        assert_eq!(read("x int = 4"), ("x".into(), "int".into(), Some("4".into())));
        assert_eq!(read("s  text  DEFAULT 'a := b'"), ("s".into(), "text".into(), Some("'a := b'".into())));
        let (_, ty, _) = read("\"My Var\" CONSTANT numeric(5, 2) NOT NULL := 1.5");
        assert_eq!(plain_type(&ty), ("numeric(5, 2)", true, true));
        assert_eq!(plain_type("int"), ("int", false, false));
        assert!(declaration("x").is_err() && declaration("x constant").is_err());
        // The names of a type taken from the catalogue stay as written.
        let (_, ty, _) = read("r CONSTANT T.\"C  d\"%Type NOT NULL := 1");
        assert_eq!(plain_type(&ty), ("t.\"C  d\"%type", true, true));
    }

    #[test]
    fn written_columns_are_no_variables() {
        let names = |text: &str| written_names(text).places.into_iter().map(|p| text[p].to_string()).collect::<Vec<_>>();
        assert_eq!(names("INSERT INTO a.t AS x (id, v) VALUES (id, v)"), ["(id, v)"]);
        assert_eq!(names("INSERT INTO t VALUES (id)"), Vec::<String>::new());
        assert_eq!(
            names("INSERT INTO t (id) SELECT id FROM s ON CONFLICT (id) DO UPDATE SET v = excluded.v, n = (n + 1) WHERE t.n = n"),
            ["(id)", "(id)", "v", "n"]
        );
        assert_eq!(names("UPDATE t SET (a, \"B\") = (1, 2), c = f(a, b) WHERE c = 1"), ["(a, \"B\")", "c"]);
        assert_eq!(written_names("UPDATE t SET (a, \"B\") = (1, 2), c = 3").assigned, ["a", "B", "c"]);
        assert!(written_names("SELECT 'INSERT INTO t (a) VALUES' || a").places.is_empty());
    }
}
