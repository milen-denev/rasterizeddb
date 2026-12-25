//! Where in the client's text an error points: the `P` field of an
//! `ErrorResponse`, which `psql` prints as `at character 30` (terse) or as a
//! caret under the statement, and drivers expose (`position`).
//!
//! PostgreSQL's parser knows the token each error came from. The engine
//! here reports by message, so the position is found back in the text from
//! what the message names: a column, relation, type, function or
//! `TABLESAMPLE` method's name, the literal an input error quotes, a
//! qualifier with no `FROM` entry: its first use outside quotes and
//! comments, which is the one PostgreSQL reports for a name used twice (it
//! reads the select list, then `WHERE`, in the order they are written).
//! Nothing found, no position, as before.

use crate::core::sql_scan::{is_identifier_byte, quoted_end, skip_comment};

/// An undefined-column message in PostgreSQL's words, `None` for one that
/// already is or is no such message. The engine's readers word it their
/// own way (`Column 'x' not found in schema`, an `ORDER BY` term "neither a
/// column nor a value", `column "x" of table "t"`); a client sees what
/// PostgreSQL says, which [`find`] also positions. `text` is the statement,
/// for the relation an `UPDATE` names.
pub(super) fn pg_wording(text: &str, message: &str) -> Option<String> {
    let plain = |name: &str| !name.is_empty() && name.bytes().all(|b| is_identifier_byte(b) || b == b'.');
    let column = |name: &str| match name.split_once('.') {
        Some(_) => format!("column {name} does not exist"),
        None => format!("column \"{name}\" does not exist"),
    };
    // Only a name: the same words about an expression (`Column 'x + 1' not
    // found`) also report one the reader cannot take, every column of it
    // present.
    if let Some(name) = message.strip_prefix("Column '").and_then(|r| r.strip_suffix("' not found in schema"))
        && plain(name)
    {
        return Some(column(name));
    }
    if let Some(rest) = message.strip_prefix("ORDER BY term '")
        && let Some((name, tail)) = rest.split_once('\'')
        && tail.ends_with(" is neither a column nor a value")
        && plain(name)
    {
        return Some(column(name));
    }
    if let Some(rest) = message.strip_prefix("column \"")
        && let Some((name, table)) = rest.split_once("\" of table \"")
        && let Some(table) = table.strip_suffix("\" does not exist")
    {
        return Some(format!("column \"{name}\" of relation \"{table}\" does not exist"));
    }
    if let Some(name) = message.strip_prefix("column '").and_then(|r| r.strip_suffix("' does not exist"))
        && plain(name)
    {
        // `UPDATE t SET nosuch = …`: PostgreSQL names the relation.
        let head = text.trim_start();
        if head.len() > 7 && head.as_bytes()[..7].eq_ignore_ascii_case(b"UPDATE ") {
            let table: String = head[7..].trim_start().bytes().take_while(|b| is_identifier_byte(*b) || *b == b'.').map(|b| b as char).collect();
            if !table.is_empty() {
                let table = table.rsplit('.').next().unwrap_or(&table).to_ascii_lowercase();
                return Some(format!("column \"{name}\" of relation \"{table}\" does not exist"));
            }
        }
        return Some(column(name));
    }
    None
}

/// What an error says beside its message: PostgreSQL's DETAIL and HINT, which
/// travel in the message inside the server.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Told<'m> {
    pub message: &'m str,
    pub detail: Option<String>,
    pub hint: Option<String>,
}

const CAST_IT: &str = "You will need to rewrite or cast the expression.";

/// How a message goes on that tells its row (`told_keys::with_its_row`).
pub(super) const ROW_FOLLOWS: &str = " (DETAIL: Failing row contains ";

/// `message (DETAIL: …)` as its two parts.
fn detailed(message: &str) -> Option<(&str, &str)> {
    message.strip_suffix(')')?.rsplit_once(" (DETAIL: ")
}

/// A refusal of a text that is no document (`json_text::refusal`): its
/// message, and its DETAIL and CONTEXT. Any other message as it is.
pub(super) fn of_a_document(message: &str) -> (&str, Option<(&str, &str)>) {
    use crate::core::json_text::REFUSED;
    let told = || {
        let rest = message.strip_prefix(REFUSED)?.strip_prefix(" (DETAIL: ")?;
        rest.strip_suffix(')')?.split_once(") (CONTEXT: ")
    };
    match told() {
        Some(told) => (REFUSED, Some(told)),
        None => (message, None),
    }
}

/// `message` taken apart. `called` is false where a function is named by a
/// statement about it (`DROP FUNCTION f()`), for which there is no advice.
pub(super) fn told<'m>(sqlstate: &str, message: &'m str, called: bool) -> Told<'m> {
    let sentence = |text: &str| {
        let mut text = text.to_string();
        if let Some(first) = text.get(..1).map(str::to_ascii_uppercase) {
            text.replace_range(..1, &first);
        }
        if !text.ends_with('.') {
            text.push('.');
        }
        text
    };
    // A text that is no document: both quote it.
    if let (said, Some((detail, _))) = of_a_document(message) {
        return Told { message: said, detail: Some(detail.to_string()), hint: None };
    }
    // (An exclusion's ends with a row's values.)
    if sqlstate == "23P01" {
        return Told { message, detail: None, hint: None };
    }
    // A row's values may say anything, a DETAIL or a HINT too.
    if let Some((head, detail)) = message.strip_suffix(')').and_then(|m| m.split_once(ROW_FOLLOWS)) {
        return Told { message: head, detail: Some(format!("{}{detail}", &ROW_FOLLOWS[" (DETAIL: ".len()..])), hint: None };
    }
    // What depends on something that is to go, each on a line of its own.
    if sqlstate == "2BP01"
        && message.starts_with("cannot drop ")
        && let Some(it) = message.find(" because other objects depend on ").map(|at| at + " because other objects depend on ".len())
        && let Some(colon) = message[it..].find(": ").map(|at| at + it)
    {
        let detail = &message[colon + 2..];
        let (detail, hint) = match detail.strip_suffix(')') {
            Some(d) if d.contains(" (HINT: ") => d.rsplit_once(" (HINT: ").map_or((detail, None), |(d, hint)| (d, Some(sentence(hint)))),
            Some(d) => (d.strip_suffix(" (use DROP ... CASCADE to drop the dependent objects too").unwrap_or(detail), None),
            None => (detail, None),
        };
        let hint = hint.unwrap_or_else(|| "Use DROP ... CASCADE to drop the dependent objects too.".to_string());
        return Told { message: &message[..colon], detail: Some(detail.to_string()), hint: Some(hint) };
    }
    if let Some((head, hint)) = message.strip_suffix(')').and_then(|m| m.rsplit_once(" (HINT: ")) {
        let (head, detail) = detailed(head).map_or((head, None), |(head, detail)| (head, Some(sentence(detail))));
        return Told { message: head, detail, hint: Some(sentence(hint)) };
    }
    if let Some((head, detail)) = detailed(message) {
        return Told { message: head, detail: Some(sentence(detail)), hint: None };
    }
    let plain = Told { message, detail: None, hint: None };
    let hint = |hint: String| Told { message, detail: None, hint: Some(hint) };
    match sqlstate {

        // One of several functions, by its name alone.
        "42725" if message.ends_with("\" is not unique") && !message.contains('(') => {
            hint("Specify the argument list to select the function unambiguously.".to_string())
        }
        // A value for an identity or a generated column. (Kept in one message
        // inside the server: the other front ends send all of it.)
        "428C9" => match message.rsplit_once(": it is ") {
            Some((head, what)) if head.starts_with("cannot insert a non-DEFAULT value into column \"") || head.ends_with(" can only be updated to DEFAULT") => {
                let column = head.find('"').and_then(|at| Some(&head[at..=head.rfind('"').filter(|end| *end > at)?])).unwrap_or_default();
                let (what, advice) = match what.strip_suffix(')').and_then(|w| w.rsplit_once(" (")) {
                    Some((what, advice)) => (what, Some(sentence(advice))),
                    None => (what, None),
                };
                Told { message: head, detail: Some(format!("Column {column} is {what}.")), hint: advice }
            }
            _ => plain,
        },
        "42804" => {
            let refused = [" cannot be implemented: ", " function result type: ", " expected record type: "];
            if let Some((at, words)) = refused.iter().find_map(|w| message.find(*w).map(|at| (at, *w)))
                && ["foreign key constraint \"", "structure of query does not match", "returned record type does not match"]
                    .iter()
                    .any(|head| message.starts_with(*head))
            {
                let colon = at + words.len() - ": ".len();
                return Told { message: &message[..colon], detail: Some(sentence(&message[colon + 2..])), hint: None };
            }
            let assigned = (message.starts_with("column \"") && message.contains("\" is of type "))
                || message.starts_with("subscripted assignment to \"");
            if assigned && message.contains("expression is of type ") { hint(CAST_IT.to_string()) } else { plain }
        }
        "42883" => {
            if let Some(operands) = message.strip_prefix("operator does not exist: ") {
                // `- text`: an operator before its one operand.
                let one = operands.starts_with(|c: char| "+-*/<>=~!@#%^&|`?".contains(c));
                return hint(match one {
                    true => "No operator matches the given name and argument type. You might need to add an explicit type cast.".to_string(),
                    false => "No operator matches the given name and argument types. You might need to add explicit type casts.".to_string(),
                });
            }
            let kind = ["function", "procedure"].into_iter().find(|kind| {
                message.strip_prefix(*kind).is_some_and(|m| m.starts_with(' ')) && message.ends_with(") does not exist")
            });
            match kind {
                Some(kind) if called => {
                    hint(format!("No {kind} matches the given name and argument types. You might need to add explicit type casts."))
                }
                _ => plain,
            }
        }
        _ => plain,
    }
}

/// Whether `text` says something about functions rather than calling one.
pub(super) fn is_about_functions(text: &str) -> bool {
    let text = crate::core::sql_scan::after_leading_comments(text.trim_start());
    ["DROP", "ALTER", "COMMENT", "GRANT", "REVOKE", "SECURITY", "CREATE"]
        .iter()
        .any(|w| crate::core::sql_scan::starts_with_keyword(text, w))
}

/// `message` without the words of the reader that met the error, or the column
/// a value was refused for, where what is left is PostgreSQL's whole message.
pub(super) fn plain_words(message: &str) -> &str {
    let mut rest = message;
    while let Some(inner) = ["could not compile the query plan: ", "subquery failed: "].iter().find_map(|w| rest.strip_prefix(*w)) {
        rest = inner;
    }
    if let Some(refused) = without_its_column(rest) {
        return refused;
    }
    let whole = of_a_document(rest).1.is_some()
        || rest.starts_with("operator does not exist: ")
        || (rest.starts_with("argument of ") && rest.contains(" must be type boolean, not type "));
    if whole { rest } else { message }
}

/// A value's refusal without the ` for column "a"` it ends in
/// (`value_codec::refusal_for_column`); `None` for any other message, some of
/// which PostgreSQL ends so too (`missing data for column "a"`).
fn without_its_column(message: &str) -> Option<&str> {
    const REFUSALS: [&str; 5] = [
        "invalid input syntax for type ",
        "date/time field value out of range: ",
        "interval field value out of range: ",
        "malformed array literal: ",
        crate::core::value_codec::NUMERIC_SPECIAL_REFUSAL,
    ];
    let past_its_range = || message.starts_with(['"', 'v']) && message.contains("\" is out of range for type ");
    if !message.ends_with('"') || !(REFUSALS.iter().any(|start| message.starts_with(start)) || past_its_range()) {
        return None;
    }
    let at = message.rfind(" for column \"")?;
    (at + " for column \"".len() + 1 < message.len()).then(|| &message[..at])
}

/// PostgreSQL's error for a cast, or a column, of `text` to a type there is
/// none of, whichever reader met it and however it worded that: 42704, or
/// 3F000 where the type's schema is what does not exist. `held` tells of a
/// type a client made.
pub(super) fn missing_type(text: &str, message: &str, held: &dyn Fn(&str) -> bool) -> Option<(&'static str, String)> {
    const SCHEMAS: [&str; 3] = ["public", "pg_catalog", "information_schema"];
    let quoted = |start: &str, end: &str| Some(&message[message.find(start)? + start.len()..]).and_then(|r| r.split_once(end)).map(|(n, _)| n);
    let written = if let Some(name) =
        message.strip_suffix("\" does not exist").and_then(|m| m.rsplit_once("type \"")).filter(|(head, _)| head.is_empty() || head.ends_with(": "))
    {
        name.1
    } else if let Some(name) = quoted("unknown type '", "' in a cast") {
        name
    } else if let Some(name) = quoted("cast to '", "' is not supported yet").or_else(|| quoted("column type '", "' is not supported yet")) {
        name
    } else if message.ends_with("' not found in schema") {
        let item = message[..message.len() - "' not found in schema".len()].split_once('\'')?.1;
        // (`id::nosuch AS x`: up to the name's end.)
        let ty = item.rsplit_once("::")?.1.trim_start();
        let end = ty.bytes().take_while(|b| is_identifier_byte(*b) || matches!(b, b'.' | b'"' | b'[' | b']')).count();
        &ty[..end]
    } else {
        return None;
    };
    let (written, array) = match written.trim().strip_suffix("[]") {
        Some(element) => (element, "[]"),
        None => (written.trim(), ""),
    };
    let (mut schema, name) = match written.rsplit_once('.') {
        Some((schema, name)) => (Some(schema.trim_matches('"').to_ascii_lowercase()), name),
        None => (None, written),
    };
    let mut name = name.trim_matches('"').to_string();
    if name.is_empty() || !name.bytes().all(is_identifier_byte) {
        return None;
    }
    // As the client wrote it: a reader may have kept the schema for the type,
    // dropped it, or folded the name.
    let bytes = text.as_bytes();
    let found = scan(text, |i| {
        if bytes[i] == b'\'' {
            return false;
        }
        let Some((first, end)) = name_at(text, i) else { return false };
        let qualified = (bytes.get(end) == Some(&b'.')).then(|| name_at(text, end + 1)).flatten();
        let named = |n: &str| n.eq_ignore_ascii_case(&name);
        match (schema.clone(), qualified) {
            (None, Some((second, _))) if (named(&first) && after_cast(text, i)) || (named(&second) && SCHEMAS.contains(&first.as_str())) => {
                (schema, name) = (Some(first), second);
                true
            }
            (Some(s), Some((second, _))) if first.eq_ignore_ascii_case(&s) && named(&second) => {
                name = second;
                true
            }
            (None, None) if named(&first) => {
                name = first;
                true
            }
            _ => false,
        }
    });
    if found.is_none() {
        name.make_ascii_lowercase();
    }
    if held(&name) {
        return None;
    }
    match schema {
        Some(schema) if !SCHEMAS.contains(&schema.as_str()) => Some(("3F000", format!("schema \"{schema}\" does not exist"))),
        schema => {
            let spelled = if name.bytes().all(|b| is_identifier_byte(b) && !b.is_ascii_uppercase()) { name.clone() } else { format!("\"{name}\"") };
            crate::core::rql::expr::no_such_type(&spelled)?;
            let schema = schema.map(|s| s + ".").unwrap_or_default();
            Some(("42704", format!("type \"{schema}{name}{array}\" does not exist")))
        }
    }
}

/// Whether a type is what is written at `at`: after `::`, or the `AS` of a
/// `CAST`.
fn after_cast(text: &str, at: usize) -> bool {
    let before = text[..at].trim_end();
    before.ends_with("::") || before.len() >= 3 && before.is_char_boundary(before.len() - 3) && before[before.len() - 3..].eq_ignore_ascii_case(" as")
}

/// The 1-based character position in `text` of what `message` names, `None`
/// when it names nothing found.
pub(super) fn find(text: &str, message: &str) -> Option<usize> {
    let byte = locate(text, message)?;
    Some(text[..byte].chars().count() + 1)
}

fn locate(text: &str, message: &str) -> Option<usize> {
    // The literal that is no document, told by what is wrong in it.
    if let (_, Some((detail, context))) = of_a_document(message) {
        let bytes = text.as_bytes();
        let faulty = |value: &str| crate::core::json_text::fault(value).is_some_and(|(d, c)| d == detail && c == context);
        let mut escaped = false;
        let at = scan(text, |i| {
            if bytes[i] != b'\'' {
                return false;
            }
            escaped = crate::core::sql_scan::is_escape_string_quote(bytes, i);
            let end = crate::core::sql_scan::string_literal_end(bytes, i, escaped);
            let body = &text[i + 1..body_end(bytes, i, end, b'\'')];
            match escaped {
                true => crate::core::value_codec::unescape_e_string(body).is_ok_and(|value| faulty(&value)),
                false => faulty(&body.replace("''", "'")),
            }
        })?;
        return Some(at - usize::from(escaped));
    }
    // The literal an input error quotes: `invalid input value for enum t:
    // "x"`, `invalid input syntax for type integer: "x"`.
    if message.starts_with("invalid input value for enum ") || message.starts_with("invalid input syntax for type ") {
        let value = quoted_tail(message)?;
        return literal(text, &value);
    }
    // `column "x" of relation "t" does not exist`: at the column.
    if let Some(rest) = message.strip_prefix("column \"")
        && let Some((name, _)) = rest.split_once("\" of relation \"")
    {
        return word(text, name, Some(false));
    }
    // `column "x" does not exist`, `column t.x does not exist`.
    if let Some(rest) = message.strip_prefix("column ")
        && let Some(name) = rest.strip_suffix(" does not exist")
    {
        let name = name.trim_matches('"');
        return match name.split_once('.') {
            Some((qualifier, column)) => qualified(text, qualifier, column),
            None => word(text, name, Some(false)),
        };
    }
    if let Some(name) = between(message, "type \"", "\" does not exist") {
        let name = name.strip_suffix("[]").unwrap_or(name);
        return match name.split_once('.') {
            Some((schema, name)) => qualified(text, schema, name),
            None => word(text, name, Some(false)),
        };
    }
    if let Some(schema) = between(message, "schema \"", "\" does not exist") {
        return qualifier_use(text, schema);
    }
    if let Some(name) = between(message, "relation \"", "\" does not exist")
        .or_else(|| between(message, "column reference \"", "\" is ambiguous"))
    {
        let name = name.rsplit('.').next().unwrap_or(name);
        return word(text, name, Some(false));
    }
    if let Some(qualifier) = between(message, "missing FROM-clause entry for table \"", "\"") {
        return qualifier_use(text, qualifier);
    }
    if message.starts_with("aggregate function") || message.starts_with("window function") {
        let (at, (_, said)) = crate::core::rql::outer_aggregates::misplaced(text, &|_| None)?;
        return (said == message).then_some(at);
    }
    if let Some(name) = between(message, "tablesample method ", " does not exist") {
        return word(text, name, None);
    }
    // `function f(integer) does not exist`.
    if let Some(rest) = message.strip_prefix("function ")
        && rest.ends_with(" does not exist")
        && let Some(open) = rest.find('(')
        && !is_about_functions(text)
    {
        return match rest[..open].split_once('.') {
            // `public.f(1)`: at the qualifier, where PostgreSQL points.
            Some((qualifier, name)) => qualified(text, qualifier, name),
            None => word(text, &rest[..open], Some(true)),
        };
    }
    None
}

/// The text between `start` and `end` in `message`, when it is one name.
fn between<'m>(message: &'m str, start: &str, end: &str) -> Option<&'m str> {
    let rest = message.strip_prefix(start)?;
    let name = rest.strip_suffix(end).or_else(|| rest.split_once(end).map(|(n, _)| n))?;
    (!name.is_empty() && !name.contains(' ')).then_some(name)
}

/// The value quoted at the end of a message: `…: "x"`.
fn quoted_tail(message: &str) -> Option<String> {
    let at = message.find(": \"")?;
    let inner = message[at + 3..].strip_suffix('"')?;
    Some(inner.to_string())
}

/// The first place outside comments (and inside no literal or quoted name
/// but at its opening quote) a predicate accepts, by byte.
fn scan(text: &str, mut accept: impl FnMut(usize) -> bool) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = skip_comment(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'"' {
            // A quoted identifier is a name: tried at its opening quote.
            if accept(i) {
                return Some(i);
            }
            i = quoted_end(bytes, i, b'"');
            continue;
        }
        if bytes[i] == b'\'' {
            if accept(i) {
                return Some(i);
            }
            i = quoted_end(bytes, i, b'\'');
            continue;
        }
        if accept(i) {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Where the body of the quoted run from `start` to `end` stops: before its
/// closing quote, or at `end` when it has none. An unclosed quote runs to the
/// end of the text, and `end - 1` was then inside a multi-byte character
/// that ended it, a panic (protocheck's wire fuzzer, seed 13).
fn body_end(bytes: &[u8], start: usize, end: usize, quote: u8) -> usize {
    if end >= start + 2 && bytes[end - 1] == quote { end - 1 } else { end.max(start + 1) }
}

/// The name at `i`, as written (`x`, `"X"`), with where it ends.
fn name_at(text: &str, i: usize) -> Option<(String, usize)> {
    let bytes = text.as_bytes();
    if bytes.get(i) == Some(&b'"') {
        let end = quoted_end(bytes, i, b'"');
        return Some((text[i + 1..body_end(bytes, i, end, b'"')].replace("\"\"", "\""), end));
    }
    if i > 0 && (is_identifier_byte(bytes[i - 1]) || bytes[i - 1] == b'$') {
        return None;
    }
    let n = bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
    (n > 0 && !bytes[i].is_ascii_digit()).then(|| (text[i..i + n].to_ascii_lowercase(), i + n))
}

/// `name` used as a whole word: a call when `call` is `Some(true)`, no call
/// when `Some(false)`, either for `None`. Not after a `.`, where it is a
/// column of something else.
fn word(text: &str, name: &str, call: Option<bool>) -> Option<usize> {
    let bytes = text.as_bytes();
    scan(text, |i| {
        if bytes[i] == b'\'' || (i > 0 && bytes[i - 1] == b'.') {
            return false;
        }
        let Some((found, end)) = name_at(text, i) else { return false };
        let same = if bytes[i] == b'"' { found == name } else { found == name.to_ascii_lowercase() };
        // `… AS b` names an output column; a reference to `b` is elsewhere.
        let output_name = || {
            // By bytes: a multi-byte character may end the text before.
            let before = text[..i].trim_end().as_bytes();
            before.len() >= 2
                && before[before.len() - 2..].eq_ignore_ascii_case(b"as")
                && !before[..before.len() - 2].last().is_some_and(|b| is_identifier_byte(*b))
        };
        same && bytes.get(end) != Some(&b'.')
            && call.is_none_or(|c| c == text[end..].trim_start().starts_with('('))
            && !(call == Some(false) && output_name())
    })
}

/// `qualifier.column`, at the qualifier.
fn qualified(text: &str, qualifier: &str, column: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    scan(text, |i| {
        if bytes[i] == b'\'' || (i > 0 && bytes[i - 1] == b'.') {
            return false;
        }
        let Some((q, end)) = name_at(text, i) else { return false };
        if q != qualifier.to_ascii_lowercase() || bytes.get(end) != Some(&b'.') {
            return false;
        }
        name_at(text, end + 1).is_some_and(|(c, _)| c == column.to_ascii_lowercase())
    })
}

/// A qualifier used before a `.`.
fn qualifier_use(text: &str, qualifier: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    scan(text, |i| {
        if bytes[i] == b'\'' || (i > 0 && bytes[i - 1] == b'.') {
            return false;
        }
        name_at(text, i).is_some_and(|(q, end)| q == qualifier.to_ascii_lowercase() && bytes.get(end) == Some(&b'.'))
    })
}

/// The string literal `'value'`, at its opening quote.
fn literal(text: &str, value: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    scan(text, |i| {
        if bytes[i] != b'\'' {
            return false;
        }
        let end = quoted_end(bytes, i, b'\'');
        text[i + 1..body_end(bytes, i, end, b'\'')].replace("''", "'") == value
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_that_is_no_document_is_told_in_fields() {
        let message = crate::core::json_text::refusal("{it's", "");
        let wrapped = format!("could not compile the query plan: {message}");
        assert_eq!(plain_words(&wrapped), message);
        assert_eq!(plain_words(&format!("{message} for column \"a\"")), message);
        let read = told("22P02", &message, true);
        assert_eq!((read.message, read.detail.as_deref()), ("invalid input syntax for type json", Some("Token \"it\" is invalid.")));
        assert_eq!(of_a_document(&message).1.map(|(_, context)| context), Some("JSON data, line 1: {it..."));
        assert_eq!(find("SELECT '1', '{it''s'::json", &message), Some(13));
        assert_eq!(find("SELECT E'{it\\'s'::json", &message), Some(8));
        assert_eq!(super::super::sqlstate_for(&message), "22P02");
    }

    #[test]
    fn an_unclosed_quote_ending_in_a_wide_character_is_no_panic() {
        for text in ["SELECT \"ab\u{20ac}", "SELECT 'ab\u{20ac}", "SELECT \"", "SELECT '", "SELECT \"\u{e9}"] {
            let _ = name_at(text, 7);
            let _ = literal(text, "ab\u{20ac}");
            let _ = word(text, "ab\u{20ac}", None);
        }
        assert_eq!(name_at("SELECT \"ab\u{20ac}", 7).map(|(n, _)| n), Some("ab\u{20ac}".to_string()));
        assert_eq!(name_at("SELECT \"ab\" x", 7).map(|(n, _)| n), Some("ab".to_string()));
        assert_eq!(literal("SELECT 'ab'", "ab"), Some(7));
    }

    #[test]
    fn positions_are_postgresql_s() {
        // Each is PostgreSQL 17's position for the same statement.
        assert_eq!(find("SELECT nosuch FROM t", "column \"nosuch\" does not exist"), Some(8));
        assert_eq!(find("SELECT 1 FROM ga WHERE nosuch = 1", "column \"nosuch\" does not exist"), Some(24));
        assert_eq!(find("SELECT t.zz FROM t", "column t.zz does not exist"), Some(8));
        assert_eq!(find("SELECT id FROM te2 WHERE m > 'glad'", "invalid input value for enum feel: \"glad\""), Some(30));
        assert_eq!(find("SELECT enum_first('x'::ef)", "invalid input value for enum ef: \"x\""), Some(19));
        assert_eq!(find("SELECT * FROM nosuch", "relation \"nosuch\" does not exist"), Some(15));
        assert_eq!(find("SELECT count(*) FROM ts TABLESAMPLE foo (1)", "tablesample method foo does not exist"), Some(37));
        assert_eq!(find("SELECT x.a FROM t", "missing FROM-clause entry for table \"x\""), Some(8));
        assert_eq!(find("SELECT max(id) FROM ts t JOIN ts u ON t.id = u.id", "column reference \"id\" is ambiguous"), Some(12));
        assert_eq!(find("SELECT nofn(1)", "function nofn(integer) does not exist"), Some(8));
        // Counted in characters, not bytes.
        assert_eq!(find("SELECT 'é', nosuch FROM t", "column \"nosuch\" does not exist"), Some(13));
        // An output name is no reference; a qualified call is at its qualifier.
        assert_eq!(find("SELECT a + 1 AS b FROM fx ORDER BY b + nosuch", "column \"b\" does not exist"), Some(36));
        assert_eq!(find("SELECT a AS é, b FROM fx", "column \"b\" does not exist"), Some(16));
        assert_eq!(find("SELECT public.nofn(1)", "function public.nofn(integer) does not exist"), Some(8));
    }

    #[test]
    fn engine_wording_becomes_postgresql_s() {
        assert_eq!(pg_wording("", "Column 'nosuch' not found in schema").as_deref(), Some("column \"nosuch\" does not exist"));
        assert_eq!(pg_wording("", "Column 'ep.zz' not found in schema").as_deref(), Some("column ep.zz does not exist"));
        assert_eq!(
            pg_wording("", "ORDER BY term 'nosuch' is not a column and could not be read as an expression: 'nosuch' is neither a column nor a value").as_deref(),
            Some("column \"nosuch\" does not exist")
        );
        assert_eq!(
            pg_wording("", "column \"nosuch\" of table \"ep\" does not exist").as_deref(),
            Some("column \"nosuch\" of relation \"ep\" does not exist")
        );
        assert_eq!(
            pg_wording("UPDATE ep SET nosuch = 1", "column 'nosuch' does not exist").as_deref(),
            Some("column \"nosuch\" of relation \"ep\" does not exist")
        );
        assert_eq!(pg_wording("", "Column 'a + b' not found in schema"), None);
        assert_eq!(find("INSERT INTO ep (id, nosuch) VALUES (1, 2)", "column \"nosuch\" of relation \"ep\" does not exist"), Some(21));
        assert_eq!(find("UPDATE ep SET nosuch = 1", "column \"nosuch\" of relation \"ep\" does not exist"), Some(15));
    }

    #[test]
    fn a_type_there_is_none_of_is_named_however_it_was_met() {
        let missing = |text: &str, message: &str| missing_type(text, message, &|name| name == "mood");
        let no_type = |name: &str| Some(("42704", format!("type \"{name}\" does not exist")));
        let no_schema = Some(("3F000", "schema \"nosuch\" does not exist".to_string()));
        for (text, message, want) in [
            ("SELECT id::nosuch FROM t", "Column 'id::nosuch' not found in schema", no_type("nosuch")),
            ("SELECT id::nosuch AS x FROM t", "Column 'id::nosuch AS x' not found in schema", no_type("nosuch")),
            ("SELECT * FROM t WHERE id::NoSuch = 1", "unknown type 'NoSuch' in a cast", no_type("nosuch")),
            ("SELECT id::nosuch[] FROM t", "type \"nosuch[]\" does not exist", no_type("nosuch[]")),
            ("SELECT id::public.nosuch FROM t", "type \"public.nosuch\" does not exist", no_type("public.nosuch")),
            ("SELECT 'a'::pg_catalog.nosuch", "type \"nosuch\" does not exist", no_type("pg_catalog.nosuch")),
            ("INSERT INTO t SELECT id::nosuch FROM t", "subquery failed: type \"nosuch\" does not exist", no_type("nosuch")),
            ("CREATE TABLE t (x nosuch)", "column type 'NOSUCH' is not supported yet", no_type("nosuch")),
            ("CREATE TABLE t (x nosuch.y)", "column type 'NOSUCH.Y' is not supported yet", no_schema.clone()),
            ("SELECT 1::nosuch.x", "cast to 'nosuch.x' is not supported yet", no_schema.clone()),
            ("SELECT id::nosuch.x FROM t", "Column 'id::nosuch.x' not found in schema", no_schema.clone()),
            ("SELECT * FROM t WHERE id::nosuch.x = 1", "unknown type 'nosuch' in a cast", no_schema.clone()),
            // A type there is, and what is no cast at all.
            ("SELECT * FROM t WHERE e::mood = 1", "unknown type 'mood' in a cast", None),
            ("SELECT id::xml FROM t", "Column 'id::xml' not found in schema", None),
            ("SELECT nosuch FROM t", "Column 'nosuch' not found in schema", None),
        ] {
            assert_eq!(missing(text, message), want, "{text}");
        }
        assert_eq!(find("SELECT id::public.nosuch FROM t", "type \"public.nosuch\" does not exist"), Some(12));
        assert_eq!(find("SELECT 1::nosuch.x", "schema \"nosuch\" does not exist"), Some(11));
        assert_eq!(find("SELECT id::nosuch[] FROM t", "type \"nosuch[]\" does not exist"), Some(12));
    }

    #[test]
    fn a_detail_and_a_hint_are_fields_of_their_own() {
        let parts = |code: &str, message: &str| {
            let told = told(code, message, true);
            (told.message.to_string(), told.detail, told.hint)
        };
        let s = str::to_string;
        for (code, message, want) in [
            (
                "42804",
                "column \"n\" is of type integer but expression is of type text",
                ("column \"n\" is of type integer but expression is of type text", None, Some(CAST_IT)),
            ),
            (
                "42804",
                "structure of query does not match function result type: Number of returned columns (1) does not match expected column count (2)",
                (
                    "structure of query does not match function result type",
                    Some("Number of returned columns (1) does not match expected column count (2)."),
                    None,
                ),
            ),
            (
                "42804",
                "column \"t\" cannot be cast automatically to type integer (HINT: you might need to specify \"USING t::integer\")",
                (
                    "column \"t\" cannot be cast automatically to type integer",
                    None,
                    Some("You might need to specify \"USING t::integer\"."),
                ),
            ),
            (
                "42883",
                "operator does not exist: - text",
                (
                    "operator does not exist: - text",
                    None,
                    Some("No operator matches the given name and argument type. You might need to add an explicit type cast."),
                ),
            ),
            ("42804", "UNION types integer and text cannot be matched", ("UNION types integer and text cannot be matched", None, None)),
            (
                "428C9",
                "cannot insert a non-DEFAULT value into column \"g\": it is an identity column defined as GENERATED ALWAYS (use OVERRIDING SYSTEM VALUE to override)",
                (
                    "cannot insert a non-DEFAULT value into column \"g\"",
                    Some("Column \"g\" is an identity column defined as GENERATED ALWAYS."),
                    Some("Use OVERRIDING SYSTEM VALUE to override."),
                ),
            ),
            (
                "428C9",
                "column \"g\" can only be updated to DEFAULT: it is a generated column",
                ("column \"g\" can only be updated to DEFAULT", Some("Column \"g\" is a generated column."), None),
            ),
            ("XX000", "a (HINT: b", ("a (HINT: b", None, None)),
        ] {
            assert_eq!(parts(code, message), (s(want.0), want.1.map(s), want.2.map(s)), "{message}");
        }
        assert_eq!(told("42883", "function f() does not exist", false).hint, None);
        let why = "cannot drop table t because other objects depend on it";
        for (message, detail) in [
            ("view v depends on table t (use DROP ... CASCADE to drop the dependent objects too)", "view v depends on table t"),
            ("constraint c on table u depends on table t (HINT: use DROP ... CASCADE to drop the dependent objects too)", "constraint c on table u depends on table t"),
            ("function f(t) depends on table t\nview v depends on table t", "function f(t) depends on table t\nview v depends on table t"),
        ] {
            let message = format!("{why}: {message}");
            let hint = Some("Use DROP ... CASCADE to drop the dependent objects too.".to_string());
            assert_eq!(told("2BP01", &message, true), Told { message: why, detail: Some(detail.to_string()), hint });
        }
        assert_eq!(plain_words("could not compile the query plan: operator does not exist: integer = text"), "operator does not exist: integer = text");
        assert_eq!(plain_words("could not compile the query plan: x"), "could not compile the query plan: x");
        for (message, plain) in [
            ("invalid input syntax for type integer: \"x\" for column \"a\"", "invalid input syntax for type integer: \"x\""),
            ("value \"99999\" is out of range for type smallint for column \"a\"", "value \"99999\" is out of range for type smallint"),
            ("\"1e400\" is out of range for type double precision for column \"a\"", "\"1e400\" is out of range for type double precision"),
            ("missing data for column \"a\"", "missing data for column \"a\""),
            ("invalid input syntax for type integer: \"x\"", "invalid input syntax for type integer: \"x\""),
        ] {
            assert_eq!(plain_words(message), plain);
        }
        assert_eq!(plain_words("subquery failed: argument of AND must be type boolean, not type integer"), "argument of AND must be type boolean, not type integer");
    }

    #[test]
    fn the_first_use_or_none() {
        assert_eq!(find("SELECT a FROM t WHERE a = 1", "column \"a\" does not exist"), Some(8));
        assert_eq!(find("SELECT 'nosuch' FROM t", "column \"nosuch\" does not exist"), None);
        assert_eq!(find("SELECT 1", "some other error"), None);
    }
}
