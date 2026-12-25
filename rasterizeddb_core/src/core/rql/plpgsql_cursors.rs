//! Reading PL/pgSQL's cursors: `c CURSOR (a int) FOR SELECT …`, `OPEN`,
//! `FETCH`, `MOVE` and `CLOSE`. They are run by `pgwire::plpgsql_cursors`.

use crate::core::rql::triggers::{PlStmt, Refusal, head, keyword_at, name_of};
use crate::core::sql_scan::{matching_close, quoted_end, split_top_level};

/// Between the parts of a bound cursor's declaration, which stands where a
/// variable's type does. No body's text holds one.
const SEP: char = '\u{1}';
const MARK: &str = "cursor\u{1}";

/// The type a cursor's variable has.
pub(crate) const REFCURSOR: &str = "refcursor";

/// What a cursor is declared `FOR`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Definition {
    /// `SCROLL`, `NO SCROLL` or nothing.
    pub scroll: String,
    /// Its arguments, by name and type.
    pub args: Vec<(String, String)>,
    pub query: String,
}

/// What an `OPEN` opens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Opened {
    /// What the cursor is declared for, with the arguments that are given.
    Bound(Option<String>),
    Query(String),
    /// `FOR EXECUTE expression [USING …]`.
    Computed(String),
}

fn near(text: &str) -> Refusal {
    let word = text.split(|c: char| c.is_whitespace() || c == '(' || c == ',').next().unwrap_or("");
    ("42601", format!("syntax error at or near \"{}\"", if word.is_empty() { ";" } else { word }))
}

/// `[NO] SCROLL` off the front of `text`.
fn scroll_of(text: &str) -> (&'static str, &str) {
    if head(text) == "SCROLL" {
        return ("SCROLL", text[6..].trim_start());
    }
    if head(text) == "NO" {
        let after = text[2..].trim_start();
        if head(after) == "SCROLL" {
            return ("NO SCROLL", after[6..].trim_start());
        }
    }
    ("", text)
}

/// `(…)` off the front of `text`: what is in it, and what follows.
fn in_parentheses(text: &str) -> Result<(Option<&str>, &str), Refusal> {
    if !text.starts_with('(') {
        return Ok((None, text));
    }
    let close = matching_close(text, 0).ok_or_else(|| near(text))?;
    Ok((Some(text[1..close].trim()), text[close + 1..].trim_start()))
}

/// The type a variable is declared with by `rest`, what follows its name,
/// when that makes it a cursor bound to a query.
pub(crate) fn declared(rest: &str) -> Option<Result<String, Refusal>> {
    let (scroll, text) = scroll_of(rest.trim());
    if head(text) != "CURSOR" {
        return None;
    }
    let read = || {
        let (args, text) = in_parentheses(text["CURSOR".len()..].trim_start())?;
        let query = match head(text).as_str() {
            "FOR" => text[3..].trim(),
            "IS" => text[2..].trim(),
            _ => return Err(near(text)),
        };
        if query.is_empty() {
            return Err(near(""));
        }
        let declared = format!("{MARK}{scroll}{SEP}{}{SEP}{query}", args.unwrap_or_default());
        for arg in split_top_level(args.unwrap_or_default(), b',') {
            if let Some(at) = keyword_at(arg, "DEFAULT") {
                return Err(near(&arg[at..]));
            }
            if !arg.contains(char::is_whitespace) {
                return Err(near(""));
            }
        }
        Ok(declared)
    };
    Some(read())
}

/// The cursor a declared type `ty` is, `None` for any other type.
pub(crate) fn definition(ty: &str) -> Option<Definition> {
    let mut parts = ty.strip_prefix(MARK)?.splitn(3, SEP);
    let (scroll, args, query) = (parts.next()?, parts.next()?, parts.next()?);
    let args = split_top_level(args, b',').into_iter().filter_map(|arg| {
        let end = if arg.starts_with('"') { quoted_end(arg.as_bytes(), 0, b'"') } else { arg.find(char::is_whitespace)? };
        let ty = arg[end..].split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_lowercase();
        Some((name_of(&arg[..end]), ty))
    });
    Some(Definition { scroll: scroll.to_string(), args: args.collect(), query: query.to_string() })
}

/// Whether the declared type `ty` is a cursor's.
pub(crate) fn is_bound(ty: &str) -> bool {
    ty.starts_with(MARK)
}

/// A cursor's name off the front of `text`, and what follows it.
fn named(text: &str) -> Result<(String, &str), Refusal> {
    let text = text.trim_start();
    let bytes = text.as_bytes();
    let mut end = 0;
    while end < bytes.len() && !bytes[end].is_ascii_whitespace() && bytes[end] != b'(' {
        end = if bytes[end] == b'"' { quoted_end(bytes, end, b'"').max(end + 1) } else { end + 1 };
    }
    let name = &text[..end];
    if name.is_empty() {
        return Err(near(text));
    }
    // (`block.c` keeps its block.)
    let name = match name.contains('.') {
        true => name.to_ascii_lowercase(),
        false => name_of(name),
    };
    Ok((name, text[end..].trim_start()))
}

/// `OPEN c [(…)]`, `OPEN c [[NO] SCROLL] FOR query`.
pub(crate) fn open(item: &str) -> Result<PlStmt, Refusal> {
    let (cursor, rest) = named(&item["OPEN".len()..])?;
    let (scroll, after) = scroll_of(rest);
    if head(after) == "FOR" && !after.starts_with('(') {
        let query = after[3..].trim();
        let of = match head(query).as_str() {
            "" if query.is_empty() => return Err(near("")),
            "EXECUTE" => Opened::Computed(query[7..].trim().to_string()),
            _ => Opened::Query(query.to_string()),
        };
        return Ok(PlStmt::Open { cursor, scroll: scroll.to_string(), of });
    }
    let (args, after) = in_parentheses(rest)?;
    if !after.is_empty() {
        return Err(near(after));
    }
    Ok(PlStmt::Open { cursor, scroll: String::new(), of: Opened::Bound(args.map(str::to_string)) })
}

/// `FETCH [way { FROM | IN }] c INTO targets`, and `MOVE` without targets.
pub(crate) fn fetch(item: &str, moving: bool) -> Result<PlStmt, Refusal> {
    let mut text = item[if moving { "MOVE".len() } else { "FETCH".len() }..].trim();
    let mut targets = Vec::new();
    if !moving {
        let into = keyword_at(text, "INTO").ok_or_else(|| near(""))?;
        targets = text[into + 4..].split(',').map(|t| t.trim().to_ascii_lowercase()).filter(|t| !t.is_empty()).collect();
        if targets.is_empty() || targets.iter().any(|t| !t.contains('"') && t.contains(char::is_whitespace)) {
            return Err(("42601", format!("FETCH … INTO names no variable: {item}")));
        }
        text = text[..into].trim_end();
    }
    let from = ["FROM", "IN"].iter().filter_map(|w| Some((keyword_at(text, w)?, w.len()))).min();
    let (way, cursor) = from.map_or(("", text), |(at, len)| (text[..at].trim(), &text[at + len..]));
    let (cursor, rest) = named(cursor)?;
    if !rest.is_empty() {
        let after = rest.split_whitespace().next().unwrap_or("");
        return Err(("42601", format!("expected FROM or IN at or near \"{after}\"")));
    }
    let word = head(way);
    let count = way[word.len().min(way.len())..].trim();
    let one = |way: &str| (way.to_string(), None);
    let of = |way: &str, count: &str| (way.to_string(), Some(count.to_string()));
    let (way, count) = match word.as_str() {
        "" if way.is_empty() => one("NEXT"),
        "NEXT" | "PRIOR" | "FIRST" | "LAST" if count.is_empty() => one(&word),
        "ALL" if count.is_empty() => one("FORWARD ALL"),
        "ABSOLUTE" | "RELATIVE" if !count.is_empty() => of(&word, count),
        "FORWARD" | "BACKWARD" => match count {
            "" => one(&word),
            count if count.eq_ignore_ascii_case("ALL") => one(&format!("{word} ALL")),
            count => of(&word, count),
        },
        "NEXT" | "PRIOR" | "FIRST" | "LAST" | "ALL" | "ABSOLUTE" | "RELATIVE" => return Err(near(count)),
        _ => of("FORWARD", way),
    };
    // Judged by its form, `FORWARD 1` too.
    if !moving && (way.ends_with(" ALL") || (count.is_some() && way.ends_with("WARD"))) {
        return Err(("0A000", "FETCH statement cannot return multiple rows".to_string()));
    }
    Ok(PlStmt::Fetch { cursor, way, count, targets, moving })
}

/// `CLOSE c`.
pub(crate) fn close(item: &str) -> Result<PlStmt, Refusal> {
    let (cursor, rest) = named(&item["CLOSE".len()..])?;
    if !rest.is_empty() {
        return Err(near(rest));
    }
    Ok(PlStmt::Close(cursor))
}

/// The cursor a `FOR … IN` goes over and its arguments, where `source` can
/// be one: a name, with or without parentheses.
pub(crate) fn looped(source: &str) -> Option<(String, Option<&str>)> {
    let (name, rest) = named(source).ok()?;
    let (args, rest) = in_parentheses(rest).ok()?;
    rest.is_empty().then_some((name, args))
}

/// The expressions `args` gives the arguments of the cursor `name`, in the
/// order they are declared.
pub(crate) fn given(name: &str, args: Option<&str>, of: &Definition) -> Result<Vec<String>, Refusal> {
    let refused = |message: String| Err(("42601", message));
    let args = match args {
        None if of.args.is_empty() => return Ok(Vec::new()),
        None => return refused(format!("cursor \"{name}\" has arguments")),
        Some(_) if of.args.is_empty() => return refused(format!("cursor \"{name}\" has no arguments")),
        Some(args) => split_top_level(args, b','),
    };
    let mut out: Vec<Option<String>> = vec![None; of.args.len()];
    for (n, arg) in args.iter().enumerate() {
        // `name := value` or `name => value`.
        let end = arg.find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '"')).unwrap_or(arg.len());
        let sign = arg[end..].trim_start();
        let (at, value) = match sign.strip_prefix(":=").or_else(|| sign.strip_prefix("=>")) {
            Some(value) => {
                let named = name_of(&arg[..end]);
                match of.args.iter().position(|(name, _)| *name == named) {
                    Some(at) => (at, value.trim()),
                    None => return refused(format!("cursor \"{name}\" has no argument named \"{named}\"")),
                }
            }
            None => (n, *arg),
        };
        match out.get_mut(at) {
            None => return refused(format!("too many arguments for cursor \"{name}\"")),
            Some(Some(_)) => return refused(format!("value for parameter \"{}\" of cursor \"{name}\" specified more than once", of.args[at].0)),
            Some(place) => *place = Some(value.to_string()),
        }
    }
    match out.into_iter().collect() {
        Some(values) => Ok(values),
        None => refused(format!("not enough arguments for cursor \"{name}\"")),
    }
}

type Declarations = [(String, String, Option<String>)];

/// The refusal of a cursor statement that does not go with how its variable
/// is declared, which PostgreSQL finds where the body is written. `known`:
/// the variables around `body`, the innermost last.
pub(crate) fn misused(declarations: &Declarations, body: &[PlStmt], known: &mut Vec<(String, String)>) -> Option<Refusal> {
    crate::core::stack_limit::must();
    let around = known.len();
    known.extend(declarations.iter().map(|(name, ty, _)| (name.clone(), ty.clone())));
    let found = body.iter().find_map(|stmt| misuse(stmt, known));
    known.truncate(around);
    found
}

fn misuse(stmt: &PlStmt, known: &mut Vec<(String, String)>) -> Option<Refusal> {
    let of = |name: &str| known.iter().rev().find(|(n, _)| n == name).map(|(_, ty)| (is_cursor(ty), definition(ty)));
    let no_cursor = |name: &str| Some(("42804", format!("variable \"{name}\" must be of type cursor or refcursor")));
    match stmt {
        PlStmt::Open { cursor, of: opened, .. } => match (of(cursor)?, opened) {
            ((false, _), _) => no_cursor(cursor),
            ((_, Some(definition)), Opened::Bound(args)) => given(cursor, args.as_deref(), &definition).err(),
            ((_, None), Opened::Bound(_)) => Some(("42601", "syntax error, expected \"FOR\" at or near \";\"".to_string())),
            ((_, Some(_)), _) => Some(near("for")),
            _ => None,
        },
        PlStmt::Fetch { cursor, .. } | PlStmt::Close(cursor) => of(cursor).filter(|(is, _)| !is).and_then(|_| no_cursor(cursor)),
        PlStmt::ForQuery { targets, query, dynamic: false, array: None, body } => {
            if let Some((name, args)) = looped(query)
                && let Some((true, definition)) = of(&name)
            {
                let refused = match definition {
                    None => Some(("42601", "cursor FOR loop must use a bound cursor variable".to_string())),
                    Some(_) if targets.len() != 1 => Some(("42601", "cursor FOR loop must have only one target variable".to_string())),
                    Some(definition) => given(&name, args, &definition).err(),
                };
                if refused.is_some() {
                    return refused;
                }
            }
            misused(&[], body, known)
        }
        PlStmt::ForQuery { body, .. } | PlStmt::ForRange { body, .. } | PlStmt::While { body, .. } | PlStmt::Named { body, .. } => {
            misused(&[], body, known)
        }
        PlStmt::If { branches, otherwise } | PlStmt::Case { branches, otherwise, .. } => {
            branches.iter().find_map(|(_, run)| misused(&[], run, known)).or_else(|| misused(&[], otherwise, known))
        }
        PlStmt::Block { body, handlers } => {
            misused(&[], body, known).or_else(|| handlers.iter().find_map(|(_, run)| misused(&[], run, known)))
        }
        PlStmt::Scoped { declarations, block } => misused(declarations, std::slice::from_ref(&**block), known),
        _ => None,
    }
}

/// Whether a variable of the declared type `ty` may name a cursor. (Not told
/// of one copied from a column or another variable.)
fn is_cursor(ty: &str) -> bool {
    is_bound(ty) || ty.contains('%') || crate::core::rql::plpgsql_statements::plain_type(ty).0 == REFCURSOR
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::rql::triggers::parse_plpgsql;

    #[test]
    fn a_bound_cursor_is_read_with_its_arguments() {
        let block = parse_plpgsql("DECLARE c NO SCROLL CURSOR (lo int, \"Hi\" numeric(4,1)) FOR SELECT a FROM t WHERE a = lo AND b IS NOT NULL; r refcursor; BEGIN NULL; END").unwrap();
        let of = definition(&block.declarations[0].1).unwrap();
        assert_eq!((of.scroll.as_str(), of.query.as_str()), ("NO SCROLL", "SELECT a FROM t WHERE a = lo AND b IS NOT NULL"));
        assert_eq!(of.args, [("lo".to_string(), "int".to_string()), ("Hi".to_string(), "numeric(4,1)".to_string())]);
        assert_eq!(block.declarations[0].2, None);
        assert_eq!(definition(&block.declarations[1].1), None);
        let given = |args| given("c", args, &of).map_err(|(_, message)| message);
        assert_eq!(given(Some("1, f(2, 3)")).unwrap(), ["1", "f(2, 3)"]);
        assert_eq!(given(Some("\"Hi\" := 1, lo => 2")).unwrap(), ["2", "1"]);
        for (args, message) in [
            (None, "cursor \"c\" has arguments"),
            (Some("1"), "not enough arguments for cursor \"c\""),
            (Some("1, 2, 3"), "too many arguments for cursor \"c\""),
            (Some("lo := 1, lo := 2"), "value for parameter \"lo\" of cursor \"c\" specified more than once"),
            (Some("x := 1, lo := 2"), "cursor \"c\" has no argument named \"x\""),
        ] {
            assert_eq!(given(args).unwrap_err(), message);
        }
    }

    #[test]
    fn a_fetch_says_where_it_goes() {
        let read = |text: &str| match fetch(text, text.starts_with("MOVE")) {
            Ok(PlStmt::Fetch { cursor, way, count, targets, .. }) => {
                format!("{way} {} {cursor} {}", count.unwrap_or_default(), targets.join(","))
            }
            Ok(other) => panic!("{other:?}"),
            Err((code, message)) => format!("{code} {message}"),
        };
        assert_eq!(read("FETCH c INTO a, b"), "NEXT  c a,b");
        assert_eq!(read("FETCH RELATIVE -n - 1 FROM c INTO r"), "RELATIVE -n - 1 c r");
        assert_eq!(read("MOVE FORWARD ALL IN c"), "FORWARD ALL  c ");
        assert_eq!(read("MOVE n + 1 FROM c"), "FORWARD n + 1 c ");
        assert_eq!(read("FETCH BACKWARD FROM \"C\" INTO r"), "BACKWARD  C r");
        assert_eq!(read("FETCH ALL FROM c INTO r"), "0A000 FETCH statement cannot return multiple rows");
        assert_eq!(read("FETCH NEXT c INTO r"), "42601 expected FROM or IN at or near \"c\"");
    }

    #[test]
    fn a_cursor_is_used_as_it_is_declared() {
        let of = |text: &str| parse_plpgsql(text).err().map(|(_, message)| message);
        let bound = "DECLARE c CURSOR FOR SELECT 1; u refcursor; n int; BEGIN ";
        for (body, message) in [
            ("OPEN c; OPEN u FOR SELECT 2; OPEN p; FOR r IN c LOOP NULL; END LOOP; END", None),
            ("OPEN c(1); END", Some("cursor \"c\" has no arguments")),
            ("OPEN c FOR SELECT 2; END", Some("syntax error at or near \"for\"")),
            ("OPEN u; END", Some("syntax error, expected \"FOR\" at or near \";\"")),
            ("IF true THEN FETCH n INTO n; END IF; END", Some("variable \"n\" must be of type cursor or refcursor")),
            ("FOR r IN u LOOP NULL; END LOOP; END", Some("cursor FOR loop must use a bound cursor variable")),
            // The inner one of the name.
            ("DECLARE n refcursor; BEGIN CLOSE n; END; END", None),
        ] {
            assert_eq!(of(&format!("{bound}{body}")).as_deref(), message, "{body}");
        }
    }
}
