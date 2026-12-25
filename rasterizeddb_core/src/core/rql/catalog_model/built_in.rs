//! The functions and operators PostgreSQL 18 has itself, as rows of `pg_proc`
//! and `pg_operator`, and the oid a `regproc` column has beside its name.
//!
//! There are some 3400 functions, and a catalogue relation is filled for each
//! statement that names it: all of them for a driver's type query, which
//! joins `pg_proc` on `typreceive`, would cost more than the rest of the
//! query. So [`needed`] reads which of them the statement can come to use,
//! and every one is listed where the text does not say.
//!
//! The two lists are written by `tools/pgdiff/builtin_rows.sh`.

use std::ops::Range;

use super::*;
use crate::core::rql::reg_casts::{HOLD_A_FUNCTION, listed, pg_catalog_function_of};
use crate::core::rql::routine_names;
use crate::core::sql_scan::{is_identifier_byte, quoted_end, skip_comment, skip_quoted};

const FUNCTIONS: &str = include_str!("../../../pgwire/pg18_functions.txt");
const OPERATORS: &str = include_str!("../../../pgwire/pg18_operators.txt");
/// PostgreSQL 18's `pg_cast`, a row a line, in the order of its columns.
const CASTS: &str = include_str!("../../../pgwire/pg18_casts.txt");

/// What the column of a function's oid is called beside the one of its name:
/// `__rdb_oid_typinput`. Built only for a statement that asks for the oid, and
/// in no `SELECT *` (`nullable::is_hidden`).
pub(crate) const OID_BESIDE: &str = "__rdb_oid_";

/// The built-in rows of one relation a statement is given.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum Needed {
    #[default]
    None,
    /// Those of the oids, in order.
    Of(Vec<i64>),
    All,
}

impl Needed {
    fn of(mut oids: Vec<i64>) -> Needed {
        oids.sort_unstable();
        oids.dedup();
        if oids.is_empty() { Needed::None } else { Needed::Of(oids) }
    }

    /// What either of two mentions needs.
    fn and(self, other: Needed) -> Needed {
        match (self, other) {
            (Needed::All, _) | (_, Needed::All) => Needed::All,
            (Needed::None, one) | (one, Needed::None) => one,
            (Needed::Of(mut all), Needed::Of(more)) => {
                all.extend(more);
                Needed::of(all)
            }
        }
    }

    /// The fewer rows of two conditions that both hold.
    fn fewer(self, other: Needed) -> Needed {
        match (&self, &other) {
            (Needed::None, _) | (_, Needed::All) => self,
            (_, Needed::None) | (Needed::All, _) => other,
            (Needed::Of(one), Needed::Of(two)) => if one.len() <= two.len() { self } else { other },
        }
    }

    /// The lines of `list` this is of, each its oid and its fields.
    fn lines(&self, list: &'static str) -> Vec<(i64, Vec<&'static str>)> {
        let read = |line: &'static str| -> Option<(i64, Vec<&'static str>)> {
            let (oid, rest) = line.split_once(' ')?;
            Some((oid.parse().ok()?, rest.split('\t').collect()))
        };
        match self {
            Needed::None => Vec::new(),
            Needed::All => list.lines().filter_map(read).collect(),
            Needed::Of(oids) => oids.iter().filter_map(|oid| Some((*oid, fields_of(list, *oid)?))).collect(),
        }
    }
}

/// The fields of the line of `oid`. (Not trimmed: the last may be empty.)
fn fields_of(list: &'static str, oid: i64) -> Option<Vec<&'static str>> {
    listed(list, oid).map(|line| line.split('\t').collect())
}

fn number(text: &str) -> i64 {
    text.parse().unwrap_or_default()
}

fn oids(text: &str) -> Vec<i64> {
    text.split_ascii_whitespace().filter_map(|oid| oid.parse().ok()).collect()
}

/// A function's name as `regproc` prints it, `-` for none.
fn shown(oid: i64) -> &'static str {
    pg_catalog_function_of(oid).unwrap_or("-")
}

/// A built-in function, of its line's fields.
struct Function {
    oid: i64,
    fields: Vec<&'static str>,
}

/// Where a line has what is read more than once.
const LANGUAGE: usize = 1;
const VARIADIC: usize = 4;
const KIND: usize = 6;
const FLAGS: usize = 7;
const RESULT: usize = 10;
const ARGUMENTS: usize = 11;
const ALL_ARGUMENTS: usize = 12;
const MODES: usize = 13;
const NAMES: usize = 14;
const DEFAULTS: usize = 15;
const ACL: usize = 16;
const SOURCE: usize = 17;
const LIBRARY: usize = 18;

impl Function {
    fn new(oid: i64, mut fields: Vec<&'static str>) -> Function {
        fields.resize(LIBRARY + 1, "");
        Function { oid, fields }
    }

    fn has(&self, flag: char) -> bool {
        self.fields[FLAGS].contains(flag)
    }

    fn names(&self) -> Vec<&'static str> {
        if self.fields[NAMES].is_empty() { Vec::new() } else { self.fields[NAMES].split(',').collect() }
    }

    fn defaults(&self) -> Vec<&'static str> {
        match self.fields[DEFAULTS] {
            "" => Vec::new(),
            list => crate::core::sql_scan::split_top_level(list, b',').into_iter().map(str::trim).collect(),
        }
    }

    /// Its row, where `owner` is the name of the bootstrap role.
    fn row(&self, owner: &str) -> Vec<V> {
        let f = &self.fields;
        let or_null = |at: usize| if f[at].is_empty() { V::N } else { t(f[at]) };
        let texts = |texts: Vec<String>| array_or_null(texts);
        let source = match f[SOURCE] {
            // (A function whose body is parsed SQL has none.)
            "" if f[LANGUAGE] == "14" => "",
            "" => f[0],
            source => source,
        };
        let all = oids(f[ALL_ARGUMENTS]);
        vec![
            V::I(self.oid),
            t(f[0]),
            V::I(NS_CATALOG),
            V::I(BOOTSTRAP_ROLE),
            V::I(number(f[LANGUAGE])),
            t(f[KIND]),
            V::I(number(f[RESULT])),
            V::B(self.has('r')),
            V::I(oids(f[ARGUMENTS]).len() as i64),
            t(f[ARGUMENTS]),
            t(f[8]),
            t(source),
            V::B(self.has('d')),
            V::B(self.has('s')),
            V::I(number(f[2])),
            V::I(number(f[3])),
            V::I(number(f[VARIADIC])),
            t(shown(number(f[5]))),
            V::B(self.has('l')),
            t(f[9]),
            V::I(self.defaults().len() as i64),
            if all.is_empty() { V::N } else { V::A(all) },
            texts(f[MODES].chars().map(String::from).collect()),
            texts(self.names().into_iter().map(str::to_string).collect()),
            or_null(DEFAULTS),
            V::N,
            or_null(LIBRARY),
            V::N,
            V::N,
            texts(f[ACL].split(',').filter(|item| !item.is_empty()).map(|item| item.replace('@', owner)).collect()),
        ]
    }

    /// Its parameters as `pg_get_function_arguments` prints them, without
    /// their defaults for `pg_get_function_identity_arguments`; the columns
    /// of a `RETURNS TABLE` where `table`.
    fn arguments(&self, defaults: bool, table: bool) -> String {
        let all = match oids(self.fields[ALL_ARGUMENTS]) {
            all if all.is_empty() => oids(self.fields[ARGUMENTS]),
            all => all,
        };
        let modes = self.fields[MODES].as_bytes();
        let names = self.names();
        let mode = |at: usize| modes.get(at).copied().unwrap_or(b'i');
        let inputs = (0..all.len()).filter(|at| matches!(mode(*at), b'i' | b'b' | b'v')).count();
        let given = if defaults { self.defaults() } else { Vec::new() };
        let ordered_after = ordered_set(self.oid);
        let mut out = String::new();
        let mut input = 0usize;
        for (at, oid) in all.iter().enumerate() {
            let takes = matches!(mode(at), b'i' | b'b' | b'v');
            let place = input;
            input += usize::from(takes);
            if (mode(at) == b't') != table {
                continue;
            }
            if ordered_after == Some(place) {
                out.push_str(if out.is_empty() { "ORDER BY " } else { " ORDER BY " });
            } else if !out.is_empty() {
                out.push_str(", ");
            }
            out.push_str(match mode(at) {
                b'o' => "OUT ",
                b'b' => "INOUT ",
                b'v' => "VARIADIC ",
                _ => "",
            });
            if let Some(name) = names.get(at).filter(|name| !name.is_empty()) {
                out.push_str(&crate::core::rql::reg_casts::regclass_text(name));
                out.push(' ');
            }
            out.push_str(&format_type(*oid, None).unwrap_or_else(|| oid.to_string()));
            if takes
                && let Some(default) = (place + given.len()).checked_sub(inputs).and_then(|at| given.get(at))
            {
                out.push_str(&format!(" DEFAULT {default}"));
            }
        }
        out
    }

    fn result(&self) -> Option<String> {
        if self.fields[KIND] == "p" {
            return None;
        }
        if self.fields[MODES].contains('t') {
            return Some(format!("TABLE({})", self.arguments(false, true)));
        }
        let oid = number(self.fields[RESULT]);
        let result = format_type(oid, None).unwrap_or_else(|| oid.to_string());
        Some(if self.has('r') { format!("SETOF {result}") } else { result })
    }
}

/// How many arguments an ordered-set aggregate takes before its `ORDER BY`.
fn ordered_set(oid: i64) -> Option<usize> {
    match oid {
        // `percentile_disc` and `percentile_cont`.
        3972 | 3974 | 3976 | 3978 | 3980 | 3982 => Some(1),
        // `mode`.
        3984 => Some(0),
        _ => None,
    }
}

/// `pg_get_function_result`, `pg_get_function_arguments` or
/// `pg_get_function_identity_arguments` of a built-in function, `what` as
/// [`super::function_text`] has it. The outer `None`: `oid` is no such one's.
pub(super) fn function_text(oid: i64, what: &str) -> Option<Option<String>> {
    let function = Function::new(oid, fields_of(FUNCTIONS, oid)?);
    Some(match what {
        "result" => function.result(),
        // `rank` and its kin: what is ranked, and what it is ranked among.
        _ if matches!(oid, 3986 | 3988 | 3990 | 3992) => Some("VARIADIC \"any\" ORDER BY VARIADIC \"any\"".to_string()),
        "identity" => Some(function.arguments(false, false)),
        _ => Some(function.arguments(true, false)),
    })
}

/// The rows of `pg_cast`.
pub(super) fn cast_rows() -> Vec<Vec<V>> {
    let of = |field: &str| field.parse().map_or_else(|_| V::T(field.to_string()), V::I);
    CASTS.lines().map(|line| line.split(' ').map(of).collect()).collect()
}

/// The rows of `pg_proc` that `model`'s statement needs of the built-in ones.
pub(super) fn function_rows(model: &Model) -> Vec<Vec<V>> {
    let owner = acl_name(&model.role_name(BOOTSTRAP_ROLE).unwrap_or_else(|| "postgres".to_string()));
    model.functions_needed.lines(FUNCTIONS).into_iter().map(|(oid, fields)| Function::new(oid, fields).row(&owner)).collect()
}

/// The rows of `pg_operator`.
pub(super) fn operator_rows(model: &Model) -> Vec<Vec<V>> {
    let row = |(oid, f): (i64, Vec<&'static str>)| {
        let fields: [&'static str; 11] = f.try_into().ok()?;
        let [printed, kind, flags, left, right, result, commutator, negator, code, restrict, join] = fields;
        let name: &str = printed;
        Some(vec![
            V::I(oid),
            t(name.split_once('(').map_or(name, |(name, _)| name)),
            V::I(NS_CATALOG),
            V::I(BOOTSTRAP_ROLE),
            t(kind),
            V::B(flags.contains('m')),
            V::B(flags.contains('h')),
            V::I(number(left)),
            V::I(number(right)),
            V::I(number(result)),
            V::I(number(commutator)),
            V::I(number(negator)),
            t(shown(number(code))),
            t(shown(number(restrict))),
            t(shown(number(join))),
        ])
    };
    model.operators_needed.lines(OPERATORS).into_iter().filter_map(row).collect()
}

/// The oid behind the name a `regproc` column of `view` has: `value`, in the
/// row of the object `oid`.
pub(crate) fn function_oid_of(view: &str, column: &str, oid: i64, value: &V) -> V {
    let place = match (view, column) {
        ("pg_operator", "oprcode") => Some(8),
        ("pg_operator", "oprrest") => Some(9),
        ("pg_operator", "oprjoin") => Some(10),
        _ => None,
    };
    // An operator's is told apart from another of its name.
    if let Some(fields) = place.and_then(|_| fields_of(OPERATORS, oid)) {
        return V::I(place.and_then(|at| fields.get(at)).map_or(0, |oid| number(oid)));
    }
    match value {
        V::I(oid) => V::I(*oid),
        V::T(name) => V::I(function_named(name)),
        _ => V::N,
    }
}

/// The oid of the function a `regproc` prints as `name`, 0 for `-` and for a
/// name several have.
pub(crate) fn function_named(name: &str) -> i64 {
    routine_names::oid_shown(name, &|_| Vec::new()).map_or(0, i64::from)
}

/// Whether a value of `ty`, a `regclass` or one of its kin, may be an
/// argument of the function `name`: one it takes as it is, as an `oid` or as
/// any value. A name no built-in function has is a client's.
pub(crate) fn takes_an_oid(name: &str, ty: i64) -> bool {
    let mut known = false;
    for line in FUNCTIONS.lines() {
        let Some(rest) = line.split_once(' ').and_then(|(_, rest)| rest.strip_prefix(name)) else { continue };
        if !rest.starts_with('\t') {
            continue;
        }
        known = true;
        // `oid`, `"any"`, `anyelement`, `anynonarray`, `anycompatible`.
        let arguments = rest.split('\t').nth(ARGUMENTS).unwrap_or_default();
        if oids(arguments).iter().any(|oid| *oid == ty || matches!(oid, 26 | 2276 | 2283 | 2776 | 5077)) {
            return true;
        }
    }
    !known
}

// ------------------------------------------------------------- the operators

/// How many built-in operators have each name.
fn operators_named(name: &str) -> &'static [i64] {
    static BY_NAME: std::sync::OnceLock<HashMap<&'static str, Vec<i64>>> = std::sync::OnceLock::new();
    let all = BY_NAME.get_or_init(|| {
        let mut all: HashMap<&'static str, Vec<i64>> = HashMap::new();
        for line in OPERATORS.lines() {
            let Some((oid, rest)) = line.split_once(' ') else { continue };
            let Some((name, _)) = rest.split_once('(') else { continue };
            all.entry(name).or_default().push(number(oid));
        }
        all
    });
    all.get(name).map_or(&[], Vec::as_slice)
}

/// An operator's oid as `regoper` prints it, or `regoperator` where
/// `with_arguments`.
pub(crate) fn operator_name(oid: i64, with_arguments: bool) -> String {
    let Some(printed) = fields_of(OPERATORS, oid).and_then(|f| f.first().copied()) else { return oid.to_string() };
    if with_arguments {
        return printed.to_string();
    }
    let name = printed.split_once('(').map_or(printed, |(name, _)| name);
    if operators_named(name).len() == 1 { name.to_string() } else { format!("pg_catalog.{name}") }
}

type Refusal = (&'static str, String);

/// The oid `regoper` reads in `text`, or `regoperator` where
/// `with_arguments`.
pub(crate) fn operator_oid(text: &str, with_arguments: bool, user_type: &dyn Fn(&str) -> bool) -> Result<i64, Refusal> {
    let text = text.trim();
    if text == "0" || (!text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())) {
        return text
            .parse::<u32>()
            .map(i64::from)
            .map_err(|_| ("22003", format!("value \"{text}\" is out of range for type oid")));
    }
    let none = || ("42883", format!("operator does not exist: {text}"));
    let (written, arguments) = match (with_arguments, text.split_once('(')) {
        (false, _) => (text, None),
        (true, None) => return Err(("22P02", "expected a left parenthesis".to_string())),
        (true, Some((name, rest))) => match rest.trim_end().strip_suffix(')') {
            Some(list) => (name.trim_end(), Some(list)),
            None => return Err(("22P02", "expected a right parenthesis".to_string())),
        },
    };
    let name = match written.split_once('.') {
        Some((schema, name)) if matches!(schema.trim_matches('"').to_ascii_lowercase().as_str(), "pg_catalog" | "public") => name,
        Some((schema, _)) if schema.bytes().all(|b| is_identifier_byte(b) || b == b'"') => return Err(none()),
        _ => written,
    };
    // The name PostgreSQL keeps for `!=`.
    let name = if name == "!=" { "<>" } else { name };
    let named = operators_named(name);
    let Some(arguments) = arguments else {
        return match named {
            [] => Err(none()),
            [only] => Ok(*only),
            _ => Err(("42725", format!("more than one operator named {text}"))),
        };
    };
    let types = match arguments.trim() {
        "" => Vec::new(),
        list => crate::core::sql_scan::split_top_level(list, b',')
            .into_iter()
            .map(str::trim)
            .map(|ty| match ty.eq_ignore_ascii_case("none") {
                true => Ok("NONE".to_string()),
                false => routine_names::type_printed(ty, user_type),
            })
            .collect::<Result<Vec<String>, Refusal>>()?,
    };
    match types.len() {
        0 | 1 => return Err(("42P02", "missing argument".to_string())),
        2 => {}
        _ => return Err(("54023", "too many arguments".to_string())),
    }
    let wanted = format!("{name}({})", types.join(","));
    named
        .iter()
        .copied()
        .find(|oid| fields_of(OPERATORS, *oid).is_some_and(|f| f.first() == Some(&wanted.as_str())))
        .ok_or_else(none)
}

// ------------------------------------------------- what a statement asks for

#[derive(Debug, Clone, PartialEq)]
enum Kind {
    /// A name, folded, part by part.
    Name(Vec<String>),
    Text(String),
    Number(i64),
    Open,
    Close,
    Comma,
    Sign,
}

#[derive(Debug, Clone)]
struct Token<'a> {
    kind: Kind,
    text: &'a str,
    at: Range<usize>,
}

impl Token<'_> {
    /// A keyword, which is no name in quotes.
    fn is(&self, word: &str) -> bool {
        self.text.eq_ignore_ascii_case(word)
    }

    fn any(&self, words: &[&str]) -> bool {
        words.iter().any(|word| self.is(word))
    }

    fn name(&self) -> Option<&[String]> {
        match &self.kind {
            Kind::Name(parts) => Some(parts),
            _ => None,
        }
    }
}

fn tokens(sql: &str) -> Vec<Token<'_>> {
    let bytes = sql.as_bytes();
    let mut out: Vec<Token<'_>> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if let Some(end) = skip_comment(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        let start = i;
        let kind = if b == b'"' || (is_identifier_byte(b) && !b.is_ascii_digit()) {
            let mut parts = Vec::new();
            loop {
                if bytes.get(i) == Some(&b'"') {
                    let end = quoted_end(bytes, i, b'"').clamp(i + 1, bytes.len());
                    parts.push(sql[i + 1..end].trim_end_matches('"').replace("\"\"", "\""));
                    i = end;
                } else {
                    let end = i + bytes[i..].iter().take_while(|b| is_identifier_byte(**b)).count();
                    parts.push(sql[i..end].to_ascii_lowercase());
                    i = end;
                }
                let next = bytes.get(i + 1);
                if bytes.get(i) != Some(&b'.') || !next.is_some_and(|b| *b == b'"' || (is_identifier_byte(*b) && !b.is_ascii_digit())) {
                    break;
                }
                i += 1;
            }
            Kind::Name(parts)
        } else if b.is_ascii_digit() {
            i += bytes[i..].iter().take_while(|b| is_identifier_byte(**b) || **b == b'.').count();
            sql[start..i].parse().map_or(Kind::Sign, Kind::Number)
        } else if let Some(end) = skip_quoted(bytes, i) {
            i = end.clamp(start + 1, bytes.len());
            let text = &sql[start..i];
            // (`E'…'` has its letter before it as a name of its own.)
            match text.strip_prefix('\'').and_then(|text| text.strip_suffix('\'')) {
                Some(text) if !text.contains('\\') => Kind::Text(text.replace("''", "'")),
                _ => Kind::Sign,
            }
        } else {
            i += 1;
            match b {
                b'(' => Kind::Open,
                b')' => Kind::Close,
                b',' => Kind::Comma,
                b':' if bytes.get(i) == Some(&b':') => {
                    i += 1;
                    Kind::Sign
                }
                b'=' | b'<' | b'>' | b'!' | b'~' | b'*' => {
                    i += bytes[i..].iter().take_while(|b| b"=<>!~*".contains(b)).count();
                    Kind::Sign
                }
                _ => Kind::Sign,
            }
        };
        out.push(Token { kind, text: &sql[start..i], at: start..i });
    }
    out
}

/// The index past the parenthesis that closes the one at `open`.
fn past_close(all: &[Token<'_>], open: usize) -> usize {
    let mut depth = 0usize;
    for (at, token) in all.iter().enumerate().skip(open) {
        match token.kind {
            Kind::Open => depth += 1,
            Kind::Close => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return at + 1;
                }
            }
            _ => {}
        }
    }
    all.len()
}

/// The parenthesis that encloses the token `at`.
fn enclosing(all: &[Token<'_>], at: usize) -> Option<usize> {
    let mut depth = 0usize;
    for i in (0..at).rev() {
        match all[i].kind {
            Kind::Close => depth += 1,
            Kind::Open if depth == 0 => return Some(i),
            Kind::Open => depth -= 1,
            _ => {}
        }
    }
    None
}

/// Whether the token `at` names the relation `relation` in a `FROM` list.
fn mentions(all: &[Token<'_>], at: usize, relation: &str) -> bool {
    let named = match all[at].name() {
        Some([name]) => name == relation,
        Some([schema, name]) => schema == "pg_catalog" && name == relation,
        _ => false,
    };
    named && at > 0 && (all[at - 1].any(&["FROM", "JOIN", "LATERAL"]) || matches!(all[at - 1].kind, Kind::Comma | Kind::Open))
}

/// The words that end a relation's place in a `FROM` list.
const AFTER_A_RELATION: &[&str] = &[
    "WHERE", "ON", "JOIN", "LEFT", "RIGHT", "FULL", "INNER", "CROSS", "NATURAL", "GROUP", "ORDER", "LIMIT", "OFFSET", "FETCH", "HAVING",
    "WINDOW", "FOR", "USING", "UNION", "INTERSECT", "EXCEPT", "TABLESAMPLE",
];

/// The alias the relation `at` is given, and the index past it.
fn alias(all: &[Token<'_>], at: usize) -> (Option<String>, usize) {
    let next = at + 1 + usize::from(all.get(at + 1).is_some_and(|token| token.is("AS")));
    match all.get(next).and_then(|token| Some((token, token.name()?))) {
        Some((token, [name])) if !token.any(AFTER_A_RELATION) => (Some(name.clone()), next + 1),
        _ => (None, at + 1),
    }
}

/// Which built-in rows of `relation`, `pg_proc` or `pg_operator`, the
/// statement can come to use. Read off the conditions every row of it has to
/// meet: `p.oid = t.typreceive`, `p.proname = 'now'`, `n.nspname <>
/// 'pg_catalog'`. A row left out is one no answer would have.
pub(crate) fn needed(sql: &str, relation: &str) -> Needed {
    let all = tokens(sql);
    let places: Vec<usize> = (0..all.len()).filter(|at| mentions(&all, *at, relation)).collect();
    if places.is_empty() {
        return Needed::All;
    }
    places.into_iter().fold(Needed::None, |found, at| found.and(needed_at(&all, at, relation).unwrap_or(Needed::All)))
}

/// [`needed`] of the one mention `at`; `None` where nothing limits it.
fn needed_at(all: &[Token<'_>], at: usize, relation: &str) -> Option<Needed> {
    // The query the mention is in, as the tokens outside its own parentheses.
    let open = enclosing(all, at);
    let from = open.map_or(0, |open| open + 1);
    let to = open.map_or(all.len(), |open| past_close(all, open) - 1);
    let mut own: Vec<usize> = Vec::new();
    let mut i = from;
    while i < to {
        own.push(i);
        i = if all[i].kind == Kind::Open { past_close(all, i) } else { i + 1 };
    }
    // Of the branch of a set operation it is in.
    let sets = ["UNION", "INTERSECT", "EXCEPT"];
    let first = own.iter().rposition(|i| *i < at && all[*i].any(&sets)).map_or(0, |k| k + 1);
    let last = own.iter().position(|i| *i > at && all[*i].any(&sets)).unwrap_or(own.len());
    let own = &own[first..last];
    let is = |k: usize, words: &[&str]| own.get(k).is_some_and(|i| all[*i].any(words));
    if !own.iter().any(|i| *i < at && all[*i].is("SELECT")) || (0..own.len()).any(|k| is(k, &["RIGHT", "FULL"])) {
        return None;
    }
    let (named, after) = alias(all, at);
    let named = named.unwrap_or_else(|| relation.to_string());
    let alone = all[at - 1].is("FROM")
        && all.get(after).is_none_or(|t| t.kind == Kind::Close || t.text == ";" || t.any(&["WHERE", "GROUP", "ORDER", "LIMIT"]));

    // The conditions that every row of the answer meets, and each `ON`'s.
    let ends = ["GROUP", "ORDER", "HAVING", "LIMIT", "OFFSET", "FETCH", "WINDOW", "FOR"];
    let joins = ["WHERE", "JOIN", "LEFT", "INNER", "CROSS", "NATURAL"];
    let mut held: Vec<Range<usize>> = Vec::new();
    let mut others: Vec<Range<usize>> = Vec::new();
    for k in 0..own.len() {
        let on = is(k, &["ON"]);
        if !on && !is(k, &["WHERE"]) {
            continue;
        }
        let end = (k + 1..own.len()).find(|k| {
            is(*k, &ends) || (on && (is(*k, &joins) || is(*k, &["ON"]) || all[own[*k]].kind == Kind::Comma)) || all[own[*k]].text == ";"
        });
        // Two `ON`s in a row: which join each belongs to is not read here.
        if on && end.is_some_and(|k| is(k, &["ON"])) {
            return None;
        }
        let clause = own[k] + 1..end.map_or(own.last().map_or(to, |i| if all[*i].kind == Kind::Open { past_close(all, *i) } else { i + 1 }), |k| own[k]);
        let join = (0..k).rev().find(|k| is(*k, &["JOIN"]));
        let inner = join.is_some_and(|j| j > 0 && !is(j - 1, &["LEFT", "OUTER"]));
        let of_this = join.is_some_and(|j| own.get(j + 1) == Some(&at));
        if !on || inner || of_this { held.push(clause) } else { others.push(clause) }
    }
    let split = |clauses: Vec<Range<usize>>| {
        let mut out = Vec::new();
        for clause in clauses {
            conditions(all, clause, &mut out);
        }
        out
    };
    let held = split(held);

    // The namespace the function is in, by the alias `pg_namespace` has.
    let column = |parts: &[String], name: &str| match parts {
        [only] => only == name && (name != "oid" || alone),
        [of, only] => *of == named && only == name,
        _ => false,
    };
    let namespace_column = if relation == "pg_proc" { "pronamespace" } else { "oprnamespace" };
    let namespaces: Vec<String> = held
        .iter()
        .cloned()
        .chain(split(others))
        .filter_map(|c| match comparison(all, c)? {
            (Value::Column(a), "=", Value::Column(b)) if column(&b, namespace_column) => Some(a),
            (Value::Column(a), "=", Value::Column(b)) if column(&a, namespace_column) => Some(b),
            _ => None,
        })
        .filter_map(|parts| match parts.as_slice() {
            [of, oid] if oid == "oid" => Some(of.clone()),
            _ => None,
        })
        .collect();
    let functions = relation == "pg_proc";
    let types = all.iter().any(|t| t.name().is_some_and(|parts| parts.last().is_some_and(|name| name == "pg_type")));
    let limit = |c: Range<usize>| -> Option<Needed> {
        let of_list = |list: Vec<Value>, wanted: &dyn Fn(Value) -> Option<Vec<i64>>| -> Option<Needed> {
            Some(Needed::of(list.into_iter().map(wanted).collect::<Option<Vec<_>>>()?.into_iter().flatten().collect()))
        };
        let by_oid = |value: Value| match value {
            Value::Number(oid) => Some(vec![oid]),
            Value::Text(text) => text.trim().parse().ok().map(|oid| vec![oid]),
            Value::Column(parts) if functions => {
                let name = parts.last()?;
                let name = name.strip_prefix(OID_BESIDE).unwrap_or(name);
                // A trigger's function is always a client's.
                if name == "tgfoid" {
                    return Some(Vec::new());
                }
                types.then(|| type_functions(name)).flatten()
            }
            Value::Column(_) => None,
        };
        let by_name = |value: Value| match value {
            Value::Text(name) if functions => Some(routine_names::built_in(&name).iter().map(|(oid, _)| i64::from(*oid)).collect()),
            _ => None,
        };
        let is_namespace = |parts: &[String]| match parts {
            [name] => name == "nspname" && !namespaces.is_empty(),
            [of, name] => name == "nspname" && namespaces.contains(of),
            _ => false,
        };
        let catalogue = |value: &Value| match value {
            Value::Number(oid) => *oid == NS_CATALOG,
            Value::Text(name) => name == "pg_catalog",
            Value::Column(_) => true,
        };
        if let Some((left, sign, right)) = comparison(all, c.clone()) {
            let (parts, value) = match (left, right) {
                (Value::Column(parts), value) if column(&parts, "oid") || !matches!(value, Value::Column(_)) => (parts, value),
                (value, Value::Column(parts)) => (parts, value),
                _ => return None,
            };
            return match sign {
                "=" if column(&parts, "oid") => of_list(vec![value], &by_oid),
                "=" if column(&parts, "proname") => of_list(vec![value], &by_name),
                "=" if (column(&parts, namespace_column) || is_namespace(&parts)) && !catalogue(&value) => Some(Needed::None),
                "<>" | "!=" if (column(&parts, namespace_column) || is_namespace(&parts)) && !matches!(value, Value::Column(_)) && catalogue(&value) => {
                    Some(Needed::None)
                }
                "!~" if is_namespace(&parts) && matches!(&value, Value::Text(like) if like == "^pg_" || like == "^pg_toast|^pg_temp|^pg_catalog") => {
                    Some(Needed::None)
                }
                _ => None,
            };
        }
        let (parts, within, list) = membership(all, c)?;
        if within {
            return match () {
                _ if column(&parts, "oid") => of_list(list, &by_oid),
                _ if column(&parts, "proname") => of_list(list, &by_name),
                _ if (column(&parts, namespace_column) || is_namespace(&parts)) && !list.iter().any(catalogue) => Some(Needed::None),
                _ => None,
            };
        }
        let left_out = list.iter().any(|v| !matches!(v, Value::Column(_)) && catalogue(v));
        ((column(&parts, namespace_column) || is_namespace(&parts)) && left_out).then_some(Needed::None)
    };
    held.into_iter().filter_map(limit).reduce(Needed::fewer)
}

/// The conditions of `clause` joined by `AND`, each of which holds.
fn conditions(all: &[Token<'_>], clause: Range<usize>, out: &mut Vec<Range<usize>>) {
    crate::core::stack_limit::must();
    if clause.is_empty() {
        return;
    }
    if all[clause.start].kind == Kind::Open && past_close(all, clause.start) == clause.end {
        return conditions(all, clause.start + 1..clause.end - 1, out);
    }
    let mut ands: Vec<usize> = Vec::new();
    let mut i = clause.start;
    while i < clause.end {
        if all[i].any(&["OR", "CASE"]) {
            return;
        }
        if all[i].is("AND") {
            ands.push(i);
        }
        i = if all[i].kind == Kind::Open { past_close(all, i) } else { i + 1 };
    }
    if ands.is_empty() {
        out.push(clause);
        return;
    }
    let mut start = clause.start;
    for end in ands.into_iter().chain([clause.end]) {
        conditions(all, start..end, out);
        start = end + 1;
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Value {
    Column(Vec<String>),
    Text(String),
    Number(i64),
}

/// The plain value that starts at `*at`, under any casts, before `end`.
fn value(all: &[Token<'_>], at: &mut usize, end: usize) -> Option<Value> {
    let read = match all.get(*at).filter(|_| *at < end)?.kind.clone() {
        Kind::Name(parts) if all.get(*at + 1).is_none_or(|next| !matches!(next.kind, Kind::Open | Kind::Text(_))) => Value::Column(parts),
        Kind::Text(text) => Value::Text(text),
        Kind::Number(number) => Value::Number(number),
        _ => return None,
    };
    *at += 1;
    while *at + 1 < end && all[*at].text == "::" && all[*at + 1].name().is_some() {
        *at += 2;
    }
    Some(read)
}

/// `a = b`, where it is all of `clause`.
fn comparison<'a>(all: &[Token<'a>], clause: Range<usize>) -> Option<(Value, &'a str, Value)> {
    let mut at = clause.start;
    let left = value(all, &mut at, clause.end)?;
    let sign = all.get(at).filter(|t| at < clause.end && t.kind == Kind::Sign)?.text;
    at += 1;
    let right = value(all, &mut at, clause.end)?;
    (at == clause.end).then_some((left, sign, right))
}

/// `a IN (b, c)` or, with `false`, `a NOT IN (b, c)`.
fn membership(all: &[Token<'_>], clause: Range<usize>) -> Option<(Vec<String>, bool, Vec<Value>)> {
    let mut at = clause.start;
    let Value::Column(parts) = value(all, &mut at, clause.end)? else { return None };
    let within = !all.get(at)?.is("NOT");
    at += usize::from(!within);
    if !all.get(at)?.is("IN") || all.get(at + 1)?.kind != Kind::Open || past_close(all, at + 1) != clause.end {
        return None;
    }
    at += 2;
    let end = clause.end - 1;
    let mut list = Vec::new();
    loop {
        list.push(value(all, &mut at, end)?);
        if at == end {
            return Some((parts, within, list));
        }
        if all[at].kind != Kind::Comma {
            return None;
        }
        at += 1;
    }
}

/// The functions the column `column` of `pg_type` can name; `None` for a
/// column that is not one of a function.
fn type_functions(column: &str) -> Option<Vec<i64>> {
    let way = match column {
        "typinput" => "in",
        "typoutput" => "out",
        "typreceive" => "recv",
        "typsend" => "send",
        "typmodin" => "typmodin",
        "typmodout" => "typmodout",
        "typsubscript" | "typanalyze" => "",
        _ => return None,
    };
    let mut names: Vec<String> = Vec::new();
    match way {
        "" => names.extend(BUILTIN_TYPES.iter().flat_map(|b| [subscript_function(b.1), analyze_function(b.1, b.3)]).map(str::to_string)),
        "typmodin" => names.extend(BUILTIN_TYPES.iter().map(|b| typmod_functions(b.1).0)),
        "typmodout" => names.extend(BUILTIN_TYPES.iter().map(|b| typmod_functions(b.1).1)),
        way => {
            names.extend(BUILTIN_TYPES.iter().map(|b| type_function(b.1, b.3, way)));
            // Those of an array and of a client's own types.
            names.extend(["array", "enum", "domain", "record"].map(|kind| format!("{kind}_{way}")));
        }
    }
    names.extend(["array_subscript_handler".to_string(), "array_typanalyze".to_string()].into_iter().filter(|_| way.is_empty()));
    Some(names.iter().filter(|name| *name != "-").map(|name| function_named(name)).filter(|oid| *oid != 0).collect())
}

/// The function that reads (`way` is `in` or `recv`) or writes (`out`,
/// `send`) the values of the type `name` of the kind `typtype`; `-` for one
/// PostgreSQL has none for.
pub(super) fn type_function(name: &str, typtype: char, way: &str) -> String {
    match typtype {
        'e' => return format!("enum_{way}"),
        'c' => return format!("record_{way}"),
        'r' => return format!("range_{way}"),
        'm' => return format!("multirange_{way}"),
        _ => {}
    }
    let found = routine_names::of_type(name, way);
    // (`vector` and its kin have theirs here, with no row.)
    let own = matches!(name, "vector" | "halfvec" | "sparsevec") && matches!(way, "in" | "out");
    if own || !routine_names::built_in(&found).is_empty() { found } else { "-".to_string() }
}

/// `typsubscript` of a type that is no array.
pub(super) fn subscript_function(name: &str) -> &'static str {
    match name {
        "name" | "point" | "lseg" | "box" | "line" => "raw_array_subscript_handler",
        "int2vector" | "oidvector" => "array_subscript_handler",
        "jsonb" => "jsonb_subscript_handler",
        _ => "-",
    }
}

/// `typanalyze` of one.
pub(super) fn analyze_function(name: &str, typtype: char) -> &'static str {
    match typtype {
        'r' => "range_typanalyze",
        'm' => "multirange_typanalyze",
        _ if name == "tsvector" => "ts_typanalyze",
        _ => "-",
    }
}

// ------------------------------------------------- a function column's oid

/// The calls that take a function's oid.
const TAKES_AN_OID: &[&str] = &[
    "__regprocedure_name", "pg_get_functiondef", "pg_get_function_arguments", "pg_get_function_identity_arguments", "pg_get_function_result",
    "obj_description", "has_function_privilege", "pg_function_is_visible",
];

/// `sql` with each column of [`HOLD_A_FUNCTION`] that is read as an oid
/// (`t.typinput::oid`, `p.oid = t.typinput`, `oprcode = 65`) written as the
/// column of its oid beside it, [`OID_BESIDE`]; as a call where a derived
/// table passes the name on. `None` where there is none.
pub(crate) fn with_oids(sql: &str) -> Option<String> {
    if !HOLD_A_FUNCTION.iter().any(|column| crate::core::sql_scan::contains_ignore_ascii_case(sql, column.as_bytes())) {
        return None;
    }
    let all = tokens(sql);
    let holds = |at: usize| {
        let last = all.get(at)?.name()?.last()?;
        // (`aggfnoid` is a number here, and `amproc` is no function's elsewhere.)
        let column = HOLD_A_FUNCTION.iter().find(|column| **column == last.as_str() && **column != "aggfnoid")?;
        all.get(at + 1).is_none_or(|next| next.kind != Kind::Open).then_some(*column)
    };
    // Whether the value `at` is an oid, or a column of a function's.
    let is_oid = |at: usize| match all.get(at).map(|t| &t.kind) {
        Some(Kind::Number(_)) => true,
        Some(Kind::Name(parts)) => {
            all.get(at + 1).is_none_or(|next| next.kind != Kind::Open)
                && (parts.last().is_some_and(|name| name.ends_with("oid")) || holds(at).is_some())
        }
        _ => false,
    };
    let compares = |at: usize| all.get(at).is_some_and(|t| t.any(&["=", "<>", "!="]));
    // Past the casts after the token `at`, and before the value that ends there.
    let past_casts = |mut at: usize| {
        while all.get(at).is_some_and(|t| t.text == "::") {
            at += 2;
        }
        at
    };
    let before_casts = |at: usize| -> Option<usize> {
        let mut at = at.checked_sub(1)?;
        while at >= 2 && all[at - 1].text == "::" {
            at -= 2;
        }
        Some(at)
    };
    let mut edits: Vec<(Range<usize>, String)> = Vec::new();
    for at in 0..all.len() {
        let Some(column) = holds(at) else { continue };
        let next = past_casts(at + 1);
        let cast = all.get(at + 1).filter(|t| t.text == "::").and_then(|_| all.get(at + 2));
        let to_oid = cast.is_some_and(|t| t.any(&["oid", "bigint", "int8", "integer", "int4", "int"]));
        let to_text = cast.is_some_and(|t| t.any(&["text", "name", "varchar"]));
        let open = enclosing(&all, at);
        let list = open.filter(|open| *open > 0 && all[open - 1].is("IN"));
        // `oid IN (SELECT typinput FROM …)`.
        let selected = all[at - usize::from(at > 0)].any(&["SELECT", "DISTINCT", "ALL"])
            && open.is_some_and(|open| {
                let quantifier = open >= 2 && all[open - 1].any(&["ANY", "SOME", "ALL"]) && compares(open - 2);
                let left = match (list, quantifier) {
                    (Some(_), _) => before_casts(open - 1 - usize::from(open >= 2 && all[open - 2].is("NOT"))),
                    (None, true) => before_casts(open - 2),
                    _ if open >= 1 && compares(open - 1) => before_casts(open - 1),
                    _ => None,
                };
                left.is_some_and(is_oid)
            });
        let read_as_oid = to_oid
            || (!to_text
                && ((compares(next) && is_oid(next + 1))
                    || (at >= 2 && compares(at - 1) && before_casts(at - 1).is_some_and(is_oid))
                    || (all.get(next).is_some_and(|t| t.is("IN")) && is_oid(next + 2))
                    || (all.get(next).is_some_and(|t| t.is("NOT")) && all.get(next + 1).is_some_and(|t| t.is("IN")) && is_oid(next + 3))
                    || (at >= 2 && all[at - 1].kind == Kind::Open && all[at - 2].any(TAKES_AN_OID))
                    || selected));
        if !read_as_oid {
            continue;
        }
        let token = &all[at];
        let written = if of_a_catalogue(&all, at, column) {
            let cut = token.text.rfind('.').map_or(0, |dot| dot + 1);
            // (Alone in a list, or beside a column of the query around its
            // own, a hidden column is not found.)
            let inner = std::iter::successors(open, |open| enclosing(&all, *open)).any(|open| all.get(open + 1).is_some_and(|t| t.is("SELECT")));
            let cast = if inner && next == at + 1 { "::bigint" } else { "" };
            format!("{}{OID_BESIDE}{column}{cast}", &token.text[..cut])
        } else {
            format!("__regproc_oid({})", token.text)
        };
        // A whole item keeps the column's name.
        let end = all.get(next - 1).map_or(token.at.end, |last| last.at.end);
        let label = crate::core::sql_scan::whole_select_item(sql, token.at.start, end);
        edits.push((token.at.clone(), written));
        if label {
            edits.push((end..end, format!(" AS {column}")));
        }
    }
    (!edits.is_empty()).then(|| crate::core::sql_scan::put_in(sql, edits))
}

/// Whether the token `at` is the column `column` of a catalogue relation, and
/// not one a derived table made of it.
fn of_a_catalogue(all: &[Token<'_>], at: usize, column: &str) -> bool {
    let of = |relation: &str| columns_of(relation).is_some_and(|columns| columns.iter().any(|(name, _)| *name == column));
    // Each query around it, from the innermost.
    let mut around: Vec<Option<usize>> = Vec::new();
    let mut open = enclosing(all, at);
    loop {
        around.push(open);
        match open {
            Some(i) => open = enclosing(all, i),
            None => break,
        }
    }
    let qualifier = all[at].name().filter(|parts| parts.len() >= 2).map(|parts| parts[parts.len() - 2].clone());
    (0..all.len()).any(|i| {
        let Some(relation) = all[i].name().and_then(|parts| parts.last()) else { return false };
        of(relation)
            && mentions(all, i, relation)
            && qualifier.as_ref().is_none_or(|q| *q == alias(all, i).0.unwrap_or_else(|| relation.clone()))
            && around.contains(&enclosing(all, i))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_statement_is_given_the_functions_it_can_use() {
        let of = |sql: &str| needed(sql, "pg_proc");
        let some = |sql: &str| match of(sql) {
            Needed::Of(oids) => oids,
            other => panic!("{sql}: {other:?}"),
        };
        assert_eq!(some("SELECT 1 FROM pg_proc WHERE proname = 'now'"), [1299]);
        assert_eq!(some("SELECT 1 FROM pg_catalog.pg_proc p WHERE (p.oid = '1299'::oid) AND prokind = 'f'"), [1299]);
        assert_eq!(some("SELECT 1 FROM pg_proc WHERE oid IN (1299, 42)"), [42, 1299]);
        assert_eq!(some("SELECT 1 FROM pg_proc WHERE oid = 1 UNION SELECT 2 FROM pg_proc WHERE oid = 2"), [1, 2]);
        // Npgsql's, which asks how each type is received.
        let received = some("SELECT * FROM pg_type AS typ LEFT JOIN pg_proc AS proc ON proc.oid = typ.typreceive WHERE typ.typtype = 'b'");
        assert!(received.contains(&2400) && received.contains(&2406) && received.len() < 100, "{received:?}");
        assert_eq!(some("SELECT 1 FROM pg_type t JOIN pg_proc p ON (t.__rdb_oid_typreceive = p.oid)"), received);
        for sql in [
            "SELECT p.proname FROM pg_proc p LEFT JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname <> 'pg_catalog' AND n.nspname <> 'information_schema'",
            "SELECT 1 FROM pg_proc p JOIN pg_namespace n ON p.pronamespace = n.oid WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')",
            "SELECT 1 FROM pg_proc p JOIN pg_namespace n ON p.pronamespace = n.oid WHERE nspname = 'public'",
            "SELECT 1 FROM pg_proc WHERE pronamespace = 2200",
            "SELECT 1 FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid",
            "SELECT 1 FROM pg_proc WHERE proname = 'nosuch'",
        ] {
            assert_eq!(of(sql), Needed::None, "{sql}");
        }
        for sql in [
            "SELECT count(*) FROM pg_proc",
            "SELECT 1 FROM pg_proc WHERE proname = 'now' OR true",
            "SELECT 1 FROM pg_proc WHERE NOT proname = 'now'",
            "SELECT 1 FROM pg_proc WHERE proname LIKE 'n%'",
            // The side that is kept whole.
            "SELECT 1 FROM pg_proc p LEFT JOIN pg_type t ON p.oid = t.typinput",
            "SELECT 1 FROM pg_type t RIGHT JOIN pg_proc p ON p.oid = t.typinput",
            "SELECT 1 FROM (pg_type t JOIN pg_proc p ON p.oid = t.typinput)",
            "SELECT 1 FROM pg_proc p, pg_type t WHERE oid = 5",
            "SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname <> 'public'",
            "SELECT 1 FROM pg_proc p, pg_namespace n WHERE n.nspname <> 'pg_catalog'",
            "SELECT 1 FROM pg_proc WHERE CASE WHEN true THEN true WHEN false AND proname = 'now' AND true THEN false END",
        ] {
            assert_eq!(of(sql), Needed::All, "{sql}");
        }
    }

    #[test]
    fn a_function_column_is_read_as_its_oid() {
        for (sql, wanted) in [
            ("SELECT typinput FROM pg_type", None),
            ("SELECT 1 FROM pg_type WHERE typinput = 'int4in'", None),
            ("SELECT typinput::text FROM pg_type", None),
            ("SELECT typinput::bigint FROM pg_type", Some("SELECT __rdb_oid_typinput::bigint AS typinput FROM pg_type")),
            ("SELECT 1 FROM pg_type t JOIN pg_proc p ON p.oid = t.typinput", Some("SELECT 1 FROM pg_type t JOIN pg_proc p ON p.oid = t.__rdb_oid_typinput")),
            ("SELECT 1 FROM pg_operator WHERE oprcode = 65", Some("SELECT 1 FROM pg_operator WHERE __rdb_oid_oprcode = 65")),
            (
                "SELECT 1 FROM pg_proc WHERE oid IN (SELECT typinput FROM pg_type)",
                Some("SELECT 1 FROM pg_proc WHERE oid IN (SELECT __rdb_oid_typinput::bigint AS typinput FROM pg_type)"),
            ),
            (
                "SELECT 1 FROM pg_proc p WHERE EXISTS (SELECT 1 FROM pg_type t WHERE t.typinput = p.oid)",
                Some("SELECT 1 FROM pg_proc p WHERE EXISTS (SELECT 1 FROM pg_type t WHERE t.__rdb_oid_typinput::bigint = p.oid)"),
            ),
            (
                "SELECT 1 FROM (SELECT typinput FROM pg_type) q WHERE q.typinput = 42",
                Some("SELECT 1 FROM (SELECT typinput FROM pg_type) q WHERE __regproc_oid(q.typinput) = 42"),
            ),
            ("SELECT __regprocedure_name(oprcode) FROM pg_operator", Some("SELECT __regprocedure_name(__rdb_oid_oprcode) FROM pg_operator")),
        ] {
            assert_eq!(with_oids(sql).as_deref(), wanted, "{sql}");
        }
    }

    #[test]
    fn the_lists_are_read_whole() {
        let model = Model { functions_needed: Needed::All, operators_needed: Needed::All, ..Model::default() };
        let functions = function_rows(&model);
        assert!(functions.len() > 3300 && functions.iter().all(|row| row.len() == columns_of("pg_proc").unwrap().len()));
        let operators = operator_rows(&model);
        assert!(operators.len() > 780 && operators.iter().all(|row| row.len() == columns_of("pg_operator").unwrap().len()));
        assert_eq!((operator_name(96, false), operator_name(96, true)), ("pg_catalog.=".to_string(), "=(integer,integer)".to_string()));
        assert_eq!((operator_name(597, false), operator_name(99_999, true)), ("||/".to_string(), "99999".to_string()));
        let read = |text: &str, with: bool| operator_oid(text, with, &|_| false);
        assert_eq!((read("||/", false), read("=(int4, int4)", true), read("0", false)), (Ok(597), Ok(96), Ok(0)));
        for (text, with, code, message) in [
            ("=", false, "42725", "more than one operator named ="),
            ("!!=", false, "42883", "operator does not exist: !!="),
            ("=(int4,json)", true, "42883", "operator does not exist: =(int4,json)"),
            ("=(int4)", true, "42P02", "missing argument"),
        ] {
            assert_eq!(read(text, with), Err((code, message.to_string())), "{text}");
        }
        for (oid, what, wanted) in [
            (1299, "result", "timestamp with time zone"),
            (1299, "arguments", ""),
            (1067, "result", "SETOF integer"),
            (3972, "arguments", "double precision ORDER BY anyelement"),
            (1397, "identity", "integer"),
        ] {
            assert_eq!(function_text(oid, what).flatten().as_deref(), Some(wanted), "{oid} {what}");
        }
        assert_eq!((type_function("int4", 'b', "recv"), type_function("polygon", 'b', "in")), ("int4recv".to_string(), "poly_in".to_string()));
        assert_eq!((type_function("aclitem", 'b', "recv"), type_function("vector", 'b', "in")), ("-".to_string(), "vectorin".to_string()));
    }
}
