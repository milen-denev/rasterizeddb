//! Which function a call means where its name and the number of its arguments
//! do not tell: functions that differ by the types of their parameters, and
//! polymorphic ones (`anyelement`, `anycompatible`), which are another for
//! each type they are given.
//!
//! The arguments' types are found where the call stands ([`argument_types`]),
//! the function by PostgreSQL's rules (`func_select_candidate`,
//! `enforce_generic_type_consistency`), and the call is written with the name
//! of that one function ([`code_of`]): `f__rdb_of_17(x)`. Whoever reads the
//! function by that name (`functions::load`) is given it alone, its
//! polymorphic types as those of the call. What is kept (a table's
//! declaration, a view, a policy) has it where another function of the name
//! might be meant later ([`pinned`]); it is shown nowhere ([`shown`],
//! [`uncoded`]).

use super::functions::{self, Call, Refusal, Routine, RoutineKind};
use super::wire_types;
use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;
use crate::core::rql::catalog_model;
use rclite::Arc;

/// Between a function's own name and what tells the one that is called.
pub(crate) const OF: &str = "__rdb_of_";

/// The type of an argument that has none yet: a literal, `NULL`.
pub(super) const UNKNOWN: &str = "unknown";

/// The name of a function as its author wrote it, from one [`resolved`] gave,
/// or from the one that a function of `pg_temp` is kept under.
pub(crate) fn shown(name: &str) -> &str {
    let name = name.rfind(OF).map_or(name, |at| &name[..at]);
    super::temp_views::shown_name(name).unwrap_or(name)
}

/// `text`, which is kept, with its calls as their author wrote them.
pub(crate) fn uncoded(text: &str) -> std::borrow::Cow<'_, str> {
    if !text.contains(OF) {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(OF) {
        let after = &rest[at + OF.len()..];
        let code = after.bytes().take_while(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_').count();
        let next = after[code..].strip_prefix('"').unwrap_or(&after[code..]);
        // (A name, that is, and no text that happens to have the mark in it.)
        let end = if next.trim_start().starts_with('(') { at } else { at + OF.len() + code };
        out.push_str(&rest[..end]);
        rest = &after[code..];
    }
    out.push_str(rest);
    std::borrow::Cow::Owned(out)
}

/// The name of the function that `name`, of [`code_of`] or its own, is of.
pub(crate) fn own_name(name: &str) -> &str {
    name.rfind(OF).map_or(name, |at| &name[..at])
}

/// The name that means `routine` alone, whatever others of its name there are.
pub(super) fn alone(routine: &Routine) -> String {
    if routine.called.is_empty() { code_of(routine, &Bound::default()) } else { routine.called.clone() }
}

/// Where the name of `call` is written in `text`.
pub(super) fn name_span(text: &str, call: &Call) -> Option<std::ops::Range<usize>> {
    let open = text[call.span.clone()]
        .match_indices('(')
        .map(|(at, _)| call.span.start + at)
        .find(|open| crate::core::sql_scan::matching_close(text, *open) == Some(call.span.end - 1))?;
    Some(call.span.start..open)
}

// ---------------------------------------------------------------------------
// The name of one function
// ---------------------------------------------------------------------------

/// What the polymorphic types of a call stand for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Bound {
    /// `anyelement` and its kin.
    element: Option<String>,
    /// `anycompatible` and its kin.
    compatible: Option<String>,
}

/// The one function a name of [`resolved`]'s means.
pub(super) struct One {
    pub(super) name: String,
    /// The types of its parameters, as they are printed.
    types: Vec<String>,
    bound: Bound,
}

fn code(ty: &str) -> String {
    match catalog_model::type_oid_by_name(ty) {
        0 => ty.bytes().fold(String::from("x"), |out, b| format!("{out}{b:02x}")),
        oid => format!("{oid:x}"),
    }
}

fn type_of_code(code: &str) -> Option<String> {
    let Some(hex) = code.strip_prefix('x') else {
        return catalog_model::format_type(i64::from_str_radix(code, 16).ok()?, None);
    };
    let bytes: Option<Vec<u8>> = (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok()).collect();
    String::from_utf8(bytes?).ok()
}

/// The name that means `routine` alone, its polymorphic types `bound`.
fn code_of(routine: &Routine, bound: &Bound) -> String {
    let types: Vec<String> = printed(&routine.arg_types).iter().map(|ty| code(ty)).collect();
    let one = |ty: &Option<String>| ty.as_deref().map_or_else(|| "0".to_string(), code);
    let bound = if *bound == Bound::default() { String::new() } else { format!("__{}_{}", one(&bound.element), one(&bound.compatible)) };
    format!("{}{OF}{}{bound}", routine.name, types.join("_"))
}

/// What a name of [`code_of`] means; `None` for a function's own name.
pub(super) fn one_of(name: &str) -> Option<One> {
    // (Not `shown`: one of `pg_temp` is looked for under the name it is kept by.)
    let (own, rest) = name.rfind(OF).map(|at| (&name[..at], &name[at + OF.len()..]))?;
    let (types, bound) = rest.split_once("__").unwrap_or((rest, "0_0"));
    let types: Option<Vec<String>> = types.split('_').filter(|c| !c.is_empty()).map(type_of_code).collect();
    let (element, compatible) = bound.split_once('_')?;
    let one = |code: &str| if code == "0" { Some(None) } else { type_of_code(code).map(Some) };
    Some(One { name: own.to_string(), types: types?, bound: Bound { element: one(element)?, compatible: one(compatible)? } })
}

/// The function a name of [`code_of`] is of, and the types of its parameters.
pub(crate) fn signature_of(name: &str) -> Option<(String, Vec<String>)> {
    one_of(name).map(|one| (one.name, one.types))
}

/// `types`, as a signature has them: two functions of one name differ by
/// these.
pub(crate) fn printed(types: &[String]) -> Vec<String> {
    super::routine_names::printed_types(types)
}

impl One {
    /// Leaves the function meant of `found`, those of its name, each of its
    /// types one that a call can be cast to.
    pub(super) fn keep(&self, called: &str, found: &mut Vec<Routine>) {
        found.retain(|routine| printed(&routine.arg_types) == self.types);
        for routine in found {
            make_concrete(routine, &self.bound);
            routine.called = called.to_string();
        }
    }
}

// ---------------------------------------------------------------------------
// Polymorphic types
// ---------------------------------------------------------------------------

const ONE_TYPE: [&str; 6] = ["anyelement", "anynonarray", "anyenum", "anyarray", "anyrange", "anymultirange"];
const COMPATIBLE: [&str; 5] = ["anycompatible", "anycompatiblenonarray", "anycompatiblearray", "anycompatiblerange", "anycompatiblemultirange"];

/// What the values of each range type are.
const RANGES: [(&str, &str, &str); 6] = [
    ("integer", "int4range", "int4multirange"),
    ("bigint", "int8range", "int8multirange"),
    ("numeric", "numrange", "nummultirange"),
    ("timestamp without time zone", "tsrange", "tsmultirange"),
    ("timestamp with time zone", "tstzrange", "tstzmultirange"),
    ("date", "daterange", "datemultirange"),
];

fn is_one_type(ty: &str) -> bool {
    ONE_TYPE.iter().any(|p| ty.eq_ignore_ascii_case(p))
}

/// Whether `ty` stands for the type a call gives.
pub(crate) fn is_polymorphic(ty: &str) -> bool {
    is_one_type(ty) || COMPATIBLE.iter().any(|p| ty.eq_ignore_ascii_case(p))
}

/// Whether a call of `routine` is one for the types it gives.
pub(crate) fn takes_any_type(routine: &Routine) -> bool {
    routine.arg_types.iter().any(|ty| is_polymorphic(ty))
}

/// How the value of a polymorphic parameter is made of its type `T`.
#[derive(Clone, Copy, PartialEq)]
enum Made {
    Itself,
    Array,
    Range,
    Multirange,
}

fn made(ty: &str) -> Made {
    match () {
        _ if ty.ends_with("multirange") => Made::Multirange,
        _ if ty.ends_with("range") => Made::Range,
        _ if ty.ends_with("nonarray") => Made::Itself,
        _ if ty.ends_with("array") => Made::Array,
        _ => Made::Itself,
    }
}

/// The type `ty` stands for with `bound`; itself where it is none that does.
fn concrete(ty: &str, bound: &Bound) -> String {
    let lower = ty.to_ascii_lowercase();
    let of = if is_one_type(&lower) { &bound.element } else { &bound.compatible };
    let Some(of) = of.as_deref().filter(|_| is_polymorphic(&lower)) else { return ty.to_string() };
    let range = || RANGES.iter().find(|r| r.0 == of);
    match made(&lower) {
        Made::Itself => of.to_string(),
        Made::Array => format!("{of}[]"),
        Made::Range => range().map_or(lower, |r| r.1.to_string()),
        Made::Multirange => range().map_or(lower, |r| r.2.to_string()),
    }
}

fn make_concrete(routine: &mut Routine, bound: &Bound) {
    if *bound == Bound::default() {
        return;
    }
    routine.arg_types.iter_mut().for_each(|ty| *ty = concrete(ty, bound));
    routine.declared.iter_mut().for_each(|p| p.ty = concrete(&p.ty, bound));
    if !routine.return_type.starts_with("table(") {
        routine.return_type = concrete(&routine.return_type, bound);
        return;
    }
    if let Ok(Some(columns)) = routine.table_columns() {
        let columns: Vec<String> = columns
            .into_iter()
            .map(|(name, ty)| format!("{} {}", crate::core::rql::views::quote_ident(&name), concrete(&ty, bound)))
            .collect();
        routine.return_type = format!("table({})", columns.join(", "));
    }
}

/// Why no type can be found for the polymorphic ones.
#[derive(Debug, PartialEq)]
enum Unbound {
    /// The arguments are of types that are not to be taken together.
    Differ,
    /// None of them has a type.
    Unknown,
}

/// The type of a value `ty` of `given` stands for, `None` where that cannot
/// be one.
fn taken_from(ty: &str, given: &str) -> Option<String> {
    let element = given.strip_suffix("[]");
    match made(ty) {
        Made::Itself if ty.ends_with("nonarray") && element.is_some() => None,
        Made::Itself if ty == "anyenum" && category(given) != 'E' => None,
        Made::Itself => Some(given.to_string()),
        Made::Array => element.map(str::to_string),
        Made::Range => RANGES.iter().find(|r| r.1 == given).map(|r| r.0.to_string()),
        Made::Multirange => RANGES.iter().find(|r| r.2 == given).map(|r| r.0.to_string()),
    }
}

/// The types the polymorphic ones of `params` stand for where they are given
/// values of the types `given`.
fn bind(params: &[String], given: &[String]) -> Result<Bound, Unbound> {
    let mut bound = Bound::default();
    let (mut several, mut asked, mut compatible_asked) = (Vec::new(), false, false);
    for (ty, given) in params.iter().zip(given) {
        let ty = ty.to_ascii_lowercase();
        if !is_polymorphic(&ty) {
            continue;
        }
        let one = is_one_type(&ty);
        asked |= one;
        compatible_asked |= !one;
        if given == UNKNOWN {
            continue;
        }
        let found = taken_from(&ty, given).ok_or(Unbound::Differ)?;
        if !one {
            several.push(found);
        } else if bound.element.as_ref().is_some_and(|before| *before != found) {
            return Err(Unbound::Differ);
        } else {
            bound.element = Some(found);
        }
    }
    if asked && bound.element.is_none() {
        return Err(Unbound::Unknown);
    }
    if compatible_asked {
        // (Of literals alone it is `text`.)
        bound.compatible = Some(match several.is_empty() {
            true => "text".to_string(),
            false => common(&several).ok_or(Unbound::Differ)?,
        });
    }
    Ok(bound)
}

/// The type values of `types` are all cast to (`select_common_type`).
fn common(types: &[String]) -> Option<String> {
    let mut found = types.first()?;
    for ty in &types[1..] {
        if ty == found {
            continue;
        }
        if category(ty) != category(found) {
            return None;
        }
        if !is_preferred(found) && becomes(found, ty) && !becomes(ty, found) {
            found = ty;
        }
    }
    types.iter().all(|ty| becomes(ty, found)).then(|| found.clone())
}

// ---------------------------------------------------------------------------
// The choice
// ---------------------------------------------------------------------------

/// `pg_type.typcategory` of a type as it is printed.
fn category(ty: &str) -> char {
    match ty {
        UNKNOWN => 'X',
        _ if ty.ends_with("[]") => 'A',
        _ if is_polymorphic(ty) || matches!(ty, "record" | "any" | "void" | "cstring") => 'P',
        "boolean" => 'B',
        "text" | "character varying" | "character" | "bpchar" | "name" => 'S',
        "smallint" | "integer" | "bigint" | "numeric" | "real" | "double precision" | "oid" | "money" => 'N',
        _ if ty.starts_with("reg") => 'N',
        "date" | "timestamp without time zone" | "timestamp with time zone" | "time without time zone" | "time with time zone" => 'D',
        "interval" => 'T',
        "bit" | "bit varying" => 'V',
        "inet" | "cidr" => 'I',
        "point" | "lseg" | "path" | "box" | "polygon" | "line" | "circle" => 'G',
        "bytea" | "uuid" | "json" | "jsonb" | "xml" | "macaddr" | "macaddr8" | "tsvector" | "tsquery" | "xid" | "xid8" | "cid" | "tid" | "pg_lsn"
        | "refcursor" | "vector" | "halfvec" | "sparsevec" | "jsonpath" => 'U',
        _ if RANGES.iter().any(|r| r.1 == ty || r.2 == ty) => 'R',
        "\"char\"" => 'Z',
        // An enum type of the user's; a domain is asked as what it is over.
        _ => 'E',
    }
}

fn is_preferred(ty: &str) -> bool {
    matches!(ty, "boolean" | "text" | "double precision" | "oid" | "timestamp with time zone" | "interval" | "bit varying" | "inet")
}

/// Whether a value of type `from` is one of `to` with no cast written.
fn becomes(from: &str, to: &str) -> bool {
    if from == to || from == UNKNOWN || to == "any" {
        return true;
    }
    if let (Some(from), Some(to)) = (from.strip_suffix("[]"), to.strip_suffix("[]")) {
        return becomes(from, to);
    }
    let place = |ty: &str| ["smallint", "integer", "bigint", "numeric", "real", "double precision"].iter().position(|n| *n == ty);
    if let (Some(from), Some(to)) = (place(from), place(to)) {
        return from < to;
    }
    let reg = to.starts_with("reg") && to != "refcursor";
    match from {
        "smallint" | "integer" | "bigint" => to == "oid" || reg,
        "oid" => reg,
        _ if from.starts_with("reg") && category(from) == 'N' => to == "oid",
        "text" => matches!(to, "character varying" | "character" | "bpchar" | "name" | "regclass"),
        "character varying" => matches!(to, "text" | "character" | "bpchar" | "name" | "regclass"),
        "character" | "bpchar" => matches!(to, "text" | "character varying" | "character" | "bpchar" | "name"),
        "name" => matches!(to, "text" | "character varying" | "character" | "bpchar"),
        "\"char\"" => to == "text",
        "date" => matches!(to, "timestamp without time zone" | "timestamp with time zone"),
        "timestamp without time zone" => to == "timestamp with time zone",
        "time without time zone" => matches!(to, "time with time zone" | "interval"),
        "cidr" => to == "inet",
        "macaddr" => to == "macaddr8",
        "bit" => to == "bit varying",
        "bit varying" => to == "bit",
        _ => false,
    }
}

/// A function a call of these arguments may mean: the type of the parameter
/// that takes each argument, in the order they are written.
struct Candidate {
    at: usize,
    params: Vec<String>,
    gathers: bool,
    /// The polymorphic parameters left out, and the type of each default.
    left_out: Vec<(String, String)>,
}

/// The parameter each argument is given to; the names are those written
/// before them. `None` where the call cannot be of `routine`.
fn places(routine: &Routine, at: usize, names: &[Option<String>], variadic: bool) -> Option<Candidate> {
    let types: Vec<String> = routine.arg_types.iter().map(|ty| printed(&[functions::told_type(&routine.types, ty)]).concat()).collect();
    let most = types.len();
    let by_place = names.iter().take_while(|name| name.is_none()).count();
    if variadic && !routine.variadic || routine.variadic && !variadic && by_place < names.len() {
        return None;
    }
    let gathers = routine.variadic && !variadic && names.len() >= most;
    let mut taken = vec![false; most];
    let mut params = Vec::with_capacity(names.len());
    for (n, name) in names.iter().enumerate() {
        let to = match name {
            None if gathers => n.min(most - 1),
            None => n,
            Some(name) => (by_place..most).find(|k| routine.arg_names[*k] == *name)?,
        };
        *taken.get_mut(to)? = true;
        let ty = &types[to];
        params.push(match gathers && to == most - 1 {
            true if ty == "anyarray" => "anyelement".to_string(),
            true if ty == "anycompatiblearray" => "anycompatible".to_string(),
            true => ty.strip_suffix("[]").unwrap_or(ty).to_string(),
            false => ty.clone(),
        });
    }
    let first = most - routine.arg_defaults.len().min(most);
    if !(0..most).all(|n| taken[n] || n >= first) {
        return None;
    }
    let default = |n: usize| (types[n].clone(), by_itself(&routine.arg_defaults[n - first]).unwrap_or_else(|| UNKNOWN.to_string()));
    let left_out = (0..most).filter(|n| !taken[*n] && is_polymorphic(&types[*n])).map(default).collect();
    Some(Candidate { at, params, gathers, left_out })
}

/// Which of `candidates` takes values of the types `given`
/// (`func_get_detail`): `Err(true)` when several do, `Err(false)` when none.
fn chosen(mut candidates: Vec<Candidate>, given: &[String]) -> Result<Candidate, bool> {
    // One that takes what is given as it is; two of them differ in the
    // parameters left out, which tell nothing.
    for gathers in [false, true] {
        let same = |c: &Candidate| c.gathers == gathers && c.params.iter().zip(given).all(|(p, g)| p == g);
        if let Some(at) = candidates.iter().position(same) {
            return if candidates[at + 1..].iter().any(same) { Err(true) } else { Ok(candidates.swap_remove(at)) };
        }
    }
    candidates.retain(|c| {
        c.params.iter().zip(given).all(|(p, g)| is_polymorphic(p) || becomes(g, p)) && !matches!(bind(&c.params, given), Err(Unbound::Differ))
    });
    if candidates.iter().any(|c| !c.gathers) {
        candidates.retain(|c| !c.gathers);
    }
    let known = || (0..given.len()).filter(move |n| given[*n] != UNKNOWN);
    let most = |candidates: &mut Vec<Candidate>, fits: &dyn Fn(&str, &str) -> bool| {
        let count = |c: &Candidate| known().filter(|n| fits(&c.params[*n], &given[*n])).count();
        let best = candidates.iter().map(count).max().unwrap_or(0);
        candidates.retain(|c| count(c) == best);
    };
    if candidates.len() > 1 {
        most(&mut candidates, &|p, g| p == g);
    }
    if candidates.len() > 1 {
        most(&mut candidates, &|p, g| p == g || is_preferred(p) && category(p) == category(g));
    }
    // What has no type is taken for a string, or for the kind all agree on.
    if candidates.len() > 1 && known().count() < given.len() {
        let mut kinds: Vec<Option<(usize, char, bool)>> = Vec::new();
        for n in (0..given.len()).filter(|n| given[*n] == UNKNOWN) {
            let of = |c: &Candidate| category(&c.params[n]);
            let first = of(&candidates[0]);
            let kind = match candidates.iter().any(|c| of(c) == 'S') {
                true => Some('S'),
                false => candidates.iter().all(|c| of(c) == first).then_some(first),
            };
            kinds.push(kind.map(|kind| (n, kind, candidates.iter().any(|c| of(c) == kind && is_preferred(&c.params[n])))));
        }
        if let Some(kinds) = kinds.into_iter().collect::<Option<Vec<_>>>() {
            let fits = |c: &Candidate| kinds.iter().all(|(n, kind, preferred)| category(&c.params[*n]) == *kind && (!preferred || is_preferred(&c.params[*n])));
            if candidates.iter().any(fits) {
                candidates.retain(fits);
            }
        }
    }
    // Else for the one type of those that have one.
    if candidates.len() > 1
        && let Some(first) = known().next()
        && known().count() < given.len()
        && known().all(|n| given[n] == given[first])
    {
        let fits = |c: &Candidate| c.params.iter().all(|p| is_polymorphic(p) || becomes(&given[first], p));
        if candidates.iter().filter(|c| fits(c)).count() == 1 {
            candidates.retain(fits);
        }
    }
    match candidates.len() {
        1 => candidates.pop().ok_or(false),
        0 => Err(false),
        _ => Err(true),
    }
}

/// `routine` with the types its polymorphic parameters have for these
/// arguments, and the name that means it so.
fn made_for(routine: &Routine, candidate: &Candidate, given: &[String], alone: bool) -> Result<Routine, Refusal> {
    let (mut params, mut types) = (candidate.params.clone(), given.to_vec());
    for (param, default) in &candidate.left_out {
        params.push(param.clone());
        types.push(default.clone());
    }
    let bound = match bind(&params, &types) {
        Ok(bound) => bound,
        Err(_) => return Err(("42804", "could not determine polymorphic type because input has type unknown".to_string())),
    };
    let mut one = routine.clone();
    if !(alone && bound == Bound::default()) {
        one.called = code_of(routine, &bound);
    }
    make_concrete(&mut one, &bound);
    Ok(one)
}

/// What `kind name(…)` of these arguments is refused with; `several` may be
/// meant.
fn refusal(kind: RoutineKind, name: &str, names: &[Option<String>], given: &[String], several: bool) -> Refusal {
    let shown = |(name, ty): (&Option<String>, &String)| match name {
        Some(name) => format!("{} => {ty}", crate::core::rql::user_types::display_name(name)),
        None => ty.clone(),
    };
    let types: Vec<String> = names.iter().zip(given).map(shown).collect();
    let (code, why) = if several { ("42725", "is not unique") } else { ("42883", "does not exist") };
    (code, format!("{} {}({}) {why}", kind.noun(), self::shown(name), types.join(", ")))
}

/// The routine of `kind` among `found` that a call with the arguments `names`
/// and `given` (their types) means, written with the name that means it alone
/// where its own does not. `None` where the number of arguments tells it.
pub(super) fn meant(
    kind: RoutineKind,
    name: &str,
    found: &[Routine],
    names: &[Option<String>],
    given: &dyn Fn() -> Vec<String>,
    variadic: bool,
) -> Result<Option<Routine>, Refusal> {
    let candidates = candidates(kind, found, names, variadic);
    if !undecided(found, &candidates) {
        return Ok(None);
    }
    let given = given();
    let one = chosen(candidates, &given).map_err(|several| refusal(kind, name, names, &given, several))?;
    let routine = &found[one.at];
    // (A call written out in full gives every parameter its value.)
    let alone = found.iter().filter(|r| r.takes(routine.arg_types.len())).count() == 1;
    made_for(routine, &one, &given, alone).map(Some)
}

fn candidates(kind: RoutineKind, found: &[Routine], names: &[Option<String>], variadic: bool) -> Vec<Candidate> {
    found.iter().enumerate().filter(|(_, r)| r.kind == kind).filter_map(|(at, r)| places(r, at, names, variadic)).collect()
}

/// Whether the types of the arguments are asked for: several may be meant, one
/// that shares its number of parameters, or a polymorphic one.
fn undecided(found: &[Routine], candidates: &[Candidate]) -> bool {
    candidates.len() > 1
        || candidates.iter().any(|c| {
            let routine = &found[c.at];
            takes_any_type(routine) || found.iter().filter(|r| r.arg_types.len() == routine.arg_types.len()).count() > 1
        })
}

/// Whether the calls of the functions `found`, of one name, are read for the
/// types they give.
pub(crate) fn told_by_type(found: &[Routine]) -> bool {
    let functions = || found.iter().filter(|r| r.kind == RoutineKind::Function);
    functions().any(takes_any_type) || functions().count() > 1
}

/// The function of `found` that `call`, one in what a table keeps, means;
/// `None` where its name and the number of its arguments tell it. A
/// declaration is evaluated where the types of its columns are not at hand:
/// one that does not say the types itself is refused, not guessed at.
pub(super) fn of_a_declaration(call: &Call, found: &[Routine]) -> Result<Option<Routine>, Refusal> {
    let names: Vec<Option<String>> = call.args.iter().map(|a| functions::named_argument(a).map(|(name, _)| name)).collect();
    if !told_by_type(found) || !undecided(found, &candidates(RoutineKind::Function, found, &names, call.variadic)) {
        return Ok(None);
    }
    let value = |arg: &String| by_itself(functions::named_argument(arg).map_or(arg.as_str(), |(_, value)| value));
    let Some(given) = call.args.iter().map(value).collect::<Option<Vec<String>>>() else {
        let message = format!(
            "function {}: a call told by the types of its arguments is not supported in what a table keeps, unless they say \
             them (CAST(a AS integer))",
            shown(&call.name)
        );
        return Err(("0A000", message));
    };
    meant(RoutineKind::Function, &call.name, found, &names, &|| given.clone(), call.variadic)
}

// ---------------------------------------------------------------------------
// A call in its statement
// ---------------------------------------------------------------------------

/// `text` with `call`, one of a function among `found`, written as the call
/// of the function it means; `None` where its name and the number of its
/// arguments tell that.
pub(super) async fn resolved(
    database: &Arc<Database>,
    text: &str,
    call: &Call,
    found: &[Routine],
    tx: Option<TxId>,
) -> Result<Option<String>, Refusal> {
    if !told_by_type(found) {
        return Ok(None);
    }
    let names: Vec<Option<String>> = call.args.iter().map(|a| functions::named_argument(a).map(|(name, _)| name)).collect();
    if !undecided(found, &candidates(RoutineKind::Function, found, &names, call.variadic)) {
        // (`functions::called` has the words of one that fits none.)
        return Ok(None);
    }
    let given = argument_types(database, text, call, tx).await;
    let Some(routine) = meant(RoutineKind::Function, &call.name, found, &names, &|| given.clone(), call.variadic)? else { return Ok(None) };
    let (routine, args) = functions::called_one_function(&call.name, &routine, &call.args, call.variadic)?;
    if !routine.called.is_empty() {
        database.functions.also_called(&routine);
    } else if args == call.args && routine.variadic == call.variadic {
        return Ok(None);
    }
    let name = match routine.called.is_empty() {
        false => written_name(&routine.called),
        true => crate::core::rql::views::quote_ident(&routine.name),
    };
    let mut written = format!("{name}({})", functions::argument_list(&routine, &args));
    // The function's own name for what is named after it.
    if !routine.called.is_empty() {
        written.push_str(&own_alias(text, call));
    }
    Ok(Some(format!("{}{written}{}", &text[..call.span.start], &text[call.span.end..])))
}

/// `sql`, before its enum types are written as they are kept, with the calls
/// that an enum type tells apart in it: after that a label is a plain text,
/// but for a column's. `None` where there is none; what cannot be told here is
/// told, or refused, when the other calls are. (A view's query is kept with
/// them, and its calls are told where it is made.) What a statement gives a
/// table to compute has its calls told by the table's columns.
pub(crate) async fn told_by_enums(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Option<String> {
    // (Asked of every statement: most name no type, and declare nothing.)
    let head = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    let declares = ["CREATE", "ALTER"].iter().any(|word| crate::core::sql_scan::starts_with_keyword(head, word));
    if database.types.is_empty() && !declares || !functions::may_complete_calls(database, sql) {
        return None;
    }
    if let Some((table, places)) = over_a_table(sql) {
        return Box::pin(told_over(database, sql, &table, places, tx)).await;
    }
    if database.types.is_empty() || super::stored_calls::is_declaration(sql) || super::user_types::defines_view(sql) {
        return None;
    }
    let mut seen: Vec<String> = Vec::new();
    let calls = functions::outermost_or_nested_calls(sql, &|name: &str| database.functions.holds(name));
    for call in calls {
        if seen.contains(&call.name) {
            continue;
        }
        let found = functions::load(database, Some(&call.name), tx).await.ok()?;
        let of_an_enum = |r: &Routine| printed(&r.arg_types).iter().any(|ty| category(ty) == 'E' || ty == "anyenum");
        if told_by_type(&found) && found.iter().any(of_an_enum) {
            return Box::pin(functions::named_calls(database, sql, tx)).await.ok().flatten();
        }
        seen.push(call.name);
    }
    None
}

/// The table of a `CREATE POLICY` or an `ALTER POLICY`, of a `CREATE UNIQUE
/// INDEX … WHERE`, or of an `ALTER TABLE … TYPE … USING`, as it is written, and
/// where the expressions over its columns are that are no declaration's
/// (`stored_calls`). `None` for any other statement.
fn over_a_table(sql: &str) -> Option<(String, Vec<std::ops::Range<usize>>)> {
    use crate::core::rql::lock_set::{self, Tok};
    let text = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    if !["CREATE", "ALTER"].iter().any(|word| crate::core::sql_scan::starts_with_keyword(text, word)) {
        return None;
    }
    let mut words = text.split_whitespace().skip(1);
    if !words.next().is_some_and(|w| ["POLICY", "UNIQUE", "TABLE"].iter().any(|kind| w.eq_ignore_ascii_case(kind))) {
        return None;
    }
    let (toks, spans) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, word: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, word));
    let mut end = toks.len();
    while end > 0 && toks[end - 1] == Tok::Punct(';') {
        end -= 1;
    }
    // The token its table is named by.
    let at = if kw(1, "POLICY") && kw(3, "ON") {
        4
    } else if kw(0, "CREATE") && kw(1, "UNIQUE") && kw(2, "INDEX") {
        lock_set::find_at_depth(&toks, 3..end, |i| kw(i, "ON"))? + 1
    } else if kw(0, "ALTER") && kw(1, "TABLE") {
        if kw(2, "IF") { 4 } else { 2 }
    } else {
        return None;
    };
    let (_, first, next) = lock_set::relation_span_at(&toks, at)?;
    let table = sql.get(spans.get(first)?.start..spans.get(next.checked_sub(1)?)?.end)?.to_string();
    // The first token of `range`, outside its brackets of either kind.
    let outside = |range: std::ops::Range<usize>, wanted: &dyn Fn(usize) -> bool| {
        let mut depth = 0usize;
        range.into_iter().find(|&i| {
            match toks[i] {
                Tok::Punct('(' | '[') => depth += 1,
                Tok::Punct(')' | ']') => depth = depth.saturating_sub(1),
                _ => return depth == 0 && wanted(i),
            }
            false
        })
    };
    let mut places = Vec::new();
    let mut place = |from: usize, to: usize| {
        if from < to && to <= end {
            places.push(spans[from].start..spans[to - 1].end);
        }
    };
    if kw(1, "POLICY") {
        let mut i = next;
        while i < end {
            if toks[i] != Tok::Punct('(') {
                i += 1;
                continue;
            }
            let past = lock_set::past_parens(&toks, i).max(i + 1);
            place(i + 1, past - 1);
            i = past;
        }
    } else if kw(1, "UNIQUE") {
        let condition = outside(next..end, &|i| kw(i, "WHERE"))?;
        place(condition + 1, end);
    } else {
        let mut action = next;
        while action < end {
            let past = outside(action..end, &|i| toks[i] == Tok::Punct(',')).unwrap_or(end);
            let typed = outside(action..past, &|i| kw(i, "TYPE")).filter(|_| kw(action, "ALTER"));
            if let Some(using) = typed.and_then(|typed| outside(typed..past, &|i| kw(i, "USING"))) {
                place(using + 1, past);
            }
            action = past + 1;
        }
    }
    (!places.is_empty()).then_some((table, places))
}

/// `sql` with the calls of the expressions at `places`, over the columns of
/// `table`, that types tell apart as those of the functions they mean.
async fn told_over(
    database: &Arc<Database>,
    sql: &str,
    table: &str,
    places: Vec<std::ops::Range<usize>>,
    tx: Option<TxId>,
) -> Option<String> {
    let (head, tail) = ("SELECT (", format!(") FROM {table}"));
    let mut edits = Vec::new();
    for place in places {
        let query = format!("{head}{}{tail}", &sql[place.clone()]);
        // (What cannot be told is refused where the statement is run.)
        let Ok(Some(told)) = functions::told_calls(database, &query, tx).await else { continue };
        if let Some(told) = told.strip_prefix(head).and_then(|t| t.strip_suffix(tail.as_str())) {
            edits.push((place, told.to_string()));
        }
    }
    (!edits.is_empty()).then(|| crate::core::sql_scan::put_in(sql, edits))
}

/// `name` as a statement writes it.
fn written_name(name: &str) -> String {
    let plain = name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_') && !name.starts_with(|c: char| c.is_ascii_digit());
    if plain { name.to_string() } else { crate::core::rql::views::quote_ident(name) }
}

/// ` AS f` for a call of `f` in `text` whose column or relation is named after
/// it, "" for any other: it is about to be written with another name.
fn own_alias(text: &str, call: &Call) -> String {
    let from = crate::core::rql::lock_set::function_references(text).into_iter().find(|r| r.span.start == call.span.start);
    let after = text[call.span.end..].trim_start();
    let named = match from {
        Some(item) => !item.aliased && !crate::core::sql_scan::starts_with_keyword(after, "WITH"),
        None => functions::bare_select_item(text, &call.span),
    };
    if named { format!(" AS {}", crate::core::rql::views::quote_ident(shown(&call.name))) } else { String::new() }
}

/// `text`, a query that is kept, with each call by the name `name` written as
/// the one of `found`, the functions of that name, which it means now: another
/// is about to have the name. `None` where it calls none of them.
pub(crate) async fn pinned(
    database: &Arc<Database>,
    text: &str,
    name: &str,
    found: &[Routine],
    tx: Option<TxId>,
) -> Result<Option<String>, Refusal> {
    let of_name = |n: &str| n == name;
    let mut now = text.to_string();
    // From the last: those before it stay where they are, and one among
    // another's arguments comes first.
    let mut left = functions::outermost_or_nested_calls(&now, &of_name).len();
    while left > 0 {
        left -= 1;
        let Some(call) = functions::outermost_or_nested_calls(&now, &of_name).into_iter().nth(left) else { break };
        if let Some(told) = Box::pin(resolved(database, &now, &call, found, tx)).await? {
            now = told;
            continue;
        }
        let names: Vec<Option<String>> = call.args.iter().map(|a| functions::named_argument(a).map(|(name, _)| name)).collect();
        let one = candidates(RoutineKind::Function, found, &names, call.variadic);
        let ([one], Some(span)) = (one.as_slice(), name_span(&now, &call)) else { continue };
        let alias = own_alias(&now, &call);
        let edits = vec![(span, written_name(&alone(&found[one.at]))), (call.span.end..call.span.end, alias)];
        now = crate::core::sql_scan::put_in(&now, edits);
    }
    Ok((now != text).then_some(now))
}

/// `text`, what a trigger or an index keeps, with each call that the types it
/// is given tell apart as that of the function it means now; `from` is what
/// its columns are read of. With `of`, the calls of that name among those
/// functions alone, each one ([`pinned`]). `None` where there is none; a call
/// that cannot be told stays as it is written.
pub(crate) async fn kept_over(
    database: &Arc<Database>,
    text: &str,
    from: &str,
    of: Option<(&str, &[Routine])>,
    tx: Option<TxId>,
) -> Option<String> {
    let calls = functions::outermost_calls(text, &|name: &str| match of {
        Some((own, _)) => name == own,
        None => database.functions.holds(name),
    });
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    for call in calls {
        let (head, tail) = ("SELECT (", format!(") FROM {from}"));
        let query = format!("{head}{}{tail}", &text[call.span.clone()]);
        let told = match of {
            Some((name, found)) => Box::pin(pinned(database, &query, name, found, tx)).await,
            None => Box::pin(functions::told_calls(database, &query, tx)).await,
        };
        let Ok(Some(told)) = told else { continue };
        if let Some(told) = told.strip_prefix(head).and_then(|t| t.strip_suffix(tail.as_str())) {
            edits.push((call.span, told.to_string()));
        }
    }
    (!edits.is_empty()).then(|| crate::core::sql_scan::put_in(text, edits))
}

/// Whether `text`, a query that calls the name of `routine`, calls that one:
/// yes where it cannot be told.
pub(crate) async fn is_called(database: &Arc<Database>, text: &str, routine: &Routine, tx: Option<TxId>) -> bool {
    let Ok(Some(told)) = functions::named_calls(database, text, tx).await else { return true };
    let own = code_of(routine, &Bound::default());
    let others = |at: usize| told[at + own.len()..].bytes().next().is_some_and(|b| b.is_ascii_hexdigit()) || told[at + own.len()..].starts_with("_x");
    let next = |at: usize| told[at + own.len()..].as_bytes().get(..2).is_some_and(|b| b[0] == b'_' && b[1] != b'_');
    !told.contains(OF) || told.match_indices(own.as_str()).any(|(at, _)| !others(at) && !next(at))
}

/// Whether `text`, a query that is kept, calls `routine`, one of `beside`,
/// the routines of its name.
pub(crate) async fn is_kept(database: &Arc<Database>, text: &str, routine: &Routine, beside: &[Routine], tx: Option<TxId>) -> bool {
    let types = printed(&routine.arg_types);
    let alone = beside.iter().filter(|r| r.kind == routine.kind).count() <= 1;
    let calls = functions::outermost_or_nested_calls(text, &|name: &str| own_name(name) == routine.name);
    if calls.iter().any(|call| signature_of(&call.name).is_some_and(|(_, of)| of == types)) {
        return true;
    }
    let plain = calls.iter().any(|call| call.name == routine.name && (alone || routine.takes(call.args.len())));
    plain && (alone || is_called(database, text, routine, tx).await)
}

/// The value of an argument, without the name written before it, and where it
/// is in `text`, which `argument` is part of.
fn value_in(text: &str, argument: &str) -> std::ops::Range<usize> {
    let argument = argument.trim();
    let value = functions::named_argument(argument).map_or(argument, |(_, value)| value);
    let value = match crate::core::sql_scan::starts_with_keyword(value, "VARIADIC") {
        true => value["VARIADIC".len()..].trim_start(),
        false => value,
    };
    let start = value.as_ptr() as usize - text.as_ptr() as usize;
    start..start + value.len()
}

/// The type of each argument of `call` in `text`, as it is printed, `unknown`
/// for one that has none or cannot be told.
async fn argument_types(database: &Arc<Database>, text: &str, call: &Call, tx: Option<TxId>) -> Vec<String> {
    let untold = || vec![UNKNOWN.to_string(); call.args.len()];
    let open = text[call.span.clone()]
        .match_indices('(')
        .map(|(at, _)| call.span.start + at)
        .find(|open| crate::core::sql_scan::matching_close(text, *open) == Some(call.span.end - 1));
    let Some(open) = open else { return untold() };
    // Of the text as it is written: `Call::args` are copies.
    let values: Vec<std::ops::Range<usize>> = crate::core::sql_scan::split_top_level(&text[open + 1..call.span.end - 1], b',')
        .into_iter()
        .filter(|a| !a.trim().is_empty())
        .map(|a| value_in(text, a))
        .collect();
    if values.len() != call.args.len() {
        return untold();
    }
    // What tells its type by itself needs no table.
    let mut types: Vec<Option<String>> = values.iter().map(|v| of_a_label(&text[v.clone()]).or_else(|| by_itself(&text[v.clone()]))).collect();
    if types.iter().all(Option::is_some) {
        return types.into_iter().flatten().collect();
    }
    let (probe, moved) = with_calls_as_values(database, text, &call.span, tx).await;
    let typing = wire_types::typing(database, &probe, tx).await;
    for (n, value) in values.iter().enumerate().filter(|(n, _)| types[*n].is_none()).collect::<Vec<_>>() {
        let (start, end) = (value.start.wrapping_add_signed(moved), value.end.wrapping_add_signed(moved));
        let of_argument = typing.arguments.iter().find(|(span, ty)| span.start == start && span.end == end && ty.is_some());
        let of_column = typing.columns.iter().find(|(span, _)| span.start == start && span.end == end).map(|(_, ty)| ty.clone());
        let told = match of_argument.and_then(|(_, ty)| ty.clone()).or(of_column) {
            Some(ty) => Some(ty),
            None => match returned_by(database, &text[value.clone()], tx).await {
                Some(ty) => Some(ty),
                None => with_calls_told(database, &probe, start..end, &text[value.clone()], tx).await,
            },
        };
        types[n] = match told {
            Some(ty) => Some(ty),
            None => {
                let mut columns: Vec<(std::ops::Range<usize>, String)> = typing
                    .columns
                    .iter()
                    .filter(|(span, _)| span.start >= start && span.end <= end)
                    .map(|(span, ty)| (span.start - start..span.end - start, format!("CAST(NULL AS {ty})")))
                    .collect();
                columns.sort_by_key(|(span, _)| span.start);
                columns.dedup_by_key(|(span, _)| span.start);
                match described(database, &crate::core::sql_scan::put_in(&text[value.clone()], columns), "", "").await {
                    Some(ty) => Some(ty),
                    None => {
                        // A column whose type its query computes.
                        let at = |span: &std::ops::Range<usize>| span.start.wrapping_add_signed(moved)..span.end.wrapping_add_signed(moved);
                        let lists = match probe.get(start..end) == text.get(value.clone()) {
                            true => sources_of(&probe, &at(&call.span), &at(value)),
                            false => Vec::new(),
                        };
                        let mut told = None;
                        for (before, sources) in lists {
                            told = described(database, &probe[start..end], &before, &sources).await;
                            if told.is_some() {
                                break;
                            }
                        }
                        told
                    }
                }
            }
        };
    }
    types.into_iter().map(|ty| ty.unwrap_or_else(|| UNKNOWN.to_string())).collect()
}

/// What stands before and after a `SELECT` of `text[value]` alone, an argument
/// of the call at `call`: each `FROM` list its columns may be of, the nearest
/// first. None for a value that reads nothing.
fn sources_of(text: &str, call: &std::ops::Range<usize>, value: &std::ops::Range<usize>) -> Vec<(String, String)> {
    use crate::core::rql::join::find_keyword;
    use crate::core::rql::lock_set::{self, Tok};
    let (toks, spans) = lock_set::tokens_spanned(text);
    let within = |at: &std::ops::Range<usize>| value.start <= at.start && at.end <= value.end;
    if !toks.iter().zip(&spans).any(|(t, at)| within(at) && matches!(t, Tok::Word { .. }) && !lock_set::is_kw(t, "NULL")) {
        return Vec::new();
    }
    // Where each query or parenthesis around the call begins.
    let mut opened = vec![0];
    for (t, at) in toks.iter().zip(&spans) {
        if at.start >= call.start {
            break;
        }
        match t {
            Tok::Punct('(') => opened.push(at.end),
            Tok::Punct(')') if opened.len() > 1 => {
                opened.pop();
            }
            _ => {}
        }
    }
    let first = |text: &str, words: &[&str], from: usize| words.iter().filter_map(|w| find_keyword(text, w, from)).min();
    // The `WITH` queries are the statement's after them alone.
    let with = match crate::core::sql_scan::starts_with_keyword(text, "WITH") {
        true => first(text, &["SELECT", "INSERT", "UPDATE", "DELETE", "MERGE"], 0).filter(|at| *at <= call.start).unwrap_or(0),
        false => 0,
    };
    let mut out = Vec::new();
    let mut in_a_query = false;
    for start in opened.into_iter().rev() {
        let end = match start {
            0 => text.len(),
            at => crate::core::sql_scan::matching_close(text, at - 1).unwrap_or(text.len()),
        };
        let (query, own) = (&text[start..end], call.start - start);
        let mut select: Option<usize> = None;
        while let Some(at) = find_keyword(query, "SELECT", select.map_or(0, |at| at + "SELECT".len())).filter(|at| *at < own) {
            select = Some(at);
        }
        // (In a join's condition: without the call, whose type is asked.)
        let without_it = |list: std::ops::Range<usize>| format!("{}NULL{}", &query[list.start..own], query.get(own + call.len()..list.end).unwrap_or_default());
        let Some(select) = select else {
            // What an `UPDATE` or a `DELETE` is joined to stands beside its target.
            let from = if start == 0 { with } else { 0 };
            let end = find_keyword(query, "RETURNING", from).unwrap_or(query.len());
            let written = crate::core::rql::policies::write_target(&query[from..end]);
            let Some((target, joined)) = written.and_then(|w| Some((w.text, w.joined?))) else { continue };
            let at = joined.as_ptr() as usize - query.as_ptr() as usize;
            let list = at..at + joined.len();
            let sources = match list.contains(&own) {
                true if in_a_query => break,
                true => without_it(list),
                false => joined.to_string(),
            };
            let sources = sources.trim_end().trim_end_matches(';');
            out.push((text[..with].to_string(), format!(" FROM {target}, {sources}")));
            continue;
        };
        let inner = std::mem::replace(&mut in_a_query, true);
        const BRANCH: [&str; 3] = ["UNION", "INTERSECT", "EXCEPT"];
        let Some(list) = find_keyword(query, "FROM", select).filter(|at| first(query, &BRANCH, select).is_none_or(|b| b > *at)) else {
            continue;
        };
        let list = list + "FROM".len();
        const AFTER: [&str; 10] = ["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "RETURNING"];
        let ended = [first(query, &AFTER, list), first(query, &BRANCH, list)].into_iter().flatten().min().unwrap_or(query.len());
        let sources = match (list..ended).contains(&own) {
            // (A query of the list reads its fellows only when it says so.)
            true if inner => break,
            true => without_it(list..ended),
            false => query[list..ended].to_string(),
        };
        let sources = sources.trim_end().trim_end_matches(';');
        out.push((text[..with].to_string(), format!(" FROM {sources}")));
    }
    out
}

/// The enum type `value` is held to, where a body has been put in with it
/// (`domains::checked`): its cast is to the text a label is kept as.
fn of_a_label(value: &str) -> Option<String> {
    let mut value = value.trim();
    loop {
        let open = "__rdb_domain_value".len();
        let rest = value.strip_prefix("__rdb_domain_value")?;
        if !rest.starts_with('(') || crate::core::sql_scan::matching_close(value, open)? + 1 != value.len() {
            return None;
        }
        let given = crate::core::sql_scan::split_top_level(&value[open + 1..value.len() - 1], b',');
        let label = format!("'{}", crate::core::rql::user_types::CONSTRAINT_PREFIX);
        if given.iter().skip(3).any(|check| check.trim_start().starts_with(&label)) {
            return Some(given.get(1)?.trim().strip_prefix('\'')?.strip_suffix('\'')?.replace("''", "'"));
        }
        // (A domain over one.)
        value = given.first()?.trim();
    }
}

/// The type the function returns that `value` is one call of: an enum's
/// function was described as the text it is kept as.
async fn returned_by(database: &Arc<Database>, value: &str, tx: Option<TxId>) -> Option<String> {
    let value = value.trim();
    let calls = functions::outermost_or_nested_calls(value, &|name: &str| database.functions.holds(name));
    let call = calls.iter().find(|call| call.span == (0..value.len()))?;
    let found = functions::load(database, Some(&call.name), tx).await.ok()?;
    let mut of_it = found.iter().filter(|r| r.kind == RoutineKind::Function && r.takes(call.args.len()));
    let (Some(routine), None) = (of_it.next(), of_it.next()) else { return None };
    let given = printed(std::slice::from_ref(&routine.return_type)).pop()?;
    (category(&given) == 'E').then_some(given)
}

/// The type of `value`, which stands at `at` in the statement `probe`, by the
/// types that the functions called in it return.
async fn with_calls_told(database: &Arc<Database>, probe: &str, at: std::ops::Range<usize>, value: &str, tx: Option<TxId>) -> Option<String> {
    if probe.get(at.clone()) != Some(value) {
        return None;
    }
    let (told, _) = with_calls_as_values(database, value, &(0..0), tx).await;
    if told == value {
        return None;
    }
    let read = format!("{}{told}{}", &probe[..at.start], &probe[at.end..]);
    let whole = at.start..at.start + told.len();
    wire_types::typing(database, &read, tx).await.arguments.into_iter().find(|(span, _)| *span == whole).and_then(|(_, ty)| ty)
}

/// The type of an expression that reads no column, where it says it.
pub(super) fn by_itself(value: &str) -> Option<String> {
    const CALL: &str = "SELECT pg_typeof(";
    let value = value.trim();
    let read = super::enum_order::typing(&format!("{CALL}{value})"), &|_| None);
    // Of the value as a whole: a call in it may be read where it is not.
    let whole = CALL.len()..CALL.len() + value.len();
    read.arguments.into_iter().find(|(span, _)| *span == whole).and_then(|(_, ty)| ty)
}

/// The type of `value`, the columns in it written as values of their types, as
/// the engine describes it; or as they are, `before` and `after` its `SELECT`
/// what they are read of.
async fn described(database: &Arc<Database>, value: &str, before: &str, after: &str) -> Option<String> {
    use crate::core::db_type::DbType;
    async fn of(database: &Arc<Database>, query: String) -> Option<DbType> {
        // (A session's temporary tables are known by the names it writes.)
        let query = crate::pgwire::by_real_names(super::user_types::temporaries(), &query).unwrap_or(query);
        let (columns, _) = crate::pgwire::describe_query(database, &query).await.ok()??;
        columns.into_iter().next().map(|(_, ty)| ty)
    }
    let printed = |ty: &DbType| catalog_model::format_type(i64::from(ty.pg_oid()), None);
    match of(database, format!("{before}SELECT ({value}){after}")).await? {
        DbType::UNKNOWN => None,
        DbType::ARRAYOF(of) => printed(&DbType::from_byte(of)).map(|ty| format!("{ty}[]")),
        DbType::ARRAY => {
            let element = of(database, format!("{before}SELECT ({value})[1]{after}")).await?;
            printed(&element).map(|ty| format!("{ty}[]"))
        }
        ty => printed(&ty),
    }
}

/// `text` with the calls of the database's functions that do not hold the one
/// at `target` as values of the types they return, those in a `FROM` list as
/// queries of theirs; and how far that moved what follows.
async fn with_calls_as_values(database: &Arc<Database>, text: &str, target: &std::ops::Range<usize>, tx: Option<TxId>) -> (String, isize) {
    let known = |name: &str| database.functions.may_hold(name);
    let items = crate::core::rql::lock_set::function_references(text);
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let apart = |span: &std::ops::Range<usize>| span.end <= target.start || span.start >= target.end;
    let calls = functions::outermost_or_nested_calls(text, &known);
    let nested = crate::core::rql::lock_set::names_a_subquery(text);
    for call in calls {
        let inside = |(span, _): &(std::ops::Range<usize>, String)| span.start <= call.span.start && call.span.end <= span.end;
        // (One in the arguments of the call is described with them.)
        if !apart(&call.span) || edits.iter().any(inside) {
            continue;
        }
        let Ok(found) = functions::load(database, Some(&call.name), tx).await else { continue };
        let mut of_it = found.iter().filter(|r| r.kind == RoutineKind::Function && r.takes(call.args.len()));
        let (Some(routine), None) = (of_it.next(), of_it.next()) else { continue };
        if takes_any_type(routine) {
            continue;
        }
        match items.iter().find(|item| item.span.start == call.span.start) {
            Some(item) => {
                let alias = if item.aliased { functions::alias_after(text, call.span.end) } else { shown(&call.name).to_string() };
                let Ok(Some(rows)) = functions::rows_of(database, routine, Some(alias)) else { continue };
                edits.push((call.span.clone(), rows_as_query(&rows.columns, item.aliased, &call.name)));
            }
            None => {
                let mut value = format!("CAST(NULL AS {})", functions::told_type(&routine.types, &routine.return_type));
                // A column of a query in the statement is read by its name.
                if nested && functions::bare_select_item(text, &call.span) {
                    value.push_str(&format!(" AS {}", crate::core::rql::views::quote_ident(shown(&call.name))));
                }
                edits.push((call.span.clone(), value));
            }
        }
    }
    for item in items.iter().filter(|item| !known(&item.name) && item.name != "unnest" && apart(&item.span)) {
        let query = format!("SELECT * FROM {}", &text[item.span.clone()]);
        // One that reads a column of the statement's is not described alone.
        let Ok(Some((columns, _))) = crate::pgwire::describe_query(database, &query).await else { continue };
        let alias = if item.aliased { functions::alias_after(text, item.span.end) } else { item.name.clone() };
        let one = columns.len() == 1;
        let columns: Vec<(String, String)> = columns
            .into_iter()
            .filter_map(|(name, ty)| Some((if one { alias.clone() } else { name }, catalog_model::format_type(i64::from(ty.pg_oid()), None)?)))
            .collect();
        edits.push((item.span.clone(), rows_as_query(&columns, item.aliased, &item.name)));
    }
    let moved: isize = edits.iter().filter(|(span, _)| span.end <= target.start).map(|(span, with)| with.len() as isize - span.len() as isize).sum();
    edits.sort_by_key(|(span, _)| span.start);
    (crate::core::sql_scan::put_in(text, edits), moved)
}

fn rows_as_query(columns: &[(String, String)], aliased: bool, name: &str) -> String {
    use crate::core::rql::views::quote_ident;
    let columns: Vec<String> = columns.iter().map(|(name, ty)| format!("CAST(NULL AS {ty}) AS {}", quote_ident(name))).collect();
    let alias = if aliased { String::new() } else { format!(" AS {}", quote_ident(shown(name))) };
    format!("(SELECT {}){alias}", columns.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn routines(signatures: &[&str]) -> Vec<Routine> {
        signatures
            .iter()
            .map(|s| match functions::parse_routine_statement(&format!("CREATE FUNCTION {s} LANGUAGE sql AS 'SELECT 1'")) {
                Some(Ok(functions::RoutineStatement::Create { routine, .. })) => routine,
                other => panic!("{s}: {other:?}"),
            })
            .collect()
    }

    fn picked(found: &[Routine], given: &[&str]) -> Result<String, &'static str> {
        let names = vec![None; given.len()];
        let types = || given.iter().map(|ty| ty.to_string()).collect::<Vec<_>>();
        match meant(RoutineKind::Function, "f", found, &names, &types, false) {
            Ok(Some(r)) => Ok(format!("{} returns {}", printed(&r.arg_types).join(","), r.return_type)),
            Ok(None) => Ok("by number".to_string()),
            Err((code, _)) => Err(code),
        }
    }

    #[test]
    fn a_function_is_chosen_as_postgresql_chooses() {
        let found = routines(&["f(a int) returns int", "f(a text) returns text", "f(a numeric) returns numeric"]);
        for (given, expected) in [
            (&["integer"][..], Ok("integer returns int")),
            (&["smallint"], Err("42725")),
            (&["bigint"], Ok("numeric returns numeric")),
            (&["unknown"], Ok("text returns text")),
            (&["character varying"], Ok("text returns text")),
            (&["boolean"], Err("42883")),
        ] {
            assert_eq!(picked(&found, given), expected.map(str::to_string), "{given:?}");
        }
        let found = routines(&["f(a int, b text) returns int", "f(a text, b int) returns int"]);
        assert_eq!(picked(&found, &["unknown", "unknown"]), Err("42725"));
        assert_eq!(picked(&found, &["integer", "unknown"]), Ok("integer,text returns int".to_string()));
        let found = routines(&["f(a int) returns int"]);
        assert_eq!(picked(&found, &["text"]), Ok("by number".to_string()));
        let found = routines(&["f(a int) returns int", "f(a int, b int default 2) returns int"]);
        assert_eq!(picked(&found, &["integer"]), Err("42725"));
        assert_eq!(picked(&found, &["integer", "integer"]), Ok("by number".to_string()));
    }

    #[test]
    fn a_column_is_looked_for_in_the_nearest_list_first() {
        let of = |text: &str| {
            let at = text.find("f(x)").unwrap();
            sources_of(text, &(at..at + 4), &(at + 2..at + 3))
        };
        let from = |lists: &[&str]| lists.iter().map(|l| (String::new(), l.to_string())).collect::<Vec<_>>();
        assert_eq!(of("SELECT f(x) FROM (SELECT 1 AS x) q WHERE x > 1;"), from(&[" FROM  (SELECT 1 AS x) q"]));
        assert_eq!(of("SELECT 1 FROM a WHERE b IN (SELECT 2 FROM c WHERE (f(x) = 1))"), from(&[" FROM  c", " FROM  a"]));
        assert_eq!(of("SELECT (SELECT f(x)) FROM q ORDER BY 1"), from(&[" FROM  q"]));
        assert_eq!(of("SELECT a FROM t JOIN q ON f(x) = a"), from(&[" FROM  t JOIN q ON NULL = a"]));
        assert_eq!(of("SELECT a FROM (SELECT f(x) FROM r) q"), from(&[" FROM  r"]));
        assert_eq!(of("SELECT f(x) UNION SELECT a FROM r"), from(&[]));
        assert_eq!(of("WITH c AS (SELECT 1 AS x) SELECT f(x) FROM c"), [("WITH c AS (SELECT 1 AS x) ".to_string(), " FROM  c".to_string())]);
        assert_eq!(of("UPDATE t SET a = f(x) FROM (SELECT 1 AS x) q WHERE b = x RETURNING a"), from(&[" FROM t, (SELECT 1 AS x) q"]));
        assert_eq!(of("DELETE FROM ONLY t AS r USING q WHERE f(x) = 1;"), from(&[" FROM t AS r, q"]));
        assert_eq!(of("UPDATE t SET a = 1 FROM r JOIN q ON f(x) = r.a"), from(&[" FROM t, r JOIN q ON NULL = r.a"]));
        assert_eq!(of("UPDATE t SET a = f(x) WHERE b = 1"), from(&[]));
        assert_eq!(of("WITH q AS (SELECT 1 AS x) UPDATE t SET a = f(x) FROM q"), [("WITH q AS (SELECT 1 AS x) ".to_string(), " FROM t, q".to_string())]);
        assert_eq!(sources_of("SELECT f(NULL) FROM q", &(7..14), &(9..13)), from(&[]));
    }

    #[test]
    fn an_enum_type_is_told_from_text() {
        let mood = crate::core::rql::user_types::EnumType { name: "mood".to_string(), labels: vec!["ok".to_string()] };
        let types = std::sync::Arc::new(vec![crate::core::rql::domains::Domain::of_enum(&mood)]);
        let mut found = routines(&["f(a mood) returns int", "f(a text) returns text"]);
        found.iter_mut().for_each(|r| r.types = types.clone());
        assert_eq!(picked(&found, &["mood"]), Ok("mood returns int".to_string()));
        assert_eq!(picked(&found, &["text"]), Ok("text returns text".to_string()));
        assert_eq!(picked(&found, &["unknown"]), Ok("text returns text".to_string()));
        assert_eq!(functions::told_type(&types, "mood[]"), "mood[]");
    }

    #[test]
    fn a_polymorphic_type_is_that_of_what_is_given() {
        let found = routines(&["f(a anyarray, b anyelement) returns anyarray"]);
        assert_eq!(picked(&found, &["integer[]", "integer"]), Ok("integer[],integer returns integer[]".to_string()));
        assert_eq!(picked(&found, &["integer[]", "unknown"]), Ok("integer[],integer returns integer[]".to_string()));
        assert_eq!(picked(&found, &["integer[]", "text"]), Err("42883"));
        assert_eq!(picked(&found, &["unknown", "unknown"]), Err("42804"));
        let found = routines(&["f(a anycompatible, b anycompatible) returns table(x anycompatible, y anycompatiblearray)"]);
        assert_eq!(
            picked(&found, &["integer", "numeric"]),
            Ok("numeric,numeric returns table(\"x\" numeric, \"y\" numeric[])".to_string())
        );
        assert_eq!(picked(&found, &["unknown", "unknown"]), Ok("text,text returns table(\"x\" text, \"y\" text[])".to_string()));
        let found = routines(&["f(a anyrange) returns anyelement"]);
        assert_eq!(picked(&found, &["int4range"]), Ok("int4range returns integer".to_string()));
        let found = routines(&["f(variadic a anyarray) returns anyelement"]);
        assert_eq!(picked(&found, &["integer", "integer"]), Ok("integer[] returns integer".to_string()));
    }

    #[test]
    fn a_name_means_one_function() {
        let found = routines(&["f(a anyelement, b mood, c text) returns anyelement"]);
        let bound = Bound { element: Some("integer[]".to_string()), compatible: None };
        let name = code_of(&found[0], &bound);
        assert_eq!(shown(&name), "f");
        let one = one_of(&name).unwrap();
        assert_eq!((one.name.as_str(), &one.types, &one.bound), ("f", &printed(&found[0].arg_types), &bound));
        let mut read = found.clone();
        one.keep(&name, &mut read);
        assert_eq!((read[0].arg_types.join(","), read[0].return_type.as_str()), ("integer[],mood,text".to_string(), "integer[]"));
        assert_eq!(read[0].called_as(), name);
        assert!(one_of("f").is_none());
        let mut own = found[0].clone();
        own.name = crate::core::rql::temp_views::real_name(7, "f");
        let name = code_of(&own, &bound);
        assert_eq!((shown(&name), one_of(&name).unwrap().name), ("f", own.name));
    }

    #[test]
    fn a_value_says_its_type() {
        for (value, expected) in [
            ("1", Some("integer")),
            ("1.5", Some("numeric")),
            ("'a'", Some("unknown")),
            ("NULL", Some("unknown")),
            ("CAST((1) AS int)", Some("integer")),
            ("'{1}'::int[]", Some("integer[]")),
            ("ARRAY[1, 2]", Some("integer[]")),
            ("a", None),
            ("a + length(1)", None),
        ] {
            assert_eq!(by_itself(value).as_deref(), expected, "{value}");
        }
    }
}
