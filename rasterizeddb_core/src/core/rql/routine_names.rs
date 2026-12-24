//! The functions PostgreSQL 18 has, by name and by oid: what `regproc` and
//! `regprocedure` read and print of a built-in one.
//!
//! The list is `pg_proc`'s, an oid and a signature a line, in the order of
//! the oids. By oid it is read by halves; the index by name is made at the
//! first use of one.

use std::collections::HashMap;
use std::sync::OnceLock;

use super::catalog_model;
use super::reg_casts::{listed, regclass_text, regtype_text, split_name, type_oid, user_type_name};

type Refusal = (&'static str, String);

const SIGNATURES: &str = include_str!("../../pgwire/pg18_function_signatures.txt");

/// `abs(integer)` for 1397, as `regprocedure` prints it.
pub(crate) fn signature_of(oid: i64) -> Option<&'static str> {
    listed(SIGNATURES, oid)
}

/// The oid and the argument types of each built-in function called `name`.
pub(crate) fn built_in(name: &str) -> &'static [(u32, &'static str)] {
    static BY_NAME: OnceLock<HashMap<&'static str, Vec<(u32, &'static str)>>> = OnceLock::new();
    let all = BY_NAME.get_or_init(|| {
        let mut all: HashMap<&'static str, Vec<(u32, &'static str)>> = HashMap::new();
        for line in SIGNATURES.lines() {
            let Some((oid, signature)) = line.split_once(' ') else { continue };
            let (Ok(oid), Some((name, arguments))) = (oid.parse(), signature.split_once('(')) else { continue };
            let arguments = arguments.trim_end().strip_suffix(')').unwrap_or(arguments);
            all.entry(name.trim_matches('"')).or_default().push((oid, arguments));
        }
        all
    });
    all.get(name).map_or(&[], Vec::as_slice)
}

/// The oid of the built-in function `name` with the arguments `arguments`,
/// spelled as [`Signature`] has them.
pub(crate) fn built_in_of(name: &str, arguments: &[String]) -> Option<u32> {
    let wanted = arguments.join(",");
    built_in(name).iter().find(|(_, of)| *of == wanted).map(|(oid, _)| *oid)
}

/// The refusal of a name that several functions have.
pub(crate) fn several(text: &str) -> Refusal {
    ("42725", format!("more than one function named \"{}\"", text.trim()))
}

pub(crate) fn none(text: &str) -> Refusal {
    ("42883", format!("function \"{}\" does not exist", text.trim()))
}

/// What `'f(int, text)'::regprocedure` names.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Signature {
    pub(crate) name: String,
    /// The argument types as `format_type` prints them.
    pub(crate) arguments: Vec<String>,
}

impl Signature {
    /// `f(integer,text)`, as `regprocedure` prints it.
    pub(crate) fn printed(&self) -> String {
        format!("{}({})", regclass_text(&self.name), self.arguments.join(","))
    }
}

/// Reads `text` as `regprocedure` does. `user_type` answers whether the
/// database has a type of a name.
pub(crate) fn signature(text: &str, user_type: &dyn Fn(&str) -> bool) -> Result<Signature, Refusal> {
    let bytes = text.as_bytes();
    let mut quoted = false;
    let open = bytes.iter().position(|b| {
        quoted ^= *b == b'"';
        *b == b'(' && !quoted
    });
    let Some(open) = open else { return Err(("22P02", "expected a left parenthesis".to_string())) };
    let Some(list) = text[open + 1..].trim_end().strip_suffix(')') else {
        return Err(("22P02", "expected a right parenthesis".to_string()));
    };
    let name = match split_name(text[..open].trim()).as_deref() {
        Some([name]) => name.clone(),
        Some([schema, name]) if matches!(schema.as_str(), "public" | "pg_catalog") => name.clone(),
        _ => return Err(none(text)),
    };
    let arguments = match list.trim() {
        "" => Vec::new(),
        list => crate::core::sql_scan::split_top_level(list, b',')
            .into_iter()
            .map(|argument| type_printed(argument.trim(), user_type))
            .collect::<Result<_, _>>()?,
    };
    Ok(Signature { name, arguments })
}

/// The type `written` as `format_type` prints it.
pub(crate) fn type_printed(written: &str, user_type: &dyn Fn(&str) -> bool) -> Result<String, Refusal> {
    let oid = type_oid(written);
    if oid != 0
        && let Some(printed) = catalog_model::format_type(oid, None)
    {
        return Ok(printed);
    }
    if let Some((name, array)) = user_type_name(written).filter(|(name, _)| user_type(name)) {
        return Ok(regtype_text(&name, array));
    }
    // A type only the built-in functions have (`internal`).
    let lower = written.to_ascii_lowercase();
    let known = SIGNATURES.lines().any(|line| {
        line.split_once('(').is_some_and(|(_, of)| of.trim_end().trim_end_matches(')').split(',').any(|ty| ty == lower))
    });
    if known { Ok(lower) } else { Err(("42704", format!("type \"{written}\" does not exist"))) }
}

/// The argument types of a database's own function, as a signature has them.
pub(crate) fn printed_types(types: &[String]) -> Vec<String> {
    types.iter().map(|ty| type_printed(ty, &|_| true).unwrap_or_else(|_| ty.clone())).collect()
}

/// The functions that are this engine's own where the catalogues name one,
/// and are no `pg_proc` row: each has an oid by its name.
const OWN: &[&str] = &[
    "vectorin", "vectorout", "halfvecin", "halfvecout", "sparsevecin", "sparsevecout", "hnswhandler", "columnar_tableam_handler",
    "column_only_tableam_handler",
];

/// The oid of the function that `regproc`, or `regprocedure`, printed as
/// `shown`. `own` gives the oids of the database's functions of a name.
pub(crate) fn oid_shown(shown: &str, own: &dyn Fn(&str) -> Vec<i64>) -> Option<u32> {
    let with_arguments = shown.contains('(').then(|| signature(shown, &|_| true).ok()).flatten();
    let name = match &with_arguments {
        Some(signature) => signature.name.clone(),
        None => split_name(shown.trim())?.pop()?,
    };
    let of_own = own(&name);
    let several = built_in(&name);
    let found = match (&with_arguments, of_own.as_slice(), several) {
        // (One that a built-in function shares its name with is not told apart.)
        (None, [only], []) => Some(*only),
        (None, [], [(only, _)]) => Some(i64::from(*only)),
        (None, [], []) if OWN.contains(&name.as_str()) => Some(catalog_model::routine_oid(&name, &[])),
        (Some(signature), ..) => match built_in_of(&name, &signature.arguments) {
            Some(oid) => of_own.is_empty().then_some(i64::from(oid)),
            // (Its oid is of the types as they were declared.)
            None => match of_own.as_slice() {
                [only] => Some(*only),
                _ => None,
            },
        },
        _ => None,
    };
    found.and_then(|oid| u32::try_from(oid).ok())
}

/// The function a type's values are read with (`way` is `in`) or written
/// with: `int4in`, but `date_in`.
pub(crate) fn of_type(name: &str, way: &str) -> String {
    let name = match name {
        "money" => "cash",
        "refcursor" => "text",
        "polygon" => "poly",
        "pg_brin_bloom_summary" => "brin_bloom_summary",
        "pg_brin_minmax_multi_summary" => "brin_minmax_multi_summary",
        _ => name,
    };
    let apart = format!("{name}_{way}");
    if built_in(&apart).is_empty() { format!("{name}{way}") } else { apart }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_function_is_found_by_its_name_and_its_arguments() {
        assert_eq!(signature_of(1397), Some("abs(integer)"));
        assert_eq!(signature_of(745), Some("\"current_user\"()"));
        assert_eq!(built_in("now"), &[(1299, "")]);
        assert_eq!(built_in("current_user").len(), 1);
        assert!(built_in("abs").len() > 1 && built_in("nosuch").is_empty());
        let read = |text: &str| signature(text, &|name| name == "mood");
        let of = |name: &str, arguments: &[&str]| {
            Ok(Signature { name: name.to_string(), arguments: arguments.iter().map(|a| a.to_string()).collect() })
        };
        assert_eq!(read("abs(int)"), of("abs", &["integer"]));
        assert_eq!(read("pg_catalog.F( int4 , mood[])"), of("f", &["integer", "mood[]"]));
        assert_eq!(read("now()"), of("now", &[]));
        assert_eq!(read("byteaout(bytea)").unwrap().printed(), "byteaout(bytea)");
        assert_eq!(read("current_user()").unwrap().printed(), "\"current_user\"()");
        assert_eq!(built_in_of("abs", &["integer".to_string()]), Some(1397));
        assert_eq!(built_in_of("abs", &["text".to_string()]), None);
        assert_eq!(read("heap_tableam_handler(internal)"), of("heap_tableam_handler", &["internal"]));
        for (text, code) in [("now", "22P02"), ("now(", "22P02"), ("f(nosuch)", "42704"), ("other.f()", "42883")] {
            assert_eq!(read(text).unwrap_err().0, code, "{text}");
        }
    }

    #[test]
    fn a_shown_function_has_its_oid() {
        let shared = std::cell::Cell::new(false);
        let own = |name: &str| match name {
            "rf" => vec![70_001],
            "two" => vec![70_002, 70_003],
            "now" | "abs" if shared.get() => vec![70_004],
            _ => Vec::new(),
        };
        let of = |shown: &str| oid_shown(shown, &own);
        assert_eq!((of("now"), of("now()"), of("abs(integer)")), (Some(1299), Some(1299), Some(1397)));
        assert_eq!((of("rf"), of("rf(integer)")), (Some(70_001), Some(70_001)));
        // One of several is not guessed.
        assert_eq!((of("pg_catalog.abs"), of("two"), of("two(integer)"), of("nosuch")), (None, None, None, None));
        assert!(of("hnswhandler").is_some());
        // Nor is a database's own from a built-in one of its name.
        shared.set(true);
        assert_eq!((of("now"), of("now()"), of("abs(integer)")), (None, None, None));
        assert_eq!((of_type("int4", "in"), of_type("date", "out")), ("int4in".to_string(), "date_out".to_string()));
    }
}
