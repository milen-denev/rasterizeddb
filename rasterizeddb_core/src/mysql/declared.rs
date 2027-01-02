//! What a column was declared as in MySQL's terms, where the engine's type
//! says less: `ENUM('a','b')` is a varchar here, `INT UNSIGNED` a bigint,
//! `BIT(8)` a bigint. The declared text is kept ([`TYPES_TABLE`]) for SHOW
//! CREATE TABLE and `information_schema`, so a dump loads as the table it
//! was made from; what the type refuses is kept by a CHECK of a name of its
//! own ([`check_name`]), which those listings leave out and whose violation
//! is reported as MySQL's error for the value.

use super::lex::{Tok, Token, matching_paren, split_commas};
use super::translate::{Cx, MetaOp};
use crate::sqlcompat::{ident_sql, string_sql};

/// One row per column whose declared type says more than the engine's.
/// `engine` is the engine type's MySQL name when it was recorded: a column
/// retyped since by another front end is described by its own type again.
pub(crate) const TYPES_TABLE: &str = "__rdb_mysql_types";

/// The kinds of value checks, as their constraints' prefixes.
const CHECKS: [&str; 4] = ["mysql_enum__", "mysql_set__", "mysql_range__", "mysql_bit__"];

/// The name of the CHECK of `kind` (one of [`CHECKS`]) on a column.
pub(crate) fn check_name(kind: &str, column: &str) -> String {
    crate::sqlcompat::fit_name(format!("{kind}{}", column.to_lowercase()))
}

/// Whether a CHECK is one made for a column's type.
pub(crate) fn is_type_check(name: &str) -> bool {
    CHECKS.iter().any(|kind| name.starts_with(kind))
}

/// The names a column's type checks can have.
pub(crate) fn type_checks_of(column: &str) -> impl Iterator<Item = String> + '_ {
    CHECKS.iter().map(move |kind| check_name(kind, column))
}

/// MySQL's error for a value a type check refused, from the engine's
/// message: `… violates check constraint "mysql_range__qty"`.
pub(crate) fn value_error(message: &str) -> Option<super::translate::MyError> {
    use super::translate::MyError;
    let (_, name) = message.split_once("check constraint \"")?;
    let name = name.split('"').next()?;
    let kind = CHECKS.iter().find(|k| name.starts_with(**k))?;
    let column = &name[kind.len()..];
    Some(match *kind {
        "mysql_range__" => MyError::new(1264, "22003", format!("Out of range value for column '{column}' at row 1")),
        "mysql_bit__" => MyError::new(1406, "22001", format!("Data too long for column '{column}' at row 1")),
        _ => MyError::new(1265, "01000", format!("Data truncated for column '{column}' at row 1")),
    })
}

/// The engine type `pg_type` (as `map_type` writes it) in the words SHOW
/// COLUMNS has for it.
fn engine_shown(pg_type: &str) -> String {
    let t = pg_type.trim();
    if let Some(args) = t.strip_prefix("numeric") {
        return format!("decimal{args}");
    }
    match t {
        "smallserial" => "smallint",
        "integer" | "serial" => "int",
        "bigserial" => "bigint",
        "boolean" => "tinyint(1)",
        "real" => "float",
        "double precision" => "double",
        "timestamp" => "datetime(6)",
        "timestamptz" => "timestamp(6)",
        "time" => "time(6)",
        "bytea" => "longblob",
        "jsonb" => "json",
        "uuid" => "char(36)",
        other => other,
    }
    .to_string()
}

/// A column type as MySQL prints it: lower case, no display width, the
/// arguments written out. `None` for a time type without a precision, whose
/// column keeps microseconds here and is shown as it is.
fn mysql_text(tokens: &[Token]) -> Option<String> {
    let name = tokens.first()?.ident()?.to_ascii_lowercase();
    let mut args: Vec<String> = Vec::new();
    let mut after = 1;
    if tokens.get(1).is_some_and(|t| t.is_op("(")) {
        let close = matching_paren(tokens, 1)?;
        for part in split_commas(&tokens[2..close]) {
            args.push(match part.as_slice() {
                [Token { tok: Tok::Str(s), .. }] => mysql_string(&String::from_utf8_lossy(s)),
                [Token { tok: Tok::Num(n), .. }] => n.clone(),
                _ => return None,
            });
        }
        after = close + 1;
    }
    let has = |word: &str| tokens[after..].iter().any(|t| t.is_word(word));
    let with = |name: &str, default: Option<&str>| match (args.is_empty(), default) {
        (false, _) => format!("{name}({})", args.join(",")),
        (true, Some(d)) => format!("{name}({d})"),
        (true, None) => name.to_string(),
    };
    let (unsigned, zerofill) = (has("UNSIGNED") || has("ZEROFILL"), has("ZEROFILL"));
    let mut text = match name.as_str() {
        "tinyint" if args.first().is_some_and(|a| a == "1") && !unsigned => "tinyint(1)".to_string(),
        "bool" | "boolean" => "tinyint(1)".into(),
        "tinyint" | "smallint" | "mediumint" | "bigint" => name.clone(),
        "int" | "integer" | "int4" => "int".into(),
        "int8" => "bigint".into(),
        "serial" => "bigint unsigned".into(),
        "decimal" | "numeric" | "dec" | "fixed" => match args.as_slice() {
            [p] => format!("decimal({p},0)"),
            _ => with("decimal", Some("10,0")),
        },
        "float" | "float4" => "float".into(),
        "double" | "real" | "float8" => "double".into(),
        "bit" => with("bit", Some("1")),
        "char" | "nchar" | "character" => with("char", Some("1")),
        "varchar" | "nvarchar" | "varcharacter" => with("varchar", None),
        "binary" => with("binary", Some("1")),
        "varbinary" => with("varbinary", None),
        "text" | "blob" | "json" | "date" | "year" | "tinytext" | "mediumtext" | "longtext" | "tinyblob" | "mediumblob"
        | "longblob" => name.clone(),
        "enum" | "set" => with(&name, None),
        "datetime" | "timestamp" | "time" if !args.is_empty() => with(&name, None),
        _ => return None,
    };
    if unsigned && name != "serial" {
        text.push_str(" unsigned");
    }
    if zerofill {
        text.push_str(" zerofill");
    }
    Some(text)
}

/// The range a number type holds in MySQL where the engine's holds more.
fn range(tokens: &[Token], unsigned: bool) -> Option<(&'static str, Option<&'static str>)> {
    let name = tokens.first()?.upper()?;
    Some(match (name.as_str(), unsigned) {
        ("TINYINT", true) => ("0", Some("255")),
        ("SMALLINT", true) => ("0", Some("65535")),
        ("MEDIUMINT", true) => ("0", Some("16777215")),
        ("INT" | "INTEGER" | "INT4", true) => ("0", Some("4294967295")),
        // Past 2^63 the engine's bigint refuses the value itself.
        ("BIGINT" | "INT8" | "DECIMAL" | "NUMERIC" | "DEC" | "FIXED" | "FLOAT" | "FLOAT4" | "DOUBLE" | "REAL" | "FLOAT8", true) => ("0", None),
        ("TINYINT", false) if !tokens.get(2).is_some_and(|t| matches!(&t.tok, Tok::Num(n) if n == "1")) => {
            ("-128", Some("127"))
        }
        ("MEDIUMINT", false) => ("-8388608", Some("8388607")),
        _ => return None,
    })
}

/// The CHECKs that keep a column to its type's values, each as `CONSTRAINT
/// name CHECK (…)`.
pub(crate) fn type_checks(tokens: &[Token], column: &str) -> Vec<String> {
    let c = ident_sql(column);
    let Some(name) = tokens.first().and_then(|t| t.upper()) else { return Vec::new() };
    let check = |kind: &str, condition: String| vec![format!("CONSTRAINT {} CHECK ({condition})", ident_sql(&check_name(kind, column)))];
    let members = || -> Vec<Vec<u8>> {
        let Some(close) = matching_paren(tokens, 1) else { return Vec::new() };
        split_commas(&tokens[2..close])
            .iter()
            .filter_map(|p| match p.as_slice() {
                [Token { tok: Tok::Str(s), .. }] => Some(s.clone()),
                _ => None,
            })
            .collect()
    };
    match name.as_str() {
        "ENUM" => {
            let list: Vec<String> = members().iter().map(|m| string_sql(m)).collect();
            if list.is_empty() { Vec::new() } else { check("mysql_enum__", format!("{c} IN ({})", list.join(", "))) }
        }
        "SET" => {
            // Any of the members, a comma between them, or none at all.
            let one: Vec<String> = members().iter().map(|m| regex_text(&String::from_utf8_lossy(m))).collect();
            if one.is_empty() {
                return Vec::new();
            }
            let one = one.join("|");
            let condition = format!("{c} = '' OR {c} ~ {}", string_sql(format!("^({one})(,({one}))*$").as_bytes()));
            // Past what a CHECK holds, the column is left unchecked.
            if condition.len() > crate::core::rql::check::MAX_EXPRESSION_LEN - 16 { Vec::new() } else { check("mysql_set__", condition) }
        }
        "BIT" => {
            let bits = match tokens.get(2).map(|t| &t.tok) {
                Some(Tok::Num(n)) => n.parse::<u32>().unwrap_or(1),
                _ => 1,
            };
            match bits {
                0 | 1 => Vec::new(),
                2..=62 => check("mysql_bit__", format!("{c} >= 0 AND {c} <= {}", (1u64 << bits) - 1)),
                _ => check("mysql_bit__", format!("{c} >= 0")),
            }
        }
        _ => {
            let unsigned = tokens.iter().any(|t| t.is_word("UNSIGNED") || t.is_word("ZEROFILL"));
            match range(tokens, unsigned) {
                Some((low, Some(high))) => check("mysql_range__", format!("{c} >= {low} AND {c} <= {high}")),
                Some((low, None)) => check("mysql_range__", format!("{c} >= {low}")),
                None => Vec::new(),
            }
        }
    }
}

/// A SET member as a regular expression that matches it alone.
fn regex_text(member: &str) -> String {
    let mut out = String::with_capacity(member.len());
    for ch in member.chars() {
        if "\\.^$|()[]{}*+?".contains(ch) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// Records what a column is declared as, or that the engine's type says it.
pub(crate) fn record(cx: &mut Cx, table: &str, column: &str, type_tokens: &[Token], pg_type: &str) {
    let engine = engine_shown(pg_type);
    let text = mysql_text(type_tokens).filter(|t| *t != engine).map(|t| (t, engine));
    cx.meta.push(MetaOp::Type(table.to_string(), column.to_lowercase(), text));
}

/// The statements keeping [`TYPES_TABLE`] in step with a DDL statement.
pub(crate) fn type_statements(cx: &Cx) -> Vec<String> {
    let exists = cx.env.database().has_table(TYPES_TABLE);
    if !exists && !cx.meta.iter().any(|m| matches!(m, MetaOp::Type(_, _, Some(_)))) {
        return Vec::new();
    }
    let lit = |s: &str| string_sql(s.as_bytes());
    let key = |t: &str, c: &str| lit(&format!("{t}.{c}"));
    let mut out = Vec::new();
    // The records written, by id, the last of an id counting: one statement
    // for all of them, not one a column.
    let mut pending: Vec<(String, Option<String>)> = Vec::new();
    let flush = |pending: &mut Vec<(String, Option<String>)>, out: &mut Vec<String>| {
        let (kept, gone): (Vec<_>, Vec<_>) = pending.drain(..).partition(|(_, row)| row.is_some());
        if exists && !gone.is_empty() {
            let ids: Vec<String> = gone.into_iter().map(|(id, _)| id).collect();
            out.push(format!("DELETE FROM {TYPES_TABLE} WHERE id IN ({})", ids.join(", ")));
        }
        if !kept.is_empty() {
            let rows: Vec<String> = kept.into_iter().filter_map(|(_, row)| row).collect();
            out.push(format!(
                "INSERT INTO {TYPES_TABLE} (id, tbl, col, decl, engine) VALUES {} ON CONFLICT (id) DO UPDATE SET decl = excluded.decl, engine = excluded.engine",
                rows.join(", ")
            ));
        }
    };
    if !exists {
        out.push(format!(
            "CREATE TABLE IF NOT EXISTS {TYPES_TABLE} (id text PRIMARY KEY, tbl text NOT NULL, col text NOT NULL, decl text NOT NULL, engine text NOT NULL)"
        ));
    }
    for op in &cx.meta {
        let record = match op {
            MetaOp::Type(t, c, Some((decl, engine))) => {
                Some((key(t, c), Some(format!("({}, {}, {}, {}, {})", key(t, c), lit(t), lit(c), lit(decl), lit(engine)))))
            }
            // A new column of the name: a table dropped by another front end
            // may have left its record.
            MetaOp::Type(t, c, None) | MetaOp::Unset(t, c) => Some((key(t, c), None)),
            _ => None,
        };
        if let Some((id, row)) = record {
            pending.retain(|(p, _)| *p != id);
            pending.push((id, row));
            continue;
        }
        if matches!(op, MetaOp::DropTable(_) | MetaOp::RenameTable(..) | MetaOp::RenameColumn(..)) {
            flush(&mut pending, &mut out);
        }
        match op {
            MetaOp::DropTable(t) if exists => out.push(format!("DELETE FROM {TYPES_TABLE} WHERE tbl = {}", lit(t))),
            MetaOp::RenameTable(a, b) if exists => out.push(format!(
                "UPDATE {TYPES_TABLE} SET tbl = {b}, id = {b} || '.' || col WHERE tbl = {a}",
                a = lit(a),
                b = lit(b)
            )),
            MetaOp::RenameColumn(t, a, b) if exists => out.push(format!(
                "UPDATE {TYPES_TABLE} SET col = {}, id = {} WHERE id = {}",
                lit(b),
                key(t, b),
                key(t, a)
            )),
            _ => {}
        }
    }
    flush(&mut pending, &mut out);
    out
}

/// `AUTO_INCREMENT = n` of a CREATE or ALTER TABLE, carried among the DDL's
/// own statements: it needs the column's largest value, which the
/// connection reads (`Session::set_auto_increment`).
const COUNTER: &str = "\u{1}auto_increment\u{1}";

pub(crate) fn counter_statement(table: &str, next: u64) -> String {
    format!("{COUNTER}{next}\u{1}{table}")
}

pub(crate) fn counter_of(statement: &str) -> Option<(&str, u64)> {
    let (next, table) = statement.strip_prefix(COUNTER)?.split_once('\u{1}')?;
    Some((table, next.parse().ok()?))
}

/// The value of `AUTO_INCREMENT [=] n` among a table's options.
pub(crate) fn counter_option(options: &[Token]) -> Option<u64> {
    option_value(options, "AUTO_INCREMENT").and_then(|t| match &t.tok {
        Tok::Num(n) => n.parse().ok(),
        _ => None,
    })
}

/// The text of `COMMENT [=] '…'` among a table's options.
pub(crate) fn comment_option(options: &[Token]) -> Option<String> {
    option_value(options, "COMMENT").and_then(|t| match &t.tok {
        Tok::Str(s) => Some(String::from_utf8_lossy(s).into_owned()),
        _ => None,
    })
}

fn option_value<'a>(options: &'a [Token], name: &str) -> Option<&'a Token> {
    let at = options.iter().position(|t| t.is_word(name))? + 1;
    if options.get(at).is_some_and(|t| t.is_op("=")) { options.get(at + 1) } else { options.get(at) }
}

/// `COMMENT ON …`, an empty one removing it, as MySQL has no comment and an
/// empty one alike.
pub(crate) fn comment_statement(target: &str, text: &str) -> String {
    if text.is_empty() {
        format!("COMMENT ON {target} IS NULL")
    } else {
        format!("COMMENT ON {target} IS {}", string_sql(text.as_bytes()))
    }
}

/// An expression the engine stores (a CHECK, a DEFAULT) in MySQL's words, or
/// `None` when it has something MySQL has no form of (a `::` cast, a regular
/// expression, a function of the engine's own).
pub(crate) fn mysql_expression(text: &str) -> Option<String> {
    let mode = super::lex::Mode { ansi_quotes: true, pipes_as_concat: false, no_backslash_escapes: true };
    let tokens = super::lex::lex(text.as_bytes(), mode).ok()?;
    let mut out = String::new();
    let mut k = 0;
    while k < tokens.len() {
        let t = &tokens[k];
        if t.space && !out.is_empty() {
            out.push(' ');
        }
        match &t.tok {
            Tok::Quoted(name) => out.push_str(&format!("`{}`", name.replace('`', "``"))),
            Tok::Str(s) => out.push_str(&mysql_string(&String::from_utf8_lossy(s))),
            Tok::Num(n) => out.push_str(n),
            Tok::Op(o) if ["(", ")", ",", ".", "=", "<", ">", "<=", ">=", "<>", "!=", "+", "-", "*", "/", "%"].contains(&o.as_str()) => {
                out.push_str(o)
            }
            // `E'…'`: escapes MySQL reads in every string.
            Tok::Word(w) if w.eq_ignore_ascii_case("E") && tokens.get(k + 1).is_some_and(|s| !s.space && matches!(s.tok, Tok::Str(_))) => {
                return None;
            }
            Tok::Word(w) => {
                let call = tokens.get(k + 1).is_some_and(|p| p.is_op("("));
                let upper = w.to_ascii_uppercase();
                if call {
                    match upper.as_str() {
                        "GEN_RANDOM_UUID" => out.push_str("uuid"),
                        // Characters here, bytes in MySQL.
                        "LENGTH" => out.push_str("CHAR_LENGTH"),
                        "IN" | "AND" | "OR" | "NOT" | "COALESCE" | "UPPER" | "LOWER" | "CHAR_LENGTH" | "OCTET_LENGTH" | "ABS" | "ROUND"
                        | "FLOOR" | "CEIL" | "MOD" | "NULLIF" | "TRIM" | "CONCAT" | "NOW" | "WHEN" | "THEN" | "ELSE" | "CASE"
                        | "LIKE" | "BETWEEN" => out.push_str(w),
                        _ => return None,
                    }
                } else if matches!(upper.as_str(), "ANY" | "ALL" | "ARRAY" | "SIMILAR" | "ILIKE" | "DISTINCT" | "COLLATE" | "OPERATOR") {
                    return None;
                } else {
                    out.push_str(w);
                }
            }
            _ => return None,
        }
        k += 1;
    }
    Some(out)
}

/// Functions of the engine's that MySQL has not, or has with other meanings
/// or arguments.
const ENGINE_FUNCTIONS: &[&str] = &[
    "STRING_AGG", "ARRAY_AGG", "TO_CHAR", "TO_TIMESTAMP", "TO_DATE", "TO_NUMBER", "DATE_TRUNC", "DATE_PART", "GENERATE_SERIES", "ENCODE",
    "DECODE", "CONVERT_TO", "CONVERT_FROM", "STRPOS", "CHR", "TO_HEX", "SPLIT_PART", "INITCAP", "UNNEST", "RDB_MYSQL_NUMBER", "DIV", "AGE",
    "JSONB_BUILD_OBJECT", "JSONB_BUILD_ARRAY", "JSON_BUILD_OBJECT", "JSON_BUILD_ARRAY", "JSON_AGG", "JSONB_AGG", "BOOL_AND", "BOOL_OR",
];

/// The type after a `::`, from `i`, as a CAST's in MySQL, and the index
/// after it.
fn cast_target(tokens: &[Token], i: usize) -> Option<(String, usize)> {
    let name = tokens.get(i)?.ident()?.to_ascii_lowercase();
    let mut end = i + 1;
    if (name == "double" && tokens.get(end).is_some_and(|t| t.is_word("PRECISION")))
        || (name == "character" && tokens.get(end).is_some_and(|t| t.is_word("VARYING")))
    {
        end += 1;
    }
    let mut arguments = String::new();
    if tokens.get(end).is_some_and(|t| t.is_op("(")) {
        let close = matching_paren(tokens, end)?;
        let numbers: Option<Vec<String>> = split_commas(&tokens[end + 1..close])
            .iter()
            .map(|p| match p.as_slice() {
                [Token { tok: Tok::Num(n), .. }] => Some(n.clone()),
                _ => None,
            })
            .collect();
        arguments = format!("({})", numbers?.join(","));
        end = close + 1;
    }
    if tokens.get(end).is_some_and(|t| t.is_op("[") || t.is_word("WITH") || t.is_word("WITHOUT")) {
        return None;
    }
    let target = match name.as_str() {
        "text" | "varchar" | "character" | "bpchar" => format!("CHAR{arguments}"),
        "int" | "integer" | "int2" | "int4" | "int8" | "smallint" | "bigint" => "SIGNED".into(),
        "numeric" | "decimal" if arguments.is_empty() => "DECIMAL(65,30)".into(),
        "numeric" | "decimal" => format!("DECIMAL{arguments}"),
        "real" | "float4" => "FLOAT".into(),
        "double" | "float8" => "DOUBLE".into(),
        "date" => "DATE".into(),
        "timestamp" | "timestamptz" => "DATETIME(6)".into(),
        "time" => "TIME(6)".into(),
        "json" | "jsonb" => "JSON".into(),
        "bytea" => "BINARY".into(),
        _ => return None,
    };
    Some((target, end))
}

/// A view's stored query in MySQL's words, or `None` when it has something
/// MySQL has no form of.
pub(crate) fn mysql_query(text: &str) -> Option<String> {
    let mode = super::lex::Mode { ansi_quotes: true, pipes_as_concat: false, no_backslash_escapes: true };
    let tokens = super::lex::lex(text.as_bytes(), mode).ok()?;
    // The engine's operators that this lexer reads as two.
    let mut joined: Vec<Token> = Vec::with_capacity(tokens.len());
    for t in tokens {
        if !t.space
            && let Some(last) = joined.last_mut()
        {
            let pair = match (&last.tok, &t.tok) {
                (Tok::Op(a), Tok::Op(b)) if a == ":" && b == ":" => Some("::"),
                (Tok::Op(a), Tok::Op(b)) if a == "!" && b == "~" => Some("!~"),
                _ => None,
            };
            if let Some(pair) = pair {
                last.tok = Tok::Op(pair.to_string());
                continue;
            }
        }
        joined.push(t);
    }
    let mut out = String::new();
    for t in query_words(&joined)? {
        if t.space && !out.is_empty() {
            out.push(' ');
        }
        match &t.tok {
            Tok::Quoted(name) => out.push_str(&mysql_name(name)),
            Tok::Str(s) => out.push_str(&mysql_string(&String::from_utf8_lossy(s))),
            Tok::Word(w) | Tok::Num(w) | Tok::Op(w) | Tok::Raw(w) => out.push_str(w),
            _ => return None,
        }
    }
    Some(out)
}

fn query_words(tokens: &[Token]) -> Option<Vec<Token>> {
    let mut out: Vec<Token> = Vec::with_capacity(tokens.len());
    let glued = |t: Token| Token { space: false, ..t };
    let mut k = 0;
    while k < tokens.len() {
        let t = &tokens[k];
        match &t.tok {
            Tok::Op(o) if o == "::" => {
                let start = super::translate::operand_start(&out, out.len())?;
                let mut value: Vec<Token> = out.drain(start..).collect();
                let (target, end) = cast_target(tokens, k + 1)?;
                let first = value.first_mut()?;
                let mut call = Token::word("CAST");
                call.space = std::mem::replace(&mut first.space, false);
                out.push(call);
                out.push(glued(Token::op("(")));
                out.extend(value);
                out.push(Token::raw(format!("AS {target}")));
                out.push(glued(Token::op(")")));
                k = end;
                continue;
            }
            // Concatenation, which MySQL reads as OR.
            Tok::Op(o) if o == "||" => {
                let start = super::translate::operand_start(&out, out.len())?;
                let mut left: Vec<Token> = out.drain(start..).collect();
                let mut end = super::translate::operand_end(tokens, k + 1)?;
                while tokens.get(end + 1).is_some_and(|t| t.is_op("::")) {
                    end = cast_target(tokens, end + 2)?.1 - 1;
                }
                let right = query_words(&tokens[k + 1..=end])?;
                let first = left.first_mut()?;
                let mut call = Token::word("CONCAT");
                call.space = std::mem::replace(&mut first.space, false);
                out.push(call);
                out.push(glued(Token::op("(")));
                out.extend(left);
                out.push(glued(Token::op(",")));
                out.extend(right);
                out.push(glued(Token::op(")")));
                k = end + 1;
                continue;
            }
            // `~*`: without case, whatever the collation.
            Tok::Op(o) if o.ends_with('~') && tokens.get(k + 1).is_some_and(|n| !n.space && n.is_op("*")) => return None,
            Tok::Op(o) if o == "~" => out.push(Token::word("REGEXP")),
            Tok::Op(o) if o == "!~" => out.push(Token::raw("NOT REGEXP")),
            Tok::Op(o)
                if ["(", ")", ",", ".", "=", "<", ">", "<=", ">=", "<>", "!=", "+", "-", "*", "/", "%"].contains(&o.as_str()) =>
            {
                out.push(t.clone())
            }
            Tok::Word(w) => {
                let next = |at: usize| tokens.get(k + at);
                if w.eq_ignore_ascii_case("NULLS") {
                    // MySQL's own order: first ascending, last descending.
                    let descending = out.last().is_some_and(|p| p.is_word("DESC"));
                    if !next(1)?.is_word(if descending { "LAST" } else { "FIRST" }) {
                        return None;
                    }
                    k += 2;
                    continue;
                }
                let foreign = ["ILIKE", "SIMILAR", "ARRAY", "FULL", "FILTER", "COLLATE"].iter().any(|f| w.eq_ignore_ascii_case(f))
                    || (w.eq_ignore_ascii_case("DISTINCT")
                        && next(1).is_some_and(|n| n.is_word("FROM") || n.is_word("ON")))
                    || (w.eq_ignore_ascii_case("E") && next(1).is_some_and(|s| !s.space && matches!(s.tok, Tok::Str(_))));
                let call = next(1).is_some_and(|p| p.is_op("("));
                if foreign || (call && ENGINE_FUNCTIONS.iter().any(|f| w.eq_ignore_ascii_case(f))) {
                    return None;
                }
                // Characters here, bytes in MySQL.
                let length = call && w.eq_ignore_ascii_case("LENGTH");
                out.push(if length { Token { space: t.space, ..Token::word("CHAR_LENGTH") } } else { t.clone() });
            }
            Tok::Quoted(_) | Tok::Str(_) | Tok::Num(_) => out.push(t.clone()),
            _ => return None,
        }
        k += 1;
    }
    Some(out)
}

/// A string literal as MySQL reads it back.
pub(crate) fn mysql_string(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "''"))
}

/// A name between backticks.
pub(crate) fn mysql_name(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens(text: &str) -> Vec<Token> {
        super::super::lex::lex(text.as_bytes(), Default::default()).unwrap()
    }

    /// Mutation: dropping an arm of `mysql_text`, which prints the engine's
    /// type for the declared one.
    #[test]
    fn types_print_as_mysql_prints_them() {
        for (written, shown) in [
            ("INT(11) UNSIGNED", Some("int unsigned")),
            ("ENUM('a','it''s')", Some("enum('a','it''s')")),
            ("SET('x', 'y')", Some("set('x','y')")),
            // Mutation: a member's backslash printed bare, which MySQL reads
            // as an escape.
            (r"ENUM('a\\b')", Some(r"enum('a\\b')")),
            ("BIT(8)", Some("bit(8)")),
            ("BIT", Some("bit(1)")),
            ("TINYINT(1)", Some("tinyint(1)")),
            ("TINYINT(4)", Some("tinyint")),
            ("DATETIME(3)", Some("datetime(3)")),
            ("DATETIME", None),
            ("DECIMAL(8)", Some("decimal(8,0)")),
            ("CHAR(2)", Some("char(2)")),
        ] {
            assert_eq!(mysql_text(&tokens(written)).as_deref(), shown, "{written}");
        }
    }

    /// Mutations: a range one off, a SET member's metacharacter left bare.
    #[test]
    fn types_refuse_what_mysql_refuses() {
        let checks = |text: &str| type_checks(&tokens(text), "c").join("; ");
        assert_eq!(checks("INT UNSIGNED"), "CONSTRAINT mysql_range__c CHECK (c >= 0 AND c <= 4294967295)");
        assert_eq!(checks("TINYINT"), "CONSTRAINT mysql_range__c CHECK (c >= -128 AND c <= 127)");
        assert_eq!(checks("TINYINT(1)"), "");
        assert_eq!(checks("INT"), "");
        assert_eq!(checks("BIT(8)"), "CONSTRAINT mysql_bit__c CHECK (c >= 0 AND c <= 255)");
        assert_eq!(checks("SET('a.b','c')"), r"CONSTRAINT mysql_set__c CHECK (c = '' OR c ~ '^(a\.b|c)(,(a\.b|c))*$')");
        assert_eq!(checks("ENUM('a','b')"), "CONSTRAINT mysql_enum__c CHECK (c IN ('a', 'b'))");
    }

    #[test]
    fn a_refused_value_has_mysqls_error() {
        let e = value_error("new row for relation \"t\" violates check constraint \"mysql_range__qty\"").unwrap();
        assert_eq!((e.code, e.message.as_str()), (1264, "Out of range value for column 'qty' at row 1"));
        assert_eq!(value_error("… check constraint \"mysql_set__s\"").unwrap().code, 1265);
        assert!(value_error("… check constraint \"x_pos\"").is_none());
    }

    /// Mutation: passing a `::` cast through, which no MySQL loads.
    #[test]
    fn expressions_are_mysqls_or_left_out() {
        assert_eq!(mysql_expression("\"Qty\" > 0 AND s <> 'a''b'").as_deref(), Some("`Qty` > 0 AND s <> 'a''b'"));
        assert_eq!(mysql_expression("gen_random_uuid()").as_deref(), Some("uuid()"));
        // Mutation: `length` kept, which counts bytes in MySQL.
        assert_eq!(mysql_expression("length(a) > 2 AND octet_length(b) < 9").as_deref(), Some("CHAR_LENGTH(a) > 2 AND octet_length(b) < 9"));
        assert_eq!(mysql_expression("(a)::text = 'x'"), None);
        assert_eq!(mysql_expression("a ~ '^x'"), None);
        assert_eq!(mysql_expression("my_function(a)"), None);
    }

    /// Mutations: `||` kept (OR in MySQL), a cast kept as `::`, an aggregate
    /// of the engine's passed through.
    #[test]
    fn a_views_query_is_mysqls_or_none() {
        for (stored, shown) in [
            ("SELECT id, \"N x\" FROM c", Some("SELECT id, `N x` FROM c")),
            ("SELECT a || 'x' || b AS s FROM t", Some("SELECT CONCAT(CONCAT(a, 'x'), b) AS s FROM t")),
            ("SELECT (a + 1)::text FROM t", Some("SELECT CAST((a + 1) AS CHAR) FROM t")),
            ("SELECT t.a::bigint FROM t ORDER BY a NULLS FIRST", Some("SELECT CAST(t.a AS SIGNED) FROM t ORDER BY a")),
            ("SELECT length(a) FROM t", Some("SELECT CHAR_LENGTH(a) FROM t")),
            ("SELECT string_agg(a, ',') FROM t", None),
            ("SELECT a FROM t ORDER BY a NULLS LAST", None),
            ("SELECT a::int[] FROM t", None),
        ] {
            assert_eq!(mysql_query(stored).as_deref(), shown, "{stored}");
        }
    }

    #[test]
    fn table_options_are_read() {
        let options = tokens("ENGINE=InnoDB AUTO_INCREMENT=41 COMMENT='the users'");
        assert_eq!(counter_option(&options), Some(41));
        assert_eq!(comment_option(&options).as_deref(), Some("the users"));
        assert_eq!(counter_of(&counter_statement("t", 41)), Some(("t", 41)));
        assert_eq!(counter_of("SELECT 1"), None);
    }
}
