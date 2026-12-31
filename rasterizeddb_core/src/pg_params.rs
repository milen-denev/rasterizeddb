//! Bind-parameter decoding and inlining for the PostgreSQL wire protocol.
//!
//! The engine's front end takes SQL *text*, while every real Postgres driver
//! (sqlx/sea-orm included) sends parameters out-of-band through Bind. Rather
//! than teach every lexer about placeholders, a bound portal is rendered back
//! into a single self-contained statement: each `$N` is replaced by the literal
//! its parameter denotes. Quoting is handled here so a value can never escape
//! into the statement as syntax.

use crate::core::db_type::DbType;

/// One value bound to a portal, exactly as it arrived on the wire.
#[derive(Clone, Debug)]
pub struct BoundParam {
    /// `None` is a SQL NULL (Bind encodes it as length -1).
    pub value: Option<Vec<u8>>,
    /// 0 = text, 1 = binary.
    pub format: i16,
    /// Type OID from Parse, or 0 when the client left it unspecified.
    pub oid: i32,
}

// Postgres type OIDs used on the parameter path.
pub const OID_BOOL: i32 = 16;
pub const OID_BYTEA: i32 = 17;
pub const OID_CHAR: i32 = 18;
pub const OID_NAME: i32 = 19;
pub const OID_INT8: i32 = 20;
pub const OID_INT2: i32 = 21;
pub const OID_INT4: i32 = 23;
pub const OID_TEXT: i32 = 25;
pub const OID_OID: i32 = 26;
pub const OID_XID: i32 = 28;
pub const OID_CID: i32 = 29;
pub const OID_XID8: i32 = 5069;
pub const OID_FLOAT4: i32 = 700;
pub const OID_FLOAT8: i32 = 701;
pub const OID_BPCHAR: i32 = 1042;
pub const OID_VARCHAR: i32 = 1043;
pub const OID_DATE: i32 = 1082;
pub const OID_TIME: i32 = 1083;
pub const OID_TIMESTAMP: i32 = 1114;
pub const OID_TIMESTAMPTZ: i32 = 1184;
pub const OID_NUMERIC: i32 = 1700;
pub const OID_UUID: i32 = 2950;
pub const OID_JSON: i32 = 114;
pub const OID_JSONB: i32 = 3802;
pub const OID_TIMETZ: i32 = 1266;
pub const OID_INTERVAL: i32 = 1186;
pub const OID_INET: i32 = 869;
pub const OID_CIDR: i32 = 650;
pub const OID_MACADDR: i32 = 829;
pub const OID_MACADDR8: i32 = 774;
pub const OID_MONEY: i32 = 790;
pub const OID_BIT: i32 = 1560;
pub const OID_VARBIT: i32 = 1562;
pub const OID_POINT: i32 = 600;
pub const OID_LSEG: i32 = 601;
pub const OID_PATH: i32 = 602;
pub const OID_BOX: i32 = 603;
pub const OID_POLYGON: i32 = 604;
pub const OID_LINE: i32 = 628;
pub const OID_CIRCLE: i32 = 718;
pub const OID_INT4RANGE: i32 = 3904;
pub const OID_NUMRANGE: i32 = 3906;
pub const OID_TSRANGE: i32 = 3908;
pub const OID_TSTZRANGE: i32 = 3910;
pub const OID_DATERANGE: i32 = 3912;
pub const OID_INT8RANGE: i32 = 3926;
/// `vector` (`core::vector::VECTOR_OID`).
pub const OID_VECTOR: i32 = crate::core::vector::VECTOR_OID as i32;
/// `halfvec` (`core::vector::HALFVEC_OID`).
pub const OID_HALFVEC: i32 = crate::core::vector::HALFVEC_OID as i32;
/// `tsvector`.
pub const OID_TSVECTOR: i32 = 3614;
/// `sparsevec` (`core::vector::SPARSEVEC_OID`).
pub const OID_SPARSEVEC: i32 = crate::core::vector::SPARSEVEC_OID as i32;

/// Postgres timestamps count microseconds from 2000-01-01, Unix epoch counts
/// seconds from 1970-01-01. This is the gap, in microseconds.
pub const PG_EPOCH_OFFSET_US: i64 = 946_684_800_000_000;

/// Maps a wire OID onto the storage type the engine will hold the value in.
pub fn oid_to_db_type(oid: i32) -> Option<DbType> {
    Some(match oid {
        OID_BOOL => DbType::BOOL,
        OID_INT2 => DbType::I16,
        OID_INT4 | OID_OID => DbType::I32,
        OID_INT8 | OID_XID | OID_CID | OID_XID8 => DbType::I64,
        OID_FLOAT4 => DbType::F32,
        OID_FLOAT8 => DbType::F64,
        OID_TEXT | OID_VARCHAR | OID_BPCHAR | OID_NAME | OID_BYTEA => DbType::STRING,
        OID_CHAR => DbType::CHAR,
        OID_DATE | OID_TIME | OID_TIMESTAMP | OID_TIMESTAMPTZ => DbType::DATETIME,
        // A client that declares a parameter `jsonb` gets the stored form.
        // Without this the parameter was untyped and its document reached the
        // column as text.
        OID_JSON | OID_JSONB => DbType::JSONB,
        _ => return None,
    })
}

/// Rewrites `sql` with every `$N` replaced by the literal form of `params[N-1]`.
///
/// Placeholders inside string literals, quoted identifiers, dollar-quoted
/// bodies, and comments are left alone, so a statement that merely *mentions*
/// `$1` in text is not corrupted.
pub fn inline_params(sql: &str, params: &[BoundParam]) -> Result<String, String> {
    inline_params_where(sql, params, false, true, None)
}

/// Whether what is given to the function of a name tells which one is called.
pub(crate) type Told<'a> = &'a dyn Fn(&str) -> bool;

/// [`inline_params`], for a statement that may call a function told by the
/// types it is given, `told` of its name: a value given to one is written with
/// its type, or `f($1::text)` would call another `f`.
pub(crate) fn inline_params_told(sql: &str, params: &[BoundParam], told: Option<Told<'_>>) -> Result<String, String> {
    inline_params_where(sql, params, false, true, told)
}

/// The text a `Describe` of the *statement* reads, with its parameters'
/// types as Bind will read them (`oids`, declared or inferred), or `None`
/// to describe it as written.
///
/// An `Execute` inlines the values and the engine types what it reads, so
/// a statement described with its placeholders standing (`ABS(NULLIF($1,
/// $2))`, `$1 AS c`) was told text while its rows carried an int4: a client
/// reading binary results (tokio-postgres, pgjdbc, Npgsql) decoded the
/// integer's four bytes as a string (protocheck cache seeds 22, 23). So the
/// statement is described as a portal of it would be: each parameter
/// inlined as a value of its type (`statement_stand_in`), the way Bind
/// inlines one. `None` when a parameter's type has no stand-in: then
/// [`statement_select_items_text`].
pub(crate) fn statement_describe_text(sql: &str, oids: &[i32], told: Option<Told<'_>>) -> Option<String> {
    if oids.is_empty() {
        return None;
    }
    let values: Vec<BoundParam> = oids
        .iter()
        .map(|&oid| statement_stand_in(oid).map(|v| BoundParam { value: Some(v.as_bytes().to_vec()), format: 0, oid }))
        .collect::<Option<_>>()?;
    let out = inline_params_where(sql, &values, false, true, told).ok()?;
    (out != sql).then_some(out)
}

/// The fallback of [`statement_describe_text`], for a statement whose
/// stand-ins do not describe or a parameter with none: only the placeholders
/// that are whole select items are typed (`NULL::bigint` for `$1 AS c`), the
/// rest left standing.
pub fn statement_select_items_text(sql: &str, oids: &[i32]) -> Option<String> {
    if oids.is_empty() {
        return None;
    }
    let nulls: Vec<BoundParam> = oids.iter().map(|&oid| BoundParam { value: None, format: 0, oid }).collect();
    let out = inline_params_where(sql, &nulls, true, true, None).ok()?;
    (out != sql).then_some(out)
}

/// A value of `oid`'s type, in text format, that inlines as any value of the
/// type does: a small number (one, so a division by it describes), a short
/// string, a date, an empty array or document. `None` for a type not bound
/// here.
fn statement_stand_in(oid: i32) -> Option<&'static str> {
    Some(match oid {
        OID_INT2 | OID_INT4 | OID_INT8 | OID_OID | OID_XID | OID_CID | OID_XID8 | OID_NUMERIC | OID_FLOAT4 | OID_FLOAT8 => "1",
        OID_BOOL => "t",
        0 | OID_TEXT | OID_VARCHAR | OID_BPCHAR | OID_NAME | OID_CHAR => "1",
        OID_DATE => "2000-01-01",
        OID_TIMESTAMP => "2000-01-01 00:00:00",
        OID_TIMESTAMPTZ => "2000-01-01 00:00:00+00",
        OID_UUID => "00000000-0000-0000-0000-000000000000",
        OID_TIME => "00:00:00",
        OID_TIMETZ => "00:00:00+00",
        OID_INTERVAL => "00:00:00",
        OID_JSON | OID_JSONB => "{}",
        OID_BYTEA => "\\x00",
        OID_INET => "10.0.0.1",
        OID_CIDR => "10.0.0.0/8",
        OID_MACADDR => "00:00:00:00:00:00",
        OID_MACADDR8 => "00:00:00:00:00:00:00:00",
        OID_VARBIT => "1",
        OID_POINT => "(0,0)",
        OID_LSEG => "[(0,0),(1,1)]",
        OID_PATH => "((0,0),(1,1))",
        OID_BOX => "(1,1),(0,0)",
        OID_POLYGON => "((0,0),(1,1))",
        OID_LINE => "{1,2,3}",
        OID_CIRCLE => "<(0,0),1>",
        OID_INT4RANGE | OID_INT8RANGE | OID_NUMRANGE | OID_TSRANGE | OID_TSTZRANGE | OID_DATERANGE => "empty",
        OID_TSVECTOR => "a",
        _ if array_element_oid(oid).is_some() => "{}",
        _ => return None,
    })
}

fn inline_params_where(
    sql: &str,
    params: &[BoundParam],
    select_items_only: bool,
    type_select_items: bool,
    told: Option<Told<'_>>,
) -> Result<String, String> {
    let bytes = sql.as_bytes();
    if params.is_empty() || memchr::memchr(b'$', bytes).is_none() {
        return Ok(sql.to_string());
    }

    // Everything but a placeholder is copied verbatim, so the text is copied
    // in runs: `copied` marks the start of the run not yet written, and only a
    // substitution flushes it. The scan itself jumps between the bytes that
    // can start something — a quote, a comment, a `$` — rather than visiting
    // every character; the body of a string literal, which is most of a wide
    // INSERT, is crossed with one `memchr`.
    let mut out = String::with_capacity(sql.len() + params.len() * 16);
    let mut copied = 0usize;
    let mut i = 0usize;
    let mut places = Places::of(sql);
    let mut around = Surroundings::of(sql);

    while i < bytes.len() {
        match bytes[i..].iter().position(|&b| SQL_SPECIAL[b as usize]) {
            Some(p) => i += p,
            None => break,
        }
        match bytes[i] {
            // Single-quoted string literal; '' is an escaped quote. After an
            // `E` prefix a backslash escapes the next byte as well, so `\'`
            // does not end it.
            b'\'' => i = string_literal_end(bytes, i, is_escape_string_quote(bytes, i)),
            // Quoted identifier; "" is an escaped quote.
            b'"' => i = quoted_end(bytes, i, b'"'),
            // Line comment, up to (not including) the newline.
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i = crate::core::sql_scan::line_comment_end(bytes, i);
            }
            // Block comment, which Postgres allows to nest.
            b'/' if bytes.get(i + 1) == Some(&b'*') => i = block_comment_end(bytes, i),
            b'$' => {
                // `$tag$ ... $tag$` dollar-quoted body — unless the `$` is
                // inside an identifier, where PostgreSQL allows it — or a `$N`
                // placeholder.
                let in_identifier = i > 0 && is_identifier_byte(bytes[i - 1]);
                if !in_identifier {
                    if let Some(end) = dollar_quote_end(bytes, i) {
                        i = end;
                        continue;
                    }
                }

                let mut j = i + 1;
                while j < bytes.len() && bytes[j].is_ascii_digit() {
                    j += 1;
                }
                if j == i + 1 {
                    // A bare `$` that starts nothing; left as it is.
                    i += 1;
                    continue;
                }
                let n: usize = sql[i + 1..j]
                    .parse()
                    .map_err(|_| format!("invalid parameter placeholder '{}'", &sql[i..j]))?;
                if n == 0 || n > params.len() {
                    return Err(format!(
                        "bind message supplies {} parameters, but statement requires ${}",
                        params.len(),
                        n
                    ));
                }
                out.push_str(&sql[copied..i]);
                // `$n::timestamptz` / `$n::timestamp` on a value sent as untyped
                // text says how to read it, and the cast is consumed below:
                // read at that type now (`push_text_param_literal`), or a
                // `timestamp` column would drop the zone a `::timestamptz`
                // value asked to be converted by.
                let param = &params[n - 1];
                let placeholder_at = i;
                let cast_type = (param.oid == 0 && param.format == 0)
                    .then(|| placeholder_cast(bytes, j))
                    .flatten()
                    .and_then(|name| {
                        if name.eq_ignore_ascii_case("timestamptz") {
                            Some(OID_TIMESTAMPTZ)
                        } else if name.eq_ignore_ascii_case("timestamp") {
                            Some(OID_TIMESTAMP)
                        } else {
                            None
                        }
                    });
                let value_at = out.len();
                match cast_type {
                    Some(oid) => push_param_literal(&mut out, &BoundParam { oid, ..param.clone() })?,
                    None => push_param_literal(&mut out, param)?,
                }
                i = j;
                let mut consumed_cast: Option<&str> = None;

                // A cast written on the placeholder goes with it.
                //
                // Clients pin a bound value's type in SQL — `$6::text`,
                // `$n::jsonb`, `$n::bigint` — whenever the parameter's type
                // would otherwise be ambiguous. A whole codec can be built on
                // it: bind everything as a string and let the cast say what it
                // is. That is correct SQL and PostgreSQL resolves it.
                //
                // Substituting the value here leaves the cast attached to a
                // literal, and every parser downstream of this point then sees
                // a token that is not the value: `'Jordan Patel'::text` stored
                // whole, quotes and all; `NULL::jsonb` failing the `NULL` test
                // that plain `NULL` passes, so a nullable document column
                // rejected the row as a schema mismatch; and `'{…}'::jsonb`
                // handed to a JSON parser that stopped at the leading quote.
                // Each of those was a separate report against a different
                // column type, and all of them are this one line.
                //
                // The cast is redundant once the value is inlined — the column
                // it is being written to, or compared against, supplies the
                // type. Only a cast *directly* on the placeholder is consumed;
                // one written on a column or an expression is left alone,
                // because there it can change what the statement means.
                if bytes.get(i) == Some(&b':') && bytes.get(i + 1) == Some(&b':') {
                    let mut k = i + 2;
                    while k < bytes.len() && (bytes[k] as char).is_whitespace() {
                        k += 1;
                    }
                    let name_start = k;
                    let multi = multi_word_type(bytes, k);
                    if let Some((end, _)) = multi {
                        k = end;
                    }
                    while multi.is_none()
                        && k < bytes.len()
                        && (bytes[k].is_ascii_alphanumeric() || bytes[k] == b'_')
                    {
                        k += 1;
                    }
                    // A bare type name only. A parameterised or array type —
                    // `numeric(10,2)`, `text[]` — is left in place rather than
                    // half-consumed, which would strand punctuation.
                    // A built-in type only: a domain's or an enum type's name
                    // is a cast the statement's rewrite still has to see
                    // (`$1::posint` checks the domain's constraints).
                    let after = {
                        let mut a = k;
                        while multi.is_some() && a < bytes.len() && bytes[a].is_ascii_whitespace() {
                            a += 1;
                        }
                        a
                    };
                    if let Some((_, canonical)) = multi {
                        // `character varying(20)`: a modifier follows, so the
                        // cast is left whole, as for a one-word name.
                        if !matches!(bytes.get(after), Some(b'(') | Some(b'[')) {
                            consumed_cast = Some(canonical);
                            i = k;
                        }
                    } else if k > name_start
                        && !matches!(bytes.get(k), Some(b'(') | Some(b'['))
                        && is_builtin_type_name(&sql[name_start..k])
                        && !(param.value.is_some() && names_an_object(&sql[name_start..k]))
                    {
                        consumed_cast = Some(&sql[name_start..k]);
                        i = k;
                    }
                }
                // A value cast to a float is a float wherever it stands, as
                // one the client declared so is: `$1::float8 / 2` bound to 7
                // was `7 / 2`, a division of integers, and answered (or
                // stored) 3. Where the engine reads a constant, a `LIMIT` or
                // `percentile_cont`'s fraction, it is the bare number.
                let constant = is_float_literal(&out[value_at..], consumed_cast) && around.takes_a_constant(placeholder_at, i);
                if constant && let Some(number) = float_constant(&out[value_at..]) {
                    out.truncate(value_at);
                    out.push_str(&number);
                } else if let Some(ty) = consumed_cast.and_then(float_type)
                    && param.oid != OID_BOOL
                    && !out[value_at..].contains("::")
                    && (is_numeric_literal(&out[value_at..]) || out[value_at..].starts_with('\''))
                {
                    let text = crate::core::value_codec::unquote_sql(&out[value_at..]).trim().to_string();
                    if crate::core::value_codec::parse_float8(&text).is_some() {
                        out.truncate(value_at);
                        push_quoted_literal(&mut out, &text);
                        out.push_str("::");
                        out.push_str(ty);
                    }
                }
                // A whole number typed numeric, by its cast or by the client,
                // keeps the type where a division can read it: bare it is an
                // integer. Elsewhere it is written bare, the form a key
                // lookup and a stored value are read from.
                let numeric = match consumed_cast {
                    Some(cast) => ["numeric", "decimal", "dec"].iter().any(|n| cast.eq_ignore_ascii_case(n)),
                    None => param.oid == OID_NUMERIC,
                };
                if numeric
                    && is_whole_number(&out[value_at..])
                    && !sql[i..].trim_start().starts_with("::")
                    && around.has_a_division()
                    && around.feeds_an_expression(placeholder_at, i)
                    && !around.takes_a_constant(placeholder_at, i)
                {
                    if out[value_at..].starts_with('-') {
                        out.insert(value_at, '(');
                        out.push(')');
                    }
                    out.push_str("::numeric");
                }
                // A value typed text that ends in a space keeps its type: a
                // `character(n)` column compares with text exactly, trailing
                // spaces kept, and with an untyped literal blank-padded
                // (`'ab  '` is `'ab'`). Typed by a `::text` cast, or by the
                // client declaring the parameter text (sqlx and
                // tokio-postgres bind strings so) with no cast to say
                // otherwise. Without the space the two readings agree.
                // A negative number under a cast left in place is cast whole:
                // `$1::int::posint` bound to -3 is `(-3)::posint`. Bare it was
                // `-3::posint`, which is `-(3::posint)`: the same number, but
                // a cast that checks its value (a domain's) checked 3.
                // Right after a written minus, `-$2` bound to -1, it is
                // parenthesised too: bare it was `--1`, a comment that took
                // the rest of the line ("a parenthesis is not closed").
                if out[value_at..].starts_with('-')
                    && (sql[i..].trim_start().starts_with("::") || out[..value_at].ends_with('-'))
                {
                    out.insert(value_at, '(');
                    out.push(')');
                }
                let typed_text = match consumed_cast {
                    Some(cast) => cast.eq_ignore_ascii_case("text"),
                    None => params[n - 1].oid == OID_TEXT,
                };
                if typed_text && params[n - 1].value.as_deref().is_some_and(|v| v.last() == Some(&b' ')) {
                    out.push_str("::text");
                }
                // A `bytea` a function or `||` reads keeps its type: what is
                // written is its text form, and `length($1::bytea)` counted
                // the digits of that. Elsewhere the column supplies the type.
                let bytea = match consumed_cast {
                    Some(cast) => cast.eq_ignore_ascii_case("bytea"),
                    None => params[n - 1].oid == OID_BYTEA,
                };
                if bytea
                    && out[value_at..].starts_with('\'')
                    && !sql[i..].trim_start().starts_with("::")
                    && (around.call_around(placeholder_at).is_some()
                        || sql[..placeholder_at].trim_end().ends_with("||")
                        || sql[i..].trim_start().starts_with("||"))
                {
                    out.push_str("::bytea");
                }
                // A timestamp off midnight that a WHERE compares keeps its
                // type too, typed by its cast or by the client: a `date`
                // column is compared with it at its midnight, as a timestamp
                // (`predicate_rewrite::date_columns_against_stamp_constants`),
                // and every other column drops the cast again. Bare, `due <
                // $1::timestamp` read the value as a date and missed that
                // day's rows. Anywhere else (a `VALUES`, a `SET`) the column
                // written supplies the type, as before.
                let stamp = match consumed_cast {
                    Some(cast) if cast.eq_ignore_ascii_case("timestamp") => Some("timestamp"),
                    Some(cast) if cast.eq_ignore_ascii_case("timestamptz") => Some("timestamptz"),
                    Some(_) => None,
                    None => match params[n - 1].oid {
                        OID_TIMESTAMP => Some("timestamp"),
                        OID_TIMESTAMPTZ => Some("timestamptz"),
                        _ => None,
                    },
                };
                if let Some(stamp) = stamp
                    && out[value_at..].starts_with('\'')
                    && !sql[i..].trim_start().starts_with("::")
                    && compared_in_a_where(&out[..value_at])
                    && crate::core::value_codec::parse_timestamp_us(&crate::core::value_codec::unquote_sql(&out[value_at..]))
                        .is_some_and(|us| crate::core::session_zone::current().to_local(us).rem_euclid(86_400_000_000) != 0)
                {
                    out.push_str("::");
                    out.push_str(stamp);
                }
                // A boolean compared with a condition in parentheses,
                // `(a > 1) <> $1`, is written as the keyword: the pass that
                // reads a compared condition (`expand_truth_tests`) reads
                // `true` and `false`, and the engine's `1` after the group
                // was refused ("unexpected Op"). A column compares with `1`
                // as before.
                let truth = match &out[value_at..] {
                    "1" | "'t'" | "'true'" => Some("true"),
                    "0" | "'f'" | "'false'" => Some("false"),
                    _ => None,
                };
                let boolean = match consumed_cast {
                    Some(cast) => cast.eq_ignore_ascii_case("boolean") || cast.eq_ignore_ascii_case("bool"),
                    None => params[n - 1].oid == OID_BOOL || (params[n - 1].oid == 0 && out[value_at..].starts_with('\'')),
                };
                if let Some(truth) = truth
                    && boolean
                    && !sql[i..].trim_start().starts_with("::")
                    && (after_a_compared_condition(&out[..value_at])
                        || ((consumed_cast.is_some() || params[n - 1].oid == OID_BOOL)
                            && is_condition(&sql[..placeholder_at], &sql[i..])))
                {
                    out.truncate(value_at);
                    out.push_str(truth);
                }
                // A placeholder that is a whole select item is the column's
                // only source of a type, and it is its parameter's type, as
                // in PostgreSQL. Inlined bare, the engine typed the literal
                // instead: an int8 parameter came back an int4 (or an int8
                // when the value was large), a NULL as text, and an untyped
                // one that looked like a number as an integer where
                // PostgreSQL answers text. A statement `Describe` reads the
                // same typing (`statement_describe_text`), so what the
                // client is told is what it receives.
                let cast_follows = sql[i..].trim_start().starts_with("::");
                if type_select_items && !cast_follows && select_item(&out[..value_at], &sql[i..]) {
                    let ty = match consumed_cast {
                        Some(cast) if places.insert => select_item_cast(cast).filter(|t| *t != "text" && *t != "varchar"),
                        Some(cast) => select_item_cast(cast),
                        None => {
                            let oid = params[n - 1].oid;
                            select_item_oid_type(oid).or_else(|| made_column_type(oid).filter(|_| places.makes_table(sql)))
                        }
                    };
                    let literal = &out[value_at..];
                    if ty == Some("boolean") && matches!(literal, "1" | "0") {
                        let word = if literal == "1" { "true" } else { "false" };
                        out.truncate(value_at);
                        out.push_str(word);
                        if consumed_cast.is_some() {
                            out.push_str("::boolean");
                        } else if !next_is_alias(&sql[i..]) {
                            out.push_str(" AS \"?column?\"");
                        }
                    } else if let Some(ty) = ty {
                        push_cast(&mut out, value_at, ty);
                        // Named as PostgreSQL names a bare placeholder, not
                        // after the cast (`int8`).
                        if consumed_cast.is_none() && !next_is_alias(&sql[i..]) {
                            out.push_str(" AS \"?column?\"");
                        }
                    } else if select_items_only {
                        // Untyped: described as the placeholder it is (text).
                        out.truncate(value_at);
                        out.push_str(&sql[placeholder_at..i]);
                    } else if consumed_cast.is_none() && params[n - 1].oid == 0 && is_numeric_literal(literal) {
                        let number = literal.to_string();
                        out.truncate(value_at);
                        push_quoted_literal(&mut out, &number);
                    }
                } else if select_items_only {
                    out.truncate(value_at);
                    out.push_str(&sql[placeholder_at..i]);
                } else if type_select_items && !cast_follows && !constant {
                    // An operand (a call's argument, a `CASE` branch, a value
                    // of a `VALUES` row, a side of `+`) keeps its type too:
                    // the expression's type, and what `+` or `->` means, is
                    // read from it.
                    let ty = match consumed_cast {
                        Some(cast) => select_item_cast(cast),
                        None => select_item_oid_type(params[n - 1].oid),
                    };
                    let told_by_it = ty.is_some() && told.is_some_and(|told| call_around(&sql[..placeholder_at]).is_some_and(told));
                    if let Some(ty) = ty.filter(|t| told_by_it || !matches!(*t, "text" | "varchar" | "oid")) {
                        if told_by_it || places.keeps_type(&sql[..placeholder_at], &sql[i..], &out[value_at..], ty) {
                            if ty == "boolean" && matches!(&out[value_at..], "1" | "0") {
                                let word = if &out[value_at..] == "1" { "true" } else { "false" };
                                out.truncate(value_at);
                                out.push_str(word);
                            }
                            push_cast(&mut out, value_at, ty);
                        } else if consumed_cast.is_none()
                            && crate::core::statement_clock::front_end()
                            && let Some(number) = float_as_its_number(&out[value_at..])
                        {
                            // MySQL and SQL Server read a float beside a text
                            // or a date column, and store every digit of one
                            // in a decimal: PostgreSQL refuses the first and
                            // keeps fifteen.
                            let number = number.to_string();
                            out.truncate(value_at);
                            out.push_str(&number);
                        }
                    }
                }
                copied = i;
            }
            // A lone `-` or `/`.
            _ => i += 1,
        }
    }

    out.push_str(&sql[copied..]);
    Ok(out)
}

/// Whether a value between `before` and `after` is a whole select item:
/// after `SELECT`, `DISTINCT` or a comma of a select list, and ending the
/// item (a comma, `AS`, `FROM`, a closing parenthesis, a clause, the end).
/// A call's argument, a `VALUES` row's value or an `IN` list's member is
/// not one: the call, the column written or the comparison types it.
fn select_item(before: &str, after: &str) -> bool {
    let trimmed = before.trim_end().as_bytes();
    let after = after.trim_start();
    let next_word = |w: &str| {
        after.len() >= w.len()
            && after.as_bytes()[..w.len()].eq_ignore_ascii_case(w.as_bytes())
            && after.as_bytes().get(w.len()).is_none_or(|b| !is_identifier_byte(*b))
    };
    let ends_item = after.is_empty()
        || after.starts_with([',', ')', ';'])
        || ["AS", "FROM", "UNION", "INTERSECT", "EXCEPT", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "INTO"]
            .into_iter()
            .any(next_word);
    if !ends_item {
        return false;
    }
    if ends_with_word(trimmed, "SELECT") || ends_with_word(trimmed, "DISTINCT") {
        return true;
    }
    trimmed.last() == Some(&b',') && in_select_list(&trimmed[..trimmed.len() - 1])
}

/// Casts the literal at the end of `out`, from `value_at`, to `ty`, unless it
/// has its type written already.
fn push_cast(out: &mut String, value_at: usize, ty: &str) {
    if ["::real", "::float8", "::numeric", "::bigint"].iter().any(|t| out[value_at..].ends_with(t)) {
        return;
    }
    if ["'::text", "'::bytea", "'::timestamp", "'::timestamptz"].iter().any(|t| out[value_at..].ends_with(t)) {
        return;
    }
    if out[value_at..].starts_with('-') {
        out.insert(value_at, '(');
        out.push(')');
    }
    out.push_str("::");
    out.push_str(ty);
}

/// The number of a float as [`push_param_literal`] writes one
/// (`'2.5'::float8`), where the bare number is the same value to a column of
/// any type. Not a fraction typed `real`, whose digits are another double's,
/// nor one too long to be read as a decimal.
pub(crate) fn float_as_its_number(literal: &str) -> Option<&str> {
    let (quoted, real) = match literal.strip_suffix("::float8") {
        Some(quoted) => (quoted, false),
        None => (literal.strip_suffix("::real")?, true),
    };
    let number = quoted.strip_prefix('\'')?.strip_suffix('\'')?;
    let digits = number.strip_prefix('-').unwrap_or(number);
    let plain = digits.starts_with(|c: char| c.is_ascii_digit()) && digits.bytes().all(|b| b.is_ascii_digit() || b == b'.');
    (plain && digits.len() <= 38 && !(real && digits.contains('.'))).then_some(number)
}

/// What the text before a bound value makes of it ([`Places::scan`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// In a select list, a `RETURNING` or a `HAVING`.
    Listed,
    /// In a `GROUP BY`, `ORDER BY` or `PARTITION BY`, whose expressions are
    /// matched with the select list's by their text.
    Sorted,
    /// In a row of a query's `VALUES`.
    Row,
    /// In a condition, an assignment, or a row an `INSERT` writes, which the
    /// columns written type.
    Other,
    /// In a `LIMIT` or an `OFFSET`, which take a plain constant.
    Count,
}

/// Where the bound values of one statement stand, for
/// [`Places::keeps_type`].
struct Places {
    /// The statement is an `INSERT`.
    insert: bool,
    /// The start of the last row read, and what it is: the rows after it in
    /// one `VALUES` are read back to it, not to the first.
    row: Option<(usize, Place)>,
    /// The statement makes a table of a query, once asked.
    makes: Option<bool>,
}

impl Places {
    fn of(sql: &str) -> Places {
        let head = crate::core::sql_scan::after_leading_comments(sql).as_bytes();
        Places { insert: head.len() > 6 && head[..6].eq_ignore_ascii_case(b"INSERT"), row: None, makes: None }
    }

    /// Whether the statement makes a table of its query's columns
    /// (`CREATE TABLE … AS`, `SELECT … INTO`).
    fn makes_table(&mut self, sql: &str) -> bool {
        *self.makes.get_or_insert_with(|| {
            let head = crate::core::sql_scan::after_leading_comments(sql).as_bytes();
            let is = |w: &str| head.len() > w.len() && head[..w.len()].eq_ignore_ascii_case(w.as_bytes());
            is("CREATE") || ((is("SELECT") || is("WITH")) && crate::core::rql::join::find_keyword(sql, "INTO", 0).is_some())
        })
    }

    /// Whether `literal`, a value of type `ty` standing between `before` and
    /// `after`, is written with its type (`5::bigint`, `'…'::date`).
    ///
    /// Not one a comparison, an `IN` list, an assignment or an `INSERT`'s row
    /// takes: the column there supplies the type, and the bare literal is
    /// what a key lookup reads. A number that arithmetic takes there keeps
    /// its type all the same: bare, `b = $1 * 100000` over a bigint 5000000
    /// overflowed as an integer. The constant is folded before a key is
    /// looked up.
    fn keeps_type(&mut self, before: &str, after: &str, literal: &str, ty: &str) -> bool {
        let before = before.trim_end();
        let after = after.trim_start();
        let left = operator_run(before.bytes().rev());
        let right = operator_run(after.bytes());
        let arithmetic = left == Beside::Operator || right == Beside::Operator;
        let number = matches!(ty, "bigint" | "int" | "smallint" | "numeric" | "boolean" | "real" | "float8");
        if !arithmetic {
            if left == Beside::Comparison || right == Beside::Comparison {
                // Two constants compared are of no column's type: as text
                // `9 days` is after `10 days`.
                return !number
                    && ((right == Beside::Comparison && before_a_constant(after))
                        || (left == Beside::Comparison && after_a_parameter(before)));
            }
            let word_after = |w: &str| {
                after.len() >= w.len()
                    && after.as_bytes()[..w.len()].eq_ignore_ascii_case(w.as_bytes())
                    && after.as_bytes().get(w.len()).is_none_or(|b| !is_identifier_byte(*b))
            };
            // (A window frame's bound is a constant.)
            if ["PRECEDING", "FOLLOWING", "IS", "IN", "BETWEEN", "LIKE", "ILIKE", "NOT"].into_iter().any(word_after) {
                return false;
            }
            let b = before.as_bytes();
            if b.is_empty()
                || ["BETWEEN", "LIKE", "ILIKE", "LIMIT", "OFFSET", "ANY", "WHERE", "WHEN", "SET", "ON"].into_iter().any(|w| ends_with_word(b, w))
            {
                return false;
            }
        }
        // A whole number of this size is an integer as it stands.
        if ty == "int" && literal.parse::<i32>().is_ok() {
            return false;
        }
        // An element's number, which takes no cast there.
        if number && (before.ends_with("->") || before.ends_with("->>")) {
            return false;
        }
        let (place, called) = self.scan(before.as_bytes(), number);
        match place {
            Place::Listed => true,
            // Alone there a number is a column's position, but for a float.
            Place::Sorted => !number || arithmetic || called || matches!(ty, "real" | "float8"),
            Place::Row => true,
            // A boolean is written as a number there.
            Place::Other if !number || ty == "boolean" => called || (arithmetic && !number),
            Place::Other => match ty {
                // (One that is written as its type says needs no cast, which
                // would take the condition from the scan's own arithmetic.)
                "numeric" if literal.contains('.') => false,
                "bigint" if literal.parse::<i64>().is_ok_and(|n| i32::try_from(n).is_err()) => false,
                "bigint" | "numeric" => (arithmetic || (called && within_arithmetic(before, after))) && !added_to_its_column(before, after),
                // (A NULL's type is read by arithmetic alone.)
                "real" | "float8" => arithmetic || (called && (literal != "NULL" || within_arithmetic(before, after))),
                _ => false,
            },
            Place::Count => !number && (arithmetic || called),
        }
    }

    /// Reads back from the end of `before` to the word that opens the clause
    /// the value is in, through the calls, parentheses and `CASE`s around it.
    /// The second answer is whether one of them is a call or a `CASE` branch.
    /// Only the last 8 kB are read.
    fn scan(&mut self, before: &[u8], number: bool) -> (Place, bool) {
        const WINDOW: usize = 8 * 1024;
        let floor = before.len().saturating_sub(WINDOW);
        let mut called = false;
        let mut depth = 0usize;
        // `CASE`s ended before the value, and those it is a branch of.
        let mut cases = 0usize;
        // A `FROM` was read: the clause's, or that of `extract(x FROM …)`.
        let mut from = false;
        let mut row: Option<usize> = None;
        let mut i = before.len();
        while i > floor {
            i -= 1;
            let b = before[i];
            match b {
                b'\'' | b'"' => {
                    while i > floor {
                        i -= 1;
                        if before[i] == b {
                            break;
                        }
                    }
                }
                b')' | b']' => depth += 1,
                b'(' | b'[' if depth > 0 => {
                    depth -= 1;
                    if depth == 0
                        && let Some((at, place)) = self.row
                        && at == i
                        && row.is_some()
                    {
                        self.row = row.map(|r| (r, place));
                        return (place, called);
                    }
                }
                b'(' | b'[' => {
                    let end = before[..i].iter().rposition(|c| !c.is_ascii_whitespace()).map_or(0, |p| p + 1);
                    let start = before[floor.min(end)..end].iter().rposition(|c| !is_identifier_byte(*c)).map_or(floor.min(end), |p| floor.min(end) + p + 1);
                    let word = &before[start..end];
                    let is = |w: &str| word.eq_ignore_ascii_case(w.as_bytes());
                    if b == b'[' && !is("ARRAY") {
                        return (Place::Other, called);
                    }
                    if from && !["EXTRACT", "SUBSTRING", "TRIM", "OVERLAY"].into_iter().any(is) {
                        return (Place::Other, called);
                    }
                    from = false;
                    cases = 0;
                    if word.is_empty() {
                        // A row after another one, or parentheses.
                        if before[..end].last() == Some(&b',') && row.is_none() {
                            if let Some((at, place)) = self.row
                                && at == i
                            {
                                return (place, called);
                            }
                            row = Some(i);
                        }
                        continue;
                    }
                    if is("VALUES") {
                        let place = if writes_rows(&before[..start]) { Place::Other } else { Place::Row };
                        self.row = Some((row.unwrap_or(i), place));
                        return (place, called);
                    }
                    if is("LIMIT") || is("OFFSET") {
                        return (Place::Count, called);
                    }
                    if ["IN", "ANY", "ALL", "SOME", "CAST", "OVER", "FILTER", "FROM", "JOIN", "LATERAL", "WHERE", "ON"]
                        .into_iter()
                        .any(is)
                    {
                        if let Some(r) = row {
                            self.row = Some((r, Place::Other));
                        }
                        // A window's `ORDER BY` is read before its `OVER (`.
                        return (Place::Other, called);
                    }
                    // Read as the word it is by the next turn.
                    if ["SELECT", "DISTINCT", "BY", "HAVING", "RETURNING", "THEN", "ELSE", "WHEN", "AND", "OR", "NOT"].into_iter().any(is) {
                        continue;
                    }
                    // These take a plain constant.
                    if number && ["LAG", "LEAD", "NTILE", "NTH_VALUE", "PERCENTILE_CONT", "PERCENTILE_DISC"].into_iter().any(is) {
                        return (Place::Other, called);
                    }
                    called = true;
                    i = start;
                }
                b';' if depth == 0 => return (Place::Other, called),
                _ if depth == 0 && b.is_ascii_alphabetic() && before.get(i + 1).is_none_or(|n| !is_identifier_byte(*n)) => {
                    let end = i + 1;
                    while i > floor && is_identifier_byte(before[i - 1]) {
                        i -= 1;
                    }
                    let word = &before[i..end];
                    let is = |w: &str| word.eq_ignore_ascii_case(w.as_bytes());
                    if is("END") {
                        cases += 1;
                    } else if is("CASE") {
                        cases = cases.saturating_sub(1);
                    } else if cases > 0 {
                        continue;
                    } else if is("SELECT") || is("RETURNING") || is("HAVING") || is("BY") {
                        let place = if from {
                            Place::Other
                        } else if is("BY") {
                            Place::Sorted
                        } else {
                            Place::Listed
                        };
                        return (place, called);
                    } else if from {
                        continue;
                    } else if is("THEN") || is("ELSE") {
                        called = true;
                        cases = 1;
                    } else if is("FROM") {
                        from = true;
                    } else if is("VALUES") {
                        let place = if writes_rows(&before[..i]) { Place::Other } else { Place::Row };
                        if let Some(r) = row {
                            self.row = Some((r, place));
                        }
                        return (place, called);
                    } else if is("LIMIT") || is("OFFSET") {
                        return (Place::Count, called);
                    } else if ["WHEN", "WHERE", "ON", "SET", "INTO", "USING", "JOIN", "UPDATE", "DELETE"].into_iter().any(is) {
                        return (Place::Other, called);
                    }
                }
                _ => {}
            }
        }
        (Place::Other, called)
    }
}

/// Whether a call, a `CASE` or parentheses around a value between `before` and
/// `after` are an operand of arithmetic: `coalesce($1, 0) * 2`, `2 * abs($1)`.
/// Only 8 kB to each side are read.
fn within_arithmetic(before: &str, after: &str) -> bool {
    const WINDOW: usize = 8 * 1024;
    let bytes = after.as_bytes();
    let (mut i, mut depth) = (0usize, 0usize);
    while i < bytes.len().min(WINDOW) {
        match bytes[i] {
            b'\'' | b'"' => {
                i = quoted_end(bytes, i, bytes[i]).max(i + 1);
                continue;
            }
            b'(' => depth += 1,
            b')' if depth > 0 => depth -= 1,
            b')' => {
                let rest = bytes[i + 1..].trim_ascii_start();
                if operator_run(rest.iter().copied()) == Beside::Operator {
                    return true;
                }
            }
            b'e' | b'E' if depth == 0 && ends_with_word(&bytes[..bytes.len().min(i + 3)], "END") => {
                let rest = &bytes[i + 3..];
                if rest.first().is_none_or(|b| !is_identifier_byte(*b)) && operator_run(rest.trim_ascii_start().iter().copied()) == Beside::Operator {
                    return true;
                }
            }
            _ => {}
        }
        i += 1;
    }
    let bytes = before.as_bytes();
    let floor = bytes.len().saturating_sub(WINDOW);
    let (mut i, mut depth) = (bytes.len(), 0usize);
    while i > floor {
        i -= 1;
        match bytes[i] {
            q @ (b'\'' | b'"') => {
                while i > floor {
                    i -= 1;
                    if bytes[i] == q {
                        break;
                    }
                }
            }
            b')' => depth += 1,
            b'(' if depth > 0 => depth -= 1,
            b'(' => {
                let mut head = bytes[..i].trim_ascii_end();
                while head.last().is_some_and(|b| is_identifier_byte(*b)) {
                    head = &head[..head.len() - 1];
                }
                if operator_run(head.trim_ascii_end().iter().rev().copied()) == Beside::Operator {
                    return true;
                }
            }
            _ => {}
        }
    }
    false
}

/// Whether the value is all that is added to (or taken from, or multiplies)
/// a column that the assignment writes, `SET n = n + $1`: the result is of
/// the column's type whatever the number's, and the bare form is the one the
/// write path knows.
fn added_to_its_column(before: &str, after: &str) -> bool {
    let after = after.trim_start();
    let ends = after.is_empty()
        || after.starts_with([',', ';'])
        || ["WHERE", "FROM", "RETURNING"]
            .into_iter()
            .any(|w| after.len() >= w.len() && after.as_bytes()[..w.len()].eq_ignore_ascii_case(w.as_bytes()) && after.as_bytes().get(w.len()).is_none_or(|b| !is_identifier_byte(*b)));
    let Some(left) = before.trim_end().strip_suffix(['+', '-', '*']).filter(|_| ends) else { return false };
    let name = |text: &str| text.len() - text.bytes().rev().take_while(|b| is_identifier_byte(*b) || *b == b'"').count();
    let left = left.trim_end();
    let (rest, read) = left.split_at(name(left));
    let Some(rest) = rest.trim_end().strip_suffix('=').filter(|_| !read.is_empty()) else { return false };
    let rest = rest.trim_end();
    let (rest, written) = rest.split_at(name(rest));
    let rest = rest.trim_end();
    written.eq_ignore_ascii_case(read) && (rest.ends_with(',') || ends_with_word(rest.as_bytes(), "SET"))
}

/// Whether the rows of a `VALUES` written after `before` are an `INSERT`'s
/// (or a `MERGE`'s), and not a query.
fn writes_rows(before: &[u8]) -> bool {
    let before = before.trim_ascii_end();
    if before.ends_with(b")") {
        // Its columns, or the end of a `WITH`.
        return before.windows(6).any(|w| w.eq_ignore_ascii_case(b"INSERT"));
    }
    !(before.is_empty()
        || before.ends_with(b"(")
        || before.ends_with(b"*/")
        || ["UNION", "INTERSECT", "EXCEPT", "ALL", "DISTINCT", "FOR", "AS"].into_iter().any(|w| ends_with_word(before, w)))
}

/// Whether the comparison operator that begins `after` has a constant's text
/// or a parameter on its other side.
fn before_a_constant(after: &str) -> bool {
    let other = after.trim_start_matches(is_operator_char).trim_start();
    other.starts_with('\'') || other.starts_with('$')
}

/// Whether the comparison operator that ends `before` has a parameter, cast
/// or not, as the whole of its other side.
fn after_a_parameter(before: &str) -> bool {
    let word = |s: &str| s.len() - s.bytes().rev().take_while(|b| is_identifier_byte(*b)).count();
    let mut left = before.trim_end_matches(is_operator_char).trim_end();
    let name = word(left);
    if let Some(cast) = left[..name].strip_suffix("::") {
        left = cast.trim_end();
    }
    let at = word(left);
    let digits = &left[at..];
    !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && left[..at]
            .strip_suffix('$')
            .is_some_and(|rest| operator_run(rest.trim_end().bytes().rev()) == Beside::Nothing)
}

fn is_operator_char(c: char) -> bool {
    matches!(c, '=' | '<' | '>' | '!' | '~' | '+' | '-' | '*' | '/' | '%' | '^' | '|' | '&' | '#' | '@' | '?')
}

/// What a value stands directly beside.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Beside {
    Nothing,
    /// `=`, `<`, `>` and the like, and the operators a condition matches with
    /// (`@>`, `&&`, `~`), which read the value as their other side's type.
    Comparison,
    /// Arithmetic, `||` and the JSON readers.
    Operator,
}

/// Whether a run of operator characters opens (or, read back, closes) a
/// comment.
fn is_comment(run: &[u8]) -> bool {
    run.starts_with(b"--") || run.starts_with(b"/*")
}

/// The operator the bytes begin with, read towards or away from the value.
fn operator_run(bytes: impl Iterator<Item = u8>) -> Beside {
    let mut run = [0u8; 4];
    let mut n = 0usize;
    for b in bytes {
        if !is_operator_char(char::from(b)) {
            break;
        }
        if n == run.len() {
            return if is_comment(&run) { Beside::Nothing } else { Beside::Comparison };
        }
        run[n] = b;
        n += 1;
    }
    match &run[..n] {
        b"" => Beside::Nothing,
        run if is_comment(run) => Beside::Nothing,
        b"+" | b"-" | b"*" | b"/" | b"%" | b"^" | b"||" | b"->" | b">-" | b"->>" | b">>-" | b"#>" | b">#" | b"#>>" | b">>#" | b"#-" | b"-#" => {
            Beside::Operator
        }
        // A sign after an operator: `= -$1`, `+ -$1`.
        [b'-', ..] if n > 1 => Beside::Operator,
        _ => Beside::Comparison,
    }
}

/// Whether `after` (what follows a select item's value) starts with `AS`.
fn next_is_alias(after: &str) -> bool {
    let a = after.trim_start().as_bytes();
    a.len() >= 2 && a[..2].eq_ignore_ascii_case(b"AS") && a.get(2).is_none_or(|b| !is_identifier_byte(*b))
}

/// Whether a value between `before` and `after` is a condition by itself:
/// `CASE WHEN $1 THEN`, `WHERE $1 AND …`, `NOT $1`.
fn is_condition(before: &str, after: &str) -> bool {
    let b = before.trim_end().trim_end_matches('(').trim_end().as_bytes();
    let after = after.trim_start().trim_start_matches(')').trim_start();
    let next = |w: &str| {
        after.len() >= w.len()
            && after.as_bytes()[..w.len()].eq_ignore_ascii_case(w.as_bytes())
            && after.as_bytes().get(w.len()).is_none_or(|b| !is_identifier_byte(*b))
    };
    ["WHEN", "WHERE", "AND", "OR", "NOT", "HAVING"].into_iter().any(|w| ends_with_word(b, w))
        && (after.is_empty()
            || after.starts_with(';')
            || ["THEN", "AND", "OR", "GROUP", "ORDER", "LIMIT", "OFFSET", "RETURNING"].into_iter().any(next))
}

/// Whether `bytes` ends in the word `w`, standing alone.
fn ends_with_word(bytes: &[u8], w: &str) -> bool {
    bytes.len() >= w.len()
        && bytes[bytes.len() - w.len()..].eq_ignore_ascii_case(w.as_bytes())
        && (bytes.len() == w.len() || !is_identifier_byte(bytes[bytes.len() - w.len() - 1]))
}

/// Whether the comma ending `before` separates a select list's items: read
/// backwards, a `SELECT` (or `DISTINCT`) at the comma's own depth comes before
/// an unmatched `(` (a call's arguments, a `VALUES` row, an `IN` list) or a
/// word that opens another clause. Only the last 8 kB are read: a select list
/// longer than that is left untyped rather than read again per placeholder.
fn in_select_list(before: &[u8]) -> bool {
    const WINDOW: usize = 8 * 1024;
    let floor = before.len().saturating_sub(WINDOW);
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = before.len();
    while i > floor {
        i -= 1;
        let b = before[i];
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
            continue;
        }
        match b {
            b'\'' | b'"' => quote = Some(b),
            b')' => depth += 1,
            b'(' if depth == 0 => return false,
            b'(' => depth -= 1,
            _ if depth == 0 && b.is_ascii_alphabetic() && before.get(i + 1).is_none_or(|n| !is_identifier_byte(*n)) => {
                let end = i + 1;
                while i > floor && is_identifier_byte(before[i - 1]) {
                    i -= 1;
                }
                let word = &before[i..end];
                let is = |w: &str| word.eq_ignore_ascii_case(w.as_bytes());
                if is("SELECT") || is("DISTINCT") {
                    return true;
                }
                if ["FROM", "WHERE", "BY", "SET", "VALUES", "ON", "HAVING", "LIMIT", "OFFSET", "RETURNING", "INTO", "USING", "THEN", "WHEN", "ELSE"]
                    .into_iter()
                    .any(is)
                {
                    return false;
                }
            }
            _ => {}
        }
    }
    false
}

/// The type a select item cast on its placeholder (`$1::bigint`) keeps once
/// the value is inlined. `None` for a cast the inlined literal already
/// carries the type of, or one not known to survive on a literal.
fn select_item_cast(cast: &str) -> Option<&'static str> {
    let c = cast.to_ascii_lowercase();
    Some(match c.as_str() {
        "bigint" | "int8" => "bigint",
        "int" | "integer" | "int4" => "int",
        "smallint" | "int2" => "smallint",
        "numeric" | "decimal" => "numeric",
        "real" | "float4" => "real",
        "float8" | "double precision" => "float8",
        "date" => "date",
        "timestamp" | "timestamp without time zone" => "timestamp",
        "timestamptz" | "timestamp with time zone" => "timestamptz",
        "uuid" => "uuid",
        "boolean" | "bool" => "boolean",
        // `SELECT $1::interval` bound to `1 hour` sent that text, not 01:00:00.
        "interval" => "interval",
        "text" => "text",
        "varchar" | "character varying" => "varchar",
        "oid" => "oid",
        "bytea" => "bytea",
        "time" | "time without time zone" => "time",
        "timetz" | "time with time zone" => "timetz",
        "json" => "json",
        "jsonb" => "jsonb",
        "inet" => "inet",
        "cidr" => "cidr",
        "macaddr" => "macaddr",
        "macaddr8" => "macaddr8",
        "varbit" | "bit varying" => "varbit",
        "point" => "point",
        "line" => "line",
        "lseg" => "lseg",
        "box" => "box",
        "path" => "path",
        "polygon" => "polygon",
        "circle" => "circle",
        "int4range" => "int4range",
        "int8range" => "int8range",
        "numrange" => "numrange",
        "tsrange" => "tsrange",
        "tstzrange" => "tstzrange",
        "daterange" => "daterange",
        "tsvector" => "tsvector",
        _ => return None,
    })
}

/// The types [`select_item_oid_type`] leaves to the value, which a table made
/// of the item must be told: `CREATE TABLE t AS SELECT $1` with a parameter
/// declared `varchar` made a `text` column, with an `oid` an integer.
fn made_column_type(oid: i32) -> Option<&'static str> {
    Some(match oid {
        OID_VARCHAR => "varchar",
        OID_OID => "oid",
        OID_NAME => "name",
        _ => return None,
    })
}

/// [`select_item_cast`] for a parameter's declared (or inferred) type.
fn select_item_oid_type(oid: i32) -> Option<&'static str> {
    Some(match oid {
        OID_INT8 => "bigint",
        OID_INT4 => "int",
        OID_INT2 => "smallint",
        OID_NUMERIC => "numeric",
        OID_FLOAT4 => "real",
        OID_FLOAT8 => "float8",
        OID_DATE => "date",
        OID_TIMESTAMP => "timestamp",
        OID_TIMESTAMPTZ => "timestamptz",
        OID_UUID => "uuid",
        OID_BOOL => "boolean",
        OID_INTERVAL => "interval",
        OID_BYTEA => "bytea",
        OID_TIME => "time",
        OID_TIMETZ => "timetz",
        OID_JSON => "json",
        OID_JSONB => "jsonb",
        OID_INET => "inet",
        OID_CIDR => "cidr",
        OID_MACADDR => "macaddr",
        OID_MACADDR8 => "macaddr8",
        OID_VARBIT => "varbit",
        OID_POINT => "point",
        OID_LINE => "line",
        OID_LSEG => "lseg",
        OID_BOX => "box",
        OID_PATH => "path",
        OID_POLYGON => "polygon",
        OID_CIRCLE => "circle",
        OID_INT4RANGE => "int4range",
        OID_INT8RANGE => "int8range",
        OID_NUMRANGE => "numrange",
        OID_TSRANGE => "tsrange",
        OID_TSTZRANGE => "tstzrange",
        OID_DATERANGE => "daterange",
        OID_TSVECTOR => "tsvector",
        // Bare, a declared `int4[]` was text to all but a comparison:
        // `array_length($1, 1)` answered NULL, `to_json($1)` one string.
        1000 => "bool[]",
        1005 => "smallint[]",
        1007 => "int[]",
        1016 => "bigint[]",
        1009 => "text[]",
        1015 => "varchar[]",
        1014 => "bpchar[]",
        1003 => "name[]",
        1021 => "real[]",
        1022 => "float8[]",
        1231 => "numeric[]",
        1115 => "timestamp[]",
        1185 => "timestamptz[]",
        1182 => "date[]",
        1183 => "time[]",
        1270 => "timetz[]",
        1187 => "interval[]",
        2951 => "uuid[]",
        1001 => "bytea[]",
        1028 => "oid[]",
        199 => "json[]",
        3807 => "jsonb[]",
        1041 => "inet[]",
        651 => "cidr[]",
        1040 => "macaddr[]",
        775 => "macaddr8[]",
        1563 => "varbit[]",
        _ => return None,
    })
}

/// Whether a value written after `before` is an operand of a comparison in
/// a `WHERE`: the text ends in a comparison operator, in the `BETWEEN` or
/// `AND` a bound follows, or in the word a condition opens after (the value
/// is then the comparison's first operand), and a `WHERE` stands before it.
pub(crate) fn compared_in_a_where(before: &str) -> bool {
    let before = before.trim_end();
    let operator = before.ends_with(['=', '<', '>']) && !before.ends_with(":=") && !before.ends_with("=>");
    // Bytes, not a slice of the text: the cut may fall inside a multibyte
    // character (`WITΔH`), which a byte comparison simply does not match.
    let bytes = before.as_bytes();
    let word = |w: &str| {
        bytes.len() > w.len()
            && bytes[bytes.len() - w.len()..].eq_ignore_ascii_case(w.as_bytes())
            && !is_identifier_byte(bytes[bytes.len() - w.len() - 1])
    };
    (operator || ["between", "and", "or", "not", "where"].into_iter().any(word))
        && crate::core::sql_scan::contains_ignore_ascii_case(before, b"where")
}

/// Whether `before` ends in `(condition) =`, `<>` or `!=`: a group in
/// parentheses that is a condition (it holds a comparison and is neither a
/// call's arguments nor a subquery), then an equality operator.
fn after_a_compared_condition(before: &str) -> bool {
    let before = before.trim_end();
    let Some(group) = ["<>", "!=", "="].iter().find_map(|op| before.strip_suffix(op)) else {
        return false;
    };
    let group = group.trim_end();
    let bytes = group.as_bytes();
    if bytes.last() != Some(&b')') {
        return false;
    }
    let mut depth = 0usize;
    let mut open = None;
    // Quoted text is passed over: a doubled quote toggles twice.
    let (mut single, mut double) = (false, false);
    for at in (0..bytes.len()).rev() {
        match bytes[at] {
            b'\'' if !double => single = !single,
            b'"' if !single => double = !double,
            _ if single || double => {}
            b')' => depth += 1,
            b'(' => {
                depth -= 1;
                if depth == 0 {
                    open = Some(at);
                    break;
                }
            }
            _ => {}
        }
    }
    let Some(open) = open else { return false };
    let inside = group[open + 1..group.len() - 1].trim();
    // By bytes, as in `compared_in_a_where`: a str slice could cut a
    // multibyte character.
    let word = |text: &str, w: &str| {
        let t = text.as_bytes();
        t.len() >= w.len()
            && t[t.len() - w.len()..].eq_ignore_ascii_case(w.as_bytes())
            && (t.len() == w.len() || !is_identifier_byte(t[t.len() - w.len() - 1]))
    };
    // What stands before the group: nothing, another parenthesis, or the
    // word a condition follows. An identifier there makes it a call.
    let head = group[..open].trim_end();
    let free = head.is_empty()
        || head.ends_with('(')
        || ["where", "and", "or", "not", "on", "when", "having"].into_iter().any(|w| word(head, w));
    // A comparison outside quotes, so `(a || '=')` stays text.
    let mut quoted = false;
    let compares = inside.bytes().any(|b| {
        if b == b'\'' {
            quoted = !quoted;
        }
        !quoted && matches!(b, b'=' | b'<' | b'>')
    });
    free && !inside.get(..6).is_some_and(|w| w.eq_ignore_ascii_case("select")) && compares
}

/// The text of each parameter `inline_params` writes unquoted because it is
/// untyped text that looks like a number: what the statement's text encoders
/// must store as sent rather than read as a constant written in the
/// statement (`value_codec::written_constant_text`).
pub fn untyped_number_texts(params: &[BoundParam]) -> Vec<String> {
    params
        .iter()
        .filter(|p| p.oid == 0 && p.format == 0)
        .filter_map(|p| std::str::from_utf8(p.value.as_deref()?).ok())
        .filter(|text| is_numeric_literal(text))
        .map(str::to_string)
        .collect()
}

/// The bare type name of a `::type` cast directly after a placeholder ending
/// at `at`, as `inline_params` reads one before consuming it.
fn placeholder_cast(bytes: &[u8], at: usize) -> Option<&str> {
    if bytes.get(at) != Some(&b':') || bytes.get(at + 1) != Some(&b':') {
        return None;
    }
    let mut k = at + 2;
    while k < bytes.len() && (bytes[k] as char).is_whitespace() {
        k += 1;
    }
    if let Some((_, canonical)) = multi_word_type(bytes, k) {
        return Some(canonical);
    }
    let start = k;
    while k < bytes.len() && (bytes[k].is_ascii_alphanumeric() || bytes[k] == b'_') {
        k += 1;
    }
    (k > start).then(|| std::str::from_utf8(&bytes[start..k]).ok()).flatten()
}

/// A built-in type PostgreSQL spells in several words, at `at`: where it ends
/// and its one-word name. `$1::timestamp with time zone` was read as
/// `$1::timestamp`, and the rest glued onto the value (`'…' with time zone`,
/// `1.5 precision`), so every such bind failed as invalid input.
fn multi_word_type(bytes: &[u8], at: usize) -> Option<(usize, &'static str)> {
    const SPELLINGS: &[(&[&str], &str)] = &[
        (&["timestamp", "with", "time", "zone"], "timestamptz"),
        (&["timestamp", "without", "time", "zone"], "timestamp"),
        (&["time", "with", "time", "zone"], "timetz"),
        (&["time", "without", "time", "zone"], "time"),
        (&["double", "precision"], "float8"),
        (&["character", "varying"], "varchar"),
        (&["char", "varying"], "varchar"),
        (&["bit", "varying"], "varbit"),
    ];
    'spelling: for (words, canonical) in SPELLINGS {
        let mut k = at;
        for (n, word) in words.iter().enumerate() {
            if n > 0 {
                let gap = k;
                while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                    k += 1;
                }
                if k == gap {
                    continue 'spelling;
                }
            }
            let end = k + word.len();
            if bytes.len() < end || !bytes[k..end].eq_ignore_ascii_case(word.as_bytes()) {
                continue 'spelling;
            }
            k = end;
        }
        // The last word must end there: `timestamp with time zones` is not it.
        if bytes.get(k).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_') {
            continue;
        }
        return Some((k, canonical));
    }
    None
}

/// The bytes that can begin a construct `inline_params` must look inside or
/// step over. Every other byte — including every byte of a multi-byte UTF-8
/// character, all of which are >= 0x80 — is copied as it stands.
static SQL_SPECIAL: [bool; 256] = {
    let mut table = [false; 256];
    table[b'\'' as usize] = true;
    table[b'"' as usize] = true;
    table[b'-' as usize] = true;
    table[b'/' as usize] = true;
    table[b'$' as usize] = true;
    table
};

/// A byte that continues an identifier, so a `$` or a quote right after it
/// belongs to (or follows) a name rather than opening something.
#[inline]
fn is_identifier_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80
}

/// True when the `'` at `quote` opens an escape string: `E'…'` / `e'…'`, with
/// the `E` a word of its own rather than the end of an identifier.
#[inline]
fn is_escape_string_quote(bytes: &[u8], quote: usize) -> bool {
    quote >= 1
        && matches!(bytes[quote - 1], b'E' | b'e')
        && (quote < 2 || !(is_identifier_byte(bytes[quote - 2]) || bytes[quote - 2] == b'$'))
}

/// Index just past the string literal opening at `start` (or the end of the
/// text when it is unterminated). In an escape string a backslash escapes
/// whatever byte follows it.
fn string_literal_end(bytes: &[u8], start: usize, escapes: bool) -> usize {
    let mut i = start + 1;
    loop {
        let found = if escapes {
            memchr::memchr2(b'\'', b'\\', &bytes[i..])
        } else {
            memchr::memchr(b'\'', &bytes[i..])
        };
        let Some(p) = found else {
            return bytes.len();
        };
        i += p;
        if bytes[i] == b'\\' {
            i = (i + 2).min(bytes.len());
            continue;
        }
        // A quote: doubled, it is an escaped quote and the literal goes on.
        if bytes.get(i + 1) == Some(&b'\'') {
            i += 2;
            continue;
        }
        return i + 1;
    }
}

/// Index just past the `quote`-delimited run opening at `start`, where a
/// doubled quote stands for itself.
fn quoted_end(bytes: &[u8], start: usize, quote: u8) -> usize {
    let mut i = start + 1;
    while let Some(p) = memchr::memchr(quote, &bytes[i..]) {
        i += p;
        if bytes.get(i + 1) == Some(&quote) {
            i += 2;
            continue;
        }
        return i + 1;
    }
    bytes.len()
}

/// Index just past the (possibly nested) block comment opening at `start`.
fn block_comment_end(bytes: &[u8], start: usize) -> usize {
    let mut depth = 1usize;
    let mut i = start + 2;
    while i < bytes.len() && depth > 0 {
        if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            depth += 1;
            i += 2;
        } else if bytes[i] == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            depth -= 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    i
}

#[cfg(test)]
#[inline]
fn utf8_len(b: u8) -> usize {
    if b < 0x80 {
        1
    } else if b >> 5 == 0b110 {
        2
    } else if b >> 4 == 0b1110 {
        3
    } else if b >> 3 == 0b11110 {
        4
    } else {
        1
    }
}

/// If a dollar-quoted string opens at `start`, returns the index just past its
/// closing tag. Returns `None` when this `$` is not a dollar quote.
fn dollar_quote_end(bytes: &[u8], start: usize) -> Option<usize> {
    let mut j = start + 1;
    while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
        // A tag cannot begin with a digit; `$1` is a placeholder, not a tag.
        if j == start + 1 && bytes[j].is_ascii_digit() {
            return None;
        }
        j += 1;
    }
    if j >= bytes.len() || bytes[j] != b'$' {
        return None;
    }
    let tag = &bytes[start..=j];
    let mut k = j + 1;
    while k + tag.len() <= bytes.len() {
        if &bytes[k..k + tag.len()] == tag {
            return Some(k + tag.len());
        }
        k += 1;
    }
    // Unterminated: treat the rest of the statement as the body.
    Some(bytes.len())
}

/// What is open around each placeholder of a statement. The text before one is read
/// on from the placeholder before it: read from the start for each, a long
/// `INSERT` took time by the square of its rows.
struct Surroundings<'a> {
    sql: &'a str,
    /// Up to where the text is read.
    read: usize,
    /// The `(` and `[` open there.
    open: Vec<usize>,
    /// Whether the text has a `/` outside its quotes and comments, once asked.
    division: Option<bool>,
}

impl<'a> Surroundings<'a> {
    fn of(sql: &'a str) -> Self {
        Surroundings { sql, read: 0, open: Vec::new(), division: None }
    }

    /// Index just past the quoted text or the comment starting at `i`.
    fn past_unread(bytes: &[u8], i: usize) -> Option<usize> {
        match bytes[i] {
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                Some(crate::core::sql_scan::line_comment_end(bytes, i))
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => Some(block_comment_end(bytes, i)),
            _ => crate::core::sql_scan::skip_quoted(bytes, i),
        }
    }

    /// The brackets open at `at`, which is not before any asked of earlier.
    fn open_at(&mut self, at: usize) -> &[usize] {
        let bytes = self.sql.as_bytes();
        while self.read < at {
            if let Some(end) = Self::past_unread(bytes, self.read) {
                self.read = end.max(self.read + 1);
                continue;
            }
            match bytes[self.read] {
                b'(' | b'[' => self.open.push(self.read),
                b')' | b']' => {
                    self.open.pop();
                }
                _ => {}
            }
            self.read += 1;
        }
        &self.open
    }

    /// The word right before the bracket at `open`.
    fn word_before(sql: &str, open: usize) -> &str {
        let start = sql.as_bytes()[..open].iter().rposition(|b| !(b.is_ascii_alphanumeric() || *b == b'_')).map_or(0, |p| p + 1);
        &sql[start..open]
    }

    /// Whether the `[` at `open` is a subscript's: it comes after a value, not
    /// after `ARRAY` or in the list of another constructor.
    fn subscripts(sql: &str, open: usize) -> bool {
        let before = sql[..open].trim_end();
        let value = before.bytes().next_back().is_some_and(|b| is_identifier_byte(b) || matches!(b, b'"' | b')' | b']'));
        value && !Self::word_before(sql, before.len()).eq_ignore_ascii_case("ARRAY")
    }

    /// The function `at` is an argument of: the innermost parenthesis open
    /// comes right after a name that is no keyword taking a list.
    fn call_around(&mut self, at: usize) -> Option<&'a str> {
        let sql = self.sql;
        let open = self.open_at(at).iter().rev().copied().find(|&p| sql.as_bytes()[p] == b'(')?;
        let name = Self::word_before(sql, open);
        (!name.is_empty()
            && !["VALUES", "IN", "ANY", "ALL", "SOME", "AND", "OR", "NOT", "ON", "WHERE", "AS", "SELECT", "WHEN", "THEN", "ELSE", "ROW", "CAST"]
                .iter()
                .any(|k| name.eq_ignore_ascii_case(k)))
        .then_some(name)
    }

    fn has_a_division(&mut self) -> bool {
        if let Some(known) = self.division {
            return known;
        }
        let bytes = self.sql.as_bytes();
        let mut i = 0usize;
        let mut found = false;
        // Nothing to pass over in a text with no `/` at all.
        while !found && i < bytes.len() && (i > 0 || memchr::memchr(b'/', bytes).is_some()) {
            match Self::past_unread(bytes, i) {
                Some(end) => i = end.max(i + 1),
                None => {
                    found = bytes[i] == b'/';
                    i += 1;
                }
            }
        }
        self.division = Some(found);
        found
    }

    /// Whether the value at `at..end` is part of a larger expression: next to
    /// an arithmetic operator (parentheses aside), a call's argument, or a
    /// `CASE` branch.
    fn feeds_an_expression(&mut self, at: usize, end: usize) -> bool {
        let open = |c: char| c.is_whitespace() || c == '(';
        let close = |c: char| c.is_whitespace() || c == ')';
        let left = self.sql[..at].trim_end_matches(open);
        left.ends_with(['+', '-', '*', '/', '%', '^'])
            || self.sql[end..].trim_start_matches(close).starts_with(['+', '-', '*', '/', '%', '^'])
            || ends_with_word(left.as_bytes(), "THEN")
            || ends_with_word(left.as_bytes(), "ELSE")
            || self.call_around(at).is_some()
    }

    /// Whether the value at `at..end` is one the engine reads as a constant
    /// written in the statement: a `LIMIT` or an `OFFSET`, a frame's bound, a
    /// subscript, a percentile's fraction, or an argument of `lag` and the
    /// like.
    fn takes_a_constant(&mut self, at: usize, end: usize) -> bool {
        let sql = self.sql;
        let before = sql[..at].trim_end();
        let after = sql[end..].trim_start();
        let next = |w: &str| {
            let a = after.as_bytes();
            a.len() >= w.len() && a[..w.len()].eq_ignore_ascii_case(w.as_bytes()) && a.get(w.len()).is_none_or(|b| !is_identifier_byte(*b))
        };
        let last = |w: &str| ends_with_word(before.as_bytes(), w);
        if last("LIMIT")
            || last("OFFSET")
            || next("PRECEDING")
            || next("FOLLOWING")
            || (last("FIRST") || last("NEXT")) && (next("ROW") || next("ROWS"))
        {
            return true;
        }
        // The whole of an argument, an element or a bound.
        let bound = |t: &str| t.starts_with(':') && !t.starts_with("::");
        if !(before.ends_with(['(', '[', ',']) || before.ends_with(':') && !before.ends_with("::"))
            || !(after.starts_with([')', ']', ',']) || bound(after))
        {
            return false;
        }
        let Some(&inner) = self.open_at(at).last() else { return false };
        let of = |name: Option<&str>, names: &[&str]| name.is_some_and(|n| names.iter().any(|f| n.eq_ignore_ascii_case(f)));
        const PERCENTILES: &[&str] = &["percentile_cont", "percentile_disc"];
        if sql.as_bytes()[inner] == b'[' {
            if Self::subscripts(sql, inner) {
                return true;
            }
            return of(self.call_around(at), PERCENTILES);
        }
        let call = self.call_around(at);
        of(call, PERCENTILES) || of(call, &["lag", "lead", "nth_value", "ntile"])
    }
}

/// Whether `literal` is a float, by its own type or by `cast`.
fn is_float_literal(literal: &str, cast: Option<&str>) -> bool {
    literal.ends_with("::float8") || literal.ends_with("::real") || cast.and_then(float_type).is_some()
}

/// A float's literal as the bare number a constant is read from, whole when
/// it is. `None` for a NULL, and for a value that has no digits.
fn float_constant(literal: &str) -> Option<String> {
    let bare = literal.strip_suffix("::float8").or_else(|| literal.strip_suffix("::real")).unwrap_or(literal);
    let text = crate::core::value_codec::unquote_sql(bare).trim().to_string();
    let v = crate::core::value_codec::parse_float8(&text).filter(|v| v.is_finite())?;
    if v.fract() == 0.0 && v.abs() < 1e15 {
        return Some((v as i64).to_string());
    }
    is_numeric_literal(&text).then_some(text)
}

/// The function whose argument follows `before`, read back from its end: a
/// statement of many rows is not read whole for each of its values.
pub(crate) fn call_around(before: &str) -> Option<&str> {
    let (mut closed, mut quote) = (0usize, None);
    for (at, b) in before.bytes().enumerate().rev() {
        match b {
            _ if quote.is_some() => quote = quote.filter(|q| *q != b),
            b'\'' | b'"' => quote = Some(b),
            b')' => closed += 1,
            b'(' if closed > 0 => closed -= 1,
            b'(' => return called_at(before, at),
            _ => {}
        }
    }
    None
}

/// The name before the parenthesis at `at`, unless it is a keyword's.
fn called_at(before: &str, at: usize) -> Option<&str> {
    let bytes = before.as_bytes();
    let start = bytes[..at].iter().rposition(|b| !(b.is_ascii_alphanumeric() || *b == b'_')).map_or(0, |p| p + 1);
    let name = &before[start..at];
    let called = !name.is_empty()
        && !["VALUES", "IN", "ANY", "ALL", "SOME", "AND", "OR", "NOT", "ON", "WHERE", "AS", "SELECT", "WHEN", "THEN", "ELSE", "ROW", "CAST"]
            .iter()
            .any(|k| name.eq_ignore_ascii_case(k));
    called.then_some(name)
}

/// The engine's name for a floating-point type, `None` for any other.
fn float_type(cast: &str) -> Option<&'static str> {
    let is = |n: &&str| cast.eq_ignore_ascii_case(n);
    if ["float8", "float", "double precision"].iter().any(is) {
        Some("float8")
    } else if ["float4", "real"].iter().any(is) {
        Some("real")
    } else {
        None
    }
}

/// Whether `text` is digits only, after an optional sign.
fn is_whole_number(text: &str) -> bool {
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

/// Renders one bound parameter as a SQL literal.
pub fn param_to_literal(p: &BoundParam) -> Result<String, String> {
    let Some(raw) = p.value.as_deref() else {
        return Ok("NULL".to_string());
    };

    if p.format == 0 {
        let text = std::str::from_utf8(raw)
            .map_err(|_| "text parameter is not valid UTF-8".to_string())?;
        return Ok(text_param_literal(p.oid, text));
    }

    binary_param_literal(p.oid, raw)
}

/// [`param_to_literal`], appended to `out` — the form `inline_params` uses, so
/// the common text and string parameters are quoted straight into the
/// statement rather than into a `String` of their own first.
/// One bound value as `inline_params` writes it into the statement text where
/// a column gives the type: what a learned statement is run with. A MySQL or
/// SQL Server client's float is the bare number there.
pub fn param_literal(p: &BoundParam) -> Result<String, String> {
    let mut out = String::new();
    push_param_literal(&mut out, p)?;
    if crate::core::statement_clock::front_end()
        && let Some(number) = float_as_its_number(&out)
    {
        return Ok(number.to_string());
    }
    Ok(out)
}

/// PostgreSQL 17's built-in type names (`pg_type` in `pg_catalog`, no array
/// or `pg_` type) and the SQL spellings of them, sorted: the casts on a
/// placeholder that are consumed. Any other name — a domain's, an enum
/// type's — is a cast the statement's rewrite still has to see.
const BUILTIN_TYPE_NAMES: &[&str] = &[
    "aclitem", "any", "anyarray", "anycompatible", "anycompatiblearray", "anycompatiblemultirange",
    "anycompatiblenonarray", "anycompatiblerange", "anyelement", "anyenum", "anymultirange", "anynonarray",
    "anyrange", "bigint", "bit", "bool", "boolean", "box", "bpchar", "bytea", "char", "character", "cid", "cidr",
    "circle", "citext", "cstring", "date", "datemultirange", "daterange", "dec", "decimal", "double",
    "event_trigger", "fdw_handler", "float", "float4", "float8", "gtsvector", "index_am_handler", "inet", "int",
    "int2", "int2vector", "int4", "int4multirange", "int4range", "int8", "int8multirange", "int8range", "integer",
    "internal", "interval", "json", "jsonb", "jsonpath", "language_handler", "line", "lseg", "macaddr",
    "macaddr8", "money", "name", "nchar", "numeric", "nummultirange", "numrange", "oid", "oidvector", "path",
    "point", "polygon", "real", "record", "refcursor", "regclass", "regcollation", "regconfig", "regdictionary",
    "regnamespace", "regoper", "regoperator", "regproc", "regprocedure", "regrole", "regtype", "smallint",
    "table_am_handler", "text", "tid", "time", "timestamp", "timestamptz", "timetz", "trigger", "tsm_handler",
    "tsmultirange", "tsquery", "tsrange", "tstzmultirange", "tstzrange", "tsvector", "txid_snapshot", "unknown",
    "uuid", "varbit", "varchar", "void", "xid", "xid8", "xml"
];

/// Whether `name` (any case) is a built-in type ([`BUILTIN_TYPE_NAMES`]).
fn is_builtin_type_name(name: &str) -> bool {
    BUILTIN_TYPE_NAMES.binary_search(&name.to_ascii_lowercase().as_str()).is_ok()
}

/// Whether a cast to the type `name` looks up what its value names. The value
/// alone, `attrelid = 't'` for `attrelid = $1::regclass`, is no oid.
fn names_an_object(name: &str) -> bool {
    ["regclass", "regtype", "regproc", "regprocedure", "regnamespace", "regrole"].iter().any(|ty| name.eq_ignore_ascii_case(ty))
}

fn push_param_literal(out: &mut String, p: &BoundParam) -> Result<(), String> {
    let Some(raw) = p.value.as_deref() else {
        out.push_str("NULL");
        return Ok(());
    };

    if p.format == 0 {
        let text = std::str::from_utf8(raw)
            .map_err(|_| "text parameter is not valid UTF-8".to_string())?;
        push_text_param_literal(out, p.oid, text);
        return Ok(());
    }

    match p.oid {
        OID_TEXT | OID_VARCHAR | OID_BPCHAR | OID_NAME | OID_CHAR => {
            let s = std::str::from_utf8(raw)
                .map_err(|_| "binary text parameter is not valid UTF-8".to_string())?;
            push_quoted_literal(out, s);
            Ok(())
        }
        _ => {
            out.push_str(&binary_param_literal(p.oid, raw)?);
            Ok(())
        }
    }
}

/// Text-format parameters arrive already in their SQL rendering; only quoting
/// needs deciding, and that follows from the declared type.
pub(crate) fn text_param_literal(oid: i32, text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    push_text_param_literal(&mut out, oid, text);
    out
}

/// [`text_param_literal`], appended to `out`.
fn push_text_param_literal(out: &mut String, oid: i32, text: &str) {
    match oid {
        OID_BOOL => match crate::core::value_codec::parse_bool(text) {
            Some(value) => out.push_str(if value { "1" } else { "0" }),
            // No boolean: its reader refuses it. It was false, silently, and
            // so was `True`.
            None => push_quoted_literal(out, text),
        },
        // A float parameter is a float, as PostgreSQL types it: `'1.5'::float8`
        // (`::real` for a float4). Inlined as a bare number it was read as
        // the column's own type, so `t = $1` with $1 a float8 compared text
        // and answered where PostgreSQL refuses (42883), and an exact column
        // compared the number exactly where PostgreSQL compares its nearest
        // double.
        OID_FLOAT4 | OID_FLOAT8 if crate::core::value_codec::parse_float8(text).is_some() => {
            push_quoted_literal(out, text.trim());
            out.push_str(if oid == OID_FLOAT4 { "::real" } else { "::float8" });
        }
        OID_INT2 | OID_INT4 | OID_INT8 | OID_OID | OID_XID | OID_CID | OID_XID8 | OID_FLOAT4 | OID_FLOAT8 | OID_NUMERIC => {
            // Numeric shapes pass through; anything else is quoted so a
            // malformed value fails as a value rather than as syntax.
            if is_numeric_literal(text) {
                out.push_str(text);
            } else {
                push_quoted_literal(out, text);
            }
        }
        // A `timestamptz` or `timestamp` sent as text is read as that type
        // here, where the type is known, and inlined with no zone: what is
        // left means the same instant to whichever column or comparison
        // reads it. Inlined as written, the column decided: a `timestamp`
        // column dropped the `+02` of a `timestamptz` value (PostgreSQL
        // converts it, 08:00 for 10:00+02), and a `timestamptz` column
        // applied the zone of a `timestamp` value (PostgreSQL drops it).
        // Text that is not a timestamp is left to the reader.
        OID_TIMESTAMPTZ | OID_TIMESTAMP => {
            let us = if oid == OID_TIMESTAMPTZ {
                crate::core::value_codec::parse_timestamp_us(text)
            } else {
                crate::core::value_codec::parse_timestamp_local_us(text)
            };
            // A `timestamptz` keeps an explicit `+00` (`zone_free_timestamp_literals`
            // says why): into a text column it is shown as PostgreSQL shows it.
            let rendered = us.map(|us| {
                if oid == OID_TIMESTAMPTZ {
                    // The session's wall clock and its offset: the instant
                    // for a `timestamptz` column, the local time for a
                    // `timestamp` one.
                    crate::core::value_codec::show_timestamptz_us(us)
                } else {
                    crate::core::value_codec::format_timestamp_us(us)
                }
            });
            // A `timestamp`'s own reader: a wall clock read in the session's
            // zone is another number, and the raw text went in, offset and all.
            let read = if oid == OID_TIMESTAMPTZ {
                crate::core::value_codec::parse_timestamp_us
            } else {
                crate::core::value_codec::parse_timestamp_local_us
            };
            match rendered {
                Some(t) if read(&t) == us => push_quoted_literal(out, &t),
                _ => push_quoted_literal(out, text),
            }
        }
        // An unspecified OID (0) is whatever the text looks like: sqlx sends
        // this for untyped placeholders.
        0 if is_numeric_literal(text) => out.push_str(text),
        _ => push_quoted_literal(out, text),
    }
}

fn binary_param_literal(oid: i32, raw: &[u8]) -> Result<String, String> {
    match oid {
        OID_BOOL => Ok(if raw.first().copied().unwrap_or(0) != 0 {
            "1"
        } else {
            "0"
        }
        .to_string()),
        OID_INT2 => Ok(be_i16(raw)?.to_string()),
        OID_INT4 => Ok(be_i32(raw)?.to_string()),
        // They have no sign.
        // (So are a `regclass`, `regtype`, `regproc`, `regprocedure`,
        // `regrole` and `regnamespace`.)
        OID_OID | OID_XID | OID_CID | 2205 | 2206 | 24 | 2202 | 4096 | 4089 => Ok((be_i32(raw)? as u32).to_string()),
        OID_INT8 | OID_XID8 => Ok(be_i64(raw)?.to_string()),
        // Typed, as a text-format one is (`push_text_param_literal`).
        OID_FLOAT4 => Ok(format!(
            "'{}'::real",
            crate::core::value_codec::pg_float4_text(f32::from_bits(be_i32(raw)? as u32))
        )),
        OID_FLOAT8 => Ok(format!(
            "'{}'::float8",
            crate::core::value_codec::pg_float8_text(f64::from_bits(be_i64(raw)? as u64))
        )),
        OID_TEXT | OID_VARCHAR | OID_BPCHAR | OID_NAME | OID_CHAR => {
            let s = std::str::from_utf8(raw)
                .map_err(|_| "binary text parameter is not valid UTF-8".to_string())?;
            Ok(quote_literal(s))
        }
        OID_UUID => {
            if raw.len() != 16 {
                return Err("binary uuid parameter must be 16 bytes".to_string());
            }
            Ok(quote_literal(&format_uuid(raw)))
        }
        // As a text one: with its offset, or a `timestamp`'s bare.
        OID_TIMESTAMP | OID_TIMESTAMPTZ => {
            // Checked: a value near the type's end would wrap to an unrelated
            // instant and be stored as it.
            let us = crate::core::value_codec::timestamp_of_wire(be_i64(raw)?).ok_or("timestamp out of range")?;
            // (A bare one under UTC, where both readings are the same.)
            let zoned = oid == OID_TIMESTAMPTZ && !crate::core::session_zone::current().is_utc();
            Ok(quote_literal(&if zoned { crate::core::value_codec::show_timestamptz_us(us) } else { format_timestamp_us(us) }))
        }
        OID_DATE => {
            // Days since 2000-01-01.
            let us = crate::core::date_input::day_start_us(be_i32(raw)?);
            Ok(quote_literal(&format_timestamp_us(us)))
        }
        OID_TIME => {
            // Microseconds since midnight.
            let us = be_i64(raw)?;
            Ok(quote_literal(&format_time_us(us)))
        }
        OID_NUMERIC => Ok(decode_numeric(raw)?),
        // A `jsonb` parameter's binary form is a one-byte format version
        // followed by the document text; `json` is the text alone. The
        // outbound side already knew this — a document was rendered back to
        // the client this way — but the inbound side did not, so binding a
        // document as a parameter was refused outright with "unsupported
        // binary parameter type OID 3802", which is what every ORM sends for
        // a JSON column.
        OID_JSONB | OID_JSON => {
            let text = if oid == OID_JSONB {
                let (version, rest) = raw
                    .split_first()
                    .ok_or_else(|| "binary jsonb parameter is empty".to_string())?;
                if *version != 1 {
                    return Err(format!(
                        "unsupported jsonb binary format version {}",
                        version
                    ));
                }
                rest
            } else {
                raw
            };
            let s = std::str::from_utf8(text)
                .map_err(|_| "binary json parameter is not valid UTF-8".to_string())?;
            Ok(quote_literal(s))
        }
        OID_BYTEA => {
            // The shared nibble table rather than a `format!` per byte, which
            // allocated a String for every byte of the value.
            let mut s = Vec::with_capacity(raw.len() * 2 + 4);
            s.push(b'\'');
            crate::core::value_codec::format_bytea_into(raw, &mut s);
            s.push(b'\'');
            Ok(String::from_utf8(s).expect("a quote, \\x and hex digits are ASCII"))
        }
        // The types stored in PostgreSQL's own wire layout
        // (`pg_types`): a binary parameter *is* the stored form, so it is
        // rendered by the same formatter the result path uses, and the
        // literal then parses back to exactly those bytes — one codec, so the
        // binary and text binds of a value cannot store different bytes.
        OID_TIMETZ | OID_INTERVAL | OID_MACADDR | OID_MACADDR8 | OID_BIT | OID_VARBIT
        | OID_POINT | OID_LSEG | OID_PATH | OID_BOX | OID_POLYGON | OID_LINE | OID_CIRCLE
        | OID_INT4RANGE | OID_INT8RANGE | OID_NUMRANGE | OID_TSRANGE | OID_TSTZRANGE
        | OID_DATERANGE | OID_VECTOR | OID_HALFVEC | OID_SPARSEVEC | OID_TSVECTOR => {
            let text = wire_type_text(oid, raw)
                .ok_or_else(|| format!("binary parameter of type OID {} is malformed", oid))?;
            Ok(quote_literal(&text))
        }
        // `inet` / `cidr`: family (2 = IPv4, 3 = IPv6), prefix bits, the
        // is-cidr flag, the address length, then the address.
        OID_INET | OID_CIDR => {
            let text = inet_text(oid, raw)
                .ok_or_else(|| "binary inet parameter is malformed".to_string())?;
            Ok(quote_literal(&text))
        }
        // `money`: an `int8` count of cents (the scale `lc_monetary` gives
        // every locale this engine runs in), rendered as an exact amount.
        OID_MONEY => {
            let cents = be_i64(raw)?;
            let sign = if cents < 0 { "-" } else { "" };
            let magnitude = cents.unsigned_abs();
            Ok(format!("{}{}.{:02}", sign, magnitude / 100, magnitude % 100))
        }
        _ => match array_element_oid(oid) {
            Some(element) => binary_array_literal(element, raw),
            None => Err(format!("unsupported binary parameter type OID {}", oid)),
        },
    }
}

/// The text form of a value of one of the wire-layout types, from its binary
/// form — which is also its stored form.
fn wire_type_text(oid: i32, raw: &[u8]) -> Option<String> {
    use crate::core::pg_types as pg;
    let exact = |len: usize| (raw.len() == len).then_some(());
    match oid {
        OID_TIMETZ => {
            exact(pg::TIMETZ_LEN)?;
            pg::format_timetz(raw)
        }
        OID_INTERVAL => {
            exact(pg::INTERVAL_LEN)?;
            pg::format_interval(raw)
        }
        OID_MACADDR => {
            exact(pg::MACADDR_LEN)?;
            Some(pg::format_macaddr(raw))
        }
        OID_MACADDR8 => {
            exact(pg::MACADDR8_LEN)?;
            Some(pg::format_macaddr(raw))
        }
        OID_BIT | OID_VARBIT => pg::format_bit_string(raw),
        OID_POINT => {
            exact(pg::POINT_LEN)?;
            pg::format_point(raw)
        }
        OID_LSEG => {
            exact(pg::LSEG_LEN)?;
            pg::format_lseg(raw)
        }
        OID_BOX => {
            exact(pg::LSEG_LEN)?;
            pg::format_box(raw)
        }
        OID_LINE => {
            exact(pg::LINE_LEN)?;
            pg::format_line(raw)
        }
        OID_CIRCLE => {
            exact(24)?;
            pg::format_circle(raw)
        }
        OID_PATH => pg::format_path(raw),
        OID_VECTOR => crate::core::vector::format_stored(raw),
        OID_HALFVEC => crate::core::vector::half_from_wire(raw).and_then(|stored| crate::core::vector::format_stored(&stored)),
        OID_SPARSEVEC => crate::core::vector::sparse_from_wire(raw).and_then(|stored| crate::core::vector::format_stored(&stored)),
        OID_TSVECTOR => crate::core::text_search::tsvector_from_wire(raw),
        OID_POLYGON => pg::format_polygon(raw),
        OID_INT4RANGE => pg::format_range(&DbType::INT4RANGE, raw),
        OID_INT8RANGE => pg::format_range(&DbType::INT8RANGE, raw),
        OID_NUMRANGE => pg::format_range(&DbType::NUMRANGE, raw),
        OID_TSRANGE => pg::format_range(&DbType::TSRANGE, raw),
        OID_TSTZRANGE => pg::format_range(&DbType::TSTZRANGE, raw),
        OID_DATERANGE => pg::format_range(&DbType::DATERANGE, raw),
        _ => None,
    }
}

/// `inet` / `cidr` binary to `addr[/bits]`. A host address (all bits) is
/// written without its prefix for `inet`, as PostgreSQL prints it; `cidr`
/// always carries one.
fn inet_text(oid: i32, raw: &[u8]) -> Option<String> {
    let (&family, rest) = raw.split_first()?;
    let (&bits, rest) = rest.split_first()?;
    let (_is_cidr, rest) = rest.split_first()?;
    let (&len, addr) = rest.split_first()?;
    if addr.len() != len as usize {
        return None;
    }
    let (ip, max): (std::net::IpAddr, u8) = match (family, len) {
        (2, 4) => (std::net::Ipv4Addr::from(<[u8; 4]>::try_from(addr).ok()?).into(), 32),
        (3, 16) => (std::net::Ipv6Addr::from(<[u8; 16]>::try_from(addr).ok()?).into(), 128),
        _ => return None,
    };
    if bits > max {
        return None;
    }
    Some(if bits == max && oid == OID_INET {
        ip.to_string()
    } else {
        format!("{}/{}", ip, bits)
    })
}

/// The element type of an array OID, or `None` if this is not an array.
///
/// Listed rather than derived: PostgreSQL's array OIDs bear no arithmetic
/// relation to their element's, and guessing one would decode a value as
/// something it is not.
pub(crate) fn array_element_oid(oid: i32) -> Option<i32> {
    Some(match oid {
        1000 => OID_BOOL,
        1005 => OID_INT2,
        1007 => OID_INT4,
        1016 => OID_INT8,
        1009 => OID_TEXT,
        1015 => OID_VARCHAR,
        1014 => OID_BPCHAR,
        1021 => OID_FLOAT4,
        1022 => OID_FLOAT8,
        1231 => OID_NUMERIC,
        1115 => OID_TIMESTAMP,
        1185 => OID_TIMESTAMPTZ,
        1182 => OID_DATE,
        1183 => OID_TIME,
        2951 => OID_UUID,
        1001 => OID_BYTEA,
        1002 => OID_CHAR,
        1003 => OID_NAME,
        1028 => OID_OID,
        1011 => OID_XID,
        1012 => OID_CID,
        271 => OID_XID8,
        199 => OID_JSON,
        3807 => OID_JSONB,
        1041 => OID_INET,
        651 => OID_CIDR,
        1040 => OID_MACADDR,
        775 => OID_MACADDR8,
        791 => OID_MONEY,
        1187 => OID_INTERVAL,
        1270 => OID_TIMETZ,
        1561 => OID_BIT,
        1563 => OID_VARBIT,
        1017 => OID_POINT,
        1018 => OID_LSEG,
        1019 => OID_PATH,
        1020 => OID_BOX,
        1027 => OID_POLYGON,
        629 => OID_LINE,
        719 => OID_CIRCLE,
        3905 => OID_INT4RANGE,
        3927 => OID_INT8RANGE,
        3907 => OID_NUMRANGE,
        3909 => OID_TSRANGE,
        3911 => OID_TSTZRANGE,
        3913 => OID_DATERANGE,
        _ => return None,
    })
}

/// Renders a binary array parameter as this engine's array literal.
///
/// PostgreSQL's binary array is a header — dimension count, a null flag, the
/// element OID, then a length and lower bound per dimension — followed by each
/// element as a four-byte length (-1 for NULL) and that many bytes. Each
/// element is decoded by the same code that decodes it on its own, so an array
/// of a type gains nothing to go wrong that the type itself does not have.
///
/// Undecoded, a bound `uuid[]` reached the client as "unsupported binary
/// parameter type OID 2951" and the statement simply did not run.
fn binary_array_literal(element_oid: i32, raw: &[u8]) -> Result<String, String> {
    if raw.len() < 12 {
        return Err("binary array parameter is too short to hold its header".to_string());
    }
    let dimensions = i32::from_be_bytes(raw[0..4].try_into().expect("4 bytes"));
    if dimensions == 0 {
        return Ok("'{}'".to_string());
    }
    if !(1..=6).contains(&dimensions) {
        return Err(format!("binary array parameter has {dimensions} dimensions; an array has at most six"));
    }

    // The header's element OID is authoritative; the array OID only told us
    // what to expect.
    let stated = i32::from_be_bytes(raw[8..12].try_into().expect("4 bytes"));
    let element_oid = if stated != 0 { stated } else { element_oid };

    let mut at = 12;
    // Each dimension's length, and where it starts.
    let mut lengths: Vec<usize> = Vec::with_capacity(dimensions as usize);
    let mut bounds = String::new();
    let mut from_one = true;
    for _ in 0..dimensions {
        if raw.len() < at + 8 {
            return Err("binary array parameter is missing its dimension".to_string());
        }
        let length = i32::from_be_bytes(raw[at..at + 4].try_into().expect("4 bytes")).max(0);
        let lower = i32::from_be_bytes(raw[at + 4..at + 8].try_into().expect("4 bytes"));
        at += 8;
        lengths.push(length as usize);
        bounds.push_str(&format!("[{lower}:{}]", i64::from(lower) + i64::from(length) - 1));
        from_one &= lower == 1;
    }
    let count = lengths.iter().try_fold(1usize, |all, n| all.checked_mul(*n)).unwrap_or(usize::MAX);
    if count == 0 {
        return Ok("'{}'".to_string());
    }

    // Every element takes at least its 4-byte length, so the bytes left bound
    // the count: a claimed 2^31 elements must not size the reservation.
    if count > (raw.len() - at) / 4 {
        return Err("binary array parameter ends inside an element".to_string());
    }
    let mut parts: Vec<String> = Vec::with_capacity(count);
    for _ in 0..count {
        if raw.len() < at + 4 {
            return Err("binary array parameter ends inside an element".to_string());
        }
        let len = i32::from_be_bytes(raw[at..at + 4].try_into().expect("4 bytes"));
        at += 4;
        if len < 0 {
            parts.push("NULL".to_string());
            continue;
        }
        let len = len as usize;
        if raw.len() < at + len {
            return Err("binary array parameter ends inside an element".to_string());
        }
        let decoded = binary_param_literal(element_oid, &raw[at..at + len])?;
        at += len;
        // A float is rendered typed (`'1.5'::float8`), which is for a value
        // standing alone: inside an array literal the cast would be part of
        // the element's text, and `'0'::float8` is not a number.
        let decoded = match element_oid {
            OID_FLOAT4 => decoded.strip_suffix("::real").map(str::to_string).unwrap_or(decoded),
            OID_FLOAT8 => decoded.strip_suffix("::float8").map(str::to_string).unwrap_or(decoded),
            _ => decoded,
        };

        // The element decoders return SQL literals; an array literal quotes its
        // own elements, so the outer quoting is unwound first.
        let bare = unquote_sql_literal(&decoded);
        let mut quoted = String::with_capacity(bare.len() + 2);
        quoted.push('"');
        for c in bare.chars() {
            if c == '"' || c == '\\' {
                quoted.push('\\');
            }
            quoted.push(c);
        }
        quoted.push('"');
        parts.push(quoted);
    }

    // Each dimension's elements in braces, the innermost first.
    for length in lengths[1..].iter().rev() {
        parts = parts.chunks(*length).map(|row| format!("{{{}}}", row.join(","))).collect();
    }
    let shown = if from_one { String::new() } else { format!("{bounds}=") };
    Ok(quote_literal(&format!("{shown}{{{}}}", parts.join(","))))
}

/// Strips one layer of SQL quoting, collapsing doubled quotes.
fn unquote_sql_literal(text: &str) -> String {
    let trimmed = text.trim();
    if trimmed.len() >= 2 && trimmed.starts_with('\'') && trimmed.ends_with('\'') {
        return trimmed[1..trimmed.len() - 1].replace("''", "'");
    }
    trimmed.to_string()
}

pub(crate) fn is_numeric_literal(text: &str) -> bool {
    let t = text.trim();
    if t.is_empty() {
        return false;
    }
    let body = t.strip_prefix(['-', '+']).unwrap_or(t);
    if body.is_empty() {
        return false;
    }
    let mut seen_digit = false;
    let mut seen_dot = false;
    let mut seen_exp = false;
    let mut prev_exp = false;
    for c in body.chars() {
        match c {
            '0'..='9' => {
                seen_digit = true;
                prev_exp = false;
            }
            '.' if !seen_dot && !seen_exp => {
                seen_dot = true;
                prev_exp = false;
            }
            'e' | 'E' if seen_digit && !seen_exp => {
                seen_exp = true;
                prev_exp = true;
            }
            '-' | '+' if prev_exp => prev_exp = false,
            _ => return false,
        }
    }
    seen_digit
}

/// Single-quotes a value, doubling any quote it contains.
pub fn quote_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    push_quoted_literal(&mut out, s);
    out
}

/// [`quote_literal`], appended to `out`: the text between quotes is copied in
/// runs found with `memchr` rather than a character at a time.
pub fn push_quoted_literal(out: &mut String, s: &str) {
    out.reserve(s.len() + 2);
    out.push('\'');
    let mut start = 0usize;
    for at in memchr::memchr_iter(b'\'', s.as_bytes()) {
        // `at` is an ASCII quote, so both slices end on character boundaries.
        out.push_str(&s[start..=at]);
        out.push('\'');
        start = at + 1;
    }
    out.push_str(&s[start..]);
    out.push('\'');
}

fn be_i16(raw: &[u8]) -> Result<i16, String> {
    if raw.len() != 2 {
        return Err("binary int2 parameter must be 2 bytes".to_string());
    }
    Ok(i16::from_be_bytes([raw[0], raw[1]]))
}

fn be_i32(raw: &[u8]) -> Result<i32, String> {
    if raw.len() != 4 {
        return Err("binary int4 parameter must be 4 bytes".to_string());
    }
    Ok(i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]))
}

fn be_i64(raw: &[u8]) -> Result<i64, String> {
    if raw.len() != 8 {
        return Err("binary int8 parameter must be 8 bytes".to_string());
    }
    let mut b = [0u8; 8];
    b.copy_from_slice(raw);
    Ok(i64::from_be_bytes(b))
}

/// Renders the canonical 8-4-4-4-12 form of a 16-byte UUID.
pub fn format_uuid(raw: &[u8]) -> String {
    debug_assert_eq!(raw.len(), 16);
    let mut s = String::with_capacity(36);
    for (i, b) in raw.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            s.push('-');
        }
        s.push(char::from_digit((b >> 4) as u32, 16).unwrap());
        s.push(char::from_digit((b & 0x0f) as u32, 16).unwrap());
    }
    s
}

/// Parses a UUID's text form into 16 bytes: `value_codec::parse_uuid`, so a
/// bound parameter and a literal accept the same spellings (braces included).
pub fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    crate::core::value_codec::parse_uuid(text)
}

/// Postgres binary `numeric`: i16 digit count, i16 weight, i16 sign,
/// i16 display scale, then base-10000 digits most-significant first.
fn decode_numeric(raw: &[u8]) -> Result<String, String> {
    if raw.len() < 8 {
        return Err("binary numeric parameter is too short".to_string());
    }
    let ndigits = i16::from_be_bytes([raw[0], raw[1]]);
    let weight = i16::from_be_bytes([raw[2], raw[3]]) as i32;
    let sign = u16::from_be_bytes([raw[4], raw[5]]);
    let dscale = i16::from_be_bytes([raw[6], raw[7]]);
    // Negative counts would become huge unsigned ones: the digit loop and
    // the scale padding below run that many times. PostgreSQL's own display
    // scale ends at 16383.
    if ndigits < 0 || !(0..=16383).contains(&dscale) {
        return Err("binary numeric parameter has an invalid digit count or scale".to_string());
    }
    let (ndigits, dscale) = (ndigits as usize, dscale as usize);

    if sign == 0xC000 {
        return Ok("'NaN'".to_string());
    }
    if raw.len() < 8 + ndigits * 2 {
        return Err("binary numeric parameter is truncated".to_string());
    }
    let digits: Vec<u16> = (0..ndigits)
        .map(|i| u16::from_be_bytes([raw[8 + i * 2], raw[9 + i * 2]]))
        .collect();

    // Integer part: base-10000 groups at weights >= 0.
    let mut int_part = String::new();
    for w in 0..=weight.max(-1) {
        if w > weight {
            break;
        }
        let d = digits.get(w as usize).copied().unwrap_or(0);
        if int_part.is_empty() {
            int_part.push_str(&d.to_string());
        } else {
            int_part.push_str(&format!("{:04}", d));
        }
    }
    if int_part.is_empty() {
        int_part.push('0');
    }

    // Fractional part: groups after the point, padded out to the display scale.
    let mut frac = String::new();
    let mut w = weight + 1;
    while frac.len() < dscale {
        let d = if w < 0 {
            0
        } else {
            digits.get(w as usize).copied().unwrap_or(0)
        };
        frac.push_str(&format!("{:04}", d));
        w += 1;
    }
    frac.truncate(dscale);

    let mut out = String::new();
    if sign == 0x4000 {
        out.push('-');
    }
    out.push_str(&int_part);
    if !frac.is_empty() {
        out.push('.');
        out.push_str(&frac);
    }
    Ok(out)
}

/// Renders microseconds-since-Unix-epoch as `YYYY-MM-DD HH:MM:SS[.ffffff]`.
pub fn format_timestamp_us(us: i64) -> String {
    crate::core::value_codec::format_timestamp_us(us)
}

fn format_time_us(us: i64) -> String {
    let secs = us.div_euclid(1_000_000);
    let frac = us.rem_euclid(1_000_000);
    let base = format!(
        "{:02}:{:02}:{:02}",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    );
    if frac == 0 {
        base
    } else {
        format!("{}.{:06}", base, frac)
            .trim_end_matches('0')
            .to_string()
    }
}

/// Howard Hinnant's `civil_from_days`: days since 1970-01-01 to (y, m, d),
/// proleptic Gregorian, valid across the whole i64 range we care about.
pub fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Inverse of [`civil_from_days`].
pub fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let mp = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * mp + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

#[cfg(test)]
mod tests {
    /// A binary NUMERIC's counts are the client's: a negative display scale
    /// padded the fraction without end (the server's memory with it), and a
    /// negative digit count passed the length check by wrapping.
    #[test]
    fn a_binary_numeric_with_a_negative_count_or_scale_is_refused() {
        // ndigits 0, weight 0, sign 0, dscale -1.
        assert!(super::decode_numeric(&[0, 0, 0, 0, 0, 0, 0xFF, 0xFF]).is_err());
        // ndigits -1.
        assert!(super::decode_numeric(&[0xFF, 0xFF, 0, 0, 0, 0, 0, 0]).is_err());
        // dscale past PostgreSQL's own limit.
        assert!(super::decode_numeric(&[0, 0, 0, 0, 0, 0, 0x7F, 0xFF]).is_err());
        // 1.5: one digit group 1, one group 5000, scale 1.
        assert!(super::decode_numeric(&[0, 2, 0, 0, 0, 0, 0, 1, 0, 1, 0x13, 0x88]).is_ok_and(|v| v.contains("1.5")));
    }

    /// The word tests before a bound value compare bytes: a text ending in
    /// a multibyte character, cut anywhere, is answered and never panics
    /// (a `str` slice inside `Δ` or `😀` panicked the connection's handler).
    #[test]
    fn the_word_checks_take_text_ending_in_a_multibyte_character() {
        for tail in ["Δ", "😀", "ЩЕ", "AΔ", "A😀NY", "WHERE b >Δ", "WHERE (a = 1) =😀"] {
            for prefix in ["", "W", "WH", "WHE", "SELECT * FROM t WHERE b > ", "SELECT * FROM t WHERE (a = 1) ="] {
                let text = format!("{prefix}{tail}");
                let _ = super::compared_in_a_where(&text);
                let _ = super::after_a_compared_condition(&text);
                let _ = super::after_a_compared_condition(&format!("WHERE ({text}) ="));
            }
        }
        assert!(super::compared_in_a_where("SELECT * FROM t WHERE b >"));
        assert!(!super::compared_in_a_where("SELECT * FROM t WHERE b Δ"));
    }

    use super::*;

    /// The same in a session of another zone: a `timestamp`'s offset is
    /// dropped, where the raw text went in and was applied by the reader.
    #[tokio::test]
    async fn a_timestamp_text_parameter_drops_its_offset_in_any_zone() {
        use crate::core::session_zone;
        session_zone::connection(async {
            session_zone::set_session(session_zone::parse("Europe/Sofia").unwrap().0);
            let zoned = "2026-07-01 23:00+00";
            assert_eq!(param_to_literal(&text(OID_TIMESTAMP, zoned)).unwrap(), "'2026-07-01 23:00:00'");
            assert_eq!(param_to_literal(&text(OID_TIMESTAMPTZ, zoned)).unwrap(), "'2026-07-02 02:00:00+03'");
        })
        .await;
    }

    /// A `timestamptz` value sent as text goes in as its UTC time and a
    /// `timestamp` one as its wall-clock time, neither with a zone left for
    /// the column to read its own way; `$n::timestamptz` on an untyped value
    /// says the same.
    #[test]
    fn a_timestamp_text_parameter_is_read_at_its_declared_type() {
        let zoned = "2024-01-01 10:00:00+02";
        assert_eq!(param_to_literal(&text(OID_TIMESTAMPTZ, zoned)).unwrap(), "'2024-01-01 08:00:00+00'");
        assert_eq!(param_to_literal(&text(OID_TIMESTAMP, zoned)).unwrap(), "'2024-01-01 10:00:00'");
        assert_eq!(param_to_literal(&text(OID_TIMESTAMPTZ, "infinity")).unwrap(), "'infinity'");
        assert_eq!(
            inline_params("SELECT $1::timestamptz, $2::timestamp, $3::text", &[text(0, zoned), text(0, zoned), text(0, zoned)])
                .unwrap(),
            "SELECT '2024-01-01 08:00:00+00'::timestamptz, '2024-01-01 10:00:00'::timestamp, '2024-01-01 10:00:00+02'::text"
        );
    }

    /// A timestamp off midnight that a `WHERE` compares keeps its type, by
    /// its cast or the client's; at midnight, and anywhere else, it is bare.
    #[test]
    fn a_boolean_compared_with_a_condition_is_the_keyword() {
        let b = |v: &str| BoundParam { oid: OID_BOOL, format: 0, value: Some(v.as_bytes().to_vec()) };
        let u = |v: &str| BoundParam { oid: 0, format: 0, value: Some(v.as_bytes().to_vec()) };
        for (sql, param, expected) in [
            ("SELECT id FROM t WHERE (n > 1) <> $1", b("t"), "SELECT id FROM t WHERE (n > 1) <> true"),
            ("SELECT id FROM t WHERE (n > 1) = $1", b("f"), "SELECT id FROM t WHERE (n > 1) = false"),
            ("SELECT id FROM t WHERE x = 2 AND (n > 1 OR m < 3) != $1", b("t"), "SELECT id FROM t WHERE x = 2 AND (n > 1 OR m < 3) != true"),
            ("SELECT id FROM t WHERE (n > 1) = $1::boolean", u("true"), "SELECT id FROM t WHERE (n > 1) = true"),
            ("SELECT id FROM t WHERE (n > 1) = $1", u("false"), "SELECT id FROM t WHERE (n > 1) = false"),
            // A column, a call and a subquery compare with the value as before.
            ("SELECT id FROM t WHERE b <> $1", b("t"), "SELECT id FROM t WHERE b <> 1"),
            ("SELECT id FROM t WHERE coalesce(b, n = 1) = $1", b("t"), "SELECT id FROM t WHERE coalesce(b, n = 1) = 1"),
            ("SELECT id FROM t WHERE (SELECT b FROM u WHERE k = 1) = $1", b("t"), "SELECT id FROM t WHERE (SELECT b FROM u WHERE k = 1) = 1"),
            ("SELECT id FROM t WHERE (a || b) = $1", u("true"), "SELECT id FROM t WHERE (a || b) = 'true'"),
            ("SELECT id FROM t WHERE (a || '=') = $1", u("true"), "SELECT id FROM t WHERE (a || '=') = 'true'"),
            ("SELECT id FROM t WHERE n > 0 AND (s < 'c)' OR n = 5) = $1", b("t"), "SELECT id FROM t WHERE n > 0 AND (s < 'c)' OR n = 5) = true"),
            ("UPDATE t SET b = $1 WHERE id = 1", b("t"), "UPDATE t SET b = 1 WHERE id = 1"),
        ] {
            assert_eq!(inline_params(sql, &[param]).unwrap(), expected, "{sql}");
        }
    }

    #[test]
    fn a_compared_timestamp_parameter_keeps_its_type() {
        let noon = "2024-01-02 12:00:00";
        assert_eq!(
            inline_params("SELECT id FROM t WHERE d < $1::timestamp AND e >= $2", &[text(0, noon), text(OID_TIMESTAMPTZ, noon)]).unwrap(),
            "SELECT id FROM t WHERE d < '2024-01-02 12:00:00'::timestamp AND e >= '2024-01-02 12:00:00+00'::timestamptz"
        );
        assert_eq!(
            inline_params("SELECT id FROM t WHERE d BETWEEN $1 AND $2", &[text(OID_TIMESTAMP, noon), text(OID_TIMESTAMP, "2024-01-03 00:00:00")])
                .unwrap(),
            "SELECT id FROM t WHERE d BETWEEN '2024-01-02 12:00:00'::timestamp AND '2024-01-03 00:00:00'"
        );
        assert_eq!(
            inline_params("UPDATE t SET ts = $1::timestamp, u = $2 WHERE id = $3", &[text(0, noon), text(OID_TIMESTAMP, noon), text(0, "5")]).unwrap(),
            "UPDATE t SET ts = '2024-01-02 12:00:00', u = '2024-01-02 12:00:00' WHERE id = 5"
        );
        assert_eq!(
            inline_params("INSERT INTO t (ts) VALUES ($1)", &[text(OID_TIMESTAMP, noon)]).unwrap(),
            "INSERT INTO t (ts) VALUES ('2024-01-02 12:00:00')"
        );
        assert_eq!(
            inline_params("SELECT id FROM t WHERE $1::timestamp > d OR NOT $2 <= d", &[text(0, noon), text(OID_TIMESTAMP, noon)]).unwrap(),
            "SELECT id FROM t WHERE '2024-01-02 12:00:00'::timestamp > d OR NOT '2024-01-02 12:00:00'::timestamp <= d"
        );
        assert_eq!(
            inline_params("SELECT id FROM t WHERE d < $1", &[text(0, noon)]).unwrap(),
            "SELECT id FROM t WHERE d < '2024-01-02 12:00:00'"
        );
    }

    /// A cast to a type spelled in several words is read whole: before, only
    /// its first word was, and the rest joined the value (`'…' with time
    /// zone`, `1.5 precision`), so the bind failed as invalid input.
    #[test]
    fn a_multi_word_type_cast_on_a_parameter_is_read_whole() {
        let zoned = "2024-01-01 10:00:00+02";
        assert_eq!(
            inline_params("INSERT INTO t (ts) VALUES ($1::timestamp with time zone)", &[text(0, zoned)]).unwrap(),
            "INSERT INTO t (ts) VALUES ('2024-01-01 08:00:00+00')"
        );
        assert_eq!(
            inline_params("SELECT $1::TIMESTAMP WITHOUT TIME ZONE", &[text(0, zoned)]).unwrap(),
            "SELECT '2024-01-01 10:00:00'::timestamp"
        );
        assert_eq!(inline_params("SELECT $1::double  precision", &[text(0, "1.5")]).unwrap(), "SELECT '1.5'::float8");
        assert_eq!(inline_params("SELECT $1::character varying, $2", &[text(0, "a"), text(0, "b")]).unwrap(), "SELECT 'a'::varchar, 'b'");
        assert_eq!(inline_params("SELECT $1::time with time zone", &[text(0, "10:00:00+02")]).unwrap(), "SELECT '10:00:00+02'::timetz");
        // A modifier after it: the cast stays, whole, as a one-word one does.
        assert_eq!(
            inline_params("SELECT $1::character varying(5)", &[text(0, "abc")]).unwrap(),
            "SELECT 'abc'::character varying(5)"
        );
        // `time` alone, then a column named `with`: not the multi-word type.
        assert_eq!(multi_word_type(b"timestamp with time zones", 0), None);
    }

    #[test]
    fn a_negative_number_under_a_cast_is_cast_whole() {
        assert!(BUILTIN_TYPE_NAMES.windows(2).all(|w| w[0] < w[1]), "sorted");
        assert!(is_builtin_type_name("INT4") && is_builtin_type_name("regclass") && !is_builtin_type_name("posint"));
        let n = |v: &str| text(OID_INT4, v);
        // One to `regclass` and its kin stays: the value is a name to look up.
        let named = |sql: &str, v| inline_params(sql, &[v]).unwrap();
        assert_eq!(
            named("SELECT 1 FROM pg_index WHERE indrelid = $1::regclass", text(0, "public.t")),
            "SELECT 1 FROM pg_index WHERE indrelid = 'public.t'::regclass"
        );
        assert_eq!(named("SELECT 1 FROM pg_type WHERE oid = $1::regtype", text(2206, "int4")), "SELECT 1 FROM pg_type WHERE oid = 'int4'::regtype");
        // The placeholder's own cast is consumed; one left after it takes the
        // whole value, as PostgreSQL casts a bound one.
        assert_eq!(inline_params("SELECT $1::int::posint", &[n("-3")]).unwrap(), "SELECT (-3)::posint");
        assert_eq!(inline_params("SELECT $1::posint", &[n("-3")]).unwrap(), "SELECT (-3)::posint");
        assert_eq!(inline_params("SELECT $1::int, $2", &[n("-3"), n("-4")]).unwrap(), "SELECT (-3)::int, (-4)::int AS \"?column?\"");
        assert_eq!(inline_params("SELECT $1::posint", &[n("3")]).unwrap(), "SELECT 3::posint");
    }

    #[test]
    fn a_negative_number_after_a_minus_is_not_a_comment() {
        let n = |v: &str| text(OID_INT4, v);
        // `--1` would be a comment taking the rest of the statement.
        assert_eq!(inline_params("SELECT x FROM t WHERE a > (-$1)", &[n("-1")]).unwrap(), "SELECT x FROM t WHERE a > (-(-1))");
        assert_eq!(inline_params("SELECT x FROM t WHERE a > 2 - $1", &[n("-1")]).unwrap(), "SELECT x FROM t WHERE a > 2 - -1");
        assert_eq!(inline_params("SELECT x FROM t WHERE a > -$1", &[n("1")]).unwrap(), "SELECT x FROM t WHERE a > -1");
    }

    fn text(oid: i32, s: &str) -> BoundParam {
        BoundParam {
            value: Some(s.as_bytes().to_vec()),
            format: 0,
            oid,
        }
    }
    fn binary(oid: i32, b: Vec<u8>) -> BoundParam {
        BoundParam {
            value: Some(b),
            format: 1,
            oid,
        }
    }
    fn null(oid: i32) -> BoundParam {
        BoundParam {
            value: None,
            format: 1,
            oid,
        }
    }

    #[test]
    fn what_tells_a_function_keeps_its_type() {
        let told = |name: &str| name.eq_ignore_ascii_case("f");
        let one = |sql: &str, p: BoundParam| inline_params_told(sql, &[p], Some(&told)).unwrap();
        assert_eq!(one("SELECT f($1::text, 'q')", text(0, "z")), "SELECT f('z'::text, 'q')");
        assert_eq!(one("SELECT F(1, $1::varchar)", text(OID_TEXT, "a)b")), "SELECT F(1, 'a)b'::varchar)");
        // (The type may be the one the client was told, not one it gave.)
        assert_eq!(one("SELECT f($1)", text(OID_TEXT, "z")), "SELECT f('z')");
        assert_eq!(one("SELECT f($1)", text(0, "z")), "SELECT f('z')");
        assert_eq!(one("SELECT id FROM t WHERE f($1::bigint) = 'x'", text(0, "5")), "SELECT id FROM t WHERE f(5::bigint) = 'x'");
        assert_eq!(one("SELECT g($1::text), f(g($1::text))", text(0, "z")), "SELECT g('z'), f(g('z'))");
        assert_eq!(call_around("SELECT f(g(1), 'a('"), Some("f"));
        assert_eq!(call_around("INSERT INTO t VALUES (f(1), "), None);
    }

    /// A placeholder that is a whole select item takes its parameter's type,
    /// as PostgreSQL types it, and a statement describe is told the same
    /// (protocheck cache seed 22: `$1 AS c1` described text, sent int4).
    #[test]
    fn a_select_item_placeholder_is_its_parameters_type() {
        let one = |sql: &str, p: BoundParam| inline_params(sql, &[p]).unwrap();
        assert_eq!(one("SELECT $1 AS c1, x.id FROM t x", text(OID_INT8, "-6")), "SELECT (-6)::bigint AS c1, x.id FROM t x");
        assert_eq!(one("SELECT DISTINCT a, $1 FROM t", text(OID_INT8, "5")), "SELECT DISTINCT a, 5::bigint AS \"?column?\" FROM t");
        assert_eq!(one("SELECT a, $1, b FROM t", text(OID_INT2, "5")), "SELECT a, 5::smallint AS \"?column?\", b FROM t");
        assert_eq!(one("SELECT $1", text(0, "5")), "SELECT '5'");
        assert_eq!(one("SELECT $1 AS b", text(OID_BOOL, "t")), "SELECT true AS b");
        assert_eq!(one("SELECT $1 AS c", null(OID_INT4)), "SELECT NULL::int AS c");
        assert_eq!(one("SELECT $1 AS c", text(OID_INT4, "7")), "SELECT 7::int AS c");
        assert_eq!(one("SELECT $1::bigint AS c", text(0, "7")), "SELECT 7::bigint AS c");
        assert_eq!(one("SELECT * FROM t WHERE id IN (SELECT $1)", text(OID_INT8, "7")), "SELECT * FROM t WHERE id IN (SELECT 7::bigint AS \"?column?\")");
        // An operand in the list keeps its type as well.
        assert_eq!(one("SELECT f(a, $1) FROM t", text(OID_INT8, "5")), "SELECT f(a, 5::bigint) FROM t");
        // Not select items: the row or the comparison types them.
        assert_eq!(one("SELECT a FROM t WHERE b IN (1, $1)", text(OID_INT8, "5")), "SELECT a FROM t WHERE b IN (1, 5)");
        assert_eq!(one("INSERT INTO t VALUES (1, $1)", text(OID_INT8, "5")), "INSERT INTO t VALUES (1, 5)");
        assert_eq!(one("SELECT a FROM t ORDER BY a, $1", text(OID_INT8, "1")), "SELECT a FROM t ORDER BY a, 1");
        assert_eq!(one("UPDATE t SET a = 1, b = $1", text(OID_INT8, "5")), "UPDATE t SET a = 1, b = 5");
        assert_eq!(one("SELECT a FROM t LIMIT $1", text(OID_INT8, "5")), "SELECT a FROM t LIMIT 5");

        assert_eq!(
            statement_select_items_text("SELECT $1 AS a, b FROM t WHERE c = $2", &[OID_INT8, OID_INT4]).as_deref(),
            Some("SELECT NULL::bigint AS a, b FROM t WHERE c = $2")
        );
        assert_eq!(statement_select_items_text("SELECT a FROM t WHERE c = $1", &[OID_INT8]), None);
        assert_eq!(statement_select_items_text("SELECT $1 AS a", &[0]), None);
        assert_eq!(statement_select_items_text("SELECT $1::bigint AS a", &[0]).as_deref(), Some("SELECT NULL::bigint AS a"));
    }

    #[test]
    fn a_table_made_of_a_parameter_has_its_declared_type() {
        let one = |sql: &str, p: BoundParam| inline_params(sql, &[p]).unwrap();
        assert_eq!(one("CREATE TABLE t AS SELECT $1 AS c", text(OID_VARCHAR, "5")), "CREATE TABLE t AS SELECT '5'::varchar AS c");
        assert_eq!(one("CREATE TABLE t AS SELECT $1 AS c", null(OID_NAME)), "CREATE TABLE t AS SELECT NULL::name AS c");
        assert_eq!(one("SELECT $1 AS c INTO t", text(OID_OID, "5")), "SELECT 5::oid AS c INTO t");
        // A read is described and typed as before.
        assert_eq!(one("SELECT $1 AS c", text(OID_VARCHAR, "5")), "SELECT '5' AS c");
        // A VALUES of a CREATE TABLE is a query's, not an INSERT's.
        assert_eq!(one("CREATE TABLE t AS VALUES ($1)", text(OID_INT8, "5")), "CREATE TABLE t AS VALUES (5::bigint)");
        assert_eq!(one("CREATE TABLE t (c) AS VALUES ($1)", null(OID_DATE)), "CREATE TABLE t (c) AS VALUES (NULL::date)");
    }

    #[test]
    fn a_declared_array_keeps_its_type_outside_comparisons() {
        let p = [text(1007, "{7,NULL}")];
        for (sql, want) in [
            ("SELECT $1", "SELECT '{7,NULL}'::int[] AS \"?column?\""),
            ("SELECT array_length($1, 1)", "SELECT array_length('{7,NULL}'::int[], 1)"),
            ("SELECT * FROM unnest($1) u", "SELECT * FROM unnest('{7,NULL}'::int[]) u"),
            ("SELECT id FROM t WHERE id = ANY($1)", "SELECT id FROM t WHERE id = ANY('{7,NULL}')"),
            ("SELECT id FROM t WHERE a && $1", "SELECT id FROM t WHERE a && '{7,NULL}'"),
            ("SELECT unnest($1::int[])", "SELECT unnest('{7,NULL}'::int[])"),
            ("INSERT INTO t VALUES ($1)", "INSERT INTO t VALUES ('{7,NULL}')"),
            ("UPDATE t SET a = $1", "UPDATE t SET a = '{7,NULL}'"),
        ] {
            assert_eq!(inline_params(sql, &p).unwrap(), want, "{sql}");
        }
    }

    #[test]
    fn a_boolean_that_is_a_condition_is_written_as_the_keyword() {
        let one = |sql: &str| inline_params(sql, &[text(OID_BOOL, "1")]).unwrap();
        assert_eq!(one("SELECT CASE WHEN $1 THEN 1 END"), "SELECT CASE WHEN true THEN 1 END");
        assert_eq!(one("SELECT id FROM t WHERE ($1) AND id = 1"), "SELECT id FROM t WHERE (true) AND id = 1");
        assert_eq!(one("SELECT id FROM t WHERE NOT $1::bool"), "SELECT id FROM t WHERE NOT true");
        assert_eq!(one("SELECT id FROM t WHERE b = $1"), "SELECT id FROM t WHERE b = 1");
        assert_eq!(one("UPDATE t SET b = coalesce($1, b)"), "UPDATE t SET b = coalesce(true::boolean, b)");
    }

    /// A cast parameter that is an operand keeps its type where that decides
    /// the answer or its type, and is a bare literal where a column does.
    #[test]
    fn an_operand_keeps_the_type_it_is_cast_to() {
        let one = |sql: &str, v: &str| inline_params(sql, &[text(0, v)]).unwrap();
        for (sql, v, expected) in [
            ("SELECT coalesce($1::numeric, 0)", "5", "SELECT coalesce(5::numeric, 0)"),
            ("SELECT coalesce($1::int, 0)", "5", "SELECT coalesce(5, 0)"),
            ("SELECT $1::bigint x", "5", "SELECT 5::bigint x"),
            ("SELECT ($1::date)", "2024-01-01", "SELECT ('2024-01-01'::date)"),
            ("SELECT CASE WHEN a THEN $1::bytea END FROM t", "\\x00", "SELECT CASE WHEN a THEN '\\x00'::bytea END FROM t"),
            ("SELECT CASE WHEN a = $1::bigint THEN 1 END FROM t", "5", "SELECT CASE WHEN a = 5 THEN 1 END FROM t"),
            ("SELECT CASE a WHEN $1::bigint THEN 1 END FROM t", "5", "SELECT CASE a WHEN 5 THEN 1 END FROM t"),
            ("VALUES ($1::time)", "01:02:03", "VALUES ('01:02:03'::time)"),
            ("VALUES (1, 2), (3, $1::uuid)", "x", "VALUES (1, 2), (3, 'x'::uuid)"),
            ("SELECT * FROM (VALUES (1), ($1::bigint)) v(x)", "5", "SELECT * FROM (VALUES (1), (5::bigint)) v(x)"),
            ("INSERT INTO t VALUES (1), ($1::date)", "2024-01-01", "INSERT INTO t VALUES (1), ('2024-01-01')"),
            ("INSERT INTO t VALUES ($1::date + 1)", "2024-01-01", "INSERT INTO t VALUES ('2024-01-01'::date + 1)"),
            ("INSERT INTO t VALUES (lower($1::bigint))", "5", "INSERT INTO t VALUES (lower(5))"),
            ("UPDATE t SET d = $1::date + 1", "2024-01-01", "UPDATE t SET d = '2024-01-01'::date + 1"),
            ("UPDATE t SET d = $1::date", "2024-01-01", "UPDATE t SET d = '2024-01-01'"),
            ("SELECT a FROM t WHERE d = $1::date", "2024-01-01", "SELECT a FROM t WHERE d = '2024-01-01'"),
            ("SELECT a FROM t WHERE (a, d) IN ((1, $1::date))", "2024-01-01", "SELECT a FROM t WHERE (a, d) IN ((1, '2024-01-01'))"),
            ("SELECT a FROM t WHERE j @> $1::jsonb", "{}", "SELECT a FROM t WHERE j @> '{}'"),
            ("SELECT a FROM t WHERE ts > now() - $1::interval", "1 day", "SELECT a FROM t WHERE ts > now() - '1 day'::interval"),
            ("SELECT a FROM t WHERE extract(year FROM $1::date) = 1", "2024-01-01", "SELECT a FROM t WHERE extract(year FROM '2024-01-01'::date) = 1"),
            ("SELECT a FROM t WHERE a = coalesce($1::bigint, 1)", "5", "SELECT a FROM t WHERE a = coalesce(5, 1)"),
            ("SELECT a FROM t LIMIT $1::bigint", "5", "SELECT a FROM t LIMIT 5"),
            ("SELECT a % $1::bigint, 1 FROM t GROUP BY 1", "5", "SELECT a % 5::bigint, 1 FROM t GROUP BY 1"),
            ("SELECT 1 FROM t GROUP BY a % $1::bigint", "5", "SELECT 1 FROM t GROUP BY a % 5::bigint"),
            ("SELECT lag(a, $1::bigint) OVER (ORDER BY a) FROM t", "1", "SELECT lag(a, 1) OVER (ORDER BY a) FROM t"),
            ("SELECT sum(a) OVER (ORDER BY a ROWS $1::bigint PRECEDING) FROM t", "1", "SELECT sum(a) OVER (ORDER BY a ROWS 1 PRECEDING) FROM t"),
            ("SELECT $1::jsonb -> 'a'", "{}", "SELECT '{}'::jsonb -> 'a'"),
            ("SELECT j -> $1::int, j -> $1::smallint FROM t", "1", "SELECT j -> 1, j -> 1 FROM t"),
            ("SELECT (ARRAY[1, 2])[$1::bigint]", "1", "SELECT (ARRAY[1, 2])[1]"),
            ("SELECT ARRAY[$1::bigint]", "1", "SELECT ARRAY[1::bigint]"),
            ("SELECT $1::boolean", "t", "SELECT 't'::boolean"),
            ("SELECT -$1::bigint", "-1", "SELECT -(-1)::bigint"),
            ("SELECT $1::date = $1::date", "2024-1-1", "SELECT '2024-1-1'::date = '2024-1-1'::date"),
            ("SELECT $1::interval < '10 days'", "9 days", "SELECT '9 days'::interval < '10 days'"),
            ("SELECT $1::int4range @> $1::int4range", "[1,5)", "SELECT '[1,5)'::int4range @> '[1,5)'::int4range"),
            ("SELECT $1::int = $1::int", "5", "SELECT 5 = 5"),
            ("SELECT a FROM t WHERE j -> $1::text = $1::jsonb", "a", "SELECT a FROM t WHERE j -> 'a' = 'a'"),
            ("SELECT a FROM t WHERE d = $1::date -- a day", "2024-01-01", "SELECT a FROM t WHERE d = '2024-01-01' -- a day"),
            ("SELECT a FROM t WHERE d IN (1, $1::date -- a day\n)", "x", "SELECT a FROM t WHERE d IN (1, 'x' -- a day\n)"),
            ("/* a */ INSERT INTO t VALUES ($1::date)", "2024-01-01", "/* a */ INSERT INTO t VALUES ('2024-01-01')"),
            ("WITH q AS (SELECT 1) INSERT INTO t (d) VALUES ($1::date)", "x", "WITH q AS (SELECT 1) INSERT INTO t (d) VALUES ('x')"),
            ("WITH q AS (SELECT 1) VALUES ($1::date)", "x", "WITH q AS (SELECT 1) VALUES ('x'::date)"),
            ("INSERT INTO t SELECT * FROM (VALUES (1, $1::date), (2, $1::date)) v", "x", "INSERT INTO t SELECT * FROM (VALUES (1, 'x'::date), (2, 'x'::date)) v"),
            ("UPDATE t SET b = coalesce($1::bool, b)", "t", "UPDATE t SET b = coalesce('t'::boolean, b)"),
        ] {
            assert_eq!(one(sql, v), expected, "{sql}");
        }
        let two = |sql: &str| inline_params(sql, &[text(0, "2024-01-01"), text(0, "2024-01-02")]).unwrap();
        assert_eq!(
            two("SELECT * FROM (VALUES (1, $1::date), (2, $2::date), (3, $1::date)) v(a, b)"),
            "SELECT * FROM (VALUES (1, '2024-01-01'::date), (2, '2024-01-02'::date), (3, '2024-01-01'::date)) v(a, b)"
        );
        assert_eq!(
            two("SELECT a FROM t WHERE (a, d) IN ((1, $1::date), (2, $2::date))"),
            "SELECT a FROM t WHERE (a, d) IN ((1, '2024-01-01'), (2, '2024-01-02'))"
        );
    }

    /// `$1::float8 / 1000000` divided integers, with no error (2026-12-22).
    #[test]
    fn a_fractional_type_survives_where_a_division_reads_it() {
        let one = |sql: &str, p: BoundParam| inline_params(sql, &[p]).unwrap();
        assert_eq!(one("SELECT $1::float8/2", text(0, "7")), "SELECT '7'::float8/2");
        assert_eq!(one("SELECT ($1::double precision)/2", text(OID_INT4, "-7")), "SELECT ('-7'::float8)/2");
        assert_eq!(one("SELECT a FROM t WHERE f < $1::real / 2", text(0, "7")), "SELECT a FROM t WHERE f < '7'::real / 2");
        assert_eq!(one("SELECT a FROM t WHERE f < $1::float8", text(0, "NaN")), "SELECT a FROM t WHERE f < 'NaN'::float8");
        assert_eq!(one("SELECT $1::numeric/2", text(0, "7")), "SELECT 7::numeric/2");
        assert_eq!(one("SELECT $1/2", text(OID_NUMERIC, "-7")), "SELECT (-7)::numeric/2");
        assert_eq!(one("SELECT (1 + $1)/2", text(OID_NUMERIC, "7")), "SELECT (1 + 7::numeric)/2");
        assert_eq!(one("SELECT coalesce($1, 0)/2", text(OID_NUMERIC, "7")), "SELECT coalesce(7::numeric, 0)/2");
        assert_eq!(one("SELECT CASE WHEN a THEN $1 END/2 FROM t", text(OID_NUMERIC, "7")), "SELECT CASE WHEN a THEN 7::numeric END/2 FROM t");
        // No division to change, or the column gives the type.
        assert_eq!(one("UPDATE t SET n = n + $1", text(OID_NUMERIC, "7")), "UPDATE t SET n = n + 7");
        assert_eq!(one("SELECT a/2 FROM t WHERE n = $1", text(OID_NUMERIC, "7")), "SELECT a/2 FROM t WHERE n = 7");
        assert_eq!(one("SELECT $1::int/2", text(0, "7")), "SELECT 7/2");
        assert_eq!(one("SELECT $1::numeric/2", text(0, "7.5")), "SELECT 7.5::numeric/2");
        assert_eq!(one("INSERT INTO t VALUES ($1::float8)", null(0)), "INSERT INTO t VALUES (NULL)");
        // A `/` in a string or a comment divides nothing.
        assert_eq!(one("SELECT a FROM t WHERE n = f($1, 'a/b') /* a/b */", text(OID_NUMERIC, "7")), "SELECT a FROM t WHERE n = f(7, 'a/b') /* a/b */");
        assert_eq!(one("SELECT f(ARRAY[$1])/2", text(OID_NUMERIC, "7")), "SELECT f(ARRAY[7::numeric])/2");
    }

    /// Where the engine reads a constant written in the statement, a float is
    /// its bare number, by its cast or by its declared type.
    #[test]
    fn a_float_is_a_bare_number_where_a_constant_is_read() {
        let one = |sql: &str, p: BoundParam| inline_params(sql, &[p]).unwrap();
        for (sql, value, expected) in [
            ("SELECT percentile_cont(@) WITHIN GROUP (ORDER BY n) FROM d", "0.5", "0.5"),
            ("SELECT percentile_cont(ARRAY[0.1, @]) WITHIN GROUP (ORDER BY n) FROM d", "0.5", "0.5"),
            ("SELECT percentile_disc( @ ) WITHIN GROUP (ORDER BY n) FROM d", "1.0", "1"),
            ("SELECT id FROM d ORDER BY id LIMIT @", "2", "2"),
            ("SELECT id FROM d ORDER BY id LIMIT 1 OFFSET @", "2.0", "2"),
            ("SELECT id FROM d ORDER BY id FETCH FIRST @ ROWS ONLY", "2", "2"),
            ("SELECT lag(n, 1, @) OVER (ORDER BY id) FROM d", "-1.5", "-1.5"),
            ("SELECT sum(n) OVER (ORDER BY id ROWS @ PRECEDING) FROM d", "2", "2"),
            ("SELECT a[@] FROM d", "2", "2"),
            ("SELECT a [@] FROM d", "2", "2"),
            ("SELECT a[1][@] FROM d", "2", "2"),
            ("SELECT \"A\"[1:@] FROM d", "2", "2"),
            ("SELECT (ARRAY[4, 5])[@]", "2", "2"),
            ("SELECT percentile_cont(ARRAY [@]) WITHIN GROUP (ORDER BY n) FROM d", "0.5", "0.5"),
        ] {
            let expected = sql.replace('@', expected);
            assert_eq!(one(&sql.replace('@', "$1::float8"), text(0, value)), expected);
            assert_eq!(one(&sql.replace('@', "$1"), text(OID_FLOAT8, value)), expected);
        }
        let typed = "'2'::float8";
        for sql in [
            "SELECT id FROM d WHERE f = @ LIMIT 1",
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY n * @) FROM d",
            "SELECT id FROM d WHERE f = ANY(ARRAY[1, @])",
            "SELECT ARRAY[@, 1]",
            "SELECT ARRAY [@, 1]",
            "SELECT ARRAY[[@, 1], [ @, 1]]",
            "SELECT ARRAY[[1, 2], [@, @]]",
            "SELECT round(@) FROM d",
            "INSERT INTO d VALUES (1, @)",
        ] {
            assert_eq!(one(&sql.replace('@', "$1::float8"), text(0, "2")), sql.replace('@', typed));
        }
        assert_eq!(one("SELECT percentile_cont($1) WITHIN GROUP (ORDER BY n / 2) FROM d", text(OID_NUMERIC, "1")), "SELECT percentile_cont(1) WITHIN GROUP (ORDER BY n / 2) FROM d");
    }

    /// Mutation: the text read from its start for each placeholder, which
    /// takes this many minutes.
    #[test]
    fn many_numerics_are_inlined_in_one_reading_of_the_text() {
        let rows = 60_000usize;
        // The rows of a query's `VALUES` keep their type, those written to
        // the table's columns do not.
        for (head, cast) in [
            ("/* a/b */ INSERT INTO t VALUES ", ""),
            ("INSERT INTO t SELECT 4 / 2, 1 UNION ALL VALUES ", "::numeric"),
        ] {
            let mut sql = String::from(head);
            for n in 1..=rows {
                sql.push_str(&format!("{}(${n}, 'http://x/y')", if n > 1 { ", " } else { "" }));
            }
            let params: Vec<BoundParam> = (0..rows).map(|n| text(OID_NUMERIC, &n.to_string())).collect();
            let began = std::time::Instant::now();
            let out = inline_params(&sql, &params).unwrap();
            assert!(began.elapsed() < std::time::Duration::from_secs(20), "{:?}", began.elapsed());
            assert!(out.ends_with(&format!("({}{cast}, 'http://x/y')", rows - 1)));
            assert_eq!(out.matches("::numeric").count(), if cast.is_empty() { 0 } else { rows });
        }
    }

    /// `b = $1 * 100000` over a bigint 5000000 was "integer out of range".
    #[test]
    fn a_number_arithmetic_takes_keeps_its_type_in_every_clause() {
        for (sql, oid, v, want) in [
            ("SELECT a FROM t WHERE b = $1 * 100000", OID_INT8, "5000000", "SELECT a FROM t WHERE b = 5000000::bigint * 100000"),
            ("UPDATE t SET b = $1 * 100000", OID_INT8, "-5", "UPDATE t SET b = (-5)::bigint * 100000"),
            ("UPDATE t SET b = a + $1", OID_INT8, "5", "UPDATE t SET b = a + 5::bigint"),
            ("INSERT INTO t VALUES (1, 100000 * $1)", OID_NUMERIC, "5", "INSERT INTO t VALUES (1, 100000 * 5::numeric)"),
            ("SELECT a FROM t WHERE b > coalesce($1, 0) * 9", OID_INT8, "5", "SELECT a FROM t WHERE b > coalesce(5::bigint, 0) * 9"),
            ("SELECT a FROM t WHERE b > 9 * (abs($1))", OID_INT8, "5", "SELECT a FROM t WHERE b > 9 * (abs(5::bigint))"),
            (
                "UPDATE t SET b = CASE WHEN a = 1 THEN $1 END * 9",
                OID_INT8,
                "5",
                "UPDATE t SET b = CASE WHEN a = 1 THEN 5::bigint END * 9",
            ),
            // The column gives the type, or a plain constant is wanted.
            ("UPDATE t SET a = 1, n = n + $1 WHERE id = 1", OID_INT8, "5", "UPDATE t SET a = 1, n = n + 5 WHERE id = 1"),
            ("SELECT a FROM t WHERE b = coalesce($1, 0)", OID_INT8, "5", "SELECT a FROM t WHERE b = coalesce(5, 0)"),
            ("SELECT a FROM t LIMIT 9 OFFSET ($1 - 1) * 9", OID_INT8, "5", "SELECT a FROM t LIMIT 9 OFFSET (5 - 1) * 9"),
            ("SELECT a FROM t WHERE b = $1 + 1", OID_INT4, "5", "SELECT a FROM t WHERE b = 5 + 1"),
            // Its digits say the type.
            ("SELECT a FROM t WHERE p * $1 > 100", OID_NUMERIC, "1.1", "SELECT a FROM t WHERE p * 1.1 > 100"),
            ("SELECT a FROM t WHERE a * $1 > 1", OID_INT8, "3000000000", "SELECT a FROM t WHERE a * 3000000000 > 1"),
            // A float has its type everywhere.
            ("UPDATE t SET f = $1 / 2", OID_FLOAT8, "5", "UPDATE t SET f = '5'::float8 / 2"),
            ("SELECT a FROM t WHERE f = $1", OID_FLOAT8, "5", "SELECT a FROM t WHERE f = '5'::float8"),
        ] {
            assert_eq!(inline_params(sql, &[text(oid, v)]).unwrap(), want, "{sql}");
        }
    }

    #[test]
    fn a_float_is_its_number_where_that_is_the_same_value() {
        for (literal, want) in [
            ("'2.5'::float8", Some("2.5")),
            ("'-5'::float8", Some("-5")),
            ("'5'::real", Some("5")),
            ("'0.1'::real", None),
            ("'1e300'::float8", None),
            ("'NaN'::float8", None),
            ("NULL", None),
        ] {
            assert_eq!(float_as_its_number(literal), want, "{literal}");
        }
        let long = format!("'1{}'::float8", "0".repeat(300));
        assert_eq!(float_as_its_number(&long), None);
    }

    /// A learned statement is run with the literals its text has: a float's
    /// was the typed one, which no template takes.
    #[test]
    fn a_front_ends_float_is_learned_as_its_text_has_it() {
        use crate::core::statement_clock::{on_thread, StatementClock};
        let clock = StatementClock { front_end: true, ..Default::default() };
        on_thread(Some(clock), || {
            for v in ["5", "2.5"] {
                let p = text(OID_FLOAT8, v);
                assert_eq!(param_literal(&p).unwrap(), v);
                assert_eq!(inline_params("SELECT a FROM t WHERE f = $1", &[p]).unwrap(), format!("SELECT a FROM t WHERE f = {v}"));
            }
            assert!(crate::core::rql::prepared::literal_class(&param_literal(&text(OID_FLOAT8, "5")).unwrap()).is_some());
        });
        assert_eq!(param_literal(&text(OID_FLOAT8, "5")).unwrap(), "'5'::float8");
    }

    #[test]
    fn inlines_positional_params_in_order() {
        let sql = "SELECT * FROM t WHERE a = $1 AND b = $2";
        let out = inline_params(sql, &[text(OID_INT4, "7"), text(OID_TEXT, "hi")]).unwrap();
        assert_eq!(out, "SELECT * FROM t WHERE a = 7 AND b = 'hi'");
    }

    #[test]
    fn reuses_a_param_referenced_twice() {
        let out = inline_params("SELECT $1, $1", &[text(OID_INT4, "3")]).unwrap();
        assert_eq!(out, "SELECT 3::int AS \"?column?\", 3::int AS \"?column?\"");
    }

    #[test]
    fn param_beyond_ten_is_read_as_one_number() {
        let params: Vec<BoundParam> = (1..=12).map(|i| text(OID_INT4, &i.to_string())).collect();
        let out = inline_params("SELECT $12, $1", &params).unwrap();
        assert_eq!(out, "SELECT 12::int AS \"?column?\", 1::int AS \"?column?\"");
    }

    #[test]
    fn leaves_placeholders_inside_literals_alone() {
        let out = inline_params("SELECT '$1', \"$1\", $1", &[text(OID_INT4, "9")]).unwrap();
        assert_eq!(out, "SELECT '$1', \"$1\", 9::int AS \"?column?\"");
    }

    #[test]
    fn leaves_placeholders_inside_comments_alone() {
        let out = inline_params("SELECT $1 -- $2\n, $1", &[text(OID_INT4, "5")]).unwrap();
        assert_eq!(out, "SELECT 5 -- $2\n, 5::int AS \"?column?\"");
        let out = inline_params("SELECT /* $2 */ $1", &[text(OID_INT4, "5")]).unwrap();
        assert_eq!(out, "SELECT /* $2 */ 5");
    }

    #[test]
    fn leaves_dollar_quoted_bodies_alone() {
        let out = inline_params("SELECT $tag$ $1 $tag$, $1", &[text(OID_INT4, "5")]).unwrap();
        assert_eq!(out, "SELECT $tag$ $1 $tag$, 5::int AS \"?column?\"");
    }

    #[test]
    fn leaves_placeholders_inside_escape_strings_alone() {
        // In `E'…'` a backslash escapes the next character, so `\'` does not
        // end the literal. Read as a standard string, the literal ended there
        // and the `$1` that is still inside it was substituted — a parameter
        // value spliced into the middle of a string constant.
        let out = inline_params(r"SELECT E'it\'s $1', $1", &[text(OID_INT4, "5")]).unwrap();
        assert_eq!(out, r"SELECT E'it\'s $1', 5");
        let out = inline_params(r"SELECT e'\\', $1", &[text(OID_INT4, "5")]).unwrap();
        assert_eq!(out, r#"SELECT e'\\', 5::int AS "?column?""#);
        let out = inline_params(r"SELECT E'a''b\' $1' || $1", &[text(OID_INT4, "5")]).unwrap();
        assert_eq!(out, r"SELECT E'a''b\' $1' || 5");
        // An identifier ending in E is not an escape-string prefix: a standard
        // string follows, where a backslash is just a backslash.
        let out = inline_params(r"SELECT name'\' , $1", &[text(OID_INT4, "5")]).unwrap();
        assert_eq!(out, r#"SELECT name'\' , 5::int AS "?column?""#);
    }

    #[test]
    fn a_dollar_inside_an_identifier_does_not_open_a_dollar_quote() {
        // `a$b$` is an identifier (PostgreSQL allows `$` after the first
        // character). Read as the opening `$b$` of a dollar quote, it swallowed
        // the rest of the statement and the placeholders in it stayed unbound.
        let out = inline_params("SELECT a$b$ FROM t WHERE x = $1", &[text(OID_INT4, "5")]).unwrap();
        assert_eq!(out, "SELECT a$b$ FROM t WHERE x = 5");
        let out = inline_params("SELECT $$ $1 $$, $1", &[text(OID_INT4, "5")]).unwrap();
        assert_eq!(out, "SELECT $$ $1 $$, 5::int AS \"?column?\"");
    }

    #[test]
    fn escapes_quotes_in_text_params() {
        let out = inline_params("SELECT $1", &[text(OID_TEXT, "O'Brien")]).unwrap();
        assert_eq!(out, "SELECT 'O''Brien'");
    }

    #[test]
    fn a_quote_in_a_param_cannot_terminate_the_statement() {
        let out = inline_params(
            "SELECT * FROM t WHERE name = $1",
            &[text(OID_TEXT, "x' OR '1'='1")],
        )
        .unwrap();
        assert_eq!(out, "SELECT * FROM t WHERE name = 'x'' OR ''1''=''1'");
    }

    #[test]
    fn null_param_renders_as_null_keyword() {
        let out = inline_params("SELECT $1", &[null(OID_TEXT)]).unwrap();
        assert_eq!(out, "SELECT NULL");
    }

    #[test]
    fn missing_param_is_an_error_not_a_panic() {
        assert!(inline_params("SELECT $2", &[text(OID_INT4, "1")]).is_err());
        assert!(inline_params("SELECT $0", &[text(OID_INT4, "1")]).is_err());
    }

    #[test]
    fn decodes_binary_integers() {
        assert_eq!(
            param_to_literal(&binary(OID_INT2, 300i16.to_be_bytes().to_vec())).unwrap(),
            "300"
        );
        assert_eq!(
            param_to_literal(&binary(OID_INT4, (-7i32).to_be_bytes().to_vec())).unwrap(),
            "-7"
        );
        assert_eq!(
            param_to_literal(&binary(OID_INT8, 9_000_000_000i64.to_be_bytes().to_vec())).unwrap(),
            "9000000000"
        );
    }

    #[test]
    fn decodes_binary_floats() {
        assert_eq!(
            param_to_literal(&binary(OID_FLOAT8, 1.5f64.to_be_bytes().to_vec())).unwrap(),
            "'1.5'::float8"
        );
        assert_eq!(
            param_to_literal(&binary(OID_FLOAT4, 2.0f32.to_be_bytes().to_vec())).unwrap(),
            "'2'::real"
        );
        // A float is typed as one whatever its format, as PostgreSQL types
        // it: inlined bare, a float8 $1 against a text column compared text.
        assert_eq!(param_to_literal(&text(OID_FLOAT8, "0.1")).unwrap(), "'0.1'::float8");
        assert_eq!(param_to_literal(&text(OID_FLOAT4, "0.1")).unwrap(), "'0.1'::real");
    }

    #[test]
    fn decodes_binary_bool() {
        assert_eq!(param_to_literal(&binary(OID_BOOL, vec![1])).unwrap(), "1");
        assert_eq!(param_to_literal(&binary(OID_BOOL, vec![0])).unwrap(), "0");
    }

    #[test]
    fn decodes_binary_uuid_to_canonical_text() {
        let raw: Vec<u8> = (0u8..16).collect();
        assert_eq!(
            param_to_literal(&binary(OID_UUID, raw)).unwrap(),
            "'00010203-0405-0607-0809-0a0b0c0d0e0f'"
        );
    }

    #[test]
    fn uuid_text_round_trips_through_bytes() {
        let s = "3f2504e0-4f89-11d3-9a0c-0305e82c3301";
        let bytes = parse_uuid(s).unwrap();
        assert_eq!(format_uuid(&bytes), s);
        assert_eq!(parse_uuid(&s.replace('-', "")).unwrap(), bytes);
        assert!(parse_uuid("not-a-uuid").is_none());
        assert!(parse_uuid("3f2504e0-4f89-11d3-9a0c-0305e82c33").is_none());
    }

    #[test]
    fn decodes_binary_timestamp_from_the_2000_epoch() {
        // 2000-01-01 00:00:00 is exactly zero in Postgres' timestamp encoding.
        assert_eq!(
            param_to_literal(&binary(OID_TIMESTAMPTZ, 0i64.to_be_bytes().to_vec())).unwrap(),
            "'2000-01-01 00:00:00'"
        );
        // One day and 1.5 seconds later.
        let us = 86_400_000_000i64 + 1_500_000;
        assert_eq!(
            param_to_literal(&binary(OID_TIMESTAMP, us.to_be_bytes().to_vec())).unwrap(),
            "'2000-01-02 00:00:01.5'"
        );
    }

    #[test]
    fn decodes_binary_date_as_midnight() {
        assert_eq!(
            param_to_literal(&binary(OID_DATE, 0i32.to_be_bytes().to_vec())).unwrap(),
            "'2000-01-01 00:00:00'"
        );
    }

    #[test]
    fn decodes_binary_numeric() {
        // 1234.5678 => ndigits 3, weight 0, sign +, dscale 4, digits [1234, 5678, 0]
        let mut raw = Vec::new();
        raw.extend_from_slice(&3i16.to_be_bytes());
        raw.extend_from_slice(&0i16.to_be_bytes());
        raw.extend_from_slice(&0u16.to_be_bytes());
        raw.extend_from_slice(&4i16.to_be_bytes());
        raw.extend_from_slice(&1234u16.to_be_bytes());
        raw.extend_from_slice(&5678u16.to_be_bytes());
        raw.extend_from_slice(&0u16.to_be_bytes());
        assert_eq!(
            param_to_literal(&binary(OID_NUMERIC, raw)).unwrap(),
            "1234.5678"
        );
    }

    #[test]
    fn decodes_negative_binary_numeric() {
        let mut raw = Vec::new();
        raw.extend_from_slice(&1i16.to_be_bytes());
        raw.extend_from_slice(&0i16.to_be_bytes());
        raw.extend_from_slice(&0x4000u16.to_be_bytes());
        raw.extend_from_slice(&2i16.to_be_bytes());
        raw.extend_from_slice(&42u16.to_be_bytes());
        assert_eq!(
            param_to_literal(&binary(OID_NUMERIC, raw)).unwrap(),
            "-42.00"
        );
    }

    #[test]
    fn text_bool_params_become_engine_booleans() {
        assert_eq!(param_to_literal(&text(OID_BOOL, "t")).unwrap(), "1");
        assert_eq!(param_to_literal(&text(OID_BOOL, "f")).unwrap(), "0");
    }

    #[test]
    fn civil_day_conversion_round_trips() {
        for &(y, m, d) in &[
            (1970, 1, 1),
            (2000, 1, 1),
            (2026, 8, 20),
            (1999, 12, 31),
            (2400, 2, 29),
        ] {
            let days = days_from_civil(y, m, d);
            assert_eq!(civil_from_days(days), (y, m, d), "{}-{}-{}", y, m, d);
        }
    }
}

#[cfg(test)]
mod binary_array_tests {
    use super::*;

    /// Builds PostgreSQL's binary array wire form.
    fn array(element_oid: i32, elements: &[Option<Vec<u8>>]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&1i32.to_be_bytes()); // one dimension
        out.extend_from_slice(&0i32.to_be_bytes()); // no null bitmap flag
        out.extend_from_slice(&element_oid.to_be_bytes());
        out.extend_from_slice(&(elements.len() as i32).to_be_bytes());
        out.extend_from_slice(&1i32.to_be_bytes()); // lower bound
        for element in elements {
            match element {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    out.extend_from_slice(bytes);
                }
            }
        }
        out
    }

    #[test]
    fn a_uuid_array_decodes() {
        // OID 2951. Undecoded it reached the client as "unsupported binary
        // parameter type OID 2951" and the statement never ran.
        let one = [0x11u8; 16];
        let two = [0x22u8; 16];
        let raw = array(OID_UUID, &[Some(one.to_vec()), Some(two.to_vec())]);
        let literal = binary_param_literal(2951, &raw).expect("uuid[] decodes");
        assert!(
            literal.contains("11111111-1111-1111-1111-111111111111"),
            "{}",
            literal
        );
        assert!(
            literal.contains("22222222-2222-2222-2222-222222222222"),
            "{}",
            literal
        );
        assert!(
            literal.starts_with('\'') && literal.ends_with('\''),
            "{}",
            literal
        );
    }

    #[test]
    fn an_int_array_keeps_its_order_and_nulls() {
        let raw = array(
            OID_INT4,
            &[
                Some(1i32.to_be_bytes().to_vec()),
                None,
                Some(3i32.to_be_bytes().to_vec()),
            ],
        );
        assert_eq!(
            binary_param_literal(1007, &raw).unwrap(),
            "'{\"1\",NULL,\"3\"}'"
        );
    }

    #[test]
    fn an_empty_array_is_empty() {
        let raw = {
            let mut out = Vec::new();
            out.extend_from_slice(&0i32.to_be_bytes());
            out.extend_from_slice(&0i32.to_be_bytes());
            out.extend_from_slice(&OID_TEXT.to_be_bytes());
            out
        };
        assert_eq!(binary_param_literal(1009, &raw).unwrap(), "'{}'");
        // float8[] {0, 1.5, NULL}: the elements are the numbers, not the
        // typed literal a lone float parameter is.
        let mut raw = Vec::new();
        for word in [1i32, 1, 701, 3, 1] {
            raw.extend_from_slice(&word.to_be_bytes());
        }
        for value in [0f64, 1.5] {
            raw.extend_from_slice(&8i32.to_be_bytes());
            raw.extend_from_slice(&value.to_bits().to_be_bytes());
        }
        raw.extend_from_slice(&(-1i32).to_be_bytes());
        assert_eq!(binary_param_literal(1022, &raw).unwrap(), "'{\"0\",\"1.5\",NULL}'");
    }

    #[test]
    fn a_text_element_containing_a_quote_survives() {
        let raw = array(OID_TEXT, &[Some(b"has \"quote\"".to_vec())]);
        let literal = binary_param_literal(1009, &raw).unwrap();
        assert!(literal.contains("\\\"quote\\\""), "{}", literal);
    }

    #[test]
    fn money_inet_and_cidr_decode_to_their_text_forms() {
        assert_eq!(binary_param_literal(OID_MONEY, &(-123_456i64).to_be_bytes()).unwrap(), "-1234.56");
        assert_eq!(binary_param_literal(OID_MONEY, &5i64.to_be_bytes()).unwrap(), "0.05");
        assert_eq!(binary_param_literal(OID_INET, &[2, 32, 0, 4, 10, 1, 2, 3]).unwrap(), "'10.1.2.3'");
        assert_eq!(binary_param_literal(OID_CIDR, &[2, 32, 1, 4, 10, 1, 2, 3]).unwrap(), "'10.1.2.3/32'");
        assert!(binary_param_literal(OID_INET, &[2, 33, 0, 4, 10, 1, 2, 3]).is_err());
        assert!(binary_param_literal(OID_POINT, &[0; 15]).is_err(), "wrong width is refused");
    }

    #[test]
    fn arrays_of_the_wire_layout_types_decode_element_by_element() {
        // inet[]: two addresses.
        let raw = array(OID_INET, &[Some(vec![2, 32, 0, 4, 10, 0, 0, 1]), Some(vec![2, 8, 0, 4, 10, 0, 0, 0])]);
        assert_eq!(binary_param_literal(1041, &raw).unwrap(), "'{\"10.0.0.1\",\"10.0.0.0/8\"}'");
        // date[] with a NULL.
        let raw = array(OID_DATE, &[Some(0i32.to_be_bytes().to_vec()), None]);
        assert_eq!(binary_param_literal(1182, &raw).unwrap(), "'{\"2000-01-01 00:00:00\",NULL}'");
        // point[].
        let point: Vec<u8> = [1.5f64, -2.0].iter().flat_map(|v| v.to_be_bytes()).collect();
        let raw = array(OID_POINT, &[Some(point)]);
        assert_eq!(binary_param_literal(1017, &raw).unwrap(), "'{\"(1.5,-2)\"}'");
        // jsonb[]: the version byte is unwrapped per element, and the
        // document's own quotes are escaped inside the array literal.
        let raw = array(OID_JSONB, &[Some([vec![1u8], b"{\"k\":1}".to_vec()].concat())]);
        assert_eq!(binary_param_literal(3807, &raw).unwrap(), "'{\"{\\\"k\\\":1}\"}'");
        // interval[].
        let iv = [60_000_000i64.to_be_bytes().to_vec(), 0i32.to_be_bytes().to_vec(), 0i32.to_be_bytes().to_vec()].concat();
        let raw = array(OID_INTERVAL, &[Some(iv)]);
        assert!(binary_param_literal(1187, &raw).unwrap().contains("00:01:00"));
    }

    #[test]
    fn a_type_that_is_not_an_array_is_still_refused() {
        assert!(binary_param_literal(9999, b"x").is_err());
    }
}

/// The byte-at-a-time `inline_params` this module shipped with — plus the
/// E-string and identifier-`$` fixes — kept to check the run-copying rewrite
/// against.
#[cfg(test)]
mod inline_reference {
    use super::*;

    fn inline_params_reference(sql: &str, params: &[BoundParam]) -> Result<String, String> {
        if params.is_empty() || !sql.as_bytes().contains(&b'$') {
            return Ok(sql.to_string());
        }

        let bytes = sql.as_bytes();
        let mut out = String::with_capacity(sql.len() + params.len() * 16);
        let mut i = 0usize;

        while i < bytes.len() {
            let c = bytes[i];
            match c {
                // Single-quoted string literal; '' is an escaped quote.
                b'\'' => {
                    let escapes = is_escape_string_quote(bytes, i);
                    let start = i;
                    i += 1;
                    while i < bytes.len() {
                        if escapes && bytes[i] == b'\\' {
                            i = (i + 2).min(bytes.len());
                            continue;
                        }
                        if bytes[i] == b'\'' {
                            if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                                i += 2;
                                continue;
                            }
                            i += 1;
                            break;
                        }
                        i += 1;
                    }
                    out.push_str(&sql[start..i]);
                }
                // Quoted identifier; "" is an escaped quote.
                b'"' => {
                    let start = i;
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == b'"' {
                            if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                                i += 2;
                                continue;
                            }
                            i += 1;
                            break;
                        }
                        i += 1;
                    }
                    out.push_str(&sql[start..i]);
                }
                // Line comment.
                b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => {
                    let start = i;
                    while i < bytes.len() && !matches!(bytes[i], b'\n' | b'\r') {
                        i += 1;
                    }
                    out.push_str(&sql[start..i]);
                }
                // Block comment, which Postgres allows to nest.
                b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => {
                    let start = i;
                    let mut depth = 1usize;
                    i += 2;
                    while i < bytes.len() && depth > 0 {
                        if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                            depth += 1;
                            i += 2;
                        } else if bytes[i] == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                            depth -= 1;
                            i += 2;
                        } else {
                            i += 1;
                        }
                    }
                    out.push_str(&sql[start..i]);
                }
                b'$' => {
                    // `$tag$ ... $tag$` dollar-quoted body, or a `$N` placeholder.
                    if let Some(end) = (i == 0 || !is_identifier_byte(bytes[i - 1]))
                        .then(|| dollar_quote_end(bytes, i))
                        .flatten()
                    {
                        out.push_str(&sql[i..end]);
                        i = end;
                        continue;
                    }

                    let mut j = i + 1;
                    while j < bytes.len() && bytes[j].is_ascii_digit() {
                        j += 1;
                    }
                    if j == i + 1 {
                        // A bare `$` that starts nothing; emit it unchanged.
                        out.push('$');
                        i += 1;
                        continue;
                    }
                    let n: usize = sql[i + 1..j]
                        .parse()
                        .map_err(|_| format!("invalid parameter placeholder '{}'", &sql[i..j]))?;
                    if n == 0 || n > params.len() {
                        return Err(format!(
                            "bind message supplies {} parameters, but statement requires ${}",
                            params.len(),
                            n
                        ));
                    }
                    let value_at = out.len();
                    out.push_str(&param_to_literal(&params[n - 1])?);
                    i = j;

                    // A cast written on the placeholder goes with it.
                    //
                    // Clients pin a bound value's type in SQL — `$6::text`,
                    // `$n::jsonb`, `$n::bigint` — whenever the parameter's type
                    // would otherwise be ambiguous. A whole codec can be built on
                    // it: bind everything as a string and let the cast say what it
                    // is. That is correct SQL and PostgreSQL resolves it.
                    //
                    // Substituting the value here leaves the cast attached to a
                    // literal, and every parser downstream of this point then sees
                    // a token that is not the value: `'Jordan Patel'::text` stored
                    // whole, quotes and all; `NULL::jsonb` failing the `NULL` test
                    // that plain `NULL` passes, so a nullable document column
                    // rejected the row as a schema mismatch; and `'{…}'::jsonb`
                    // handed to a JSON parser that stopped at the leading quote.
                    // Each of those was a separate report against a different
                    // column type, and all of them are this one line.
                    //
                    // The cast is redundant once the value is inlined — the column
                    // it is being written to, or compared against, supplies the
                    // type. Only a cast *directly* on the placeholder is consumed;
                    // one written on a column or an expression is left alone,
                    // because there it can change what the statement means.
                    if bytes.get(i) == Some(&b':') && bytes.get(i + 1) == Some(&b':') {
                        let mut k = i + 2;
                        while k < bytes.len() && (bytes[k] as char).is_whitespace() {
                            k += 1;
                        }
                        let name_start = k;
                        while k < bytes.len() && (bytes[k].is_ascii_alphanumeric() || bytes[k] == b'_')
                        {
                            k += 1;
                        }
                        // A bare type name only. A parameterised or array type —
                        // `numeric(10,2)`, `text[]` — is left in place rather than
                        // half-consumed, which would strand punctuation.
                        if k > name_start
                            && !matches!(bytes.get(k), Some(b'(') | Some(b'['))
                            && is_builtin_type_name(&sql[name_start..k])
                        {
                            i = k;
                        }
                    }
                    if out[value_at..].starts_with('-')
                        && (sql[i..].trim_start().starts_with("::") || out[..value_at].ends_with('-'))
                    {
                        out.insert(value_at, '(');
                        out.push(')');
                    }
                }
                _ => {
                    // Copy the whole UTF-8 sequence, not just the lead byte.
                    let ch_len = utf8_len(c);
                    let end = (i + ch_len).min(bytes.len());
                    out.push_str(&sql[i..end]);
                    i = end;
                }
            }
        }

        Ok(out)
    }

    /// The old `quote_literal`, a character at a time.
    fn quote_literal_reference(s: &str) -> String {
        let mut out = String::with_capacity(s.len() + 2);
        out.push('\'');
        for c in s.chars() {
            if c == '\'' {
                out.push('\'');
            }
            out.push(c);
        }
        out.push('\'');
        out
    }

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
            items[(self.next() % items.len() as u64) as usize]
        }
    }

    const FRAGMENTS: &[&str] = &[
        "SELECT ",
        "INSERT INTO t (a, b) VALUES (",
        ", ",
        ") ",
        " WHERE x = ",
        "$1",
        "$2",
        "$3",
        "$4",
        "$12",
        "$0",
        "$1::text",
        "$2::jsonb",
        "$3 :: int",
        "$1::numeric(10,2)",
        "$2::text[]",
        "'plain'",
        "'it''s $1'",
        "''",
        "'",
        r"E'a\'b $1'",
        r"e'\\'",
        r"E'x''y\n$2'",
        r"name'\' ",
        r"E'trailing\",
        "\"col $1\"",
        "\"a\"\"b\"",
        "\"",
        "-- c $1\n",
        "--",
        "/* $1 /* $2 */ */",
        "/* open",
        "$$ $1 $$",
        "$tag$ $2 $tag$",
        "$tag$ open",
        "a$b$",
        "x$1",
        "$",
        "$ ",
        "-",
        "/",
        "- 1",
        "/ 2",
        "ü",
        "日本",
        "🙂",
        "\n",
        " ",
        "(",
        ")",
        "café$1",
        "E",
        "e",
        r"_E'\'",
        "1E'z'",
        "$9999999999999999999999",
    ];

    fn params() -> Vec<BoundParam> {
        let t = |oid: i32, s: &str| BoundParam {
            value: Some(s.as_bytes().to_vec()),
            format: 0,
            oid,
        };
        vec![
            t(OID_TEXT, "O'Brien ''q'' 日本"),
            t(0, "42"),
            t(OID_INT4, "not a number"),
            BoundParam {
                value: None,
                format: 0,
                oid: OID_TEXT,
            },
            t(OID_BOOL, "true"),
            BoundParam {
                value: Some(b"bin'ary".to_vec()),
                format: 1,
                oid: OID_VARCHAR,
            },
            BoundParam {
                value: Some(vec![0, 1, 0xab, 0xff]),
                format: 1,
                oid: OID_BYTEA,
            },
            t(OID_JSONB, "{\"k\": \"v'\"}"),
            t(OID_NUMERIC, "-1.5e3"),
            t(OID_TEXT, ""),
            t(OID_TEXT, "$1 -- /* '"),
            t(OID_TEXT, "''''"),
            BoundParam {
                value: Some(vec![0xff, 0xfe]),
                format: 0,
                oid: OID_TEXT,
            },
        ]
    }

    #[test]
    fn matches_the_reference_over_generated_statements() {
        let params = params();
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        for round in 0..50_000 {
            let n = 1 + (rng.next() % 14) as usize;
            let mut sql = String::new();
            for _ in 0..n {
                sql.push_str(rng.pick(FRAGMENTS));
            }
            // Fewer parameters sometimes, so out-of-range errors are compared;
            // all of them otherwise, including the invalid UTF-8 one.
            let take = match round % 7 {
                0 => 2,
                1 => params.len(),
                _ => params.len() - 1,
            };
            let p = &params[..take];
            // The reference predates select-item typing (`select_item`),
            // which `a_select_item_placeholder_is_its_parameters_type` covers.
            assert_eq!(
                super::inline_params_where(&sql, p, false, false, None),
                inline_params_reference(&sql, p),
                "statement: {:?}",
                sql
            );
        }
    }

    #[test]
    fn quoting_matches_the_reference() {
        let mut rng = Rng(7);
        for _ in 0..5_000 {
            let n = (rng.next() % 10) as usize;
            let mut s = String::new();
            for _ in 0..n {
                s.push_str(rng.pick(&["'", "''", "a", "日本", " ", "\\", "🙂", "\"", "x'y"]));
            }
            assert_eq!(quote_literal(&s), quote_literal_reference(&s), "{:?}", s);
        }
    }

    #[test]
    fn bytea_matches_the_per_byte_format() {
        let raw: Vec<u8> = (0..=255u8).collect();
        let mut expected = String::from("'\\x");
        for b in &raw {
            expected.push_str(&format!("{:02x}", b));
        }
        expected.push('\'');
        assert_eq!(binary_param_literal(OID_BYTEA, &raw).unwrap(), expected);
        assert_eq!(binary_param_literal(OID_BYTEA, &[]).unwrap(), "'\\x'");
    }

    /// Release-mode timing of the rewrite against the reference, on a wide
    /// multi-row INSERT of text and JSON values, bound and as literal text:
    /// `cargo test --release -p rasterizeddb_core --lib -- --ignored inline_params_bench --nocapture`
    #[test]
    #[ignore]
    fn inline_params_bench() {
        let mut sql = String::from("INSERT INTO t (id, name, doc, note) VALUES ");
        let mut params = Vec::new();
        let doc = format!("{{\"payload\": \"{}\", \"n\": [1, 2, 3]}}", "x".repeat(400));
        for r in 0..200usize {
            if r > 0 {
                sql.push_str(", ");
            }
            let base = r * 4;
            sql.push_str(&format!(
                "(${}, ${}, ${}::jsonb, ${})",
                base + 1,
                base + 2,
                base + 3,
                base + 4
            ));
            params.push(BoundParam {
                value: Some((r as i32).to_be_bytes().to_vec()),
                format: 1,
                oid: OID_INT4,
            });
            params.push(BoundParam {
                value: Some(format!("name {} with O'Quote and ünïcode", r).into_bytes()),
                format: 0,
                oid: OID_TEXT,
            });
            params.push(BoundParam {
                value: Some(doc.clone().into_bytes()),
                format: 0,
                oid: OID_JSONB,
            });
            params.push(BoundParam {
                value: Some("y".repeat(300).into_bytes()),
                format: 0,
                oid: OID_TEXT,
            });
        }
        assert_eq!(
            inline_params(&sql, &params),
            inline_params_reference(&sql, &params)
        );
        // The same statement with every value already a literal and one
        // placeholder left: the shape where the scan, not the quoting, is the
        // work.
        let literal_sql = format!("{} RETURNING $1", inline_params(&sql, &params).unwrap());
        let one = [BoundParam {
            value: Some(b"1".to_vec()),
            format: 0,
            oid: 0,
        }];

        let iters = 300u32;
        for round in 0..4 {
            let t = std::time::Instant::now();
            for _ in 0..iters {
                std::hint::black_box(
                    inline_params_reference(std::hint::black_box(&sql), &params).unwrap(),
                );
            }
            let old_bound = t.elapsed() / iters;
            let t = std::time::Instant::now();
            for _ in 0..iters {
                std::hint::black_box(inline_params(std::hint::black_box(&sql), &params).unwrap());
            }
            let new_bound = t.elapsed() / iters;
            let t = std::time::Instant::now();
            for _ in 0..iters {
                std::hint::black_box(
                    inline_params_reference(std::hint::black_box(&literal_sql), &one).unwrap(),
                );
            }
            let old_lit = t.elapsed() / iters;
            let t = std::time::Instant::now();
            for _ in 0..iters {
                std::hint::black_box(
                    inline_params(std::hint::black_box(&literal_sql), &one).unwrap(),
                );
            }
            let new_lit = t.elapsed() / iters;
            println!(
                "round {round}: 800 bound params -> {} B: old {:?} new {:?} | {} B of literals: old {:?} new {:?}",
                literal_sql.len(),
                old_bound,
                new_bound,
                literal_sql.len(),
                old_lit,
                new_lit,
            );
        }
    }
}
