//! Which bound values a statement may leave out of its text
//! (`core::set_aside`): the large `bytea` ones a plain keyed write stores as
//! they are. `INSERT INTO t (k, v) VALUES ($1, $2) [ON CONFLICT (k) DO NOTHING
//! | DO UPDATE SET v = EXCLUDED.v, …]` and `UPDATE t SET v = $1 WHERE k = $2`,
//! over a plain table, where nothing but the column's own encoding reads the
//! value: no key or index over the column, no `CHECK`, generated column,
//! trigger or policy, no encrypted column, and no `RETURNING`.

use std::sync::Arc;

use super::learned_write::{Token, tokens};
use super::{SessionState, param_infer, told_by_type, trigger_exec};
use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::set_aside::{SetAside, enabled};
use crate::pg_params::{BoundParam, OID_BPCHAR, OID_BYTEA, OID_TEXT, OID_VARCHAR};

/// Below this a value's text costs no more than setting the value aside: about
/// 0.1 ms per kilobyte, so a mail of 60 KB took 6 ms as text.
const LARGE: usize = 512;

fn is_large(p: &BoundParam) -> bool {
    p.oid == OID_BYTEA && p.format == 1 && p.value.as_ref().is_some_and(|v| v.len() >= LARGE)
}

/// Whether a value is large enough to look for one to set aside.
pub(super) fn any(params: &[BoundParam]) -> bool {
    params.iter().any(|p| p.value.as_ref().is_some_and(|v| v.len() >= LARGE))
}

/// The large values sent as text that the statement reads as `bytea` become
/// their bytes, as a client that sends binary would have bound them: those of
/// the type, those the statement casts to it wherever it names them, and
/// those of no type that stand where a `bytea` column takes them. Text that
/// is no `bytea` is left for the statement to refuse.
pub(super) fn read_text(database: &rclite::Arc<Database>, sql: &str, params: &mut [BoundParam]) {
    let mut casts: Option<Vec<Cast>> = None;
    let mut placed: Option<Vec<Option<i32>>> = None;
    for at in 0..params.len() {
        let p = &params[at];
        if p.value.as_ref().is_none_or(|v| v.len() < LARGE) {
            continue;
        }
        // The binary form of the text types is the text.
        let text = match p.oid {
            OID_BYTEA => p.format == 0,
            0 => p.format == 0,
            OID_TEXT | OID_VARCHAR | OID_BPCHAR => true,
            _ => false,
        };
        let bytes = text
            && (p.oid == OID_BYTEA
                || always_cast(casts.get_or_insert_with(|| bytea_casts(sql).unwrap_or_default()), at + 1)
                || (p.oid == 0
                    && placed.get_or_insert_with(|| param_infer::infer_where_placed(database, sql, &[])).get(at).copied().flatten()
                        == Some(OID_BYTEA)));
        if !bytes {
            continue;
        }
        let p = &mut params[at];
        match bytea_of_text(p.value.take().unwrap_or_default()) {
            Ok(bytes) => *p = BoundParam { value: Some(bytes), format: 1, oid: OID_BYTEA },
            Err(text) => p.value = Some(text),
        }
    }
}

/// The large values the statement names only to decode them (`decode($2,
/// 'hex')`, `'base64'`), decoded, each named in the statement as the `bytea`
/// it then is. `None` when there is none, and for a value that does not
/// decode: the statement refuses it.
pub(super) fn read_decoded(sql: &str, params: &[BoundParam]) -> Option<(String, Arc<[BoundParam]>)> {
    let (text, named) = decodes(sql)?;
    let mut read: Option<Vec<BoundParam>> = None;
    for (at, hex) in named {
        // One not large is decoded by the statement: all are, or none.
        let p = params.get(at.checked_sub(1)?)?;
        let textual = matches!(p.oid, 0 | OID_TEXT | OID_VARCHAR | OID_BPCHAR) && (p.format == 0 || p.oid != 0);
        let value = p.value.as_ref().filter(|v| textual && v.len() >= LARGE)?;
        let bytes = match hex {
            true => crate::core::rql::pg_functions::decode_hex(value),
            false => crate::core::rql::pg_functions::decode_base64(value),
        }
        .ok()?;
        let read = read.get_or_insert_with(|| {
            // Without the values that go.
            let stays = |p: &BoundParam| p.value.as_ref().is_none_or(|v| v.len() < LARGE);
            params.iter().map(|p| if stays(p) { p.clone() } else { BoundParam { value: None, ..*p } }).collect()
        });
        read[at - 1] = BoundParam { value: Some(bytes), format: 1, oid: OID_BYTEA };
    }
    let mut read = read?;
    for (now, p) in read.iter_mut().zip(params) {
        if now.value.is_none() && p.value.is_some() {
            *now = p.clone();
        }
    }
    Some((text, Arc::from(read)))
}

/// `sql` with each `decode($n, 'hex')` and `decode($n, 'base64')` as
/// `$n::bytea`, and the parameters so decoded, with whether each is hex.
/// `None` when there are none, when one of them is named anywhere else, and
/// for text with other quotes or comments.
fn decodes(sql: &str) -> Option<(String, Vec<(usize, bool)>)> {
    let b = sql.as_bytes();
    let blank = |mut i: usize| {
        while b.get(i).is_some_and(u8::is_ascii_whitespace) {
            i += 1;
        }
        i
    };
    let (mut out, mut named, mut from) = (String::new(), Vec::new(), 0);
    let mut i = 0;
    while i + 6 <= b.len() {
        let starts = i == 0 || !(b[i - 1].is_ascii_alphanumeric() || matches!(b[i - 1], b'_' | b'$' | b'.' | b'"') || b[i - 1] >= 0x80);
        let call = (starts && b[i..i + 6].eq_ignore_ascii_case(b"decode"))
            .then(|| {
                let open = blank(i + 6);
                let param = blank(open + 1);
                (b.get(open) == Some(&b'(') && b.get(param) == Some(&b'$')).then_some(())?;
                let digits = b[param + 1..].iter().take_while(|c| c.is_ascii_digit()).count();
                let n: usize = sql.get(param + 1..param + 1 + digits)?.parse().ok()?;
                let mut at = blank(param + 1 + digits);
                // `$2::text`, which is what it takes.
                if let Some(cast) = b.get(at..at + 2).filter(|c| *c == b"::").map(|_| blank(at + 2))
                    && b.get(cast..cast + 4).is_some_and(|t| t.eq_ignore_ascii_case(b"text"))
                {
                    at = blank(cast + 4);
                }
                (b.get(at) == Some(&b',')).then_some(())?;
                let quoted = blank(at + 1);
                let (hex, end) = [(true, "'hex'"), (false, "'base64'")]
                    .into_iter()
                    .find(|(_, w)| b.get(quoted..quoted + w.len()).is_some_and(|t| t.eq_ignore_ascii_case(w.as_bytes())))
                    .map(|(hex, w)| (hex, blank(quoted + w.len())))?;
                (b.get(end) == Some(&b')')).then_some((n, hex, end + 1))
            })
            .flatten();
        let Some((n, hex, end)) = call else {
            i += 1;
            continue;
        };
        out.push_str(&sql[from..i]);
        out.push_str(&format!("${n}::bytea"));
        named.push((n, hex));
        (i, from) = (end, end);
    }
    if named.is_empty() {
        return None;
    }
    out.push_str(&sql[from..]);
    // Read the same way everywhere, and named nowhere else. (A name in what
    // is left that stands in quotes or a comment makes this `None`.)
    let all = bytea_casts(&out)?;
    let once = |n: usize| named.iter().filter(|(p, _)| *p == n).count() == 1 && all.iter().filter(|c| c.param == n).count() == 1;
    named.iter().all(|(n, _)| once(*n)).then_some((out, named))
}

/// `text` read as `byteain` reads it, in its own memory when it is
/// hexadecimal digits with nothing between them; itself when it is no
/// `bytea`.
fn bytea_of_text(mut text: Vec<u8>) -> Result<Vec<u8>, Vec<u8>> {
    fn digit(c: u8) -> u8 {
        match c {
            b'0'..=b'9' => c - b'0',
            b'a'..=b'f' => c - b'a' + 10,
            _ => c - b'A' + 10,
        }
    }
    if text.starts_with(b"\\x") && text.len() % 2 == 0 && text[2..].iter().all(u8::is_ascii_hexdigit) {
        let len = text.len() / 2 - 1;
        for i in 0..len {
            text[i] = digit(text[2 * i + 2]) << 4 | digit(text[2 * i + 3]);
        }
        text.truncate(len);
        text.shrink_to_fit();
        return Ok(text);
    }
    match std::str::from_utf8(&text).ok().and_then(|t| crate::core::value_codec::byteain(t).ok()) {
        Some(bytes) => Ok(bytes),
        None => Err(text),
    }
}

/// One place a statement names a parameter, and where its `::bytea` stands,
/// if it has one.
struct Cast {
    param: usize,
    cast: Option<std::ops::Range<usize>>,
}

/// Every place `sql` names a parameter. `None` for text with quotes or
/// comments, where a `$1` may be something else.
fn bytea_casts(sql: &str) -> Option<Vec<Cast>> {
    let b = sql.as_bytes();
    if b.contains(&b'\'') || b.contains(&b'"') || sql.contains("--") || sql.contains("/*") || sql.contains("$$") {
        return None;
    }
    let blank = |mut i: usize| {
        while b.get(i).is_some_and(u8::is_ascii_whitespace) {
            i += 1;
        }
        i
    };
    let name = |c: Option<&u8>| c.is_some_and(|c| c.is_ascii_alphanumeric() || matches!(*c, b'_' | b'$') || *c >= 0x80);
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] != b'$' || (i > 0 && name(b.get(i - 1))) {
            i += 1;
            continue;
        }
        let digits = b[i + 1..].iter().take_while(|c| c.is_ascii_digit()).count();
        let end = i + 1 + digits;
        // `$tag$`.
        if digits == 0 || name(b.get(end)) {
            return None;
        }
        let param = sql[i + 1..end].parse().ok()?;
        let cast = Some(blank(end))
            .filter(|&at| b[at..].starts_with(b"::"))
            .map(|at| blank(at + 2))
            .filter(|&at| b.get(at..at + 5).is_some_and(|w| w.eq_ignore_ascii_case(b"bytea")) && !name(b.get(at + 5)))
            .map(|at| at + 5)
            // `bytea[]`, `bytea.x`, and a value cast again.
            .filter(|&at| !matches!(b.get(blank(at)), Some(b'[' | b'.' | b':' | b'(')))
            .map(|at| end..at);
        i = cast.as_ref().map_or(end, |c| c.end);
        out.push(Cast { param, cast });
    }
    Some(out)
}

/// Whether the statement names `$param`, and casts it wherever it does.
fn always_cast(casts: &[Cast], param: usize) -> bool {
    let mut named = casts.iter().filter(|c| c.param == param).peekable();
    named.peek().is_some() && named.all(|c| c.cast.is_some())
}

/// `sql` without the `::bytea` of the parameters `which` picks.
fn without_casts(sql: &str, which: impl Fn(usize) -> bool) -> std::borrow::Cow<'_, str> {
    let casts = bytea_casts(sql).unwrap_or_default();
    if !casts.iter().any(|c| c.cast.is_some() && which(c.param)) {
        return sql.into();
    }
    let mut out = String::with_capacity(sql.len());
    let mut from = 0;
    for cast in casts.into_iter().filter(|c| which(c.param)).filter_map(|c| c.cast) {
        out.push_str(&sql[from..cast.start]);
        from = cast.end;
    }
    out.push_str(&sql[from..]);
    out.into()
}

/// `sql` with its values written in, the large ones as stand-ins that hold
/// for as long as the second part lives, and the parameters as they then
/// are; `None` when the statement has no such value.
pub(super) async fn set_aside(
    database: &rclite::Arc<Database>,
    state: &SessionState,
    sql: &str,
    params: &Arc<[BoundParam]>,
) -> Option<(String, Vec<SetAside>, Arc<[BoundParam]>)> {
    let large = is_large;
    if !params.iter().any(large) {
        return None;
    }
    // A peer is sent the statement's text, where a stand-in means nothing.
    if !enabled() || !state.temp_tables.is_empty() || database.replication.is_active() {
        return None;
    }
    let (table, stored) = stored_params(&without_casts(sql, |_| true))?;
    {
        let view = database.schema_view(&table)?;
        let schema = view.schema();
        if schema.special != Default::default()
            || !schema.checks.is_empty()
            || !schema.generated.is_empty()
            || !schema.json_columns.is_empty()
        {
            return None;
        }
        for (at, _) in params.iter().enumerate().filter(|(_, p)| large(p)) {
            let mut columns = stored.iter().filter(|(n, _)| *n == at + 1);
            let (Some((_, column)), None) = (columns.next(), columns.next()) else { return None };
            let field = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))?;
            let keyed = field.is_unique
                || schema.primary_key.as_ref().is_some_and(|k| k.eq_ignore_ascii_case(column))
                || schema.unique_keys.iter().any(|k| !k.is_deleted && k.columns.iter().any(|c| c.eq_ignore_ascii_case(column)))
                || schema.secondary_indexes.iter().any(|i| !i.is_deleted)
                || schema.foreign_keys.iter().any(|f| f.columns.iter().any(|c| c.eq_ignore_ascii_case(column)));
            if field.db_type != DbType::BYTEA || keyed {
                return None;
            }
        }
    }
    let mut held = Vec::new();
    let mut replaced: Vec<BoundParam> = Vec::with_capacity(params.len());
    for (at, param) in params.iter().enumerate() {
        replaced.push(if large(param) {
            let (guard, stand_in) = SetAside::new(params, at);
            held.push(guard);
            BoundParam { value: Some(stand_in), ..*param }
        } else {
            param.clone()
        });
    }
    // A `bytea` is what each of these is: cast to it, it is the same value,
    // which the cast would read, and write out as text again.
    let sql = without_casts(sql, |n| n.checked_sub(1).and_then(|at| params.get(at)).is_some_and(large));
    let text = told_by_type(database, &sql, |told| crate::pg_params::inline_params_told(&sql, &replaced, told)).ok()?;
    if crate::core::column_crypto::touches(database, &text)
        || trigger_exec::triggered_write(database, state, &text).await.is_some()
        || (!state.principal.may_administer()
            && !matches!(
                crate::core::rql::policies::context(
                    database,
                    &text,
                    &crate::core::rql::policies::Actor { role: &state.principal.name, superuser: false },
                    state.current_tx(),
                )
                .await,
                Ok(None)
            ))
    {
        return None;
    }
    crate::core::set_aside::USED.fetch_add(held.len() as u64, std::sync::atomic::Ordering::Relaxed);
    Some((text, held, Arc::from(replaced)))
}

/// The table a plain write names, and the parameters it stores as they are,
/// each with its column; `None` for a statement of any other shape.
fn stored_params(sql: &str) -> Option<(String, Vec<(usize, String)>)> {
    // Quoted names are read unquoted: nothing else is quoted in this shape,
    // and a name that does not match a column is refused later.
    if sql.contains('\'') {
        return None;
    }
    let unquoted = sql.replace('"', "");
    let tokens = tokens(&unquoted)?;
    let mut r = Reader { tokens: &tokens, at: 0 };
    let mut stored = Vec::new();
    let table;
    if r.word("INSERT") {
        (r.word("INTO")).then_some(())?;
        table = r.name()?;
        let columns = r.names()?;
        (r.word("VALUES") && r.punct(b'(')).then_some(())?;
        for (i, column) in columns.iter().enumerate() {
            (i == 0 || r.punct(b',')).then_some(())?;
            stored.push((r.param()?, column.clone()));
        }
        r.punct(b')').then_some(())?;
        if r.word("ON") {
            r.word("CONFLICT").then_some(())?;
            if r.peek_punct(b'(') {
                r.names()?;
            }
            r.word("DO").then_some(())?;
            if !r.word("NOTHING") {
                (r.word("UPDATE") && r.word("SET")).then_some(())?;
                loop {
                    let to = r.name()?;
                    (r.punct(b'=') && r.word("EXCLUDED") && r.punct(b'.')).then_some(())?;
                    r.name()?.eq_ignore_ascii_case(&to).then_some(())?;
                    if !r.punct(b',') {
                        break;
                    }
                }
            }
        }
    } else {
        r.word("UPDATE").then_some(())?;
        table = r.name()?;
        r.word("SET").then_some(())?;
        loop {
            let column = r.name()?;
            r.punct(b'=').then_some(())?;
            stored.push((r.param()?, column));
            if !r.punct(b',') {
                break;
            }
        }
        r.word("WHERE").then_some(())?;
        loop {
            r.name()?;
            r.punct(b'=').then_some(())?;
            // Compared, not stored: a large value here is refused by not
            // being the one parameter of one column.
            let compared = r.param()?;
            stored.push((compared, String::new()));
            if !r.word("AND") {
                break;
            }
        }
    }
    r.punct(b';');
    (r.at == tokens.len()).then_some((table, stored))
}

struct Reader<'a> {
    tokens: &'a [Token<'a>],
    at: usize,
}

impl Reader<'_> {
    fn word(&mut self, word: &str) -> bool {
        let is = matches!(self.tokens.get(self.at), Some(Token::Word(w)) if w.eq_ignore_ascii_case(word));
        self.at += is as usize;
        is
    }

    fn peek_punct(&self, c: u8) -> bool {
        self.tokens.get(self.at) == Some(&Token::Punct(c))
    }

    fn punct(&mut self, c: u8) -> bool {
        let is = self.peek_punct(c);
        self.at += is as usize;
        is
    }

    fn name(&mut self) -> Option<String> {
        let Some(Token::Word(w)) = self.tokens.get(self.at) else { return None };
        self.at += 1;
        Some(w.to_string())
    }

    fn names(&mut self) -> Option<Vec<String>> {
        self.punct(b'(').then_some(())?;
        let mut names = vec![self.name()?];
        while self.punct(b',') {
            names.push(self.name()?);
        }
        self.punct(b')').then_some(names)
    }

    fn param(&mut self) -> Option<usize> {
        let Some(Token::Param(n)) = self.tokens.get(self.at) else { return None };
        self.at += 1;
        Some(*n)
    }
}

#[cfg(test)]
mod tests {
    use super::{always_cast, bytea_casts, bytea_of_text, decodes, read_decoded, stored_params, without_casts};
    use crate::pg_params::{BoundParam, OID_BYTEA};

    #[test]
    fn a_value_only_decoded_is_read_once() {
        let read = |sql: &str| decodes(sql).map(|(t, n)| (t, n.iter().map(|(n, hex)| format!("{n}{hex}")).collect::<Vec<_>>().join(" ")));
        assert_eq!(
            read("INSERT INTO t (k, v) VALUES ($1, Decode ( $2 :: TEXT , 'HEX' )) ON CONFLICT DO NOTHING"),
            Some(("INSERT INTO t (k, v) VALUES ($1, $2::bytea) ON CONFLICT DO NOTHING".to_string(), "2true".to_string()))
        );
        assert_eq!(
            read("SELECT length(decode($1,'base64')), md5(decode($2,'hex'))"),
            Some(("SELECT length($1::bytea), md5($2::bytea)".to_string(), "1false 2true".to_string()))
        );
        for other in [
            "SELECT decode($1, 'escape')",
            "SELECT decode($1, $2)",
            "SELECT decode($1 || 'a', 'hex')",
            "SELECT decode($1, 'hex'), $1",
            "SELECT decode($1, 'hex'), decode($1, 'base64')",
            "SELECT my.decode($1, 'hex')",
            "SELECT mydecode($1, 'hex')",
            "SELECT 'x', decode($1, 'hex')",
            "SELECT ' decode($1, ''hex'') '",
            "SELECT \"decode($1, 'hex')\"",
            "SELECT decode($1, 'hex') -- as bytes",
            "SELECT 1",
        ] {
            assert_eq!(read(other), None, "{other}");
        }

        let text = |v: String, oid| BoundParam { value: Some(v.into_bytes()), format: 0, oid };
        let sql = "INSERT INTO t (k, v) VALUES ($1, decode($2, 'hex'))";
        let (_, now) = read_decoded(sql, &[text("k".into(), 25), text("0aFf".repeat(200_000), 0)]).expect("decoded");
        assert_eq!((now[0].value.as_deref(), now[0].oid), (Some(&b"k"[..]), 25));
        assert_eq!((now[1].oid, now[1].format), (OID_BYTEA, 1));
        assert!(now[1].value.as_deref() == Some(&[0x0a, 0xff].repeat(200_000)[..]));
        // Not hexadecimal, an odd digit, small, or bound as `bytea`: the
        // statement's to read.
        for p in [text("0g".repeat(200_000), 25), text("0".repeat(400_001), 25), text("00".into(), 25), text("00".repeat(200_000), OID_BYTEA)] {
            assert!(read_decoded(sql, &[text("k".into(), 25), p]).is_none());
        }
    }

    #[test]
    fn a_cast_is_found_where_it_is_one() {
        let sql = "INSERT INTO t (k, v) VALUES ($1 , $2 :: BYTEA) ON CONFLICT (k) DO NOTHING";
        assert_eq!(without_casts(sql, |_| true), "INSERT INTO t (k, v) VALUES ($1 , $2) ON CONFLICT (k) DO NOTHING");
        assert_eq!(without_casts("VALUES ($1::bytea, $2::bytea)", |n| n == 2), "VALUES ($1::bytea, $2)");
        let always = |sql: &str, n| always_cast(&bytea_casts(sql).unwrap_or_default(), n);
        assert!(always(sql, 2) && !always(sql, 1) && !always(sql, 3));
        assert!(always("SELECT length($1::bytea), md5($1::bytea)", 1));
        for other in [
            "SELECT $1::bytea, $1",
            "SELECT $1::bytea[]",
            "SELECT $1::bytea::text",
            "SELECT $1::byteas",
            "SELECT $1::text",
            "SELECT '$1::bytea'",
            "SELECT $$ $1::bytea $$",
            "SELECT $a$ $1::bytea $a$",
            "SELECT 1 -- $1::bytea",
        ] {
            assert!(!always(other, 1), "{other}");
            if !other.contains("$1::bytea,") {
                assert_eq!(without_casts(other, |_| true), other);
            }
        }
    }

    #[test]
    fn text_is_read_as_byteain_reads_it() {
        for text in ["\\x", "\\x00ffAb", "\\x00 ff\n01", "a\\\\b\\001", "", "plain"] {
            assert_eq!(bytea_of_text(text.into()), Ok(crate::core::value_codec::byteain(text).expect("a bytea")), "{text:?}");
        }
        for text in ["\\x0", "\\x0g", "\\x0 0", "a\\b"] {
            assert_eq!(bytea_of_text(text.into()), Err(text.as_bytes().to_vec()), "{text:?}");
        }
        assert_eq!(bytea_of_text(vec![0xff, 0xfe]), Err(vec![0xff, 0xfe]));
    }

    #[test]
    fn only_a_write_that_hands_its_values_on_unread() {
        let read = |sql: &str| {
            stored_params(sql).map(|(t, s)| (t, s.into_iter().map(|(n, c)| format!("{n}{c}")).collect::<Vec<_>>().join(" ")))
        };
        let plain = Some(("t".to_string(), "1k 2v".to_string()));
        assert_eq!(read("INSERT INTO t (k, v) VALUES ($1, $2)"), plain);
        assert_eq!(read("INSERT INTO t (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v"), plain);
        assert_eq!(read("insert into \"t\" (\"k\", \"v\") values ($1, $2) on conflict do nothing;"), plain);
        assert_eq!(read("UPDATE t SET v = $2 WHERE k = $1"), Some(("t".to_string(), "2v 1".to_string())));
        for other in [
            "INSERT INTO t VALUES ($1, $2)",
            "INSERT INTO t (k, v) VALUES ($1, $2) RETURNING v",
            "INSERT INTO t (k, v) VALUES ($1, $2), ($3, $4)",
            "INSERT INTO t (k, v) VALUES ($1, sha256($2))",
            "INSERT INTO t (k, v) VALUES ($1, $2::text)",
            "INSERT INTO t (k, v) SELECT $1, $2",
            "INSERT INTO t (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET w = EXCLUDED.v",
            "INSERT INTO t (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v WHERE t.v <> EXCLUDED.v",
            "UPDATE t SET v = v + $1 WHERE k = $2",
            "UPDATE t SET v = $1 WHERE k > $2",
            "SELECT $1",
        ] {
            assert_eq!(read(other), None, "{other}");
        }
    }
}
