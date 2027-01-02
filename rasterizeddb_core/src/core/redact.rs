//! Cutting a statement's text at the point where a secret starts.
//!
//! Every surface that keeps or copies statement text needs this, and they do
//! not all live behind the same feature — the statement log is optional, the
//! server log is not. So it is here rather than inside
//! [`crate::core::query_stats`], with one implementation and one set of tests,
//! reachable from anywhere.
//!
//! # Why a keyword cut rather than a parser
//!
//! Deliberately cruder than parsing. Two grammars put a credential in statement
//! text today — role management (`PASSWORD`) and per-store S3 credentials
//! (`STORAGE ADD STORE … WITH (ACCESS_KEY_ID = '…', SECRET_ACCESS_KEY = '…')`)
//! — and a third added later should be redacted by this without anyone
//! remembering to come back here. A parser would have to be taught each one.
//!
//! # Why the cut takes everything after it
//!
//! The credential options live in one comma-separated `WITH (…)` clause, so
//! cutting at the *earliest* match removes every later one. That is what makes
//! the keyword list survivable when it drifts from the grammar: a spelling
//! added to [`crate::core::storage::kv_sql`] and not added here is still
//! covered as long as one of its siblings appears first.
//!
//! What is left still identifies the statement, which is the point of
//! truncating rather than dropping the record — an operator can see *that* a
//! store was configured without being handed its keys.

/// Keywords after which a statement is carrying something that must not be
/// stored, copied or logged. Matched as whole words, case-insensitively.
///
/// The source of truth for the store spellings is `ACCESS_KEY_OPTIONS` /
/// `SECRET_KEY_OPTIONS` / `SESSION_TOKEN_OPTIONS` in
/// `crate::core::storage::kv_sql`; they are repeated rather than imported
/// because that module is behind a feature and this must not be.
///
/// The bare words `SECRET` and `TOKEN` are included on purpose, and they are
/// not only option names: a statement with a column called `token` is very
/// likely carrying a session token in a literal. Truncating an ordinary query
/// costs a log line; not truncating that one costs the token.
pub const SECRET_BEARING: &[&str] = &[
    "PASSWORD",
    "ACCESS_KEY_ID",
    "ACCESS_KEY",
    "SECRET_ACCESS_KEY",
    "SECRET_KEY",
    "SECRET",
    "SESSION_TOKEN",
    "TOKEN",
    // MySQL's password clause, `CREATE USER … IDENTIFIED [WITH plugin] BY 'x'`,
    // which holds none of the words above.
    "IDENTIFIED",
    // What libpq, drivers and key files call one, in a connection string.
    "PASSWD",
    "PGPASSWORD",
    "SSLPASSWORD",
    "PASSPHRASE",
];

/// `sql` with everything from the first secret onward removed: a
/// secret-bearing keyword, the password of a connection URI, or a `KV` or
/// `VAULT` statement, wherever in the text it stands.
///
/// Returns the statement unchanged when it carries none, which is every
/// ordinary one — the cost is a scan of the text per surface that stores it.
pub fn statement(sql: &str) -> String {
    // A statement about a table with an encrypted column: its literals are
    // the plaintext the column encrypts (`INSERT … VALUES (…, '123-45-6789')`),
    // and every place that keeps the text kept them too.
    if crate::core::column_crypto::names_any(sql) {
        let blanked = blank_literals(sql);
        return match earliest_cut(&blanked, blanked.len()) {
            Some(cut) => cut_text(&blanked, cut),
            None => blanked,
        };
    }
    match earliest_cut(sql, sql.len()) {
        Some(cut) => cut_text(sql, cut),
        None => sql.to_string(),
    }
}

/// Where the first secret of `sql` starts, and what stands in for the text
/// from there on. Only one that starts before the byte `limit` counts.
fn earliest_cut(sql: &str, limit: usize) -> Option<(usize, String)> {
    let window = sql.len().min(limit.saturating_add(KEYWORD_MAX_LEN + 2));
    let mut best = earliest_secret(&sql.as_bytes()[..window])
        .filter(|&(at, _)| at < limit)
        .map(|(at, word)| (at, format!("{word} <redacted>")));
    if let Some(at) = uri_password(sql, best.as_ref().map_or(limit, |b| b.0)) {
        best = Some((at, "<redacted>".to_string()));
    }
    if let Some(at) = store_command(sql, best.as_ref().map_or(limit, |b| b.0)) {
        // First of the text, it is kept without the space before it.
        let from = if sql[..at].trim_start().is_empty() { 0 } else { at };
        best = Some((from, store_command_kept(&sql[at..])));
    }
    best
}

/// `sql` up to a cut of [`earliest_cut`], and what stands in for the rest.
fn cut_text(sql: &str, (at, kept): (usize, String)) -> String {
    if at == 0 { kept } else { format!("{}{kept}", &sql[..at]) }
}

/// Where the password of the first connection URI of `sql` starts
/// (`postgres://user:pass@host/db`, as `IMPORT` takes one), before `limit`.
///
/// `IMPORT` allows any character in the password, so for its schemes
/// whatever follows the first colon is taken for one. Another scheme's needs
/// its `@` before the path: `http://host:8080/` holds none.
fn uri_password(sql: &str, limit: usize) -> Option<usize> {
    let b = sql.as_bytes();
    let mut from = 0;
    while let Some(found) = memchr::memmem::find(&b[from..], b"://") {
        let scheme_end = from + found;
        if scheme_end >= limit {
            return None;
        }
        let start = scheme_end + 3;
        let ends_with = |s: &[u8]| scheme_end >= s.len() && b[scheme_end - s.len()..scheme_end].eq_ignore_ascii_case(s);
        let postgres = ends_with(b"postgres") || ends_with(b"postgresql");
        let mut colon = None;
        let mut i = start;
        while i < b.len() {
            match b[i] {
                b'\'' | b'"' | b'/' => break,
                c if c.is_ascii_whitespace() => break,
                b':' if colon.is_none() => {
                    colon = Some(i + 1);
                    if postgres {
                        break;
                    }
                }
                b'@' => break,
                _ => {}
            }
            i += 1;
        }
        if let Some(at) = colon.filter(|_| postgres || b.get(i) == Some(&b'@')) {
            return (at < limit).then_some(at);
        }
        from = start;
    }
    None
}

thread_local! {
    /// The database whose statement is being cut ([`in_database`]).
    static DATABASE: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// Runs `f`, which cuts or judges statement text, for a statement of the
/// database `name`: only that database's encrypted columns decide then.
/// Outside of it every database's do, which keeps a value out of the log but
/// lets one database's text depend on another's tables. While no database
/// has one there is nothing to decide, and the name is not kept.
#[inline]
pub fn in_database<R>(name: &str, f: impl FnOnce() -> R) -> R {
    if crate::core::column_crypto::any() { keeping(name, f) } else { f() }
}

fn keeping<R>(name: &str, f: impl FnOnce() -> R) -> R {
    struct Back(Option<String>);
    impl Drop for Back {
        fn drop(&mut self) {
            let before = self.0.take();
            DATABASE.with(|d| *d.borrow_mut() = before);
        }
    }
    let _back = Back(DATABASE.with(|d| d.borrow_mut().replace(name.to_string())));
    f()
}

/// The database [`in_database`] said, if a caller did.
pub fn current_database() -> Option<String> {
    DATABASE.with(|d| d.borrow().clone())
}

static LOG_VALUES: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

/// Whether the server log keeps the values written into a statement's text
/// (`--log-statement-values`). On by default, as PostgreSQL's log does. A
/// hosted server turns it off: a failed `INSERT` would otherwise copy the
/// customer's rows into the operator's log.
pub fn set_log_values(on: bool) {
    LOG_VALUES.store(on, std::sync::atomic::Ordering::Relaxed);
}

/// See [`set_log_values`].
pub fn log_values() -> bool {
    LOG_VALUES.load(std::sync::atomic::Ordering::Relaxed)
}

/// `sql` as the server log may show it: [`statement`], and with
/// [`log_values`] off its string literals blanked as well.
pub fn for_log(sql: &str) -> String {
    if log_values() { statement(sql) } else { statement(&blank_literals(sql)) }
}

/// Whether [`statement`] keeps `text` as it is: nothing in it is a secret's
/// keyword, a store command or the name of a table with an encrypted
/// column. For a caller that keeps a statement in pieces (its text and its
/// values apart) and has to know, piece by piece, that putting them together
/// later gives text this module would not have changed.
pub(crate) fn keeps(text: &str) -> bool {
    !crate::core::column_crypto::names_any(text) && earliest_cut(text, text.len()).is_none()
}

/// What `statement(sql)` would be after keeping only its first `max_chars`
/// characters (with `…` appended when anything was cut), without copying or
/// scanning the whole of a large statement first.
///
/// Byte-identical to cutting the output of [`statement`]: pinned by
/// `bounded_matches_redact_then_truncate`. The scan covers the kept prefix
/// plus the longest keyword's length and one boundary byte, so a keyword that
/// *starts* before the cut is judged exactly as on the whole text — including
/// whether the byte after it continues the word. A keyword that starts at or
/// after the cut changes nothing kept, since redaction only ever removes text
/// from the keyword onwards. So no secret can straddle the cut: either its
/// keyword is before it and the text is cut there, or none of it is kept.
pub fn statement_bounded(sql: &str, max_chars: usize) -> String {
    if crate::core::column_crypto::names_any(sql) {
        return cut_chars(statement(sql), max_chars);
    }
    // The byte where the `max_chars`-th character starts, if there is one.
    let cut = sql.char_indices().nth(max_chars).map(|(i, _)| i);
    match earliest_cut(sql, cut.unwrap_or(sql.len())) {
        // At most `max_chars` + what stands in for the rest: cheap to cut.
        Some(found) => cut_chars(cut_text(sql, found), max_chars),
        None => match cut {
            None => sql.to_string(),
            Some(c) => {
                let mut kept = String::with_capacity(c + '…'.len_utf8());
                kept.push_str(&sql[..c]);
                kept.push('…');
                kept
            }
        },
    }
}

/// `sql` with the text of every string literal replaced by `<redacted>`,
/// its quotes kept: `'…'` (a doubled quote inside), `E'…'` (backslash
/// escapes too) and `$tag$…$tag$`. A literal never closed is blanked to the
/// end. Quoted identifiers (`"…"`) are kept.
pub fn blank_literals(sql: &str) -> String {
    let b = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    let mut copied = 0;
    while i < b.len() {
        match b[i] {
            b'"' => {
                // An identifier: skipped whole, `""` inside it.
                i += 1;
                while i < b.len() {
                    if b[i] == b'"' {
                        if b.get(i + 1) == Some(&b'"') {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                i += 1;
            }
            b'\'' => {
                let escapes = i > 0 && matches!(b[i - 1], b'E' | b'e') && (i < 2 || !is_ident_byte(b[i - 2]));
                out.push_str(&sql[copied..=i]);
                let mut j = i + 1;
                let mut closed = None;
                while j < b.len() {
                    match b[j] {
                        b'\\' if escapes => j += 2,
                        b'\'' if b.get(j + 1) == Some(&b'\'') => j += 2,
                        b'\'' => {
                            closed = Some(j);
                            break;
                        }
                        _ => j += 1,
                    }
                }
                out.push_str("<redacted>");
                match closed {
                    Some(end) => {
                        out.push('\'');
                        i = end + 1;
                    }
                    None => i = b.len(),
                }
                copied = i;
            }
            b'$' if i == 0 || !is_ident_byte(b[i - 1]) => {
                // `$tag$`: a tag of identifier bytes (or none), then the body
                // to the same tag. `$1` is a parameter, not a quote.
                let mut t = i + 1;
                while t < b.len() && is_ident_byte(b[t]) && !b[t].is_ascii_digit() {
                    t += 1;
                }
                if t < b.len() && b[t] == b'$' {
                    let tag = &sql[i..=t];
                    out.push_str(&sql[copied..=t]);
                    out.push_str("<redacted>");
                    match sql[t + 1..].find(tag) {
                        Some(at) => {
                            out.push_str(tag);
                            i = t + 1 + at + tag.len();
                        }
                        None => i = b.len(),
                    }
                    copied = i;
                } else {
                    i += 1;
                }
            }
            _ => i += 1,
        }
    }
    if copied < b.len() {
        out.push_str(&sql[copied..]);
    }
    out
}

/// Where the first `KV …` or `VAULT …` statement of `sql` starts, before
/// `limit`.
///
/// Keyword cutting cannot protect these. Their arguments are the
/// application's own keys and values, and a key is as likely as a value to be
/// a secret: `session:<token>`, `reset:<one-time-code>`. Checked here rather
/// than in the store's module because that module is behind a feature and
/// this must not be.
///
/// The statement may be any of a text with several, stand after a comment,
/// under `EXPLAIN` or `PREPARE`, or in a string a routine executes. So each
/// word `KV` and `VAULT` is looked at together with what is before it, and
/// one that only looks like a statement costs a log line.
fn store_command(sql: &str, limit: usize) -> Option<usize> {
    let b = sql.as_bytes();
    // Where the first of [`WRAPPING`] stands, once something asked.
    let mut wrapping: Option<Option<usize>> = None;
    // Both words hold a `v`, and little else in a statement does. `KV` has
    // it second, so one byte past the limit is read.
    for v in memchr::memchr2_iter(b'v', b'V', &b[..b.len().min(limit.saturating_add(1))]) {
        let (start, end) = if v > 0 && matches!(b[v - 1], b'k' | b'K') {
            (v - 1, v + 1)
        } else if b.get(v + 1..v + 5).is_some_and(|w| w.eq_ignore_ascii_case(b"ault")) {
            (v, v + 5)
        } else {
            continue;
        };
        if start >= limit {
            return None;
        }
        let ended = match b.get(end) {
            Some(b'/') => b.get(end + 1) == Some(&b'*'),
            Some(b'-') => b.get(end + 1) == Some(&b'-'),
            Some(&c) => c.is_ascii_whitespace() || c == 0x0b || c >= 0x80,
            None => false,
        };
        if ended && (start == 0 || !is_ident_byte(b[start - 1])) && starts_statement(sql, start, &mut wrapping) {
            return Some(start);
        }
    }
    None
}

/// Words that put a statement inside another: [`starts_statement`] takes a
/// quote, a closing parenthesis or `AS` for the start of one only after one
/// of them.
const WRAPPING: &[&str] = &["EXPLAIN", "PREPARE", "EXEC", "EXECUTE", "SP_EXECUTESQL", "FUNCTION", "PROCEDURE"];

/// Whether a statement may start at the byte `at`, by what is before it.
fn starts_statement(sql: &str, at: usize, wrapping: &mut Option<Option<usize>>) -> bool {
    let head = sql[..at].trim_end();
    let b = head.as_bytes();
    let Some(&last) = b.last() else { return true };
    // After a `--` comment: the line before holds one. Looked for backwards
    // from here, so each line is read for the one word after it.
    if sql[head.len()..at].contains(['\n', '\r']) {
        let line = memchr::memrchr2(b'\n', b'\r', b).map_or(0, |n| n + 1);
        if memchr::memmem::find(&b[line..], b"--").is_some() {
            return true;
        }
    }
    let mut wrapped = || {
        let first = *wrapping.get_or_insert_with(|| {
            let b = sql.as_bytes();
            let mut i = 0;
            while i < b.len() {
                let start = i;
                while i < b.len() && is_ident_byte(b[i]) {
                    i += 1;
                }
                if WRAPPING.iter().any(|w| w.as_bytes().eq_ignore_ascii_case(&b[start..i])) {
                    return Some(start);
                }
                i += 1;
            }
            None
        });
        first.is_some_and(|w| w < at)
    };
    match last {
        b';' => true,
        b'/' => b.len() > 1 && b[b.len() - 2] == b'*',
        b'\'' | b'$' | b')' => wrapped(),
        c if is_ident_byte(c) => {
            let start = b.iter().rposition(|&c| !is_ident_byte(c)).map_or(0, |n| n + 1);
            let word = |list: &[&str]| list.iter().any(|w| w.as_bytes().eq_ignore_ascii_case(&b[start..]));
            word(&["EXPLAIN", "ANALYZE", "ANALYSE", "VERBOSE", "BEGIN", "LOOP"]) || (word(&["AS", "THEN", "ELSE"]) && wrapped())
        }
        _ => false,
    }
}

/// What is kept of `rest`, which starts with a `KV` or `VAULT` statement
/// ([`store_command`]): `KV SET <redacted>`, and for a vault the vault and
/// its verb, `VAULT app_secrets SET <redacted>`. It says what ran, which is
/// what an operator reading the log needs. Every argument may be a secret or
/// a plaintext (`SET`'s value, `DECRYPT`'s input), so none is kept, nor
/// anything after them.
fn store_command_kept(rest: &str) -> String {
    // The next word and what follows it. A word glued to something else may
    // hold an argument and is not one.
    fn word(text: &str) -> Option<(&str, &str)> {
        let text = text.strip_prefix(|c: char| c.is_whitespace())?.trim_start();
        let end = text.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(text.len());
        let after = &text[end..];
        let ends = after.chars().next().is_none_or(|c| c.is_whitespace() || c == ';' || c == '\'');
        (end > 0 && ends).then_some((&text[..end], after))
    }
    let vault = matches!(rest.as_bytes()[0], b'v' | b'V');
    let (mut kept, mut left) = if vault { ("VAULT".to_string(), &rest[5..]) } else { ("KV".to_string(), &rest[2..]) };
    let words = if vault { 2 } else { 1 };
    for _ in 0..words {
        let Some((next, after)) = word(left) else { break };
        kept.push(' ');
        kept.push_str(next);
        left = after;
    }
    if !left.trim_matches(|c: char| c.is_whitespace() || c == ';').is_empty() {
        kept.push_str(" <redacted>");
    }
    kept
}

/// `text` kept to its first `max_chars` characters, `…` marking a cut.
fn cut_chars(mut text: String, max_chars: usize) -> String {
    if let Some((cut, _)) = text.char_indices().nth(max_chars) {
        text.truncate(cut);
        text.push('…');
    }
    text
}

/// The longest [`SECRET_BEARING`] keyword, in bytes.
const KEYWORD_MAX_LEN: usize = {
    let (mut i, mut m) = (0, 0);
    while i < SECRET_BEARING.len() {
        if SECRET_BEARING[i].len() > m {
            m = SECRET_BEARING[i].len();
        }
        i += 1;
    }
    m
};

/// The byte index and canonical spelling of the earliest whole-word,
/// case-insensitive occurrence of any [`SECRET_BEARING`] keyword.
///
/// One pass, no allocation. Every keyword consists only of identifier bytes,
/// so a whole-word occurrence — one whose neighbours both fail
/// [`is_ident_byte`] — is exactly a *maximal* run of identifier bytes that
/// equals the keyword. So only the starts of runs are visited — found 64 bytes
/// at a time, and only those beginning with a keyword's first letter — and each
/// such run is compared against the list; the first that is a keyword is the
/// answer.
///
/// This replaced a loop that upper-cased the whole statement once per keyword
/// and searched it, which on a 1 MB bulk `INSERT` was eight 1 MB copies per
/// surface that keeps statement text. The answer is the same by construction —
/// `redaction_matches_the_per_keyword_search` pins it against that loop.
///
/// The underscore counts as an identifier byte on purpose: `password_hash` is a
/// column, not a secret, and `SECRET_ACCESS_KEY` must not be cut short at
/// `SECRET`. See the `prefix-matching` note on why `is_ascii_alphanumeric`
/// alone is the wrong boundary.
fn earliest_secret(text: &[u8]) -> Option<(usize, &'static str)> {
    // Shortest and longest keyword, so most runs are rejected on length alone.
    // Derived from the list so a keyword added to it cannot fall outside them.
    const MIN_LEN: usize = {
        let (mut i, mut m) = (0, usize::MAX);
        while i < SECRET_BEARING.len() {
            if SECRET_BEARING[i].len() < m {
                m = SECRET_BEARING[i].len();
            }
            i += 1;
        }
        m
    };
    const MAX_LEN: usize = {
        let (mut i, mut m) = (0, 0);
        while i < SECRET_BEARING.len() {
            if SECRET_BEARING[i].len() > m {
                m = SECRET_BEARING[i].len();
            }
            i += 1;
        }
        m
    };
    // Whether the identifier run starting at `start` is a keyword. Runs longer
    // than the longest keyword are given up on after `MAX_LEN + 1` bytes.
    let keyword_at = |start: usize| -> Option<&'static str> {
        let limit = text.len().min(start + MAX_LEN + 1);
        let mut end = start + 1;
        while end < limit && IDENT[text[end] as usize] {
            end += 1;
        }
        let run = &text[start..end];
        if !(MIN_LEN..=MAX_LEN).contains(&run.len())
            || (end < text.len() && IDENT[text[end] as usize])
        {
            return None;
        }
        SECRET_BEARING
            .iter()
            .find(|w| w.as_bytes().eq_ignore_ascii_case(run))
            .copied()
    };
    // A run can only be a keyword if it starts with one of their first letters.
    let starts_like_a_keyword =
        |b: u8| SECRET_BEARING.iter().any(|w| w.as_bytes()[0] == (b & !0x20));

    let n = text.len();
    let mut i = 0usize;
    // 64 bytes at a time: a bit mask of identifier bytes, and of run starts
    // whose first letter could begin a keyword. On ordinary statement text the
    // second is almost always empty, and only its bits are looked at.
    //
    // SAFETY: both loads are inside `text` (`i + 64 <= n`); AVX2 is assumed
    // here as in `core::row::common` (target-cpu=x86-64-v3).
    #[cfg(target_arch = "x86_64")]
    unsafe {
        use std::arch::x86_64::*;
        #[inline(always)]
        unsafe fn masks(p: *const u8) -> (u32, u32) {
            unsafe {
                let x = _mm256_loadu_si256(p as *const __m256i);
                let in_range = |v: __m256i, lo: u8, hi: u8| {
                    _mm256_and_si256(
                        _mm256_cmpgt_epi8(v, _mm256_set1_epi8(lo as i8 - 1)),
                        _mm256_cmpgt_epi8(_mm256_set1_epi8(hi as i8 + 1), v),
                    )
                };
                // Bytes >= 0x80 are negative as `i8` and fall outside every
                // range, as they fail `is_ident_byte`.
                let folded = _mm256_or_si256(x, _mm256_set1_epi8(0x20));
                let ident = _mm256_or_si256(
                    _mm256_or_si256(in_range(folded, b'a', b'z'), in_range(x, b'0', b'9')),
                    _mm256_cmpeq_epi8(x, _mm256_set1_epi8(b'_' as i8)),
                );
                let mut first = _mm256_setzero_si256();
                for w in SECRET_BEARING {
                    let lower = w.as_bytes()[0] | 0x20;
                    first = _mm256_or_si256(
                        first,
                        _mm256_cmpeq_epi8(folded, _mm256_set1_epi8(lower as i8)),
                    );
                }
                (
                    _mm256_movemask_epi8(ident) as u32,
                    _mm256_movemask_epi8(first) as u32,
                )
            }
        }
        let p = text.as_ptr();
        let mut prev_ident = 0u64;
        while i + 64 <= n {
            let (lo_ident, lo_first) = masks(p.add(i));
            let (hi_ident, hi_first) = masks(p.add(i + 32));
            let ident = lo_ident as u64 | ((hi_ident as u64) << 32);
            let first = lo_first as u64 | ((hi_first as u64) << 32);
            let mut starts = ident & !((ident << 1) | prev_ident) & first;
            while starts != 0 {
                let at = i + starts.trailing_zeros() as usize;
                if let Some(word) = keyword_at(at) {
                    return Some((at, word));
                }
                starts &= starts - 1;
            }
            prev_ident = ident >> 63;
            i += 64;
        }
    }

    // The tail, and every byte on a target without the vector path.
    while i < n {
        let b = text[i];
        if IDENT[b as usize]
            && (i == 0 || !IDENT[text[i - 1] as usize])
            && starts_like_a_keyword(b)
        {
            if let Some(word) = keyword_at(i) {
                return Some((i, word));
            }
        }
        i += 1;
    }
    None
}

/// [`is_ident_byte`] as a table.
static IDENT: [bool; 256] = {
    let mut table = [false; 256];
    let mut b = 0;
    while b < 256 {
        table[b] = is_ident_byte(b as u8);
        b += 1;
    }
    table
};

#[inline]
const fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

#[cfg(test)]
mod tests {

    #[test]
    fn the_database_of_a_statement_is_known_only_while_it_is_cut() {
        assert_eq!(super::current_database(), None);
        super::keeping("a", || {
            assert_eq!(super::keeping("b", super::current_database).as_deref(), Some("b"));
            assert_eq!(super::current_database().as_deref(), Some("a"));
        });
        assert_eq!(super::current_database(), None);
    }

    #[test]
    fn the_log_keeps_no_values_when_told_not_to() {
        let sql = "INSERT INTO t (id, note) VALUES (7, 'Мек предпазен гръб'), (8, $$x$$)";
        assert_eq!(super::for_log(sql), sql);
        super::set_log_values(false);
        let logged = super::for_log(sql);
        let secret = super::for_log("ALTER ROLE a PASSWORD 'p' -- 'x'");
        super::set_log_values(true);
        assert_eq!(logged, "INSERT INTO t (id, note) VALUES (7, '<redacted>'), (8, $$<redacted>$$)");
        assert!(!secret.contains("'p'") && secret.contains("<redacted>"));
    }

    #[test]
    fn a_vault_statement_keeps_only_its_vault_and_verb() {
        assert_eq!(statement("VAULT app SET SECRET 'db' = 'hunter2'"), "VAULT app SET <redacted>");
        assert_eq!(statement("vault app ENCRYPT KEY 'k' VALUE 'plain'"), "VAULT app ENCRYPT <redacted>");
        assert_eq!(statement("VAULT app LIST"), "VAULT app LIST");
        assert!(!statement_bounded("VAULT app DECRYPT KEY 'k' VALUE 'x'", 8).contains('x'));
    }

    use super::*;

    #[test]
    fn a_role_password_is_cut() {
        assert_eq!(
            statement("CREATE USER alice PASSWORD 's3cret'"),
            "CREATE USER alice PASSWORD <redacted>"
        );
        assert_eq!(
            statement("CREATE USER 'b9'@'%' IDENTIFIED BY 's3cret'"),
            "CREATE USER 'b9'@'%' IDENTIFIED <redacted>"
        );
        assert_eq!(
            statement("alter user b9 identified with caching_sha2_password by 's3cret'"),
            "alter user b9 IDENTIFIED <redacted>"
        );
        assert!(!super::keeps("ALTER USER b9 IDENTIFIED BY 's3cret'"));
        assert_eq!(
            statement("IMPORT FROM POSTGRES HOST 'h' USER 'u' PASSWORD 'p' INTO t"),
            "IMPORT FROM POSTGRES HOST 'h' USER 'u' PASSWORD <redacted>"
        );
    }

    /// The statement that writes S3 keys into a 0600 file. Every surface that
    /// keeps statement text would otherwise put them straight back into a
    /// readable one.
    #[test]
    fn store_credentials_are_cut_at_the_first_of_them() {
        let kept = statement(
            "STORAGE ADD STORE vault S3 WITH (ENDPOINT = 'http://127.0.0.1:9000', \
             BUCKET = 'b', ACCESS_KEY_ID = 'AKIAEXAMPLE', \
             SECRET_ACCESS_KEY = 'sh-hunter2', SESSION_TOKEN = 'tok-abc')",
        );
        for secret in ["AKIAEXAMPLE", "sh-hunter2", "tok-abc"] {
            assert!(!kept.contains(secret), "{secret} survived: {kept}");
        }
        // Still identifies the statement.
        assert!(kept.starts_with("STORAGE ADD STORE vault S3"), "{kept}");
    }

    #[test]
    fn every_spelling_is_caught_on_its_own() {
        for option in SECRET_BEARING {
            let sql = format!("STORAGE ADD STORE s S3 WITH ({} = 'leaked')", option);
            assert!(
                !statement(&sql).contains("leaked"),
                "{option}: {}",
                statement(&sql)
            );
        }
    }

    /// The implementation this replaced: one upper-cased copy and one search
    /// per keyword, earliest whole-word hit wins. Kept as the reference the
    /// one-pass scan must agree with byte for byte.
    fn reference_statement(sql: &str) -> String {
        fn find_word_ignore_case(text: &str, word: &str) -> Option<usize> {
            let upper = text.to_ascii_uppercase();
            let mut from = 0usize;
            while let Some(at) = upper[from..].find(word) {
                let start = from + at;
                let end = start + word.len();
                let before_ok = start == 0 || !is_ident_byte(upper.as_bytes()[start - 1]);
                let after_ok = end >= upper.len() || !is_ident_byte(upper.as_bytes()[end]);
                if before_ok && after_ok {
                    return Some(start);
                }
                from = end;
            }
            None
        }
        let mut earliest: Option<(usize, &str)> = None;
        for word in SECRET_BEARING {
            if let Some(at) = find_word_ignore_case(sql, word) {
                if earliest.is_none_or(|(best, _)| at < best) {
                    earliest = Some((at, word));
                }
            }
        }
        match earliest {
            Some((at, word)) => format!("{}{} <redacted>", &sql[..at], word),
            None => sql.to_string(),
        }
    }

    /// Generated statements built from keywords, near-misses, identifier bytes,
    /// separators and multibyte characters, compared against the old search.
    #[test]
    fn redaction_matches_the_per_keyword_search() {
        let pieces: &[&str] = &[
            "password", "PASSWORD", "PassWord", "password_hash", "xpassword", "passwords",
            "access_key_id", "ACCESS_KEY", "access_key_idx", "secret_access_key",
            "SECRET_KEY", "secret", "Secret", "secretive", "_secret", "session_token",
            "token", "TOKENS", "tok", "token1", "1token", "identified", "Identified_", "é", "日本", "😀", "Ω",
            " ", "\n", "\t", "(", ")", ",", "=", "'", "'x'", "_", "a", "Z", "9", "--", ";",
            "SELECT", "FROM", "WITH", "SET", "user", "ßecret",
        ];
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = |bound: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % bound as u64) as usize
        };
        for round in 0..50_000 {
            // Long enough, a quarter of the time, to run the 64-byte blocks.
            let len = next(if round % 4 == 0 { 60 } else { 12 });
            let mut sql = String::new();
            for _ in 0..len {
                sql.push_str(pieces[next(pieces.len())]);
            }
            assert_eq!(statement(&sql), reference_statement(&sql), "input: {sql:?}");
        }
        for sql in ["", "token", "TOKEN", "x token", "token x", "é token", "tokené"] {
            assert_eq!(statement(sql), reference_statement(sql), "input: {sql:?}");
        }
    }

    /// `cargo test --release -p rasterizeddb_core --lib -- --ignored
    /// redact_bench --nocapture`. A 1 MB bulk `INSERT` with no secret in it,
    /// the shape `query_stats::finish` sees on every load.
    #[test]
    #[ignore]
    fn redact_bench() {
        let mut sql = String::from("INSERT INTO events (id, name, payload) VALUES ");
        let mut i = 0u64;
        while sql.len() < 1 << 20 {
            sql.push_str(&format!("({i}, 'user_{i}', 'some payload text {i}'),"));
            i += 1;
        }
        sql.push_str("(0, 'x', 'y')");
        for round in 0..3 {
            let t = std::time::Instant::now();
            for _ in 0..20 {
                std::hint::black_box(reference_statement(std::hint::black_box(&sql)));
            }
            let old = t.elapsed() / 20;
            let t = std::time::Instant::now();
            for _ in 0..20 {
                std::hint::black_box(statement(std::hint::black_box(&sql)));
            }
            let new = t.elapsed() / 20;
            println!("round {round}: 1 MB INSERT  old {old:?}  new {new:?}");
        }
    }

    /// The old two-step: redact the whole text, then keep `max` characters.
    fn reference_bounded(sql: &str, max: usize) -> String {
        let text = statement(sql);
        if text.chars().count() <= max {
            return text;
        }
        let cut = text.char_indices().nth(max).map(|(i, _)| i).unwrap_or(text.len());
        let mut text = text;
        text.truncate(cut);
        text.push('…');
        text
    }

    #[test]
    fn kv_statements_keep_only_their_command() {
        assert_eq!(statement("KV SET session:abc123 'tok' EX 60"), "KV SET <redacted>");
        assert_eq!(statement("  kv get session:abc123;"), "KV get <redacted>");
        assert_eq!(statement("KV DBSIZE"), "KV DBSIZE");
        assert_eq!(statement("KV INFO;"), "KV INFO");
        assert_eq!(statement_bounded("KV HSET user:1 password hunter2", 5), "KV HS…");
        // Not a KV statement: unchanged rules apply.
        assert_eq!(statement("SELECT kv FROM t"), "SELECT kv FROM t");
        assert_eq!(statement("KVX SET a"), "KVX SET a");
    }

    /// Every place a store's statement can stand in a text, not the first
    /// word alone.
    #[test]
    fn a_store_statement_is_cut_wherever_it_stands() {
        for (sql, want) in [
            ("SELECT 1; KV SET s hunter2", "SELECT 1; KV SET <redacted>"),
            ("SELECT 1;\n\tkv set s hunter2; SELECT 2", "SELECT 1;\n\tKV set <redacted>"),
            ("SELECT 1;VAULT app SET SECRET 'db' = 'hunter2'", "SELECT 1;VAULT app SET <redacted>"),
            ("KV GET a; KV SET s hunter2", "KV GET <redacted>"),
            ("KV DBSIZE; KV SET s hunter2", "KV DBSIZE <redacted>"),
            ("/* c */ KV/*x*/SET s hunter2", "/* c */ KV <redacted>"),
            ("-- c\nKV SET s hunter2", "-- c\nKV SET <redacted>"),
            ("SELECT 1; -- c\n KV SET s hunter2", "SELECT 1; -- c\n KV SET <redacted>"),
            ("SELECT 1;\u{a0}VAULT app/**/SET/**/SECRET/**/'db'='hunter2'", "SELECT 1;\u{a0}VAULT <redacted>"),
            ("EXPLAIN KV GET hunter2", "EXPLAIN KV GET <redacted>"),
            ("EXPLAIN (ANALYZE) KV GET hunter2", "EXPLAIN (ANALYZE) KV GET <redacted>"),
            ("PREPARE p AS KV GET hunter2", "PREPARE p AS KV GET <redacted>"),
            ("DO ' BEGIN EXECUTE ''KV SET s hunter2''; END '", "DO ' BEGIN EXECUTE ''KV SET <redacted>"),
            ("DO $$ BEGIN EXECUTE $q$KV SET s hunter2$q$; END $$", "DO $$ BEGIN EXECUTE $q$KV SET <redacted>"),
            // An earlier secret cuts the later one with it.
            ("ALTER ROLE a PASSWORD 'x'; KV SET s hunter2", "ALTER ROLE a PASSWORD <redacted>"),
        ] {
            assert_eq!(statement(sql), want, "{sql}");
            assert!(!keeps(sql), "{sql}");
            for max in 0..sql.chars().count() + 12 {
                let bounded = statement_bounded(sql, max);
                assert_eq!(bounded, reference_bounded(sql, max), "{sql} at {max}");
                assert!(!bounded.contains("hunter"), "{sql} at {max}");
            }
        }
        for sql in [
            "SELECT kv FROM t",
            "UPDATE kv SET v = 1 WHERE k = 'a'",
            "SELECT a.x FROM orders AS kv WHERE kv.id = 1",
            "INSERT INTO notes VALUES ('kv store'), ('vault of gold')",
            "SELECT 1; SELECT * FROM kv WHERE a = 1",
            "SELECT count(*) kv FROM t",
            "SELECT vault FROM t",
        ] {
            assert_eq!(statement(sql), sql);
            assert!(keeps(sql), "{sql}");
        }
    }

    #[test]
    fn the_password_of_a_connection_uri_is_cut() {
        for (sql, want) in [
            (
                "IMPORT DATABASE FROM POSTGRES 'postgresql://bob:hunter2@db:5433/shop' INTO a",
                "IMPORT DATABASE FROM POSTGRES 'postgresql://bob:<redacted>",
            ),
            ("IMPORT FROM POSTGRES 'postgres://bob:a/b hunter2@db/d' INTO a", "IMPORT FROM POSTGRES 'postgres://bob:<redacted>"),
            ("SELECT 'redis://:hunter2@cache:6379'", "SELECT 'redis://:<redacted>"),
            ("SELECT 'host=h sslpassword=hunter2'", "SELECT 'host=h SSLPASSWORD <redacted>"),
        ] {
            assert_eq!(statement(sql), want, "{sql}");
            for max in 0..sql.len() + 12 {
                let bounded = statement_bounded(sql, max);
                assert_eq!(bounded, reference_bounded(sql, max), "{sql} at {max}");
                assert!(!bounded.contains("hunter"), "{sql} at {max}");
            }
        }
        for sql in ["SELECT 'http://host:8080/a@b'", "SELECT 'https://example.com/x'", "SELECT 'mailto://a@b:1'", "SELECT '://'"] {
            assert_eq!(statement(sql), sql);
        }
    }

    /// Bounded redaction must equal redact-then-truncate byte for byte, for
    /// every cut position — above all where a keyword, or a near-miss like
    /// `TOKENS`, straddles the cut.
    #[test]
    fn bounded_matches_redact_then_truncate() {
        let pieces: &[&str] = &[
            "password", "PASSWORD", "password_hash", "passwords", "SECRET_ACCESS_KEY",
            "secret", "secretive", "token", "TOKENS", "tok", "é", "日本", "😀", " ", "'x'",
            "(", ",", "=", "_", "a", "9", "SELECT", "hunter2",
        ];
        let mut state = 0x2545_F491_4F6C_DD1Du64;
        let mut next = |bound: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % bound as u64) as usize
        };
        for round in 0..40_000 {
            let len = next(if round % 4 == 0 { 50 } else { 10 });
            let mut sql = String::new();
            for _ in 0..len {
                sql.push_str(pieces[next(pieces.len())]);
            }
            let max = next(sql.chars().count() + 30);
            assert_eq!(
                statement_bounded(&sql, max),
                reference_bounded(&sql, max),
                "input: {sql:?} max {max}"
            );
        }
        // Every cut position through a keyword and its secret.
        let sql = "UPDATE t SET a = 1 WHERE b = 2 PASSWORD 'hunter2' TOKENS x";
        for max in 0..sql.len() + 3 {
            let got = statement_bounded(sql, max);
            assert_eq!(got, reference_bounded(sql, max), "max {max}");
            assert!(!got.contains("hunter"), "max {max}: {got}");
        }
    }

    /// A column that merely contains one of the words is not a secret.
    /// Every kind of string literal is blanked, its quotes kept; identifiers,
    /// parameters and the rest of the text are left as they are.
    #[test]
    fn literals_are_blanked_and_the_rest_kept() {
        for (sql, want) in [
            (
                "INSERT INTO pt (id, ssn) VALUES (1, '123-45-6789'), ($1, $2)",
                "INSERT INTO pt (id, ssn) VALUES (1, '<redacted>'), ($1, $2)",
            ),
            ("UPDATE pt SET ssn = 'o''brien' WHERE id = 1", "UPDATE pt SET ssn = '<redacted>' WHERE id = 1"),
            (r"SELECT E'a\'b', 'c'", "SELECT E'<redacted>', '<redacted>'"),
            ("SELECT $$x'y$$, $t$z$t$", "SELECT $$<redacted>$$, $t$<redacted>$t$"),
            (r#"SELECT "it's" FROM "p""t" WHERE a = 'v'"#, r#"SELECT "it's" FROM "p""t" WHERE a = '<redacted>'"#),
            ("SELECT 'never closed", "SELECT '<redacted>"),
            ("SELECT 'ünï', 'çödé'", "SELECT '<redacted>', '<redacted>'"),
            ("SELECT 1", "SELECT 1"),
        ] {
            assert_eq!(blank_literals(sql), want, "{sql}");
        }
    }

    #[test]
    fn an_ordinary_statement_is_left_alone() {
        for sql in [
            "SELECT password_hash FROM users",
            "SELECT * FROM tokens WHERE id = 1",
            "UPDATE t SET secretive = 1",
        ] {
            assert_eq!(statement(sql), sql, "wrongly truncated: {sql}");
        }
    }
}
