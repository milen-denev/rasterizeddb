//! The statement gate of a hosted service: the operator's deny-list and the
//! features switched on or off per shard and per tenant.
//!
//! ```text
//! deny_statement CREATE DATABASE
//! deny_statement COPY * PROGRAM
//! feature branching off
//! feature kv on
//! ```
//!
//! - **`deny_statement WORDS…`** refuses every statement whose words start
//!   with `WORDS` (case-insensitive). `*` stands for any number of words,
//!   so `COPY * PROGRAM` refuses `COPY t TO PROGRAM '…'`. Words are read
//!   past comments, string literals, dollar quotes and punctuation, and
//!   through `EXPLAIN [options]` and `PREPARE name [(types)] AS`, so neither
//!   wraps a refused statement past the list. A quoted identifier is never
//!   a keyword. The words after `KV` are the exception: its reader takes a
//!   command in quotes or in hex, so there they are read as it reads them.
//!   Strings and comments are read by the engine's own functions
//!   ([`readings`]).
//! - **`feature NAME on|off`** is this shard's default for a feature
//!   ([`FEATURES`]); a tenant's own setting (`CREATE TENANT … FEATURES
//!   (…)`, `ALTER TENANT … SET FEATURES (…)`) overrides it for that
//!   database. A feature off refuses its statements with `0A000`.
//!
//! The operator (a superuser of the operator's database) is held to
//! neither: the list keeps customers from statements, not the operator.
//! Everything here only refuses more; the security floor and strict tenant
//! mode hold underneath.

use std::borrow::Cow;

use rasterizeddb_core::core::sql_scan;

/// A feature a plan can switch: its name, its bit, and what it covers.
pub struct Feature {
    pub name: &'static str,
    pub bit: u32,
    pub covers: &'static str,
}

pub const BRANCHING: u32 = 1 << 0;
pub const KV: u32 = 1 << 1;
pub const LEDGER: u32 = 1 << 2;
pub const VAULT: u32 = 1 << 3;
pub const BROKER: u32 = 1 << 4;
pub const IMPORT: u32 = 1 << 5;
pub const LISTEN_NOTIFY: u32 = 1 << 6;
pub const ROLES: u32 = 1 << 7;
/// Not a statement gate: whether the shard's backup takes the database in
/// (`TenancyPolicy::backs_up`), sold per database.
pub const BACKUP: u32 = 1 << 8;
/// Not a statement gate either: a standby on another shard follows this
/// database's log, so its log is archived even without `backup` (sold per
/// database, like it).
pub const HA: u32 = 1 << 9;

/// No statement gates from here on: a column's type, a table's kind and a
/// routine's language are asked for where the definition is finished
/// (the core's `feature_gate`), since a statement's words do not tell them.
pub const SEARCH: u32 = 1 << 10;
pub const SEMANTIC_SEARCH: u32 = 1 << 11;
pub const VECTOR: u32 = 1 << 12;
pub const COLUMNAR: u32 = 1 << 13;
pub const JAVASCRIPT: u32 = 1 << 14;

/// Every feature a plan can switch.
pub const FEATURES: &[Feature] = &[
    Feature { name: "branching", bit: BRANCHING, covers: "CREATE/DROP/RESET/PROMOTE/MERGE BRANCH, SHOW BRANCH(ES)" },
    Feature { name: "kv", bit: KV, covers: "KV statements (the key/value store)" },
    Feature { name: "ledger", bit: LEDGER, covers: "CREATE LEDGER TABLE, ALTER LEDGER" },
    Feature { name: "vault", bit: VAULT, covers: "VAULT statements, CREATE/ALTER/DROP VAULT, ENCRYPTED WITH VAULT columns" },
    Feature { name: "broker", bit: BROKER, covers: "BROKER statements (topics, queues, exchanges)" },
    Feature { name: "import", bit: IMPORT, covers: "IMPORT … FROM another server" },
    Feature { name: "listen_notify", bit: LISTEN_NOTIFY, covers: "LISTEN, UNLISTEN, NOTIFY, pg_notify()" },
    Feature { name: "roles", bit: ROLES, covers: "CREATE/ALTER/DROP ROLE or USER inside the tenant's database" },
    Feature { name: "backup", bit: BACKUP, covers: "no statement: the shard's snapshots and archived log take this database in, so it can be restored to a point in time" },
    Feature { name: "ha", bit: HA, covers: "no statement: the database's log is archived for a standby on another shard to follow, so it can fail over there" },
    Feature { name: "search", bit: SEARCH, covers: "search_text columns: ranked search that forgives typos" },
    Feature { name: "semantic_search", bit: SEMANTIC_SEARCH, covers: "search_text columns declared semantic: search by meaning" },
    Feature { name: "vector", bit: VECTOR, covers: "vector, halfvec and sparsevec columns" },
    Feature { name: "columnar", bit: COLUMNAR, covers: "columnar, column-only, analytics and settling tables, .crdb files" },
    Feature { name: "javascript", bit: JAVASCRIPT, covers: "functions, procedures and triggers in JavaScript" },
];

pub const ALL: u32 = (1 << 15) - 1;

/// What is on where nothing says otherwise: all but JavaScript, which runs a
/// customer's own programs and is a preview.
pub const DEFAULT: u32 = ALL & !JAVASCRIPT;

/// Features that are a preview.
pub const PREVIEW: u32 = COLUMNAR | JAVASCRIPT;

/// The features a server before the switches above knows. It does not start
/// with another name in its tenants file, so the rest are kept beside it
/// (`tenants.rs`). Also those a statement's words are checked for.
pub const IN_TENANTS_FILE: u32 = (1 << 10) - 1;

/// The feature named `name`.
pub fn feature(name: &str) -> Option<&'static Feature> {
    FEATURES.iter().find(|f| f.name.eq_ignore_ascii_case(name))
}

/// A tenant's own settings over the shard's defaults: the bits it switches
/// on and the bits it switches off (never both for one bit).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Overrides {
    pub on: u32,
    pub off: u32,
}

impl Overrides {
    pub fn is_empty(&self) -> bool {
        self.on == 0 && self.off == 0
    }

    pub fn apply(&self, defaults: u32) -> u32 {
        (defaults | self.on) & !self.off
    }

    /// Those of `mask` only.
    pub fn only(&self, mask: u32) -> Overrides {
        Overrides { on: self.on & mask, off: self.off & mask }
    }

    /// Sets one feature on (`Some(true)`), off (`Some(false)`), or back to
    /// the shard's default (`None`).
    pub fn set(&mut self, bit: u32, on: Option<bool>) {
        self.on &= !bit;
        self.off &= !bit;
        match on {
            Some(true) => self.on |= bit,
            Some(false) => self.off |= bit,
            None => {}
        }
    }

    /// `kv=on,branching=off`, or `-` for none (the tenants file's column).
    pub fn to_text(&self) -> String {
        let parts: Vec<String> = FEATURES
            .iter()
            .filter_map(|f| {
                if self.on & f.bit != 0 {
                    Some(format!("{}=on", f.name))
                } else if self.off & f.bit != 0 {
                    Some(format!("{}=off", f.name))
                } else {
                    None
                }
            })
            .collect();
        if parts.is_empty() { "-".to_string() } else { parts.join(",") }
    }

    pub fn from_text(s: &str) -> Result<Overrides, String> {
        let mut o = Overrides::default();
        if s == "-" {
            return Ok(o);
        }
        for part in s.split(',').filter(|p| !p.is_empty()) {
            let (name, value) = part.split_once('=').ok_or_else(|| format!("{part:?}: write feature=on|off"))?;
            let f = feature(name).ok_or_else(|| unknown_feature(name))?;
            o.set(f.bit, Some(on_off(value)?));
        }
        Ok(o)
    }
}

pub fn unknown_feature(name: &str) -> String {
    let names: Vec<&str> = FEATURES.iter().map(|f| f.name).collect();
    format!("unknown feature {name:?} (one of {})", names.join(", "))
}

pub fn on_off(v: &str) -> Result<bool, String> {
    match v.trim().trim_matches('\'').to_ascii_lowercase().as_str() {
        "on" | "true" | "yes" | "1" => Ok(true),
        "off" | "false" | "no" | "0" => Ok(false),
        other => Err(format!("{other:?} is not on or off")),
    }
}

/// The names of the features in `mask`, comma-separated.
pub fn names(mask: u32) -> String {
    FEATURES.iter().filter(|f| mask & f.bit != 0).map(|f| f.name).collect::<Vec<_>>().join(",")
}

/// One `deny_statement` line: its words, upper-case, `*` for any run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DenyRule {
    pub words: Vec<String>,
}

impl DenyRule {
    pub fn parse(words: &[&str]) -> Result<DenyRule, String> {
        if words.is_empty() || words.iter().all(|w| *w == "*") {
            return Err("deny_statement names at least one word".to_string());
        }
        if words.iter().any(|w| *w != "*" && !w.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')) {
            return Err("deny_statement takes keywords (letters, digits, _) and *".to_string());
        }
        Ok(DenyRule { words: words.iter().map(|w| w.to_ascii_uppercase()).collect() })
    }

    pub fn matches(&self, stmt: &str) -> bool {
        readings(stmt).iter().any(|text| self.matches_text(text))
    }

    /// [`DenyRule::matches`] for one of a statement's [`readings`].
    fn matches_text(&self, stmt: &str) -> bool {
        glob(&self.words, statement_words(stmt))
            || self.words.first().is_some_and(|w| w == "KV" || w == "*")
                && kv_words(stmt).is_some_and(|w| glob(&self.words, w.iter().map(String::as_str)))
    }

    pub fn text(&self) -> String {
        self.words.join(" ")
    }
}

/// Whether the word stream `words` starts with `pattern`.
fn glob<'a>(pattern: &[String], mut words: impl Iterator<Item = &'a str> + Clone) -> bool {
    let Some((first, rest)) = pattern.split_first() else {
        return true;
    };
    if first == "*" {
        // `*` at the end matches what is left; otherwise try each start.
        if rest.is_empty() {
            return true;
        }
        loop {
            if glob(rest, words.clone()) {
                return true;
            }
            if words.next().is_none() {
                return false;
            }
        }
    }
    match words.next() {
        Some(w) if w.eq_ignore_ascii_case(first) => glob(rest, words),
        _ => false,
    }
}

/// The words of a `KV …` statement as the key/value store reads them
/// (`kv_cache::sql::tokenize`): `'CONFIG'` and `x'434f4e464947'` are the
/// command CONFIG, and `BINARY` before a command is not one. `None` for any
/// other statement. Text the store would refuse reads as whatever words it
/// gives. `stmt` is one of a statement's [`readings`]: the store too is given
/// its text without comments.
fn kv_words(stmt: &str) -> Option<Vec<String>> {
    let mut after = statement_words(stmt);
    if !after.next()?.eq_ignore_ascii_case("KV") {
        return None;
    }
    let s = &after.s[after.i..];
    let mut out = vec!["KV".to_string()];
    let mut i = 0;
    while i < s.len() {
        if s[i].is_ascii_whitespace() || s[i] == b';' {
            i += 1;
            continue;
        }
        let hex = matches!(s[i], b'x' | b'X') && s.get(i + 1) == Some(&b'\'');
        let mut word = Vec::new();
        if hex || s[i] == b'\'' {
            i += if hex { 2 } else { 1 };
            while i < s.len() {
                if s[i] != b'\'' {
                    word.push(s[i]);
                    i += 1;
                } else if !hex && s.get(i + 1) == Some(&b'\'') {
                    word.push(b'\'');
                    i += 2;
                } else {
                    i += 1;
                    break;
                }
            }
            if hex {
                let digit = |b: u8| (b as char).to_digit(16).unwrap_or(0) as u8;
                word = word.chunks(2).map(|p| digit(p[0]) << 4 | p.get(1).map_or(0, |b| digit(*b))).collect();
            }
        } else {
            while i < s.len() && !s[i].is_ascii_whitespace() && s[i] != b';' {
                word.push(s[i]);
                i += 1;
            }
        }
        out.push(String::from_utf8_lossy(&word).into_owned());
    }
    if out.get(1).is_some_and(|w| w.eq_ignore_ascii_case("BINARY")) {
        out.remove(1);
    }
    Some(out)
}

/// What the engine may make of `stmt`: its text with strings in their standard
/// form and without comments, by the engine's own functions. More than one
/// text where a nested comment is left open: the engine refuses it, and until
/// then one reader may end a comment at the first `*/` and another count them
/// (`sql_scan::block_comment_end`), so `/* /* */ CREATE DATABASE x` is a
/// statement to one and nothing to the other. Strings are made standard past
/// nested comments too, so what only the parser takes for code is without
/// that until the engine reads its own text again, which pgwire does and
/// the native protocol does not: both are here. A statement is refused when
/// any reading of it is.
pub fn readings(stmt: &str) -> Vec<Cow<'_, str>> {
    let bytes = stmt.as_bytes();
    // Nothing below changes most statements: one look at the bytes.
    if stmt.is_ascii() && !bytes.windows(2).any(|w| matches!(w, [b'-', b'-'] | [b'/', b'*'] | [b'e' | b'E', b'\''] | [b'$', _])) {
        return vec![Cow::Borrowed(stmt)];
    }
    // A text with an escape that does not decode is refused by the engine:
    // read as it is written.
    let mut text = sql_scan::normalize_string_literals(stmt).unwrap_or(Cow::Borrowed(stmt));
    // The engine trims and splits at every Unicode space, and `Words` takes
    // a non-ASCII character for a letter.
    let space = |c: char| !c.is_ascii() && c.is_whitespace();
    if text.contains(space) {
        text = Cow::Owned(text.replace(space, " "));
    }
    if !text.contains("--") && !text.contains("/*") {
        return vec![text];
    }
    let readers: [fn(&str) -> String; 2] = [to_the_first_end, without_nested_comments];
    let mut out: Vec<Cow<'_, str>> = Vec::new();
    for without_comments in readers {
        let mut read = without_comments(&text);
        // It settles at once but for a text made to differ.
        for _ in 0..4 {
            if !out.iter().any(|t| **t == *read) {
                out.push(Cow::Owned(read.clone()));
            }
            let again = match sql_scan::normalize_string_literals(&read) {
                Ok(t) => without_comments(&t),
                Err(_) => break,
            };
            if again == read {
                break;
            }
            read = again;
        }
    }
    out
}

/// `text` without its comments, a block comment read to the first `*/`.
fn to_the_first_end(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let (mut i, mut copied) = (0, 0);
    while i < bytes.len() {
        let end = match (bytes[i], bytes.get(i + 1)) {
            (b'-', Some(b'-')) => sql_scan::line_comment_end(bytes, i),
            (b'/', Some(b'*')) => bytes[i + 2..].windows(2).position(|w| w == b"*/").map_or(bytes.len(), |p| i + p + 4),
            // A standard string: `readings` has rewritten the others.
            (q @ (b'\'' | b'"'), _) => {
                i = bytes[i + 1..].iter().position(|b| *b == q).map_or(bytes.len(), |p| i + p + 2);
                continue;
            }
            _ => {
                i += 1;
                continue;
            }
        };
        out.push_str(&text[copied..i]);
        if bytes[i] == b'/' {
            out.push(' ');
        }
        i = end;
        copied = end;
    }
    out.push_str(&text[copied..]);
    out
}

/// `text` without its comments, read as nested ones (see [`readings`]).
fn without_nested_comments(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let (mut i, mut copied) = (0, 0);
    while i < bytes.len() {
        if let Some(end) = sql_scan::skip_comment(bytes, i) {
            out.push_str(&text[copied..i]);
            // As `strip_sql_comments` does: a block comment parts two words.
            if bytes[i] == b'/' {
                out.push(' ');
            }
            i = end.clamp(i + 1, bytes.len());
            copied = i;
        } else if let Some(end) = sql_scan::skip_quoted(bytes, i) {
            i = end.clamp(i + 1, bytes.len());
        } else {
            i += 1;
        }
    }
    out.push_str(&text[copied..]);
    out
}

/// The words of a statement, past what a wrapper adds (module docs). Of one
/// of its [`readings`]: a text as typed may hold strings this misreads.
pub fn statement_words(stmt: &str) -> Words<'_> {
    let mut w = Words { s: stmt.as_bytes(), text: stmt, i: 0 };
    loop {
        let mut probe = w.clone();
        match probe.next() {
            Some(first) if first.eq_ignore_ascii_case("EXPLAIN") => {
                // Its options, bare or in parentheses, up to the statement.
                loop {
                    let mut p = probe.clone();
                    match p.next() {
                        Some(o) if EXPLAIN_OPTIONS.iter().any(|k| o.eq_ignore_ascii_case(k)) => probe = p,
                        _ => break,
                    }
                }
                w = probe;
            }
            Some(first) if first.eq_ignore_ascii_case("PREPARE") => {
                // PREPARE name [(types)] AS statement.
                let mut p = probe.clone();
                let mut found = false;
                for word in p.by_ref() {
                    if word.eq_ignore_ascii_case("AS") {
                        found = true;
                        break;
                    }
                }
                if !found {
                    return w;
                }
                w = p;
            }
            _ => return w,
        }
    }
}

const EXPLAIN_OPTIONS: &[&str] = &[
    "ANALYZE", "ANALYSE", "VERBOSE", "COSTS", "SETTINGS", "GENERIC_PLAN", "BUFFERS", "SERIALIZE", "WAL", "TIMING", "SUMMARY",
    "MEMORY", "FORMAT", "TEXT", "JSON", "XML", "YAML", "TRUE", "FALSE", "ON", "OFF", "NONE", "BINARY",
];

/// The keywords and identifiers of a statement, in order: no string
/// literals, comments, numbers' signs or punctuation. A double-quoted
/// identifier comes with its quotes, so it never equals a keyword.
#[derive(Clone)]
pub struct Words<'a> {
    s: &'a [u8],
    text: &'a str,
    i: usize,
}

impl<'a> Iterator for Words<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<&'a str> {
        let s = self.s;
        while self.i < s.len() {
            let c = s[self.i];
            match c {
                b'-' if s.get(self.i + 1) == Some(&b'-') => {
                    while self.i < s.len() && !matches!(s[self.i], b'\n' | b'\r') {
                        self.i += 1;
                    }
                }
                b'/' if s.get(self.i + 1) == Some(&b'*') => {
                    // (None is left in one of the `readings`.)
                    let body = self.i + 2;
                    self.i = s[body..].windows(2).position(|w| w == b"*/").map_or(s.len(), |p| body + p + 2);
                }
                b'\'' => {
                    // A standard string, as the parser takes every one:
                    // `readings` has rewritten the E'…' ones.
                    self.i += 1;
                    while self.i < s.len() {
                        match s[self.i] {
                            b'\'' if s.get(self.i + 1) == Some(&b'\'') => self.i += 2,
                            b'\'' => {
                                self.i += 1;
                                break;
                            }
                            _ => self.i += 1,
                        }
                    }
                }
                b'"' => {
                    let start = self.i;
                    self.i += 1;
                    while self.i < s.len() {
                        if s[self.i] == b'"' {
                            if s.get(self.i + 1) == Some(&b'"') {
                                self.i += 2;
                                continue;
                            }
                            self.i += 1;
                            break;
                        }
                        self.i += 1;
                    }
                    return Some(&self.text[start..self.i.min(s.len())]);
                }
                b'$' => {
                    // $tag$ … $tag$ (tag empty or an identifier), else a
                    // parameter ($1) or part of a word.
                    let opens = self.i == 0 || !sql_scan::is_identifier_byte(s[self.i - 1]);
                    match opens.then(|| sql_scan::dollar_quote_end(s, self.i)).flatten() {
                        Some(end) => self.i = end,
                        None => {
                            self.i += 1;
                            while self.i < s.len() && s[self.i].is_ascii_digit() {
                                self.i += 1;
                            }
                        }
                    }
                }
                c if c.is_ascii_alphabetic() || c == b'_' || c >= 0x80 => {
                    let start = self.i;
                    while self.i < s.len() && (s[self.i].is_ascii_alphanumeric() || s[self.i] == b'_' || s[self.i] == b'$' || s[self.i] >= 0x80) {
                        self.i += 1;
                    }
                    // E'…': the E is the literal's prefix, not a word.
                    if self.i - start == 1 && s[start].eq_ignore_ascii_case(&b'E') && s.get(self.i) == Some(&b'\'') {
                        continue;
                    }
                    return Some(&self.text[start..self.i]);
                }
                c if c.is_ascii_digit() => {
                    while self.i < s.len() && (s[self.i].is_ascii_alphanumeric() || s[self.i] == b'.' || s[self.i] == b'_') {
                        self.i += 1;
                    }
                }
                _ => self.i += 1,
            }
        }
        None
    }
}

/// The features a statement uses (bits of [`FEATURES`]).
pub fn features_of(stmt: &str) -> u32 {
    readings(stmt).iter().fold(0, |used, text| used | features_of_text(text))
}

/// [`features_of`] for one of a statement's [`readings`].
fn features_of_text(stmt: &str) -> u32 {
    let mut words = statement_words(stmt);
    let w0 = words.next().unwrap_or("");
    let w1 = words.next().unwrap_or("");
    let w2 = words.next().unwrap_or("");
    let w3 = words.next().unwrap_or("");
    let is = |w: &str, k: &str| w.eq_ignore_ascii_case(k);
    let mut used = 0;
    if is(w0, "KV") {
        used |= KV;
    }
    if is(w0, "BROKER") {
        used |= BROKER;
    }
    if is(w0, "IMPORT") {
        used |= IMPORT;
    }
    if is(w0, "VAULT") {
        used |= VAULT;
    }
    if is(w0, "LISTEN") || is(w0, "UNLISTEN") || is(w0, "NOTIFY") {
        used |= LISTEN_NOTIFY;
    }
    if ["CREATE", "DROP", "RESET", "PROMOTE", "MERGE"].iter().any(|k| is(w0, k)) && is(w1, "BRANCH") {
        // T-SQL's `MERGE branch USING …` is a table's MERGE.
        if !is(w0, "MERGE") || !statement_words(stmt).any(|w| is(w, "USING")) {
            used |= BRANCHING;
        }
    }
    if is(w0, "SHOW") && (is(w1, "BRANCH") || is(w1, "BRANCHES")) {
        used |= BRANCHING;
    }
    if ["CREATE", "ALTER", "DROP"].iter().any(|k| is(w0, k)) {
        if is(w1, "ROLE") || is(w1, "USER") {
            used |= ROLES;
        }
        if is(w1, "VAULT") {
            used |= VAULT;
        }
        // `CREATE [TEMP …] LEDGER TABLE`, `ALTER LEDGER …`: never a table
        // that is only named ledger.
        if (is(w1, "LEDGER") && (!is(w0, "CREATE") || is(w2, "TABLE"))) || (is(w0, "CREATE") && is(w2, "LEDGER") && is(w3, "TABLE")) {
            used |= LEDGER;
        }
    }
    // Anywhere in the statement: an encrypted column, pg_notify().
    let mut prev2 = "";
    let mut prev = "";
    for w in statement_words(stmt) {
        if is(w, "PG_NOTIFY") {
            used |= LISTEN_NOTIFY;
        }
        if is(prev2, "ENCRYPTED") && is(prev, "WITH") && is(w, "VAULT") {
            used |= VAULT;
        }
        prev2 = prev;
        prev = w;
    }
    used
}

/// What a tenant's session may run: the deny-list, then its features.
pub fn check(rules: &[DenyRule], allowed: u32, stmt: &str) -> Result<(), String> {
    check_readings(rules, allowed, &readings(stmt))
}

/// [`check`] for a statement whose [`readings`] the caller has.
pub fn check_readings(rules: &[DenyRule], allowed: u32, texts: &[Cow<'_, str>]) -> Result<(), String> {
    if let Some(r) = rules.iter().find(|r| texts.iter().any(|text| r.matches_text(text))) {
        return Err(format!("42501: {} statements are not allowed on this service", r.text()));
    }
    if allowed != ALL {
        let off = texts.iter().fold(0, |used, text| used | features_of_text(text)) & !allowed;
        if off != 0 {
            return Err(format!("0A000: the {} feature is not enabled for this database", names(off)));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(s: &str) -> DenyRule {
        DenyRule::parse(&s.split_whitespace().collect::<Vec<_>>()).unwrap()
    }

    fn words(s: &str) -> Vec<String> {
        statement_words(&readings(s)[0]).map(str::to_string).collect()
    }

    #[test]
    fn gate_words_skip_comments_strings_and_wrappers() {
        assert_eq!(words("  /* a */ create -- x\n DATABASE foo;"), ["create", "DATABASE", "foo"]);
        assert_eq!(words("/* /* */ create DATABASE foo"), ["create", "DATABASE", "foo"], "not closed: to its first */, as the parser");
        assert_eq!(words("SELECT 1 LIKE'\\' AND pg_notify('c', 'x')"), ["SELECT", "LIKE", "AND", "pg_notify"], "no E string");
        assert_eq!(words("SELECT 'CREATE DATABASE x', E'it\\'s' FROM t"), ["SELECT", "FROM", "t"]);
        assert_eq!(words("SELECT $$DROP DATABASE$$, $q$ x $q$, $1 AS y"), ["SELECT", "AS", "y"]);
        assert_eq!(words("SELECT \"DATABASE\" FROM \"a\"\"b\""), ["SELECT", "\"DATABASE\"", "FROM", "\"a\"\"b\""]);
        assert_eq!(words("EXPLAIN (ANALYZE true, FORMAT json) DELETE FROM t"), ["DELETE", "FROM", "t"]);
        assert_eq!(words("explain analyze verbose kv get x"), ["kv", "get", "x"]);
        assert_eq!(words("PREPARE p (int, text) AS CREATE DATABASE z"), ["CREATE", "DATABASE", "z"]);
        assert_eq!(words("PREPARE p"), ["PREPARE", "p"], "no AS: the statement as it is");
        assert_eq!(words("(SELECT 1)"), ["SELECT"]);
    }

    #[test]
    fn gate_deny_rules_match_leading_words_and_globs() {
        let db = rule("create database");
        assert!(db.matches("CREATE DATABASE x"));
        assert!(db.matches("/* hi */ create\n\tdatabase x"));
        assert!(db.matches("EXPLAIN ANALYZE CREATE DATABASE x"));
        assert!(!db.matches("CREATE TABLE database (id int)"));
        assert!(!db.matches("SELECT 'CREATE DATABASE'"));
        assert!(!db.matches("CREATE \"DATABASE\" x"), "a quoted identifier is not the keyword");
        let program = rule("COPY * PROGRAM");
        assert!(program.matches("COPY t TO PROGRAM 'rm -rf /'"));
        assert!(program.matches("copy (select 1) to program 'x'"));
        assert!(!program.matches("COPY t TO STDOUT"));
        assert!(!program.matches("COPY t TO STDOUT WITH (FORMAT 'PROGRAM')"), "a string is not a word");
        assert!(rule("KV *").matches("KV GET a"));
        assert!(DenyRule::parse(&["*"]).is_err());
        assert!(DenyRule::parse(&["DROP;"]).is_err());
    }

    #[test]
    fn gate_deny_rules_read_a_kv_command_as_the_store_does() {
        let config = rule("KV CONFIG");
        for refused in [
            "KV CONFIG SET maxmemory 1",
            "KV 'CONFIG' SET maxmemory 1",
            "KV x'434f4e464947' SET maxmemory 1",
            "KV BINARY config SET maxmemory 1",
            "kv 'binary' /* a */ 'Config' SET maxmemory 1",
            "KV -- a\n 'CONFIG' GET maxmemory;",
            "EXPLAIN KV 'CONFIG' GET maxmemory",
        ] {
            assert!(config.matches(refused), "{refused}");
        }
        assert!(rule("KV CONFIG SET").matches("KV 'CONFIG' 'SET' maxmemory 1"));
        assert!(rule("KV FLUSHALL").matches("KV 'FLUSHALL';"));
        for allowed in ["KV GET 'CONFIG'", "KV SET k 'KV CONFIG'", "SELECT 'KV', 'CONFIG'", "KV", "KV x'", "KV x'4'"] {
            assert!(!config.matches(allowed), "{allowed}");
        }
    }

    #[test]
    fn gate_reads_comments_and_strings_as_the_engine_does() {
        let db = rule("CREATE DATABASE");
        for refused in [
            "/* /* */ CREATE DATABASE x",
            "/* a /* b */ c */ CREATE DATABASE x",
            // Closed: all before the CREATE is comment.
            "/* /* */ SELECT 1 */ CREATE DATABASE x",
            "/*/ */ CREATE/**/DATABASE x",
            "CREATE -- /*\n DATABASE x -- */",
            "\u{a0}CREATE\u{2003}DATABASE x",
            "/* it's */ CREATE DATABASE x",
        ] {
            assert!(db.matches(refused), "{refused}");
            assert!(check(std::slice::from_ref(&db), ALL, refused).is_err(), "{refused}");
        }
        for allowed in ["/* CREATE DATABASE x", "SELECT '/* ' /* */ AS create, '*/ CREATE DATABASE'", "-- CREATE DATABASE x\nSELECT 1"] {
            assert!(!db.matches(allowed), "{allowed}");
        }
        let config = rule("KV CONFIG");
        for refused in [
            "/* /* */ KV 'CONFIG' GET maxmemory",
            "KV /* /* */ CONFIG GET maxmemory",
            "KV E'CONFIG' GET maxmemory",
            "KV E'\\x43ONFIG' GET maxmemory",
            "KV $$CONFIG$$ GET maxmemory",
            "KV $a$CONFIG$a$ GET maxmemory",
            // The E'…' is inside a comment to what makes strings standard.
            "/* /* */ KV E'CONFIG' GET maxmemory",
        ] {
            assert!(config.matches(refused), "{refused}");
        }
        assert!(!config.matches("KV GET '/* */ CONFIG'"));
        assert_eq!(features_of("/* /* */ KV SET a 1"), KV);
        assert_eq!(features_of("/* /* */ SELECT 1 */ LISTEN c"), LISTEN_NOTIFY);
        assert_eq!(features_of("SELECT E'\\'', pg_notify('c', 'x')"), LISTEN_NOTIFY);
        assert_eq!(features_of("/* /* */ SELECT E'\\'', pg_notify('c', 'x')"), LISTEN_NOTIFY);
        assert_eq!(features_of("SELECT $\u{e9}$'$\u{e9}$, pg_notify('c', 'x')"), LISTEN_NOTIFY);
        assert_eq!(features_of("SELECT $$KV$$, 'pg_notify' /* LISTEN */"), 0);
    }

    /// The reading by the parser's rule is the parser's own, so nothing the
    /// engine finds in a statement is hidden from the gate.
    #[test]
    fn gate_readings_hold_what_the_parser_reads() {
        for stmt in ["SELECT 1", "/* /* */ SELECT 1 */ + 2", "SELECT 'a--b', \"/*\" -- c", "KV SET a E'\\'/*' /* x */"] {
            let text = sql_scan::normalize_string_literals(stmt).unwrap();
            assert_eq!(readings(stmt)[0], rasterizeddb_core::core::rql::lexer_s1::strip_sql_comments(&text), "{stmt}");
        }
        assert_eq!(readings("/* a */ SELECT 1").len(), 1, "one text where both readers agree");
    }

    #[test]
    fn gate_features_of_statements() {
        assert_eq!(features_of("KV SET a 1"), KV);
        assert_eq!(features_of("BROKER CREATE TOPIC t"), BROKER);
        assert_eq!(features_of("create branch b from main"), BRANCHING);
        assert_eq!(features_of("SHOW BRANCHES"), BRANCHING);
        assert_eq!(features_of("MERGE branch USING src ON (a = b) WHEN MATCHED THEN DELETE"), 0, "a table named branch");
        assert_eq!(features_of("CREATE LEDGER TABLE l (id INT)"), LEDGER);
        assert_eq!(features_of("ALTER LEDGER TABLE l SET LEGAL HOLD 'c'"), LEDGER);
        assert_eq!(features_of("CREATE TABLE p (ssn TEXT ENCRYPTED WITH VAULT hr KEY 'pii')"), VAULT);
        assert_eq!(features_of("VAULT v GET SECRET 'x'"), VAULT);
        assert_eq!(features_of("SELECT pg_notify('c', 'x')"), LISTEN_NOTIFY);
        assert_eq!(features_of("LISTEN c"), LISTEN_NOTIFY);
        assert_eq!(features_of("CREATE USER app PASSWORD 'x'"), ROLES);
        assert_eq!(features_of("IMPORT DATABASE FROM POSTGRES 'x'"), IMPORT);
        assert_eq!(features_of("SELECT 'KV SET' FROM kv"), 0);
        assert_eq!(features_of("CREATE TABLE ledger (id INT)"), 0, "a table named ledger is not a ledger table");
        assert_eq!(features_of("CREATE TABLE ledger_table (id INT)"), 0);
        assert_eq!(features_of("CREATE TEMP LEDGER TABLE l (id INT)"), LEDGER);
        assert_eq!(features_of("DROP TABLE ledger"), 0);
    }

    #[test]
    fn gate_check_refuses_rules_then_features() {
        let rules = vec![rule("CREATE DATABASE")];
        assert!(check(&rules, ALL, "CREATE DATABASE x").unwrap_err().starts_with("42501: "));
        assert!(check(&rules, ALL & !KV, "KV GET a").unwrap_err().starts_with("0A000: the kv feature"));
        assert!(check(&rules, ALL & !KV, "SELECT 1").is_ok());
        assert!(check(&[], ALL, "KV GET a").is_ok());
    }

    #[test]
    fn gate_overrides_round_trip() {
        let mut o = Overrides::default();
        o.set(KV, Some(false));
        o.set(BRANCHING, Some(true));
        assert_eq!(o.to_text(), "branching=on,kv=off");
        assert_eq!(Overrides::from_text(&o.to_text()).unwrap(), o);
        assert_eq!(o.apply(ALL & !BRANCHING), ALL & !KV);
        o.set(KV, None);
        assert_eq!(o.apply(ALL), ALL);
        assert!(Overrides::from_text("teleport=on").is_err());
        assert_eq!(Overrides::from_text("-").unwrap(), Overrides::default());
    }
}
