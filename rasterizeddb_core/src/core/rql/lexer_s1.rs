use crate::core::{processor::transformer::ComparerOperation, row::common::simd_compare_strings};

#[derive(Debug)]
pub enum QueryPurpose {
    CreateTable(String),
    DropTable(String),
    /// `CREATE INDEX ix ON t ((doc->>'k'))` — an index over a path into a
    /// document. Every other index DDL stays the no-op it was, because the
    /// engine already maintains an index over each ordinary column; a path is
    /// the case it cannot infer.
    CreateIndex(String),
    DropIndex(String),
    AddColumn(String),
    DropColumn(String),
    RenameColumn(String),
    InsertRow(InsertRowData),
    UpdateRow(String),
    DeleteRow(String),
    QueryRows(QueryRowsData),
    Vacuum(VacuumRequest),
    /// `LOCK [TABLE] a [, b] [IN <mode> MODE] [NOWAIT]`.
    ///
    /// A parse failure is carried rather than reported as an unrecognised
    /// statement, so the caller is told which clause was wrong instead of
    /// getting a bare syntax error.
    LockTable(Result<crate::core::rql::row_lock::LockTable, String>),
    /// `TRUNCATE …` as written (`rql::truncate`): the text is what a replica
    /// runs.
    Truncate(String),
    /// `SET` / `SHOW` / `RESET FILTER` — tuning the filter index from SQL.
    /// Parsed and executed by `core::filter::sql`.
    FilterControl(String),
    /// `SHOW TABLES` / `SHOW ... STATS` / `SHOW SCHEMA MAP` /
    /// `SHOW`/`SET CONFIG` — the introspection surface a console reads.
    /// Parsed and executed by [`crate::core::introspect`].
    Introspect(crate::core::introspect::Introspect),
    /// An introspection statement that did not parse. Carried rather than
    /// reported as an unrecognised query, so the operator sees which clause
    /// was wrong instead of a bare syntax error.
    IntrospectError(String),
    /// `KV <command> …`: a Redis command against the database's key/value
    /// store. Parsed and executed by [`crate::core::kv_cache::sql`].
    #[cfg(feature = "kv_cache")]
    KvCache(String),
    /// `BROKER <statement> …`: the message broker's topics, queues and
    /// exchanges. Parsed and executed by [`crate::core::broker::sql`].
    #[cfg(feature = "broker")]
    Broker(String),
    /// `REPLICATION ...` / `SHOW REPLICATION ...` — running the cluster from
    /// SQL. Parsed and executed by [`crate::replication::sql`].
    Replication(String),
    /// `VERIFY LEDGER`, `SHOW LEDGER`, `ALTER LEDGER TABLE`, `ACKNOWLEDGE
    /// LEDGER ROLLBACK` — ledger tables and vaults (`ledger_hooks`).
    Ledger(String),
    /// `STORAGE ...` / `SHOW STORAGE ...` — the directories this database may
    /// write into, and where each table's files are. Parsed and executed by
    /// [`crate::core::storage::sql`].
    #[cfg(feature = "storage_pools")]
    Storage(String),
    /// `BACKUP` / `RESTORE` / `SHOW BACKUPS`. Parsed by `rql::lexer_backup` and
    /// executed by `rql::backup_exec`.
    #[cfg(feature = "s3_backup")]
    Backup(crate::core::rql::lexer_backup::BackupStatement),
    /// A backup statement that did not parse. Carried through rather than
    /// reported as an unrecognised query so the operator sees which clause was
    /// wrong instead of a bare syntax error.
    #[cfg(feature = "s3_backup")]
    BackupError(String),
    /// A single-table `SELECT` already parsed: a prepared statement run with
    /// the parse it cached (see [`crate::core::rql::prepared`]).
    PreparedRows(Box<crate::core::rql::prepared::PreparedRows>),
}

/// A `VACUUM` statement.
///
/// `table_name` of `None` means every table. `full` selects compaction — which
/// rewrites the table and returns space to the filesystem, stopping all other
/// work on it — over the incremental reclamation that only rebuilds the free
/// list. Same distinction PostgreSQL draws with `VACUUM` and `VACUUM FULL`.
#[derive(Debug)]
pub struct VacuumRequest {
    pub table_name: Option<String>,
    pub full: bool,
    /// `VACUUM (FULL, RECOMPRESS)`: the table rewritten under its compression
    /// as it stands (`ALTER TABLE … RECOMPRESS`, which also compacts it).
    pub recompress: bool,
}

#[derive(Debug)]
pub struct InsertRowData {
    pub table_name: String,
    pub query: String,
    /// `ON CONFLICT … DO NOTHING` was written, so a violation of its arbiter
    /// (`on_conflict_target`; any unique key when it names none) is the
    /// statement working rather than failing.
    ///
    /// A violation of another key is raised, as PostgreSQL raises it: until
    /// 2026-11-16 every violation was swallowed, so `ON CONFLICT (rid) DO
    /// NOTHING` reported 0 rows for a clash on a second unique column, which a
    /// caller cannot tell from "the row is already there".
    pub on_conflict_do_nothing: bool,
    /// The `DO UPDATE` half of an upsert, when one was written.
    ///
    /// Kept as text rather than parsed here: the assignments reference
    /// `EXCLUDED.<column>`, whose values are only known once the row that
    /// would have been inserted has been built, so resolving them is the
    /// executor's job.
    pub on_conflict_update: Option<ConflictUpdate>,
    /// What a `DO NOTHING` names as its target: `ON CONFLICT (a, b) DO
    /// NOTHING`'s columns or `ON CONSTRAINT name`; empty when it names
    /// neither. (`DO UPDATE` keeps its own in [`ConflictUpdate::arbiter`].)
    ///
    /// Read by the target checks (42P10) at the statement's first dispatch,
    /// and by every row's conflict, which absorbs only the arbiter's: so a
    /// statement re-parsed from its tuples or rewritten from its `SELECT`
    /// carries it (`executor::InsertConflict`).
    pub on_conflict_target: ConflictTarget,
}

impl InsertRowData {
    /// The statement as written: `query` with its `ON CONFLICT` clause put
    /// back (before a `RETURNING`), for what replicates it and what runs it
    /// again. `query` alone is the clause-less `INSERT`, and a peer that
    /// already held the key failed it and stalled its stream.
    pub fn statement_text(&self) -> String {
        self.statement_text_ref().into_owned()
    }

    /// [`Self::statement_text`] borrowed when there is no clause to put
    /// back: what every INSERT's write note uses, so the common one costs
    /// no copy.
    pub fn statement_text_ref(&self) -> std::borrow::Cow<'_, str> {
        if self.on_conflict_update.is_none() && !self.on_conflict_do_nothing {
            return std::borrow::Cow::Borrowed(&self.query);
        }
        std::borrow::Cow::Owned(self.statement_text_with_clause())
    }

    fn statement_text_with_clause(&self) -> String {
        let clause = self.conflict_clause();
        if clause.is_empty() {
            return self.query.clone();
        }
        let upper = self.query.to_ascii_uppercase();
        let returning = find_top_level(&upper, "RETURNING").filter(|&at| {
            at > 0 && matches!(upper.as_bytes()[at - 1], b' ' | b'\t' | b'\n' | b'\r' | b')')
                && upper.as_bytes().get(at + 9).is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
        });
        match returning {
            Some(at) => format!("{} {} {}", self.query[..at].trim_end(), clause, &self.query[at..]),
            None => format!("{} {}", self.query.trim_end().trim_end_matches(';').trim_end(), clause),
        }
    }

    /// The `ON CONFLICT …` clause rebuilt from its parts; empty when there
    /// was none.
    fn conflict_clause(&self) -> String {
        fn target(columns: &[String], constraint: &Option<String>, predicate: &Option<String>) -> String {
            match (constraint, predicate) {
                (Some(c), _) => format!(" ON CONSTRAINT {c}"),
                (None, Some(p)) if !columns.is_empty() => format!(" ({}) WHERE {p}", columns.join(", ")),
                (None, None) if !columns.is_empty() => format!(" ({})", columns.join(", ")),
                _ => String::new(),
            }
        }
        if let Some(update) = &self.on_conflict_update {
            let mut out = format!(
                "ON CONFLICT{} DO UPDATE SET {}",
                target(&update.arbiter, &update.constraint, &update.predicate),
                update.assignments.trim()
            );
            if let Some(w) = &update.where_clause {
                out.push_str(" WHERE ");
                out.push_str(w.trim());
            }
            return out;
        }
        if self.on_conflict_do_nothing {
            return format!(
                "ON CONFLICT{} DO NOTHING",
                target(&self.on_conflict_target.columns, &self.on_conflict_target.constraint, &self.on_conflict_target.predicate)
            );
        }
        String::new()
    }
}

/// The arbiter a `DO NOTHING` names: columns, a constraint, or neither.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConflictTarget {
    pub columns: Vec<String>,
    pub constraint: Option<String>,
    /// `ON CONFLICT (a) WHERE predicate`: which partial index is meant
    /// (`rql::conflict_arbiter`).
    pub predicate: Option<String>,
}

impl ConflictTarget {
    /// Neither columns nor a constraint: every unique key is an arbiter.
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty() && self.constraint.is_none()
    }
}

/// The `DO UPDATE SET … [WHERE …]` of an `INSERT … ON CONFLICT`.
#[derive(Debug, Clone)]
pub struct ConflictUpdate {
    /// Columns named by the arbiter, `ON CONFLICT (a, b)`. Empty when none was
    /// written, in which case the conflicting row is found by the constraint
    /// it names, or else by whichever unique column the insert actually
    /// collided on.
    pub arbiter: Vec<String>,
    /// The constraint `ON CONFLICT ON CONSTRAINT name` names, as written
    /// (unquoted). The executor resolves it to the constraint's columns.
    pub constraint: Option<String>,
    /// The target's own `WHERE` ([`ConflictTarget::predicate`]).
    pub predicate: Option<String>,
    /// The `SET` list, as written.
    pub assignments: String,
    /// The optional `WHERE` that decides whether the update happens at all.
    pub where_clause: Option<String>,
}

/// Where an `INSERT`'s `ON CONFLICT … DO UPDATE` clause starts, when it has
/// one. Its subqueries read `excluded` and the row that conflicted, so they
/// are the conflict's to run, per conflict, never flattened with the rows
/// (`pgwire`'s subquery pass took `WHERE EXISTS (… excluded.id)` for an
/// uncorrelated one and ran it alone: "missing FROM-clause entry for table
/// \"excluded\"").
pub(crate) fn conflict_update_at(query: &str) -> Option<usize> {
    use crate::core::rql::join::find_phrase;
    // Every INSERT asks: most hold the word nowhere.
    if !crate::core::sql_scan::contains_ignore_ascii_case(query, b"CONFLICT") {
        return None;
    }
    let at = find_phrase(query, &["ON", "CONFLICT"], 0)?;
    find_phrase(query, &["DO", "UPDATE"], at).map(|_| at)
}

/// Splits a trailing `ON CONFLICT …` clause off an `INSERT`.
///
/// Returns the statement without the clause, whether it was `DO NOTHING`, the
/// `DO UPDATE` half when there was one, and what a `DO NOTHING` names as its
/// target.
///
/// A `RETURNING` after the conflict clause belongs to the statement, not to the
/// clause, so it is moved back onto the `INSERT`. Cutting at `ON CONFLICT` and
/// discarding the rest would have dropped it, and the caller would have got no
/// rows back from a statement that asked for them.
pub(crate) fn split_on_conflict(query: &str) -> (String, bool, Option<ConflictUpdate>, ConflictTarget) {
    // The clause is found as `ON CONFLICT` in the uppercased text; a statement
    // that holds the word nowhere, in any case, skips the copy. Every `INSERT`
    // asks.
    if !crate::core::sql_scan::contains_ignore_ascii_case(query, b"CONFLICT") {
        return (query.to_string(), false, None, ConflictTarget::default());
    }
    let spaced = one_space_between(query, &[("ON", "CONFLICT"), ("ON", "CONSTRAINT"), ("DO", "UPDATE"), ("DO", "NOTHING")]);
    let query = spaced.as_deref().unwrap_or(query);
    let upper = query.to_ascii_uppercase();
    let Some(at) = find_top_level(&upper, "ON CONFLICT") else {
        return (query.to_string(), false, None, ConflictTarget::default());
    };

    let clause = &query[at..];
    let clause_upper = &upper[at..];

    // `RETURNING` is the statement's, wherever it sits.
    let (clause, clause_upper, returning) = match find_top_level(clause_upper, "RETURNING") {
        Some(r) => (&clause[..r], &clause_upper[..r], Some(clause[r..].trim())),
        None => (clause, clause_upper, None),
    };

    let head = query[..at].trim_end().trim_end_matches(';').trim_end();
    let rebuilt = match returning {
        Some(r) => format!("{} {}", head, r),
        None => head.to_string(),
    };

    // Whichever comes first outside quotes: `DO UPDATE SET note = 'do
    // nothing'` was read as a `DO NOTHING`, and the row was not updated.
    let update_at = find_top_level(clause_upper, "DO UPDATE");
    let nothing_at = find_top_level(clause_upper, "DO NOTHING").filter(|n| update_at.is_none_or(|u| *n < u));
    if let Some(do_at) = nothing_at {
        let target = conflict_target(clause[..do_at].trim());
        return (rebuilt, true, None, target);
    }

    let Some(do_at) = update_at else {
        // Neither form: leave the statement alone so it is reported rather than
        // silently treated as one of them.
        return (query.to_string(), false, None, ConflictTarget::default());
    };

    let ConflictTarget { columns: arbiter, constraint, predicate } = conflict_target(clause[..do_at].trim());

    let after_do = &clause[do_at + "DO UPDATE".len()..];
    let after_do_upper = &clause_upper[do_at + "DO UPDATE".len()..];
    let Some(set_at) = find_top_level(after_do_upper, "SET") else {
        return (query.to_string(), false, None, ConflictTarget::default());
    };
    let body = &after_do[set_at + "SET".len()..];
    let body_upper = &after_do_upper[set_at + "SET".len()..];

    let (assignments, where_clause) = match find_top_level(body_upper, "WHERE") {
        Some(w) => (
            body[..w].trim().to_string(),
            Some(body[w + "WHERE".len()..].trim().to_string()),
        ),
        None => (body.trim().to_string(), None),
    };

    (
        rebuilt,
        false,
        Some(ConflictUpdate {
            arbiter,
            constraint,
            predicate,
            assignments,
            where_clause,
        }),
        ConflictTarget::default(),
    )
}

/// `text` with one space between the two words of each of `pairs`, outside
/// quotes: `ON\nCONFLICT` was not found, and the row was refused as a
/// duplicate. `None` when they are written so.
fn one_space_between(text: &str, pairs: &[(&str, &str)]) -> Option<String> {
    use crate::core::sql_scan::{is_identifier_byte, skip_quoted, starts_with_keyword};
    let bytes = text.as_bytes();
    let mut out = String::new();
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if !is_identifier_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        let gap = bytes[i..].iter().take_while(|b| b.is_ascii_whitespace()).count();
        if gap == 0 || (gap == 1 && bytes[i] == b' ') || !text.is_char_boundary(i) {
            continue;
        }
        let word = &bytes[start..i];
        if pairs.iter().any(|(first, second)| word.eq_ignore_ascii_case(first.as_bytes()) && starts_with_keyword(&text[i + gap..], second)) {
            out.push_str(&text[copied..i]);
            out.push(' ');
            copied = i + gap;
        }
        i += gap;
    }
    if copied == 0 {
        return None;
    }
    out.push_str(&text[copied..]);
    Some(out)
}

/// The target of an `ON CONFLICT` clause, `arbiter_text` being the clause up
/// to its `DO`: the columns of `ON CONFLICT (a, b)`, or the name of `ON
/// CONFLICT ON CONSTRAINT name`, or neither.
///
/// `ON CONFLICT (a) WHERE pred` names a partial unique index. The column list
/// ends at the parenthesis matching its own: the last one in the clause may be
/// the predicate's, and reading up to it took `a) WHERE (pred` for a column.
fn conflict_target(arbiter_text: &str) -> ConflictTarget {
    let upper = arbiter_text.to_ascii_uppercase();
    if let Some(on) = find_top_level(&upper, "ON CONSTRAINT") {
        let name = arbiter_text[on + "ON CONSTRAINT".len()..]
            .split_whitespace()
            .next()
            .map(|n| n.trim_matches('"').to_string())
            .filter(|n| !n.is_empty());
        return ConflictTarget { constraint: name, ..Default::default() };
    }
    let arbiter_close = arbiter_text.find('(').and_then(|open| {
        let mut depth = 0usize;
        arbiter_text[open..].char_indices().find_map(|(i, c)| {
            match c {
                '(' => depth += 1,
                ')' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        return Some(open + i);
                    }
                }
                _ => {}
            }
            None
        })
    });
    let columns = match (arbiter_text.find('('), arbiter_close) {
        (Some(open), Some(close)) if close > open => crate::core::sql_scan::split_top_level(&arbiter_text[open + 1..close], b',')
            .into_iter()
            .map(|c| c.trim_matches('"').to_string())
            .filter(|c| !c.is_empty())
            .collect(),
        _ => Vec::new(),
    };
    let predicate = arbiter_close
        .map(|close| arbiter_text[close + 1..].trim())
        .filter(|rest| crate::core::sql_scan::starts_with_keyword(rest, "WHERE"))
        .map(|rest| rest["WHERE".len()..].trim().to_string());
    ConflictTarget { columns, constraint: None, predicate }
}

/// Finds `needle`, whole words, in `haystack` outside quotes and parentheses.
///
/// `haystack` must already be upper-cased; `needle` is matched literally. A
/// quote or a sign ends a word (`SET"a"`), a letter does not (`SETA`).
fn find_top_level(haystack: &str, needle: &str) -> Option<usize> {
    let bytes = haystack.as_bytes();
    let needle_bytes = needle.as_bytes();
    let in_word = |at: Option<usize>| at.and_then(|at| bytes.get(at)).is_some_and(|b| crate::core::sql_scan::is_identifier_byte(*b));
    let mut depth = 0i32;
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        match quote {
            Some(q) => {
                if b == q {
                    quote = None;
                }
            }
            None => match b {
                b'\'' | b'"' => quote = Some(b),
                b'(' => depth += 1,
                b')' => depth -= 1,
                _ => {
                    if depth == 0
                        && bytes[i..].starts_with(needle_bytes)
                        && !in_word(i.checked_sub(1))
                        && !in_word(Some(i + needle_bytes.len()))
                    {
                        return Some(i);
                    }
                }
            },
        }
        i += 1;
    }
    None
}

#[derive(Debug)]
pub struct QueryRowsData {
    pub table_name: String,
    pub query: String,
}

/// The statement with its write target written in the default schema
/// (`public.k`, `"public"."k"`) as the bare name the catalogue holds, as a
/// read's FROM already is: Prisma writes every UPDATE and DELETE that way,
/// and each failed with "Table not found". The target is the word after the
/// first `skip` words; a qualifier `public.k.id` later in the statement still
/// names it (`sql_scan::relation_qualifiers`).
fn unqualify_write_target(sql: &str, skip: usize) -> String {
    let bytes = sql.as_bytes();
    let mut i = 0;
    for _ in 0..skip {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
            i += 1;
        }
    }
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    let start = i;
    while i < bytes.len() && !bytes[i].is_ascii_whitespace() && bytes[i] != b'(' {
        if bytes[i] == b'"' {
            i = crate::core::sql_scan::quoted_end(bytes, i, b'"');
            continue;
        }
        i += 1;
    }
    let target = &sql[start..i];
    let lower = target.to_ascii_lowercase();
    let rest = if let Some(r) = lower.strip_prefix("\"public\".") {
        &target[target.len() - r.len()..]
    } else if let Some(r) = lower.strip_prefix("public.") {
        &target[target.len() - r.len()..]
    } else {
        return sql.to_string();
    };
    if rest.is_empty() || rest.contains('.') && !rest.starts_with('"') {
        return sql.to_string();
    }
    format!("{}{}{}", &sql[..start], rest, &sql[i..])
}

/// Normalises a relation reference into the bare table name.
///
/// ORMs quote every identifier and may schema-qualify it, so the token after
/// `FROM` or `INSERT INTO` arrives as `"users"` or `"public"."users"` rather
/// than `users`. A trailing `(` from `INSERT INTO t(...)` is dropped too.
fn normalize_table_name(raw: &str) -> String {
    let raw = raw.trim().trim_end_matches(|c| c == ',' || c == ';');
    let raw = raw.split('(').next().unwrap_or(raw);
    // The last segment outside double quotes: `"a.b.c"` is one name, its
    // dots its own (SQL Server's `[DenevCloud.ERP.Colors]` arrives so).
    let last = crate::core::sql_scan::last_name_segment(raw.trim()).trim();
    match last.strip_prefix('"').and_then(|l| l.strip_suffix('"')) {
        Some(inner) => inner.replace("\"\"", "\""),
        None => last.to_string(),
    }
}

/// Recognizes common PostgreSQL SQL and returns a QueryPurpose with the query string.
/// Removes `--` line comments and `/* … */` block comments.
///
/// Text inside a string literal or a quoted identifier is data, so a `--` there
/// is left alone. Block comments nest, as PostgreSQL's do
/// (`sql_scan::CommentEnds`).
pub fn strip_sql_comments(sql: &str) -> String {
    let bytes = sql.as_bytes();
    // Only a `--` or a `/*` starts what this removes, so text holding neither,
    // quoted or not, comes back as it is: one copy, where a 125 KB bulk
    // `INSERT` was pushed byte by byte, twice per statement.
    // A short statement is scanned directly: building two `memmem`
    // searchers cost more than the whole scan of a point query's text.
    let commented = if bytes.len() <= 4096 {
        bytes.windows(2).any(|w| matches!(w, [b'-', b'-'] | [b'/', b'*']))
    } else {
        memchr::memmem::find(bytes, b"--").is_some() || memchr::memmem::find(bytes, b"/*").is_some()
    };
    if !commented {
        return sql.to_string();
    }
    // Bytes, not chars. `push(byte as char)` re-encoded every byte above 0x7F
    // as two UTF-8 bytes, so a statement carrying any non-ASCII text — an
    // accented name, a currency sign, an emoji — reached the engine
    // double-encoded and was *stored* that way. Nothing failed; the value read
    // back as mojibake. Scanning bytes is safe because every delimiter this
    // looks for is ASCII, and UTF-8 never encodes an ASCII byte inside a
    // multi-byte sequence.
    let mut out: Vec<u8> = Vec::with_capacity(sql.len());
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    let mut comments = crate::core::sql_scan::CommentEnds::default();

    while i < bytes.len() {
        let c = bytes[i];
        if let Some(q) = quote {
            out.push(c);
            if c == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if c == b'\'' || c == b'"' {
            quote = Some(c);
            out.push(c);
            i += 1;
            continue;
        }
        if c == b'-' && bytes.get(i + 1) == Some(&b'-') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            // The newline itself stays, so tokens either side do not merge.
            continue;
        }
        if c == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i = comments.end(bytes, i);
            // A block comment separates tokens, exactly as whitespace would.
            out.push(b' ');
            continue;
        }
        out.push(c);
        i += 1;
    }
    // The input was valid UTF-8 and only whole ASCII bytes were dropped, so
    // this cannot fail; `from_utf8_lossy` rather than an unwrap so that a
    // future edit which does cut a sequence degrades instead of panicking.
    match String::from_utf8(out) {
        Ok(text) => text,
        Err(e) => String::from_utf8_lossy(e.as_bytes()).into_owned(),
    }
}

pub fn recognize_query_purpose(query: &str) -> Option<QueryPurpose> {
    crate::core::stack_limit::must();
    // Every SQL client terminates a statement with a semicolon. Stripping it
    // once here covers every statement kind, rather than each clause parser
    // having to tolerate one — the `WHERE` lexer rejected it as an unexpected
    // character, so `… WHERE id = 1;` failed while `… WHERE id = 1` worked.
    // Comments are removed before anything reads the statement. A migration
    // that explains itself — `-- was COALESCE(...)` on the line above an
    // UPDATE — is ordinary SQL, and every clause parser would otherwise have to
    // tolerate one. Without this the whole statement came back as "syntax error
    // or unsupported query".
    // Escape strings (`E'it\'s'`) and dollar-quoted strings are rewritten
    // into the standard strings they mean before anything scans the text:
    // every scanner below knows standard strings, and an escaped quote ended
    // the literal early for all of them. See `sql_scan`. A no-op (borrowed)
    // for text that has neither, which includes everything the wire layer has
    // already normalised.
    let normalized = match crate::core::sql_scan::normalize_string_literals(query) {
        Ok(text) => text,
        Err(e) => {
            log::warn!("statement rejected: {}", e);
            return None;
        }
    };
    let without_comments = strip_sql_comments(&normalized);
    let query = without_comments.as_str();
    let query_trimmed = query.trim().trim_end_matches(';').trim_end();
    let query_trimmed = if query_trimmed.is_empty() {
        query.trim()
    } else {
        query_trimmed
    };
    // The opening keywords one space apart: every reader below compares the
    // start with `DELETE FROM`, `INSERT INTO`, `CREATE TABLE`…, and a
    // template that writes `DELETE\n    FROM` (Grafana's prune and delete
    // statements) was "syntax error or unsupported query".
    let spaced = opening_keywords_spaced(query_trimmed);
    let query_trimmed = spaced.as_deref().unwrap_or(query_trimmed);
    let query_upper = query_trimmed.to_ascii_uppercase();
    let query_bytes = query_upper.as_bytes();

    // Every surface below, up to `VACUUM`, owns statements opening with its
    // own word (`SET`, `SHOW`, `RESET`, `DESCRIBE`, `DESC`, `KV`,
    // `REPLICATION`, `STORAGE`, `BACKUP`, `RESTORE`), and each copies or
    // splits the whole text to find out. Queries and DML are most statements
    // and none of theirs, so they skip the lot.
    let opening = query_bytes
        .iter()
        .position(|b| !b.is_ascii_alphabetic())
        .map_or(query_bytes, |end| &query_bytes[..end]);
    let plain = matches!(
        opening,
        b"SELECT" | b"INSERT" | b"UPDATE" | b"DELETE" | b"WITH" | b"VALUES"
    );
    if !plain {
        if let Some(purpose) = recognize_surface_statement(query_trimmed) {
            return Some(purpose);
        }
    }

    recognize_core_statement(query_trimmed, query_bytes)
}

/// The statements of the engine's own surfaces, which share no opening word
/// with SQL's.
fn recognize_surface_statement(query_trimmed: &str) -> Option<QueryPurpose> {
    use QueryPurpose::*;
    // Recognised before the DDL/DML prefixes: `SET`/`SHOW`/`RESET` are not
    // otherwise statement keywords here, and the filter surface owns the whole
    // `... FILTER ...` shape.
    if crate::core::filter::sql::is_filter_statement(query_trimmed) {
        return Some(FilterControl(query_trimmed.to_string()));
    }

    // Likewise ahead of the rest: `REPLICATION` is not a statement keyword
    // anywhere else, and `SHOW REPLICATION` must not be read as a `SHOW` of
    // something called `REPLICATION`.
    if crate::replication::sql::is_replication_statement(query_trimmed) {
        return Some(Replication(query_trimmed.to_string()));
    }

    // `LEDGER` is no statement keyword anywhere else either.
    if crate::core::ledger_hooks::is_ledger_statement(query_trimmed) {
        return Some(Ledger(query_trimmed.to_string()));
    }

    // Alongside the two above and for the same reason: `STORAGE` is not a
    // statement keyword anywhere else, and `SHOW STORAGE` must not be read as a
    // `SHOW` of a thing called `STORAGE`.
    #[cfg(feature = "storage_pools")]
    if crate::core::storage::sql::is_storage_statement(query_trimmed) {
        return Some(Storage(query_trimmed.to_string()));
    }

    // `KV` is not a statement keyword anywhere else, and what follows it is a
    // Redis command, not SQL, so nothing below may try to read it.
    #[cfg(feature = "kv_cache")]
    if crate::core::kv_cache::sql::is_kv_statement(query_trimmed) {
        return Some(KvCache(query_trimmed.to_string()));
    }

    // `BROKER` is not a statement keyword anywhere else either, and what
    // follows it is the broker's own grammar.
    #[cfg(feature = "broker")]
    if crate::core::broker::sql::is_broker_statement(query_trimmed) {
        return Some(Broker(query_trimmed.to_string()));
    }

    // After the three surfaces above, each of which owns a longer `SHOW`
    // phrase, and before everything below: `SHOW TABLES` and `SET CONFIG` are
    // not otherwise statement keywords here.
    match crate::core::introspect::parse(query_trimmed) {
        Some(Ok(statement)) => return Some(Introspect(statement)),
        Some(Err(message)) => return Some(IntrospectError(message)),
        None => {}
    }

    // Also before the DDL/DML prefixes, and before the filter surface would see
    // a bare `SHOW`: `SHOW BACKUPS` and `RESTORE` share no keyword with any
    // other statement here, and `BACKUP` is not otherwise a keyword at all.
    #[cfg(feature = "s3_backup")]
    match crate::core::rql::lexer_backup::parse(query_trimmed) {
        Ok(Some(statement)) => return Some(Backup(statement)),
        Ok(None) => {}
        Err(message) => return Some(BackupError(message)),
    }
    None
}

/// SQL's own statements, by their opening keywords.
/// `query` with the whitespace between its first three words (letters only)
/// made one space; `None` when it already is.
fn opening_keywords_spaced(query: &str) -> Option<String> {
    let bytes = query.as_bytes();
    let mut i = 0usize;
    let mut words = 0;
    let mut out = String::new();
    let mut changed = false;
    while words < 3 {
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
            i += 1;
        }
        if i == start {
            break;
        }
        out.push_str(&query[start..i]);
        words += 1;
        let gap = i;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i == gap || i == bytes.len() {
            break;
        }
        if &query[gap..i] != " " {
            changed = true;
        }
        out.push(' ');
    }
    if !changed {
        return None;
    }
    out.push_str(&query[i..]);
    Some(out)
}

/// Whether `query` (in capitals) opens with the words `verb`, the last of
/// them whole: `UPDATEX t` is no `UPDATE`. A name's quote, a parenthesis or
/// a `*` may follow at once.
fn opens_with(query: &[u8], verb: &[u8]) -> bool {
    simd_compare_strings(query, verb, &ComparerOperation::StartsWith)
        && query
            .get(verb.len())
            .is_none_or(|b| !(b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$') || !b.is_ascii()))
}

fn recognize_core_statement(query_trimmed: &str, query_bytes: &[u8]) -> Option<QueryPurpose> {
    use QueryPurpose::*;
    if opens_with(query_bytes, b"VACUUM") {
        // `VACUUM`, `VACUUM FULL`, `VACUUM t`, `VACUUM FULL t`. Postgres also
        // accepts a parenthesised option list and a column list; neither adds
        // anything this engine can act on, so both are ignored rather than
        // rejected — a client that sends `VACUUM (ANALYZE) t` gets its table
        // vacuumed instead of a syntax error.
        let mut words = query_trimmed.split_whitespace().skip(1).peekable();
        let mut full = false;
        let mut recompress = false;
        let mut table_name = None;

        while let Some(word) = words.next() {
            let upper = word.to_ascii_uppercase();
            if upper.starts_with('(') {
                // The option list, however it is spaced: `FULL` and
                // `RECOMPRESS` are acted on, the rest ignored.
                let mut options = vec![upper.clone()];
                if !word.ends_with(')') {
                    for rest in words.by_ref() {
                        options.push(rest.to_ascii_uppercase());
                        if rest.ends_with(')') {
                            break;
                        }
                    }
                }
                for option in options.iter().flat_map(|o| o.split(|c: char| c == '(' || c == ')' || c == ',')) {
                    match option.trim() {
                        "FULL" => full = true,
                        "RECOMPRESS" => recompress = true,
                        _ => {}
                    }
                }
                continue;
            }
            match upper.as_str() {
                "FULL" => full = true,
                "FREEZE" | "VERBOSE" | "ANALYZE" | "ANALYSE" => {}
                // `ONLY t`, `ONLY (t)`. With no name after it, it is one, and
                // no VACUUM of everything.
                "ONLY" => {
                    let named = words.by_ref().map(|w| w.trim_matches(['(', ')', ';'])).find(|w| !w.is_empty());
                    table_name = Some(normalize_table_name(named.unwrap_or(word)));
                    break;
                }
                _ => {
                    table_name = Some(normalize_table_name(word));
                    break;
                }
            }
        }

        Some(Vacuum(VacuumRequest { table_name, full, recompress }))
    } else if opens_with(query_bytes, b"CREATE INDEX")
        && (crate::core::rql::path_index::parse_create(query_trimmed).is_some()
            || crate::core::index::ddl::parse_create(query_trimmed).is_some())
    {
        Some(CreateIndex(query_trimmed.to_string()))
    } else if opens_with(query_bytes, b"DROP INDEX") {
        Some(DropIndex(query_trimmed.to_string()))
    } else if opens_with(query_bytes, b"CREATE TABLE")
        || crate::core::rql::ledger_ddl::split(query_trimmed).is_some()
    {
        // `CREATE LEDGER TABLE` and `CREATE VAULT` too: the executor turns
        // them into the plain create they stand for (`ledger_ddl`).
        Some(CreateTable(query_trimmed.to_string()))
    } else if opens_with(query_bytes, b"DROP TABLE") {
        Some(DropTable(query_trimmed.to_string()))
    } else if opens_with(query_bytes, b"ALTER TABLE") {
        let upper = query_trimmed.to_ascii_uppercase();
        // Every `ALTER TABLE` is routed to the one handler, which decides what
        // the statement asks for. Matching on `ADD COLUMN` and friends left
        // `ADD CONSTRAINT`, `ADD FOREIGN KEY` and bare `ADD col type` — all of
        // which a migration emits — reported as syntax errors.
        if upper.contains("DROP COLUMN") || upper.contains(" DROP ") {
            Some(DropColumn(query_trimmed.to_string()))
        } else if upper.contains("RENAME") {
            Some(RenameColumn(query_trimmed.to_string()))
        } else {
            Some(AddColumn(query_trimmed.to_string()))
        }
    } else if opens_with(query_bytes, b"TRUNCATE")
        && query_bytes.get(b"TRUNCATE".len()).is_none_or(|b| b.is_ascii_whitespace())
    {
        Some(Truncate(query_trimmed.to_string()))
    } else if opens_with(query_bytes, b"LOCK") {
        match crate::core::rql::row_lock::parse_lock_table(query_trimmed) {
            Some(outcome) => Some(LockTable(outcome)),
            None => None,
        }
    } else if opens_with(query_bytes, b"INSERT INTO") {
        if let Some(table_name_extract) = query_trimmed.split_whitespace().nth(2) {
            let (query, on_conflict_do_nothing, on_conflict_update, on_conflict_target) =
                split_on_conflict(query_trimmed);
            Some(InsertRow(InsertRowData {
                table_name: normalize_table_name(table_name_extract),
                query,
                on_conflict_do_nothing,
                on_conflict_update,
                on_conflict_target,
            }))
        } else {
            None
        }
    } else if opens_with(query_bytes, b"UPDATE") {
        Some(UpdateRow(unqualify_write_target(query_trimmed, 1)))
    } else if opens_with(query_bytes, b"DELETE FROM") {
        Some(DeleteRow(unqualify_write_target(query_trimmed, 2)))
    } else if opens_with(query_bytes, b"SELECT") {
        // Extract table name after the statement's own "FROM".
        //
        // Depth-aware, because a select item may contain one: `EXTRACT(EPOCH
        // FROM ts)` made the table name `ts)`, which then failed as "relation
        // does not exist" — naming nothing the author wrote, about a statement
        // whose real `FROM` names a table that is there.
        // The word after it, `None` within when nothing follows. The words are
        // read one by one: a list of them all took twice a long text's size.
        let mut tokens = query_trimmed.split_whitespace();
        let after_from: Option<Option<&str>> = {
            let mut depth = 0i32;
            let mut quote: Option<char> = None;
            let mut found = None;
            let mut previous = "";
            while let Some(token) = tokens.next() {
                // Not the `FROM` of `a IS [NOT] DISTINCT FROM b`.
                if depth == 0
                    && quote.is_none()
                    && token.eq_ignore_ascii_case("FROM")
                    && !previous.eq_ignore_ascii_case("DISTINCT")
                {
                    found = Some(tokens.next());
                    break;
                }
                previous = token;
                for c in token.chars() {
                    match quote {
                        Some(q) => {
                            if c == q {
                                quote = None;
                            }
                        }
                        None => match c {
                            '\'' | '"' => quote = Some(c),
                            '(' => depth += 1,
                            ')' => depth -= 1,
                            _ => {}
                        },
                    }
                }
            }
            found
        };
        if let Some(after_from) = after_from {
            if let Some(table_name_extract) = after_from {
                Some(QueryRows(QueryRowsData {
                    table_name: normalize_table_name(table_name_extract),
                    query: query_trimmed.to_string(),
                }))
            } else {
                None
            }
        } else if let Some(Ok(_)) = crate::core::rql::join::split_union(query_trimmed) {
            // A set operation of branches with no FROM (`SELECT 1.5 UNION
            // SELECT 2.25`): a query over no relation, which the executor's
            // set-operation path runs branch by branch.
            Some(QueryRows(QueryRowsData { table_name: String::new(), query: query_trimmed.to_string() }))
        } else {
            None
        }
    } else if query_bytes.first() == Some(&b'(') {
        // A `UNION` whose first branch is parenthesised, as it must be to sort
        // or limit its own rows: `(SELECT … LIMIT 2) UNION SELECT …`. It is a
        // query over the first branch's relation, like the unparenthesised
        // form.
        let Some(Ok(parts)) = crate::core::rql::join::split_union(query_trimmed) else {
            return None;
        };
        match recognize_query_purpose(parts.branches.first()?)? {
            QueryRows(first) => Some(QueryRows(QueryRowsData {
                table_name: first.table_name,
                query: query_trimmed.to_string(),
            })),
            _ => None,
        }
    } else {
        None
    }
}

#[cfg(test)]
mod strip_comment_tests {
    use super::strip_sql_comments;

    /// The comment stripper used to walk bytes and push each one as a `char`,
    /// which re-encoded everything above 0x7F. Every statement carrying an
    /// accent, a currency sign or an emoji arrived at the engine double-encoded
    /// and was stored that way — no error anywhere, just mojibake on read-back.
    #[test]
    fn non_ascii_text_survives_unchanged() {
        for text in [
            "INSERT INTO t (s) VALUES ('ünïcødé')",
            "INSERT INTO t (s) VALUES ('😀 emoji')",
            "INSERT INTO t (s) VALUES ('日本語')",
            "INSERT INTO t (s) VALUES ('naïve café — 10 €')",
            "SELECT * FROM t WHERE s = 'Ω'",
        ] {
            assert_eq!(strip_sql_comments(text), text, "mangled {:?}", text);
        }
    }

    #[test]
    fn non_ascii_survives_alongside_a_comment() {
        assert_eq!(
            strip_sql_comments("INSERT INTO t (s) VALUES ('café') -- naïve\n"),
            "INSERT INTO t (s) VALUES ('café') \n"
        );
    }

    #[test]
    fn comments_are_still_removed() {
        assert_eq!(
            strip_sql_comments("SELECT 1 -- trailing\nFROM t"),
            "SELECT 1 \nFROM t"
        );
        assert_eq!(strip_sql_comments("SELECT /* mid */ 1"), "SELECT   1");
        // One inside another, and one that is not closed so.
        assert_eq!(strip_sql_comments("SELECT /* a /* b */ c */ 1 /* d */"), "SELECT   1  ");
        assert_eq!(strip_sql_comments("/* a /* b */ SELECT 1 /* c */"), "  SELECT 1  ");
        assert_eq!(strip_sql_comments("SELECT 1 /* open"), "SELECT 1  ");
        // A `--` inside a literal is data, not a comment.
        assert_eq!(
            strip_sql_comments("SELECT '-- not a comment'"),
            "SELECT '-- not a comment'"
        );
    }
}

#[cfg(test)]
mod conflict_target_tests {
    use super::split_on_conflict;

    /// `DO NOTHING` keeps its target's columns or constraint (the target
    /// checks and the arbiter rule read them), `DO UPDATE` its arbiter, and
    /// `ON CONSTRAINT` its name; `RETURNING` still moves back onto the
    /// statement.
    #[test]
    fn each_form_keeps_its_target() {
        let (sql, nothing, update, target) =
            split_on_conflict("INSERT INTO t (a, b) VALUES (1, 2) ON CONFLICT (\"a\", B) DO NOTHING RETURNING a");
        assert_eq!(sql, "INSERT INTO t (a, b) VALUES (1, 2) RETURNING a");
        assert!(nothing && update.is_none());
        assert_eq!(target.columns, vec!["a".to_string(), "B".to_string()]);
        assert_eq!(target.constraint, None);

        let (_, nothing, update, target) =
            split_on_conflict("INSERT INTO t (a) VALUES (1) ON CONFLICT ON CONSTRAINT t_pkey DO NOTHING");
        assert!(nothing && update.is_none() && target.columns.is_empty(), "a name is not a column list");
        assert_eq!(target.constraint.as_deref(), Some("t_pkey"), "the name is kept for the arbiter");

        let (_, _, update, _) = split_on_conflict(
            "INSERT INTO t (a, n) VALUES (1, 2) ON CONFLICT ON CONSTRAINT \"t_pkey\" DO UPDATE SET n = EXCLUDED.n WHERE t.n < 5",
        );
        let update = update.expect("DO UPDATE");
        assert!(update.arbiter.is_empty());
        assert_eq!(update.constraint.as_deref(), Some("t_pkey"));
        assert_eq!(update.assignments, "n = EXCLUDED.n");
        assert_eq!(update.where_clause.as_deref(), Some("t.n < 5"));

        // A partial index's predicate is not part of the column list.
        let (_, _, update, _) = split_on_conflict(
            "INSERT INTO t (a, n) VALUES (1, 2) ON CONFLICT (a) WHERE (n > 0) DO UPDATE SET n = 1",
        );
        let update = update.expect("DO UPDATE");
        assert_eq!(update.arbiter, vec!["a".to_string()]);
        assert!(update.constraint.is_none());
        assert_eq!(update.predicate.as_deref(), Some("(n > 0)"));
        assert!(update.where_clause.is_none());

        let (_, nothing, update, target) = split_on_conflict("INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING");
        assert!(nothing && update.is_none() && target.is_empty());
    }
}

#[cfg(test)]
mod statement_text_tests {
    use super::*;

    fn insert(sql: &str) -> InsertRowData {
        match recognize_query_purpose(sql) {
            Some(QueryPurpose::InsertRow(d)) => d,
            other => panic!("{sql}: {other:?}"),
        }
    }

    /// The rebuilt statement parses to the same clause as the original.
    #[test]
    fn an_insert_keeps_its_conflict_clause_through_statement_text() {
        for sql in [
            "INSERT INTO t (id, v) VALUES (1, 'a')",
            "INSERT INTO t (id, v) VALUES (1, 'a') ON CONFLICT DO NOTHING",
            "INSERT INTO t (id, v) VALUES (1, 'a') ON CONFLICT (id) DO NOTHING",
            "INSERT INTO t (id, v) VALUES (1, 'a') ON CONFLICT (id) WHERE v = 'do' DO NOTHING",
            "INSERT INTO t (id, v) VALUES (1, 'a') ON CONFLICT (id) WHERE NOT (v = 'x') DO UPDATE SET v = 'b' WHERE t.id < 5",
            "INSERT INTO t (id, v) VALUES (1, 'a') ON CONFLICT ON CONSTRAINT t_pkey DO NOTHING",
            "INSERT INTO t (id, v) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            "INSERT INTO t (id, v) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v WHERE t.n < 5 RETURNING id, v",
            "insert into t (id, v) values (1, 'returning') on conflict (id, v) do update set v = 'x' returning *",
        ] {
            let first = insert(sql);
            let text = first.statement_text();
            let again = insert(&text);
            assert_eq!(again.query, first.query, "{sql} → {text}");
            assert_eq!(again.on_conflict_do_nothing, first.on_conflict_do_nothing, "{text}");
            assert_eq!(again.on_conflict_target, first.on_conflict_target, "{text}");
            let predicate = |d: &InsertRowData| d.on_conflict_update.as_ref().and_then(|u| u.predicate.clone());
            assert_eq!(predicate(&again), predicate(&first), "{text}");
            let (a, b) = (first.on_conflict_update.as_ref(), again.on_conflict_update.as_ref());
            assert_eq!(a.map(|u| (&u.arbiter, &u.constraint, u.assignments.trim(), u.where_clause.as_deref())),
                       b.map(|u| (&u.arbiter, &u.constraint, u.assignments.trim(), u.where_clause.as_deref())), "{text}");
            if !sql.to_ascii_uppercase().contains("ON CONFLICT") {
                assert_eq!(text, first.query);
            }
        }
    }
    /// `ON` and `CONFLICT` may stand on two lines; a value may not be read as
    /// the clause.
    #[test]
    fn a_conflict_clause_over_lines_is_read() {
        let (head, nothing, update, target) = split_on_conflict("INSERT INTO t VALUES (1)\nON\n  CONFLICT (id)\nDO\tNOTHING");
        assert_eq!(head.trim(), "INSERT INTO t VALUES (1)");
        assert!(nothing && update.is_none());
        assert_eq!(target.columns, ["id"]);
        assert!(split_on_conflict("INSERT INTO t VALUES (1) ON CONFLICT (id) DO\nUPDATE SET v = 2").2.is_some());
        let value = "INSERT INTO t VALUES ('é ON\nCONFLICT DO\nNOTHING')";
        assert_eq!(split_on_conflict(value).0, value);
    }

    /// The words of the clause as values of its SET list or its WHERE.
    #[test]
    fn a_value_is_not_the_conflicts_action() {
        let of = |tail: &str| split_on_conflict(&format!("INSERT INTO t VALUES (1) ON CONFLICT (id) {tail}"));
        let (_, nothing, update, _) = of("DO UPDATE SET n = t.n + 1, note = 'do nothing' WHERE t.note <> 'do update set'");
        let update = update.expect("DO UPDATE");
        assert!(!nothing);
        assert_eq!(update.arbiter, ["id"]);
        assert_eq!(update.assignments, "n = t.n + 1, note = 'do nothing'");
        assert_eq!(update.where_clause.as_deref(), Some("t.note <> 'do update set'"));
        // In a partial index's predicate, before the action.
        let (_, nothing, update, _) = of("WHERE note <> 'do update' DO NOTHING");
        assert!(nothing && update.is_none());
        let (_, nothing, update, _) = of("WHERE note <> 'do nothing' DO UPDATE SET n = 2");
        assert!(!nothing && update.is_some_and(|u| u.assignments == "n = 2"));
        assert!(conflict_update_at("INSERT INTO t VALUES (1) ON\nCONFLICT (id) DO\nUPDATE SET n = 2").is_some());
        assert!(conflict_update_at("INSERT INTO t VALUES ('do update') ON CONFLICT DO NOTHING").is_none());
    }

    /// A quote ends a word of the clause; a letter written on to one makes
    /// another word of it.
    #[test]
    fn the_words_of_a_conflict_clause_are_whole() {
        let of = |tail: &str| split_on_conflict(&format!("INSERT INTO t VALUES (1){tail}")).2;
        for tail in [" ON CONFLICT (id) DO UPDATE SET\"a\" = 2", "ON CONFLICT(id)DO UPDATE SET\"a\" = 2"] {
            assert_eq!(of(tail).expect(tail).assignments, "\"a\" = 2", "{tail}");
        }
        for tail in [
            " ON CONFLICT (id) DO UPDATE SETa = 2",
            " ON CONFLICT (id) DO UPDATEx SET a = 2",
            " ON CONFLICT (id) xDO UPDATE SET a = 2",
            " ON CONFLICTx (id) DO UPDATE SET a = 2",
        ] {
            assert!(of(tail).is_none(), "{tail}");
        }
        let kept = of(" ON CONFLICT (id) DO UPDATE SET n = t.reset, m = nowhere WHERE t.offset_at > 1").unwrap();
        assert_eq!((kept.assignments.as_str(), kept.where_clause.as_deref()), ("n = t.reset, m = nowhere", Some("t.offset_at > 1")));
    }
}
