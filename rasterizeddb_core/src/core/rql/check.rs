//! `CHECK` constraints.
//!
//! A check is a condition every row must satisfy. It was previously recognised
//! as a keyword and discarded — `CHECK (order_status BETWEEN 1 AND 10)` was
//! accepted at `CREATE TABLE`, and a row with `order_status = 99` was then
//! written and reported as success.
//!
//! # Where NULL goes
//!
//! PostgreSQL rejects a row only when a check evaluates to **false**. A check
//! that evaluates to NULL — because one of the columns it reads is NULL —
//! passes. That is the opposite of a `WHERE` clause, where NULL means the row
//! does not match, and it is the whole reason a `CHECK` is not simply the
//! predicate machinery pointed at one row.
//!
//! So a check whose referenced columns include a NULL is passed without being
//! evaluated, unless the check itself tests for NULL (`IS NULL`,
//! `IS NOT NULL`), in which case the test is the point and it is evaluated as
//! written. Those are the two readings that differ, and the second is rare
//! enough to be worth naming rather than guessing at.

use std::io;

use rclite::Arc;

use crate::core::storage_providers::traits::StorageIO;

/// Bytes one persisted record occupies: the constraint name, the expression,
/// and a tombstone. Fixed-stride, so the file reads as an array.
pub const CHECK_SIZE: u64 = 129 + 513 + 1;

/// Longest check expression that can be stored. One past [`FIELD_LEN`], as
/// that of an enum type of many labels, takes several records ([`Pieces`]).
pub const MAX_EXPRESSION_LEN: usize = 16 * 1024;

/// The bytes of an expression one record holds, and one more that stays NUL.
const FIELD_LEN: usize = 512;
/// In that last byte: this record is a piece of the expression of the next
/// one that is none.
const PIECE: u8 = b'P';
/// One past the NUL of an empty expression: the expression is in the pieces
/// before this record, its length in the four bytes that follow.
const IN_PIECES: u8 = b'L';

/// A table's check constraint, as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckConstraint {
    /// The name the constraint reports itself by. Derived from the table and
    /// column when the statement did not give one, as PostgreSQL derives it.
    pub name: String,
    pub expression: String,
    /// The client's own text, where a call of a `CREATE FUNCTION` function was
    /// put in to make `expression` (`stored_calls`).
    pub written: Option<String>,
    /// Added `NOT VALID` and not validated since: a row written is held to
    /// it, those stored before it were not.
    pub not_valid: bool,
    pub is_deleted: bool,
}

/// In the last byte of the name, which no name reaches: the rows were not
/// tested. A release that does not know it reads the check all the same.
const NOT_VALID: u8 = b'N';

impl CheckConstraint {
    pub fn into_vec(&self) -> Vec<u8> {
        let mut out = vec![0u8; CHECK_SIZE as usize];

        // UTF-8, cut at a character boundary within 128 bytes: a name a
        // client gives (`"my check"`, `価格_chk`) is the name stored, so a DROP
        // by it finds it. Records written ASCII-filtered still read back as
        // written; the layout is unchanged.
        let name = self.name.as_bytes();
        let mut name_len = name.len().min(128);
        while !self.name.is_char_boundary(name_len) {
            name_len -= 1;
        }
        out[..name_len].copy_from_slice(&name[..name_len]);
        if self.not_valid && name_len < 128 {
            out[128] = NOT_VALID;
        }

        if !self.is_long() {
            out[129..129 + 513].copy_from_slice(&super::stored_calls::encode(&self.expression, self.written.as_deref(), 513));
        } else if !self.is_deleted {
            out[130] = IN_PIECES;
            out[131..135].copy_from_slice(&(self.long_text().len() as u32).to_le_bytes());
        }

        out[129 + 513] = u8::from(self.is_deleted);
        out
    }

    pub fn from_vec(raw: &[u8]) -> Result<Self, String> {
        if raw.len() != CHECK_SIZE as usize {
            return Err(format!(
                "invalid check-constraint record: expected {} bytes, got {}",
                CHECK_SIZE,
                raw.len()
            ));
        }

        if is_piece(raw) || is_in_pieces(raw) {
            return Err("a check-constraint record without the others its expression is in".to_string());
        }
        Self::read(raw, &raw[129..129 + 513])
    }

    /// Whether the expression is too long for one record.
    fn is_long(&self) -> bool {
        super::stored_calls::stored_len(&self.expression, self.written.as_deref()) > FIELD_LEN
    }

    /// What the pieces of a long expression hold, one after another.
    fn long_text(&self) -> Vec<u8> {
        let mut text = super::stored_calls::encode(&self.expression, self.written.as_deref(), MAX_EXPRESSION_LEN + 1);
        text.truncate(text.iter().rposition(|&b| b != 0).map_or(0, |last| last + 1));
        text
    }

    /// The records that stand before this one's own in the file: none, but
    /// for an expression too long for one record. A dropped constraint needs
    /// no expression.
    pub(crate) fn pieces(&self) -> Vec<Vec<u8>> {
        if self.is_deleted || !self.is_long() {
            return Vec::new();
        }
        self.long_text()
            .chunks(FIELD_LEN)
            .map(|chunk| {
                let mut out = vec![0u8; CHECK_SIZE as usize];
                // No constraint is without a name, so a record that lost its
                // mark is still none.
                out[0] = 1;
                out[129..129 + chunk.len()].copy_from_slice(chunk);
                out[129 + FIELD_LEN] = PIECE;
                out
            })
            .collect()
    }

    /// The record `raw`, whose expression's field is `field`.
    fn read(raw: &[u8], field: &[u8]) -> Result<Self, String> {
        let read = |at: usize, len: usize| -> Result<String, String> {
            let end = raw[at..at + len]
                .iter()
                .position(|&b| b == 0)
                .unwrap_or(len - 1);
            std::str::from_utf8(&raw[at..at + end])
                .map(str::to_string)
                .map_err(|e| format!("invalid UTF-8 in check-constraint record: {}", e))
        };

        let (expression, written) = super::stored_calls::decode(field)
            .map_err(|e| format!("invalid UTF-8 in check-constraint record: {}", e))?;
        if raw[129 + 513] == 0 && written.is_some() {
            super::table_defaults::may_ask_from_now_on();
            super::asked::note(&written);
        }
        Ok(CheckConstraint {
            name: super::user_types::type_check_name(read(0, 129)?, &expression),
            expression,
            written,
            not_valid: raw[127] == 0 && raw[128] == NOT_VALID,
            is_deleted: raw[129 + 513] != 0,
        })
    }
}

fn is_piece(raw: &[u8]) -> bool {
    raw[0] == 1 && raw[1] == 0 && raw[129 + FIELD_LEN] == PIECE
}

fn is_in_pieces(raw: &[u8]) -> bool {
    raw[129] == 0 && raw[130] == IN_PIECES
}

/// Reads the records of the file one after another, and puts together an
/// expression that takes several.
#[derive(Default)]
pub(crate) struct Pieces(Vec<u8>);

impl Pieces {
    /// The constraint of the next record; `None` for a piece of a later one.
    pub(crate) fn read(&mut self, raw: &[u8]) -> Option<Result<CheckConstraint, String>> {
        if raw.len() != CHECK_SIZE as usize {
            return Some(CheckConstraint::from_vec(raw));
        }
        if is_piece(raw) {
            self.0.extend_from_slice(&raw[129..129 + FIELD_LEN]);
            return None;
        }
        let before = std::mem::take(&mut self.0);
        if !is_in_pieces(raw) {
            return Some(CheckConstraint::from_vec(raw));
        }
        let len = u32::from_le_bytes([raw[131], raw[132], raw[133], raw[134]]) as usize;
        let Some(from) = before.len().checked_sub(len.div_ceil(FIELD_LEN) * FIELD_LEN) else {
            return Some(Err("a part of a long check expression is missing".to_string()));
        };
        let mut field = before[from..from + len].to_vec();
        field.push(0);
        Some(CheckConstraint::read(raw, &field))
    }
}

impl CheckConstraint {
    /// The expression as its client wrote it, for a catalogue or a message.
    pub fn shown(&self) -> std::borrow::Cow<'_, str> {
        super::stored_calls::shown(&self.expression, self.written.as_deref())
    }

    /// The expression a row is judged or computed by now: its functions are
    /// the ones that exist (`stored_calls::current`). `database` when the
    /// caller has it.
    pub(crate) fn current(&self, database: Option<u64>) -> Result<std::borrow::Cow<'_, str>, String> {
        super::stored_calls::current(database, &self.expression, self.written.as_deref())
    }

    /// [`current`](Self::current) for judging rows of a table of `fields`
    /// under the session's zone (`stored_calls::current_here`). One that
    /// calls no function is as kept: what compiles it reads its bare
    /// constants as UTC's.
    pub(crate) fn current_here(
        &self,
        database: Option<u64>,
        fields: &[crate::core::row::schema::SchemaField],
    ) -> Result<std::borrow::Cow<'_, str>, String> {
        super::stored_calls::current_here(database, &self.expression, self.written.as_deref(), &|name| is_instant(fields, name))
    }

    /// [`current_here`](Self::current_here) for a statement the session runs,
    /// which would read a bare constant in its own zone: every one of a
    /// `timestamptz` has its offset.
    pub(crate) fn said_here(
        &self,
        database: Option<u64>,
        fields: &[crate::core::row::schema::SchemaField],
    ) -> Result<std::borrow::Cow<'_, str>, String> {
        if self.written.is_some() || crate::core::session_zone::current().is_utc() {
            return self.current_here(database, fields);
        }
        Ok(crate::core::session_zone::in_utc(|| {
            crate::core::sql_scan::literals_as_instants(&self.expression, &|name| is_instant(fields, name))
        }))
    }

    /// Whether either text is one `reads` holds of. A function's argument its
    /// body does not use is in the client's text alone, and its next body may
    /// use it.
    pub(crate) fn either(&self, reads: impl Fn(&str) -> bool) -> bool {
        reads(&self.expression) || self.written.as_deref().is_some_and(&reads)
    }
}

/// Whether `name` is a live `timestamptz` column.
pub(crate) fn is_instant(fields: &[crate::core::row::schema::SchemaField], name: &str) -> bool {
    fields.iter().any(|f| {
        !f.is_deleted && f.name.eq_ignore_ascii_case(name) && f.literal_type() == crate::core::db_type::DbType::DATETIME
    })
}

fn sidecar_name<S: StorageIO>(schema_io: &Arc<S>) -> String {
    format!("{}_{}", schema_io.get_name().replace(".db", ""), "CHK.db")
}

/// Reads a table's check constraints.
pub async fn load<S: StorageIO>(schema_io: Arc<S>) -> std::io::Result<Vec<CheckConstraint>> {
    let io = crate::core::torn_tail::open_sidecar(&*schema_io, sidecar_name(&schema_io)).await?;
    let len = io.get_len().await;

    let mut out: Vec<CheckConstraint> = Vec::new();
    if len < CHECK_SIZE {
        return Ok(out);
    }

    let mut buffer = vec![0u8; CHECK_SIZE as usize];
    let mut pieces = Pieces::default();
    for i in 0..(len / CHECK_SIZE) {
        let mut position = i * CHECK_SIZE;
        if !crate::core::torn_tail::read_record(&io, &mut position, &mut buffer).await? {
            break;
        }
        // A record of zeros is an append a power cut kept the length of and
        // dropped (`torn_tail::is_unwritten`), never a declaration.
        if crate::core::torn_tail::is_unwritten(&buffer) {
            continue;
        }
        let Some(entry) = pieces.read(&buffer) else { continue };
        match entry {
            Ok(entry) => {
                out.retain(|e| !e.name.eq_ignore_ascii_case(&entry.name));
                if !entry.is_deleted {
                    out.push(entry);
                }
            }
            Err(e) => log::error!("Skipping unreadable check-constraint record: {}", e),
        }
    }

    Ok(out)
}

/// Appends a constraint, superseding any earlier one of the same name.
pub async fn append<S: StorageIO>(schema_io: Arc<S>, entry: &CheckConstraint) -> io::Result<()> {
    let mut writes = crate::core::torn_tail::SidecarWrites::default();
    stage(&*schema_io, &mut writes, entry)?;
    writes.commit(&*schema_io).await
}

/// Adds `entry`'s record to `writes`, the statement's sidecar records, which
/// commit as one transaction (`torn_tail::SidecarWrites`): one log sync for
/// all of them, and after a cut all of them or none.
pub fn stage<S: StorageIO>(
    schema_io: &S,
    writes: &mut crate::core::torn_tail::SidecarWrites,
    entry: &CheckConstraint,
) -> io::Result<()> {
    if super::stored_calls::stored_len(&entry.expression, entry.written.as_deref()) > MAX_EXPRESSION_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "a check expression may be at most {} characters",
                MAX_EXPRESSION_LEN
            ),
        ));
    }

    let file = crate::core::torn_tail::sidecar_name(schema_io, "CHK.db");
    for piece in entry.pieces() {
        writes.add(file.clone(), &piece);
    }
    writes.add(file, &entry.into_vec());
    Ok(())
}

/// Reads a `CHECK (…)` clause out of a definition, returning the definition
/// with the clause removed and the expression.
///
/// Handles both a column constraint (`status INT CHECK (status > 0)`) and a
/// table constraint (`CHECK (a < b)`), and the `CONSTRAINT name CHECK (…)`
/// spelling of either.
pub fn split_clause(definition: &str) -> (String, Option<String>) {
    let Some((at, end, expression)) = clause_at(definition) else {
        return (definition.to_string(), None);
    };
    let remainder = format!("{} {}", definition[..at].trim_end(), definition[end..].trim_start());
    (remainder.trim().to_string(), Some(expression))
}

/// Refuses a `CHECK` whose definition without its clause, `beside`, says it
/// may be put off, as PostgreSQL does.
pub(crate) fn not_deferrable(beside: &str) -> Result<(), String> {
    match crate::core::rql::foreign_key::parse_deferral(beside)?.deferrable() {
        true => Err("0A000: CHECK constraints cannot be marked DEFERRABLE".to_string()),
        false => Ok(()),
    }
}

/// The first `CHECK (…)` of `definition`: where its keyword starts, where
/// the clause ends (past its closing parenthesis), and its expression.
pub fn clause_at(definition: &str) -> Option<(usize, usize, String)> {
    let upper = definition.to_ascii_uppercase();
    let at = find_keyword(&upper, "CHECK")?;
    let tail = &definition[at..];
    let open = tail.find('(')?;
    // Nothing but whitespace may sit between the keyword and its parenthesis;
    // otherwise this is a column called `check_total` in some other construct.
    if !tail["CHECK".len()..open].trim().is_empty() {
        return None;
    }

    // Quote- and nesting-aware: a `(` or `)` inside a string literal
    // (`CHECK (s ~ '[)]')`, `CHECK (s <> '(')`) is text. Counted raw, the
    // clause ended inside the literal, and the check was stored cut and
    // never enforced.
    let close = crate::core::sql_scan::matching_close(tail, open)?;
    // `ENFORCED` behind it says what a check is: left with the column's
    // definition, it was no word of one.
    const MARK: &str = "ENFORCED";
    let behind = tail[close + 1..].trim_start();
    let end = match crate::core::sql_scan::starts_with_keyword(behind, MARK) {
        true => definition.len() - behind.len() + MARK.len(),
        false => at + close + 1,
    };
    Some((at, end, tail[open + 1..close].trim().to_string()))
}

/// Every `CHECK (…)` written on one column, in order, each with the name a
/// `CONSTRAINT <name>` directly before it gives it, and the definition
/// without them. `b INT CHECK (b > 0) CONSTRAINT top CHECK (b < 9)` has two:
/// only the first was read, and the second was dropped without a word and
/// never enforced.
pub fn split_column_clauses(definition: &str) -> (String, Vec<(Option<String>, String)>) {
    let mut remaining = definition.to_string();
    let mut found = Vec::new();
    while let Some((at, end, expression)) = clause_at(&remaining) {
        let before = remaining[..at].trim_end();
        // `CONSTRAINT <name>` right before the keyword names this check and
        // goes with it; left behind it would name the next one.
        let mut words = before.split_whitespace().rev();
        let named = match (words.next(), words.next()) {
            (Some(name), Some(keyword)) if keyword.eq_ignore_ascii_case("CONSTRAINT") => Some(name),
            _ => None,
        };
        let (head, name) = match named {
            Some(name) => {
                let cut = before[..before.len() - name.len()].trim_end();
                (cut[..cut.len() - "CONSTRAINT".len()].trim_end(), Some(name.trim_matches('"').to_string()))
            }
            None => (before, None),
        };
        found.push((name, expression));
        remaining = format!("{} {}", head, remaining[end..].trim_start()).trim().to_string();
    }
    (remaining, found)
}

/// The name PostgreSQL gives an unnamed `ADD CHECK (…)` on `table`:
/// `<table>_<column>_check` when the expression reads exactly one of
/// `columns`, `<table>_check` when it reads none or several, and on a
/// collision (`taken`) the label numbered from 1 (`t_a_check1`, …), as
/// `ChooseConstraintName` does. A PG-written migration drops it by that
/// name; `<table>_check<n>`, which this used to give, it never finds.
/// Within the stored limit with the label whole, and bounded
/// (`unique_key::choose_name`): an error, never a spin.
pub fn unnamed_name(
    table: &str,
    expression: &str,
    columns: &[String],
    taken: impl Fn(&str) -> bool,
) -> Result<String, String> {
    let read = columns_read(expression, columns);
    let stem = match read.as_slice() {
        [one] => format!("{}_{}", table.to_ascii_lowercase(), one.to_ascii_lowercase()),
        _ => table.to_ascii_lowercase(),
    };
    crate::core::rql::unique_key::choose_name(&stem, "_check", taken)
}

/// The distinct `columns` an expression names, in the order first read:
/// identifiers outside string literals, a bare one matched without case, a
/// double-quoted one exactly.
pub(crate) fn columns_read(expression: &str, columns: &[String]) -> Vec<String> {
    let mut read: Vec<String> = Vec::new();
    let mut note = |found: Option<&String>| {
        if let Some(c) = found
            && !read.contains(c)
        {
            read.push(c.clone());
        }
    };
    let chars: Vec<char> = expression.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '\'' {
            // A string literal; `''` is a quote inside it.
            i += 1;
            while i < chars.len() {
                if chars[i] == '\'' {
                    if chars.get(i + 1) == Some(&'\'') {
                        i += 2;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            i += 1;
        } else if c == '"' {
            let mut name = String::new();
            i += 1;
            while i < chars.len() {
                if chars[i] == '"' {
                    if chars.get(i + 1) == Some(&'"') {
                        name.push('"');
                        i += 2;
                        continue;
                    }
                    break;
                }
                name.push(chars[i]);
                i += 1;
            }
            i += 1;
            note(columns.iter().find(|col| **col == name));
        } else if c.is_alphabetic() || c == '_' {
            let start = i;
            while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            note(columns.iter().find(|col| col.eq_ignore_ascii_case(&word)));
        } else if c.is_ascii_digit() {
            // A number, `1e5` and `0x1f` included: never a column.
            while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_' || chars[i] == '.') {
                i += 1;
            }
        } else {
            i += 1;
        }
    }
    read
}

/// A check expression in the shape the predicate rewriter reads, from the
/// canonical form `pg_dump` writes and the forms ORMs generate.
///
/// `pg_dump` renders `status IN ('a', 'b')` as `((status = ANY
/// (ARRAY['a'::text, 'b'::text])))`, and for a varchar column as
/// `(((status)::text = ANY ((ARRAY['a'::character varying, …])::text[])))`;
/// a timestamp literal as `'…'::timestamp without time zone`. None of these
/// read, so a `psql -f dump.sql` restore refused those tables, and with DDL
/// outside the transaction lost them and their rows. Each is rewritten to
/// what it means:
/// - `x = ANY (ARRAY[…])` is `x IN (…)`, and `x <> ALL (ARRAY[…])` is
///   `x NOT IN (…)` (the same three-valued answer, NULL included), with an
///   array cast `(ARRAY[…])::text[]` dropped;
/// - a string literal's or a bare column's cast to `text`, `character
///   varying`, `varchar` or `bpchar` is dropped: a no-op on text;
/// - `timestamp without time zone` is `timestamp`, `timestamp with time
///   zone` is `timestamptz`, and so for `time`;
/// - the operators `~~`, `~~*`, `!~~`, `!~~*` are `LIKE`, `ILIKE`,
///   `NOT LIKE`, `NOT ILIKE`.
pub fn normalize_expression(expression: &str) -> String {
    let mut text = expression.to_string();
    for (from, to) in [
        ("::timestamp without time zone", "::timestamp"),
        ("::timestamp with time zone", "::timestamptz"),
        ("::time without time zone", "::time"),
        ("::time with time zone", "::timetz"),
    ] {
        text = replace_outside_quotes(&text, from, to);
    }
    // `pg_dump` writes LIKE as its operator: `~~`, `~~*` (ILIKE), and `!~~`,
    // `!~~*` for the negations. Longest first.
    for (from, to) in [(" !~~* ", " NOT ILIKE "), (" !~~ ", " NOT LIKE "), (" ~~* ", " ILIKE "), (" ~~ ", " LIKE ")] {
        text = replace_outside_quotes(&text, from, to);
    }
    let text = drop_collations(&text);
    let text = drop_text_casts(&text);
    let text = unwrap_bare_names(&text);
    let text = lower_similar_to(&text);
    let text = lower_regex_any(&text);
    let text = lower_any_all(&text);
    let text = lower_regex_operators(&text, CHECK_REGEXP_LIKE);
    let text = fold_regex_truth_tests(&text);
    replace_word_outside_quotes(&text, "regexp_like", CHECK_REGEXP_LIKE)
}

/// `((s ~ 'a') = false)`, as Django and hand-written checks put it, lowered
/// to `((call = TRUE)) = false` and then folded to `(call = FALSE)`: the
/// comparison of a comparison is a form neither the condition reader nor the
/// scan's predicate parser reads ("trailing text after …" from the probe of
/// the stored rows at ADD CONSTRAINT). `= b` and `<> b` against a boolean
/// literal fold the same way in three values: a NULL call stays NULL.
fn fold_regex_truth_tests(text: &str) -> String {
    use crate::core::sql_scan::matching_close;
    let mut out = text.to_string();
    let head = format!("({CHECK_REGEXP_LIKE}(");
    let mut from = 0;
    // Bounded: each pass folds one test or moves past one call.
    for _ in 0..64 {
        let Some(at) = out[from..].find(&head).map(|a| a + from) else { break };
        let call_open = at + head.len() - 1;
        let Some(call_close) = matching_close(&out, call_open) else { break };
        let rest = &out[call_close + 1..];
        let (inner, used) = if let Some(r) = rest.strip_prefix(" = TRUE)") {
            (true, rest.len() - r.len())
        } else if let Some(r) = rest.strip_prefix(" = FALSE)") {
            (false, rest.len() - r.len())
        } else {
            from = call_close;
            continue;
        };
        // Out through any parentheses wrapping just this test.
        let (mut start, mut end) = (at, call_close + 1 + used);
        loop {
            let before = out[..start].trim_end();
            let after = out[end..].trim_start();
            if !(before.ends_with('(') && after.starts_with(')')) {
                break;
            }
            let open = before.len() - 1;
            let close = out.len() - after.len();
            if matching_close(&out, open) != Some(close) {
                break;
            }
            (start, end) = (open, close + 1);
        }
        let after = out[end..].trim_start();
        let (equal, after_op) = if let Some(r) = after.strip_prefix("<>").or_else(|| after.strip_prefix("!=")) {
            (false, r)
        } else if let Some(r) = after.strip_prefix('=') {
            (true, r)
        } else {
            from = call_close;
            continue;
        };
        let operand = after_op.trim_start();
        let word_len = operand.bytes().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_').count();
        let wanted = match operand[..word_len].to_ascii_uppercase().as_str() {
            "TRUE" => true,
            "FALSE" => false,
            _ => {
                from = call_close;
                continue;
            }
        };
        let truth = inner == (wanted == equal);
        let call = out[at + 1..=call_close].to_string();
        let replacement = format!("({call} = {})", if truth { "TRUE" } else { "FALSE" });
        let word_end = out.len() - operand.len() + word_len;
        out.replace_range(start..word_end, &replacement);
        from = start;
    }
    out
}

/// `expression` with each reference to one of `columns` written
/// `column::bpchar`, outside quotes, ahead of any cast it already has
/// (`tag::text` is `tag::bpchar::text`: PostgreSQL strips the padding
/// there too); a function of that name is left alone.
pub fn cast_columns_to_bpchar(expression: &str, columns: &[String]) -> String {
    suffix_columns(expression, columns, "::bpchar")
}

/// `expression` with each reference to one of `columns` followed by
/// `suffix` (a cast, `::bpchar` or `::numeric(10,2)`), outside quotes and
/// ahead of any cast it already has; a function of that name, a qualifier
/// and a reference already carrying `suffix` are left alone.
pub fn suffix_columns(expression: &str, columns: &[String], suffix: &str) -> String {
    let bytes = expression.as_bytes();
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut out = String::with_capacity(expression.len() + 16);
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
            out.push_str(&expression[i..end]);
            i = end;
            continue;
        }
        if (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' || bytes[i] == b'"') && (i == 0 || !word(bytes[i - 1])) {
            let (end, name) = if bytes[i] == b'"' {
                let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                (end, expression[i + 1..end.saturating_sub(1)].to_string())
            } else {
                let mut j = i;
                while j < bytes.len() && word(bytes[j]) {
                    j += 1;
                }
                (j, expression[i..j].to_string())
            };
            let rest = expression[end..].trim_start();
            let named = columns.iter().any(|c| c.eq_ignore_ascii_case(&name));
            if named && !rest.starts_with('(') && !rest.starts_with('.') && !rest.starts_with(suffix) {
                out.push_str(&format!("{}{suffix}", &expression[i..end]));
            } else {
                out.push_str(&expression[i..end]);
            }
            i = end;
            continue;
        }
        let ch = expression[i..].chars().next().expect("in bounds");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// `expression` with every reference to `column` replaced by `replacement`,
/// read as [`suffix_columns`] reads them: not inside a string, not a function
/// of that name, not a qualifier.
pub fn replace_column(expression: &str, column: &str, replacement: &str) -> String {
    let bytes = expression.as_bytes();
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut out = String::with_capacity(expression.len() + replacement.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
            out.push_str(&expression[i..end]);
            i = end;
            continue;
        }
        if (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' || bytes[i] == b'"') && (i == 0 || !word(bytes[i - 1])) {
            let (end, name) = if bytes[i] == b'"' {
                let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                (end, expression[i + 1..end.saturating_sub(1)].to_string())
            } else {
                let mut j = i;
                while j < bytes.len() && word(bytes[j]) {
                    j += 1;
                }
                (j, expression[i..j].to_string())
            };
            let rest = expression[end..].trim_start();
            if name.eq_ignore_ascii_case(column) && !rest.starts_with('(') && !rest.starts_with('.') {
                out.push_str(replacement);
            } else {
                out.push_str(&expression[i..end]);
            }
            i = end;
            continue;
        }
        let ch = expression[i..].chars().next().expect("in bounds");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// A predicate over a table's row that holds where one of `normalized`'s
/// regular expressions has no answer this engine can vouch for (a locale
/// class over non-ASCII text): the OR of `__check_regexp_uncertain` over
/// each call's arguments. `None` when the check has no regular expression.
pub fn regex_uncertainty_predicate(normalized: &str) -> Option<String> {
    let mut terms = Vec::new();
    let mut from = 0;
    while let Some(at) = normalized[from..].find(CHECK_REGEXP_LIKE).map(|a| a + from) {
        let open = at + CHECK_REGEXP_LIKE.len();
        let Some(close) = crate::core::sql_scan::matching_close(normalized, open) else { break };
        terms.push(format!("(__check_regexp_uncertain({}) = TRUE)", &normalized[open + 1..close]));
        from = close + 1;
    }
    (!terms.is_empty()).then(|| terms.join(" OR "))
}

/// The function a check's regular expression is evaluated by: `regexp_like`,
/// except that a value it cannot answer for PostgreSQL leaves the check
/// unjudged for that row (`expr::TextFunc::CheckRegexpLike`).
pub const CHECK_REGEXP_LIKE: &str = "__check_regexp_like";

/// What `a ~ b` outside a check is evaluated by: `regexp_like`, but that a
/// `character(n)` is matched with its blanks, which the function is not given.
pub(crate) const REGEXP_OPERATOR: &str = "__rdb_regexp";

/// `COLLATE <name>` dropped: the engine compares text by its bytes whatever
/// the collation, and a regular expression's locale-dependent classes are
/// judged for ASCII values only (`pg_regex`), where collations agree.
fn drop_collations(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
            out.push_str(&text[i..end]);
            i = end;
            continue;
        }
        let word_start = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
        if word_start && text[i..].len() > 7 && text[i..i + 7].eq_ignore_ascii_case("COLLATE")
            && bytes[i + 7].is_ascii_whitespace()
        {
            let mut j = i + 7;
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if bytes.get(j) == Some(&b'"') {
                j = crate::core::sql_scan::quoted_end(bytes, j, b'"');
            } else {
                while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || matches!(bytes[j], b'_' | b'.')) {
                    j += 1;
                }
            }
            i = j;
            continue;
        }
        let ch = text[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// `a [NOT] SIMILAR TO b [ESCAPE e]` as `a [!]~ similar_to_escape(b [, e])`,
/// what it means in PostgreSQL, so one regular-expression reader decides it.
pub(crate) fn lower_similar_to(text: &str) -> String {
    lower_similar_to_where(text, &|_, _| true)
}

/// [`lower_similar_to`] of only the occurrences `keep` accepts (given the
/// text and where its `SIMILAR` stands); the others are left as written.
pub(crate) fn lower_similar_to_where(text: &str, keep: &dyn Fn(&str, usize) -> bool) -> String {
    let mut out = text.to_string();
    let mut from = 0usize;
    for _ in 0..64 {
        let upper = out.to_ascii_uppercase();
        let Some(at) = upper.get(from..).and_then(|rest| find_word_outside_quotes(rest, "SIMILAR")).map(|a| from + a) else {
            break;
        };
        let after_similar = upper[at + 7..].trim_start();
        if !after_similar.starts_with("TO") || !keep(&out, at) {
            from = at + 7;
            continue;
        }
        let to_end = out.len() - after_similar.len() + 2;
        // `NOT` directly before.
        let before = out[..at].trim_end();
        let (op_start, negated) = match before.len().checked_sub(3) {
            Some(n) if before.as_bytes()[n..].eq_ignore_ascii_case(b"NOT")
                && (n == 0 || !before.as_bytes()[n - 1].is_ascii_alphanumeric()) => (n, true),
            _ => (at, false),
        };
        let Some(pattern_end) = super_operand_after(&out, to_end) else { break };
        let pattern = out[to_end..pattern_end].trim().to_string();
        let mut end = pattern_end;
        let mut escape = String::new();
        let rest_upper = upper[pattern_end..].trim_start();
        if rest_upper.starts_with("ESCAPE") {
            let esc_at = out.len() - rest_upper.len() + 6;
            if let Some(esc_end) = super_operand_after(&out, esc_at) {
                escape = format!(", {}", out[esc_at..esc_end].trim());
                end = esc_end;
            }
        }
        let op = if negated { "!~" } else { "~" };
        out = format!("{} {} similar_to_escape({}{}) {}", &out[..op_start], op, pattern, escape, &out[end..]);
        from = op_start;
    }
    out
}

fn super_operand_after(text: &str, at: usize) -> Option<usize> {
    operand_after(text, at)
}

/// `a ~ ANY (ARRAY[p, q])` as `(a ~ p OR a ~ q)`, and `a !~ ALL (…)` as
/// `(a !~ p AND a !~ q)`: the same three-valued answer.
fn lower_regex_any(text: &str) -> String {
    let mut out = text.to_string();
    for (op, quant, join) in [("~*", "ANY", " OR "), ("~", "ANY", " OR "), ("!~*", "ALL", " AND "), ("!~", "ALL", " AND ")] {
        for _ in 0..32 {
            let upper = out.to_ascii_uppercase();
            let needle = format!("{op} {quant}");
            let Some(at) = find_outside_quotes(&upper, &needle) else { break };
            if op.starts_with('~') && at > 0 && upper.as_bytes()[at - 1] == b'!' {
                break;
            }
            let Some(left) = operand_before(&out, at) else { break };
            let after = out[at + needle.len()..].trim_start();
            let open = out.len() - after.len();
            if !after.starts_with('(') {
                break;
            }
            let Some(close) = crate::core::sql_scan::matching_close(&out, open) else { break };
            let inner = out[open + 1..close].trim();
            let inner = inner.strip_prefix('(').and_then(|i| i.strip_suffix(')')).map(str::trim).unwrap_or(inner);
            let Some(items) = inner
                .get(..5)
                .filter(|h| h.eq_ignore_ascii_case("ARRAY"))
                .map(|_| inner[5..].trim())
                .filter(|r| r.starts_with('[') && r.ends_with(']'))
                .map(|r| r[1..r.len() - 1].to_string())
            else {
                break;
            };
            let subject = out[left..at].trim().to_string();
            let parts: Vec<String> = crate::core::sql_scan::split_top_level(&items, b',')
                .iter()
                .map(|p| format!("{subject} {op} {}", p.trim()))
                .collect();
            out = format!("{}({}){}", &out[..left], parts.join(join), &out[close + 1..]);
        }
    }
    out
}

/// Position of `word` (upper case) in `upper` as a whole word outside quotes.
fn find_word_outside_quotes(upper: &str, word: &str) -> Option<usize> {
    let bytes = upper.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
            continue;
        }
        // Bytes, not `upper[i..]`: `i` walks every byte, and a slice that
        // starts inside a multi-byte character panics (a statement naming
        // `denevcloud․erp…`, the SQL Server front end's dots, with "similar"
        // anywhere in it closed the connection).
        if bytes[i..].starts_with(word.as_bytes())
            && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
            && !bytes.get(i + word.len()).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// `text` with `word` (a whole word, any case, outside quotes) replaced.
fn replace_word_outside_quotes(text: &str, word: &str, with: &str) -> String {
    let mut out = text.to_string();
    let upper_word = word.to_ascii_uppercase();
    let mut from = 0;
    while let Some(at) = find_word_outside_quotes(&out[from..].to_ascii_uppercase(), &upper_word).map(|a| a + from) {
        out.replace_range(at..at + word.len(), with);
        from = at + with.len();
    }
    out
}

/// `a ~ b`, `a ~* b`, `a !~ b`, `a !~* b` as `(regexp_like(a, b) = TRUE)`
/// (with flag `'i'` for the starred ones, `= FALSE` for the negations): the
/// boolean form the rewriter lifts to the evaluator. `pg_dump` writes every
/// `SIMILAR TO` check as `((x)::text ~ similar_to_escape('a%'::text))`, and
/// Django's `__regex`/`__iregex` constraints are these operators.
///
/// `function` is the call it becomes: a CHECK's own (`__check_regexp_like`),
/// or a `WHERE`'s `regexp_like`, which refused these operators as an
/// unexpected character.
pub(crate) fn lower_regex_operators(text: &str, function: &str) -> String {
    if !text.contains('~') {
        return text.to_string();
    }
    let mut out = text.to_string();
    // Each pass removes one operator, and the next goes on from what it
    // wrote. (Stopped at 64, the rest reached the reader as `~`.)
    let mut from = 0;
    for _ in 0..text.matches('~').count() {
        let bytes = out.as_bytes();
        let mut found = None;
        let mut i = from;
        while i < bytes.len() {
            if bytes[i] == b'\'' {
                i = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
                continue;
            }
            if bytes[i] == b'~' && bytes.get(i + 1) != Some(&b'~') && (i == 0 || bytes[i - 1] != b'~') {
                let negated = i > 0 && bytes[i - 1] == b'!';
                // A prefix `~` is bitwise NOT (`~flags = -6`), and `~=` is
                // no match: neither has an operand a match needs before it.
                let before = out[..i].trim_end();
                let word = before.rsplit(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).next().unwrap_or("");
                let unary = !negated
                    && (before.is_empty()
                        || before.ends_with(['(', ',', '=', '<', '>'])
                        || ["AND", "OR", "NOT", "WHERE", "WHEN", "THEN", "ELSE"].iter().any(|k| word.eq_ignore_ascii_case(k)));
                if unary || bytes.get(i + 1) == Some(&b'=') {
                    i += 1;
                    continue;
                }
                let start = if negated { i - 1 } else { i };
                let starred = bytes.get(i + 1) == Some(&b'*');
                let end = i + 1 + usize::from(starred);
                found = Some((start, end, negated, starred));
                break;
            }
            i += 1;
        }
        let Some((op_start, op_end, negated, starred)) = found else { break };
        let (Some(left), Some(right)) = (operand_before(&out, op_start), operand_after(&out, op_end)) else { break };
        from = left;
        let flags = if starred { ", 'i'" } else { "" };
        let truth = if negated { "FALSE" } else { "TRUE" };
        out = format!(
            "{}({function}({}, {}{}) = {}){}",
            &out[..left],
            out[left..op_start].trim(),
            out[op_end..right].trim(),
            flags,
            truth,
            &out[right..]
        );
    }
    out
}

/// [`lower_regex_operators`] for a `WHERE`. A constant that is no pattern
/// fails the statement whichever rows it has, as PostgreSQL's planner reads
/// it: left to the rows, `s ~ '(' OR s ~ 'a'` was answered where another
/// term decided each. The planner reads only a match that is itself a condition
/// ([`is_a_condition`]). (A `CASE` may keep a match from being read, and so may
/// a term that is constant: the planner has decided `'*' = '*' OR s ~ '*'`
/// before it comes to the pattern.)
pub(crate) fn matches_of_a_where(text: &str) -> Result<String, String> {
    let similar = computed_similar_patterns(text);
    let text = similar.as_deref().unwrap_or(text);
    let lowered = lower_regex_operators(text, REGEXP_OPERATOR);
    if lowered == text || crate::core::sql_scan::contains_ignore_ascii_case(text, b"case") {
        return Ok(lowered);
    }
    let mut from = 0;
    while let Some(at) = lowered[from..].find(REGEXP_OPERATOR).map(|a| a + from) {
        from = at + REGEXP_OPERATOR.len();
        if lowered.as_bytes().get(from) != Some(&b'(') {
            continue;
        }
        let Some(close) = crate::core::sql_scan::matching_close(&lowered, from) else { continue };
        if !is_a_condition(&lowered, at, close + 1) {
            continue;
        }
        let args = crate::core::sql_scan::split_top_level(&lowered[from + 1..close], b',');
        let constant = args.get(1).and_then(|pattern| crate::core::rql::expr::parse(pattern.trim(), &[]).ok());
        let Some(constant) = constant else { continue };
        let Ok(crate::core::rql::expr::Value::Data { bytes, .. }) =
            crate::core::rql::expr::eval(&constant, &crate::core::row::row::Row::default(), &[])
        else {
            continue;
        };
        let Ok(pattern) = String::from_utf8(bytes) else { continue };
        let flags = if args.len() > 2 { "i" } else { "" };
        if let Err(e @ crate::core::rql::pg_regex::PgRegexError::Invalid(_)) =
            crate::core::rql::pg_regex::compile_cached(&pattern, flags)
        {
            if a_constant_decides(&lowered, at) {
                break;
            }
            return Err(e.message());
        }
    }
    Ok(lowered)
}

/// `s SIMILAR TO ('a' || s)`, a pattern that is no plain literal, as the match
/// it means (`s ~ similar_to_escape(…)`); a literal in parentheses is put
/// without them. `None` where there is none.
fn computed_similar_patterns(text: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    use crate::core::sql_scan::{matching_close, quoted_end, starts_with_keyword};
    if !crate::core::sql_scan::contains_ignore_ascii_case(text, b"similar") {
        return None;
    }
    let literal = |t: &str| t.starts_with('\'') && quoted_end(t.as_bytes(), 0, b'\'') == t.len();
    let mut out = text.to_string();
    let mut changed = false;
    let mut from = 0;
    // (At any depth: `find_keyword` reads one level.)
    while let Some(at) = word_from(&out, "SIMILAR", from) {
        from = at + "SIMILAR".len();
        let Some(to) = find_keyword(&out[from..], "TO", 0).filter(|to| out[from..from + to].trim().is_empty()) else { continue };
        let start = from + to + "TO".len();
        let end = start + pattern_end(&out[start..]);
        let written = out[start..end].trim();
        if written.is_empty() || literal(written) {
            continue;
        }
        let mut pattern = written;
        while pattern.starts_with('(') && matching_close(pattern, 0) == Some(pattern.len() - 1) {
            pattern = pattern[1..pattern.len() - 1].trim();
        }
        if literal(pattern) {
            let put = format!(" {pattern}{}", if end < out.len() { " " } else { "" });
            out.replace_range(start..end, &put);
            changed = true;
            continue;
        }
        // Its `ESCAPE`, the call's second argument.
        let rest = out[end..].trim_start();
        let escape = match starts_with_keyword(rest, "ESCAPE") {
            true => {
                let word = out.len() - rest.len() + "ESCAPE".len();
                let Some(close) = operand_after(&out, word) else { continue };
                Some((close, out[word..close].trim().to_string()))
            }
            false => None,
        };
        let before = out[..at].trim_end();
        let not = before.len().checked_sub(3).filter(|not| {
            before.get(*not..).is_some_and(|w| w.eq_ignore_ascii_case("NOT"))
                && before[..*not].ends_with(|c: char| c.is_whitespace() || c == ')')
        });
        let (stop, escape) = escape.map_or((end, String::new()), |(close, escape)| (close, format!(", {escape}")));
        let matched = format!("{} similar_to_escape({pattern}{escape}) ", if not.is_some() { "!~" } else { "~" });
        out.replace_range(not.unwrap_or(at)..stop, &matched);
        from = not.unwrap_or(at);
        changed = true;
    }
    changed.then_some(out)
}

/// Where `word` stands on its own in `text`, outside quotes, at or after
/// `from`.
fn word_from(text: &str, word: &str, from: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let own = |b: Option<&u8>| !b.is_some_and(|b| crate::core::sql_scan::is_identifier_byte(*b));
    let mut i = 0;
    while i + word.len() <= bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        if i >= from
            && bytes[i..i + word.len()].eq_ignore_ascii_case(word.as_bytes())
            && own(i.checked_sub(1).and_then(|p| bytes.get(p)))
            && own(bytes.get(i + word.len()))
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Where the pattern at the start of `text` ends: `SIMILAR TO` binds less
/// than any operator but a comparison.
fn pattern_end(text: &str) -> usize {
    const ENDS: [&str; 12] = ["ESCAPE", "AND", "OR", "IS", "THEN", "ELSE", "END", "ORDER", "GROUP", "LIMIT", "IN", "BETWEEN"];
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' | b'[' => depth += 1,
            b')' | b']' if depth == 0 => return i,
            b')' | b']' => depth -= 1,
            b'=' | b'<' | b'>' | b'!' | b',' | b';' if depth == 0 => return i,
            b if depth == 0 && b.is_ascii_alphabetic() && (i == 0 || !crate::core::sql_scan::is_identifier_byte(bytes[i - 1])) => {
                if ENDS.iter().any(|w| crate::core::sql_scan::starts_with_keyword(&text[i..], w)) {
                    return i;
                }
            }
            _ => {}
        }
        i += 1;
    }
    text.len()
}

/// Whether the match at `start..end` of `text` is itself a condition, or part
/// of one by `AND`, `OR`, `NOT` and tests of its truth, and no operand: the
/// planner estimates how many rows it leaves, and reads its pattern for that,
/// also where no row is read. That of `(s ~ '*') IS NULL` waits for a row.
fn is_a_condition(text: &str, mut start: usize, mut end: usize) -> bool {
    use crate::core::rql::lexer_query::leading_word;
    use crate::core::sql_scan::{is_identifier_byte, starts_with_keyword};
    let truth = |t: &str| ["TRUE", "FALSE"].iter().find(|w| starts_with_keyword(t, w)).map(|w| w.len());
    loop {
        // `= TRUE`, `IS NOT FALSE`.
        let mut after = text[end..].trim_start();
        loop {
            let tested = match leading_word(after, "IS") {
                Some(rest) => Some(leading_word(rest, "NOT").unwrap_or(rest)),
                None => ["=", "<>", "!="].iter().find_map(|op| after.strip_prefix(op)),
            };
            let Some(tested) = tested.map(str::trim_start) else { break };
            let Some(len) = truth(tested) else { return false };
            after = tested[len..].trim_start();
        }
        if !(after.is_empty() || after.starts_with([')', ';']) || starts_with_keyword(after, "AND") || starts_with_keyword(after, "OR")) {
            return false;
        }
        let word_before = |at: usize| {
            let before = text[..at].trim_end();
            let from = before.bytes().rposition(|b| !is_identifier_byte(b)).map_or(0, |p| p + 1);
            (before, before.get(from..).unwrap_or_default())
        };
        let joins = |word: &str| ["AND", "OR", "NOT"].iter().any(|w| word.eq_ignore_ascii_case(w));
        let (before, word) = word_before(start);
        if !(before.is_empty() || before.ends_with('(') || joins(word)) {
            return false;
        }
        // The group around it, which is no call's.
        let bytes = text.as_bytes();
        let mut open = Vec::new();
        let mut i = 0;
        while i < start {
            if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
                i = end.max(i + 1);
                continue;
            }
            match bytes[i] {
                b'(' => open.push(i),
                b')' => {
                    open.pop();
                }
                _ => {}
            }
            i += 1;
        }
        let Some(group) = open.pop() else { return true };
        let (_, word) = word_before(group);
        if !(word.is_empty() || joins(word)) {
            return false;
        }
        let Some(close) = crate::core::sql_scan::matching_close(text, group) else { return true };
        (start, end) = (group, close + 1);
    }
}

/// The parts of `text` that `word`, `AND` or `OR`, joins outside its
/// parentheses, by their bytes.
fn joined_by(text: &str, word: &str) -> Vec<std::ops::Range<usize>> {
    use crate::core::rql::join::find_keyword;
    let mut out = Vec::new();
    let (mut start, mut read) = (0, 0);
    while let Some(at) = find_keyword(text, word, read) {
        // The `AND` of a `BETWEEN` is its own.
        let between = word == "AND" && find_keyword(&text[read..at], "BETWEEN", 0).is_some();
        read = at + word.len();
        if !between {
            out.push(start..at);
            start = read;
        }
    }
    out.push(start..text.len());
    out
}

/// The value of a condition that constants decide, NULL as `Some(None)`;
/// `None` where a column does.
fn constant_value(condition: &str) -> Option<Option<bool>> {
    crate::core::stack_limit::check().ok()?;
    let mut term = condition.trim();
    let mut negated = false;
    loop {
        for (word, decides) in [("OR", true), ("AND", false)] {
            let parts = joined_by(term, word);
            if parts.len() == 1 {
                continue;
            }
            let values: Vec<_> = parts.into_iter().map(|part| constant_value(&term[part])).collect();
            let value = match () {
                _ if values.contains(&Some(Some(decides))) => Some(decides),
                _ if values.contains(&None) => return None,
                _ if values.contains(&Some(None)) => None,
                _ => Some(!decides),
            };
            return Some(value.map(|value| value != negated));
        }
        if crate::core::sql_scan::starts_with_keyword(term, "NOT") {
            term = term["NOT".len()..].trim_start();
            negated = !negated;
        } else if term.starts_with('(') && crate::core::sql_scan::matching_close(term, 0) == Some(term.len() - 1) {
            term = term[1..term.len() - 1].trim();
        } else {
            break;
        }
    }
    let read = crate::core::rql::expr::parse_cond(term, &[]).ok()?;
    let value = crate::core::rql::expr::eval_cond_3vl(&read, &crate::core::row::row::Row::default(), &[]).ok()?;
    Some(value.map(|value| value != negated))
}

/// Whether a constant decides an `AND` or `OR` of `text` that the match at
/// the byte `at` is in: the planner drops the match then, its pattern unread.
fn a_constant_decides(text: &str, at: usize) -> bool {
    let (mut term, mut at) = (text.trim_end().trim_end_matches(';'), at);
    let mut negated = false;
    // Inside a test of a truth (`IS TRUE`), where a NULL stays one.
    let mut tested = false;
    'inward: loop {
        let trimmed = term.trim_start();
        at -= term.len() - trimmed.len();
        term = trimmed.trim_end();
        for (word, decides) in [("OR", true), ("AND", false)] {
            let parts = joined_by(term, word);
            if parts.len() == 1 {
                continue;
            }
            let Some(own) = parts.iter().find(|part| part.contains(&at)).cloned() else { return false };
            // A NULL is as good as FALSE where a row is chosen. (Of a NOT, the
            // parts are read negated: its AND is an OR.)
            let decided = parts.into_iter().filter(|part| *part != own).any(|part| match constant_value(&term[part]) {
                Some(Some(value)) => value == decides,
                Some(None) => !tested && (word == "AND") != negated,
                None => false,
            });
            if decided {
                return true;
            }
            at -= own.start;
            term = &term[own];
            continue 'inward;
        }
        let cut = if crate::core::sql_scan::starts_with_keyword(term, "NOT") {
            negated = !negated;
            "NOT".len()..term.len()
        } else if term.starts_with('(') {
            // What is after it tests its truth.
            match crate::core::sql_scan::matching_close(term, 0) {
                Some(close) if at < close => {
                    tested |= crate::core::sql_scan::starts_with_keyword(term[close + 1..].trim_start(), "IS");
                    1..close
                }
                _ => return false,
            }
        } else {
            return false;
        };
        at -= cut.start;
        term = &term[cut];
    }
}

/// `a @@ b` (outside quotes) as the comparison `(ts_match_xx(a, b) =
/// TRUE)` the evaluator answers, `xx` from what each operand is as written
/// (`expr::text_match`'s reading): a `to_tsvector(…)` call a vector, a
/// `to_tsquery`-family call a query, anything else text. The planner's own
/// `@@` read a column's text as an already-made vector and matched nothing,
/// and could not take a call on either side at all.
pub(crate) fn lower_text_match(text: &str) -> String {
    if !text.contains("@@") {
        return text.to_string();
    }
    let call = |operand: &str, names: &[&str]| {
        let t = operand.trim_start().to_ascii_lowercase();
        names.iter().any(|n| t.starts_with(n) && t[n.len()..].trim_start().starts_with('('))
    };
    let vector = |o: &str| call(o, &["to_tsvector"]);
    let query = |o: &str| call(o, &["to_tsquery", "plainto_tsquery", "phraseto_tsquery", "websearch_to_tsquery"]);
    let mut out = text.to_string();
    // As `lower_regex_operators` counts and goes on.
    let mut from = 0;
    for _ in 0..text.matches("@@").count() {
        let bytes = out.as_bytes();
        let mut found = None;
        let mut i = from;
        while i + 1 < bytes.len() {
            if bytes[i] == b'\'' {
                i = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
                continue;
            }
            if bytes[i] == b'@' && bytes[i + 1] == b'@' && bytes.get(i + 2) != Some(&b'@') && (i == 0 || bytes[i - 1] != b'@') {
                found = Some(i);
                break;
            }
            i += 1;
        }
        let Some(at) = found else { break };
        let (Some(left), Some(right)) = (operand_before(&out, at), operand_after(&out, at + 2)) else { break };
        from = left;
        let (mut l, mut r) = (out[left..at].trim().to_string(), out[at + 2..right].trim().to_string());
        if query(&l) && !query(&r) {
            std::mem::swap(&mut l, &mut r);
        }
        let func = match (vector(&l), query(&r)) {
            (true, _) => "ts_match_vq",
            (false, true) => "ts_match_tq",
            (false, false) => "ts_match_tt",
        };
        out = format!("{}({func}({l}, {r}) = TRUE){}", &out[..left], &out[right..]);
    }
    out
}

/// `(__check_regexp_like(…) = TRUE)` as the call, and `= FALSE)` as `(NOT
/// call)`: the form the condition reader takes (see `compile_check`).
pub fn bare_regex_calls(text: &str) -> String {
    let mut out = text.to_string();
    let head = format!("({CHECK_REGEXP_LIKE}(");
    let mut from = 0;
    while let Some(at) = out[from..].find(&head).map(|a| a + from) {
        let call_open = at + head.len() - 1;
        let Some(call_close) = crate::core::sql_scan::matching_close(&out, call_open) else { break };
        let rest = &out[call_close + 1..];
        let (truth, used) = if let Some(r) = rest.strip_prefix(" = TRUE)") {
            (true, rest.len() - r.len())
        } else if let Some(r) = rest.strip_prefix(" = FALSE)") {
            (false, rest.len() - r.len())
        } else {
            from = call_close;
            continue;
        };
        let call = out[at + 1..=call_close].to_string();
        let replacement = if truth { format!("({call})") } else { format!("(NOT {call})") };
        out.replace_range(at..call_close + 1 + used, &replacement);
        from = at + replacement.len();
    }
    out
}

/// Where the `CASE` that the `END` ending at `at` closes starts.
fn case_before(text: &str, at: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let part = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80;
    let mut open = Vec::new();
    let mut i = 0;
    while i < at {
        if matches!(bytes[i], b'\'' | b'"') {
            i = crate::core::sql_scan::quoted_end(bytes, i, bytes[i]);
            continue;
        }
        if !part(bytes[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < at && part(bytes[i]) {
            i += 1;
        }
        let word = &bytes[start..i];
        if word.eq_ignore_ascii_case(b"CASE") {
            open.push(start);
        } else if word.eq_ignore_ascii_case(b"END") {
            let case = open.pop();
            if i == at {
                return case;
            }
        }
    }
    None
}

/// Where the operand ending just before `at` starts: a name, a string
/// literal, a parenthesised group or a call, with any `::type` cast, an
/// array's element (`tags[1]`) or a `CASE … END`.
fn operand_before(text: &str, at: usize) -> Option<usize> {
    crate::core::stack_limit::must();
    let bytes = text.as_bytes();
    let mut i = at;
    while i > 0 && bytes[i - 1].is_ascii_whitespace() {
        i -= 1;
    }
    if i == 0 {
        return None;
    }
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'"' || b >= 0x80;
    match bytes[i - 1] {
        // An element: the operand is the array and its subscript.
        b']' => {
            let mut depth = 0i32;
            while i > 0 {
                i -= 1;
                match bytes[i] {
                    b']' => depth += 1,
                    b'[' => {
                        depth -= 1;
                        if depth == 0 {
                            return operand_before(text, i);
                        }
                    }
                    _ => {}
                }
            }
            None
        }
        b')' => {
            // Back to the matching parenthesis, then a call's name.
            let mut depth = 0i32;
            while i > 0 {
                i -= 1;
                match bytes[i] {
                    b')' => depth += 1,
                    b'(' => {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    _ => {}
                }
            }
            while i > 0 && word(bytes[i - 1]) {
                i -= 1;
            }
            // A type's length: the operand is what is cast.
            if text[..i].ends_with("::") {
                return operand_before(text, i - 2);
            }
            Some(with_concat_before(text, i))
        }
        b'\'' => {
            // The literal ending here, found by reading literals forward:
            // backwards, `'it''s'` cannot be told from two literals.
            let mut j = 0;
            let mut start = None;
            while j < i {
                if bytes[j] == b'\'' {
                    let end = crate::core::sql_scan::quoted_end(bytes, j, b'\'');
                    if end == i {
                        start = Some(j);
                        break;
                    }
                    j = end;
                    continue;
                }
                j += 1;
            }
            start.map(|s| with_concat_before(text, s))
        }
        // `CASE … END ~ 'a'`: the whole block, not its last word.
        b'D' | b'd' if i >= 3 && bytes[i - 3..i].eq_ignore_ascii_case(b"END") && (i == 3 || !word(bytes[i - 4])) => {
            case_before(text, i).map(|start| with_concat_before(text, start))
        }
        b if word(b) => {
            while i > 0 && (word(bytes[i - 1]) || bytes[i - 1] == b':') {
                i -= 1;
            }
            // `tags[1]::text`, `(CASE … END)::text`: what is cast is no name.
            if text[i..].starts_with("::") {
                return operand_before(text, i);
            }
            Some(with_concat_before(text, i))
        }
        _ => None,
    }
}

/// `start`, moved back over `x || ` chains before it: `||` binds as tightly
/// as `~` and from the left, so `s || 'x' ~ p` is `(s || 'x') ~ p`.
fn with_concat_before(text: &str, start: usize) -> usize {
    crate::core::stack_limit::must();
    let before = text[..start].trim_end();
    match before.strip_suffix("||") {
        Some(rest) if !rest.ends_with('|') => operand_before(text, rest.len()).unwrap_or(start),
        _ => start,
    }
}

/// Where the operand starting after `at` ends (see [`operand_before`]).
fn operand_after(text: &str, at: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut i = at;
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'"' || b >= 0x80;
    match bytes.get(i)? {
        b'\'' => i = crate::core::sql_scan::quoted_end(bytes, i, b'\''),
        b'(' => i = crate::core::sql_scan::matching_close(text, i)? + 1,
        b if word(*b) => {
            let start = i;
            while i < bytes.len() && word(bytes[i]) {
                i += 1;
            }
            if bytes[start..i].eq_ignore_ascii_case(b"CASE") {
                i = start + crate::core::rql::expr::case_block_end(&text[start..])?;
            } else if bytes.get(i) == Some(&b'(') {
                i = crate::core::sql_scan::matching_close(text, i)? + 1;
            }
        }
        _ => return None,
    }
    // An array's element, `tags[1]`: the operand is the array and its
    // subscript.
    while bytes.get(i) == Some(&b'[') {
        let mut depth = 0i32;
        while i < bytes.len() {
            if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
                i = end.max(i + 1);
                continue;
            }
            match bytes[i] {
                b'[' => depth += 1,
                b']' => depth -= 1,
                _ => {}
            }
            i += 1;
            if depth == 0 {
                break;
            }
        }
        if depth != 0 {
            return None;
        }
    }
    // The casts on it, each with its type's length (`'ab'::char(5)`).
    while bytes[i..].starts_with(b"::") {
        i += 2;
        while i < bytes.len() && word(bytes[i]) {
            i += 1;
        }
        if bytes.get(i) == Some(&b'(') {
            i = crate::core::sql_scan::matching_close(text, i)? + 1;
        }
        while i < bytes.len() && matches!(bytes[i], b'[' | b']') {
            i += 1;
        }
    }
    Some(i)
}

/// `(status)` as `status` where the parentheses hold one name and are not a
/// call's: what is left of `pg_dump`'s `(status)::text` once the cast is
/// dropped, which the rewriter does not read before `IN`.
fn unwrap_bare_names(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
            out.push_str(&text[i..end]);
            i = end;
            continue;
        }
        if bytes[i] == b'(' {
            let called = out.trim_end().ends_with(|c: char| c.is_alphanumeric() || c == '_');
            if let Some(close) = text[i + 1..].find(')').map(|c| i + 1 + c) {
                let inner = text[i + 1..close].trim();
                let name = !inner.is_empty()
                    && (inner.chars().all(|c| c.is_alphanumeric() || c == '_' || c == '.')
                        && inner.starts_with(|c: char| c.is_alphabetic() || c == '_')
                        || inner.len() >= 2 && inner.starts_with('"') && inner.ends_with('"') && !inner[1..inner.len() - 1].contains('"'));
                let keyword = ["NULL", "TRUE", "FALSE"].iter().any(|k| inner.eq_ignore_ascii_case(k));
                if name && !called && !keyword {
                    out.push_str(inner);
                    i = close + 1;
                    continue;
                }
            }
        }
        let ch = text[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// `haystack` with each occurrence of `from` outside string literals,
/// matched without regard to ASCII case, replaced by `to`.
fn replace_outside_quotes(haystack: &str, from: &str, to: &str) -> String {
    let bytes = haystack.as_bytes();
    let lower_from = from.to_ascii_lowercase();
    let mut out = String::with_capacity(haystack.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
            out.push_str(&haystack[i..end]);
            i = end;
            continue;
        }
        if haystack[i..].len() >= from.len()
            && haystack.is_char_boundary(i + from.len())
            && haystack[i..i + from.len()].to_ascii_lowercase() == lower_from
        {
            out.push_str(to);
            i += from.len();
            continue;
        }
        let ch = haystack[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// [`normalize_expression`] of a check or predicate over `fields`. A cast to
/// text of what is no text is no no-op: without it `(n + 1)::text = u`
/// compares a number with a text.
pub(crate) fn normalize_over(expression: &str, fields: &[crate::core::row::schema::SchemaField]) -> String {
    match casts_kept(expression, fields) {
        Some(kept) => normalize_expression(&kept),
        None => normalize_expression(expression),
    }
}

/// `text` with each `x::text` that gives another value than `x` written
/// `CAST(x AS text)`, which [`drop_text_casts`] leaves; `None` without one.
fn casts_kept(text: &str, fields: &[crate::core::row::schema::SchemaField]) -> Option<String> {
    let text_column = |name: &str| {
        // A name that is no column keeps the reading it had.
        !fields.iter().any(|f| {
            !f.is_deleted && f.db_type != crate::core::db_type::DbType::STRING && f.name.eq_ignore_ascii_case(name)
        })
    };
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut kept = false;
    let mut i = 0;
    while i < bytes.len() {
        if matches!(bytes[i], b'\'' | b'"') {
            let end = crate::core::sql_scan::quoted_end(bytes, i, bytes[i]);
            out.push_str(&text[i..end]);
            i = end;
            continue;
        }
        if bytes[i] == b':'
            && bytes.get(i + 1) == Some(&b':')
            && let Some(name) = textual_type(&text[i + 2..])
            && !text[i + 2 + name.len()..].trim_start().starts_with(['(', '['])
            && let Some(start) = cast_operand(&out)
            && !text_already(&out[start..], &text_column)
        {
            let operand = out.split_off(start);
            out.push_str(&format!("CAST({} AS {name})", operand.trim_end()));
            kept = true;
            i += 2 + name.len();
            continue;
        }
        let ch = text[i..].chars().next()?;
        out.push(ch);
        i += ch.len_utf8();
    }
    kept.then_some(out)
}

/// Where what a cast written after `text` applies to starts: `::` binds more
/// tightly than the `||` that [`operand_before`] reads back over.
fn cast_operand(text: &str) -> Option<usize> {
    let end = text.trim_end().len();
    let part = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80;
    let block = text.get(end.saturating_sub(3)..end).is_some_and(|w| w.eq_ignore_ascii_case("END"))
        && !(end > 3 && part(text.as_bytes()[end - 4]));
    if block {
        return case_before(text, end);
    }
    let start = operand_before(text, end)?;
    let last = crate::core::sql_scan::split_top_level(&text[start..end], b'|').pop()?;
    Some(end - last.len())
}

/// Whether `operand` is a text as it stands: a literal, an array, a text
/// column or a value read from a document as text, in any parentheses.
fn text_already(operand: &str, text_column: &dyn Fn(&str) -> bool) -> bool {
    let mut bare = operand.trim();
    while bare.starts_with('(') && crate::core::sql_scan::matching_close(bare, 0) == Some(bare.len() - 1) {
        bare = bare[1..bare.len() - 1].trim();
    }
    if bare.starts_with('\'') {
        return crate::core::sql_scan::quoted_end(bare.as_bytes(), 0, b'\'') == bare.len();
    }
    if bare.get(..5).is_some_and(|w| w.eq_ignore_ascii_case("ARRAY")) {
        return true;
    }
    if let Some(at) = bare.rfind("->>").max(bare.rfind("#>>")) {
        // (`length(j ->> 'k')` is none: the key ends it.)
        let key = bare[at + 3..].trim();
        return match key.starts_with('\'') {
            true => crate::core::sql_scan::quoted_end(key.as_bytes(), 0, b'\'') == key.len(),
            false => !key.is_empty() && key.bytes().all(|b| b.is_ascii_digit()),
        };
    }
    let name = bare.rsplit('.').next().unwrap_or(bare).trim_matches('"');
    let one_name = !name.is_empty()
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && bare.chars().all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '"' | '$'));
    one_name && text_column(name)
}

const TEXTUAL: [&str; 5] = ["character varying", "varchar", "text", "bpchar", "character"];

/// The name of a text type `rest` begins with.
fn textual_type(rest: &str) -> Option<&'static str> {
    TEXTUAL.into_iter().find(|name| {
        rest.get(..name.len()).is_some_and(|w| w.eq_ignore_ascii_case(name))
            && !rest[name.len()..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
    })
}

/// Drops `::text`-like casts (and an array's `::text[]`) after a string
/// literal, a bare or parenthesised column, or a parenthesised `ARRAY[…]`.
fn drop_text_casts(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
            out.push_str(&text[i..end]);
            i = end;
            continue;
        }
        if bytes[i] == b':' && bytes.get(i + 1) == Some(&b':') {
            if let Some(name) = textual_type(&text[i + 2..]) {
                // What the cast applies to must be text already: a literal,
                // a name, or a parenthesised one of those or an ARRAY.
                let before = out.trim_end();
                let castable = before.ends_with('\'')
                    || before.ends_with(')')
                    || before.ends_with(|c: char| c.is_alphanumeric() || c == '_' || c == '"');
                // A length is no no-op: `::varchar(2)` cuts, `::char(3)`
                // pads. Kept whole for the evaluator, which applies it;
                // dropping the name alone left `tag(2)`, a call.
                let with_length = text[i + 2 + name.len()..].trim_start().starts_with('(');
                if castable && !with_length {
                    let mut skip = i + 2 + name.len();
                    // `[]` of an array cast.
                    if text[skip..].starts_with("[]") {
                        skip += 2;
                    }
                    i = skip;
                    continue;
                }
            }
        }
        let ch = text[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// `x = ANY (ARRAY[a, b])` as `x IN (a, b)`, and `x <> ALL (ARRAY[a, b])`
/// as `x NOT IN (a, b)`; an extra pair of parentheses around the array, as
/// `pg_dump` writes with a cast, is taken too.
fn lower_any_all(text: &str) -> String {
    let mut out = text.to_string();
    for (op_kw, replacement) in [("= ANY", "IN"), ("<> ALL", "NOT IN"), ("!= ALL", "NOT IN")] {
        loop {
            let upper = out.to_ascii_uppercase();
            let Some(at) = find_outside_quotes(&upper, op_kw) else { break };
            let after = out[at + op_kw.len()..].trim_start();
            let after_at = out.len() - after.len();
            // `(ARRAY[...])` or `((ARRAY[...]))`
            let Some(open) = after.starts_with('(').then_some(after_at) else { break };
            let Some(close) = crate::core::sql_scan::matching_close(&out, open) else { break };
            let inner = out[open + 1..close].trim();
            let inner = inner
                .strip_prefix('(')
                .and_then(|i| i.strip_suffix(')'))
                .map(str::trim)
                .unwrap_or(inner);
            let upper_inner = inner.to_ascii_uppercase();
            let Some(items) = upper_inner
                .strip_prefix("ARRAY")
                .map(str::trim_start)
                .filter(|r| r.starts_with('[') && r.ends_with(']'))
                .map(|r| {
                    let start = inner.len() - r.len() + 1;
                    inner[start..inner.len() - 1].to_string()
                })
            else {
                break;
            };
            // (`a=ANY (…)`: the words of it apart.)
            out = format!("{} {} ({}){}", out[..at].trim_end(), replacement, items, &out[close + 1..]);
        }
    }
    out
}

/// Byte position of `needle` (upper case) in `upper` outside string literals.
fn find_outside_quotes(upper: &str, needle: &str) -> Option<usize> {
    let bytes = upper.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = crate::core::sql_scan::quoted_end(bytes, i, b'\'');
            continue;
        }
        if bytes[i..].starts_with(needle.as_bytes()) {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Position of `keyword` as a whole word.
fn find_keyword(upper: &str, keyword: &str) -> Option<usize> {
    fn is_word_byte(b: u8) -> bool {
        b.is_ascii_alphanumeric() || b == b'_'
    }
    let bytes = upper.as_bytes();
    let mut from = 0usize;
    while let Some(offset) = upper[from..].find(keyword) {
        let at = from + offset;
        let before_ok = at == 0 || !is_word_byte(bytes[at - 1]);
        let after = at + keyword.len();
        let after_ok = after >= bytes.len() || !is_word_byte(bytes[after]);
        if before_ok && after_ok {
            return Some(at);
        }
        from = at + keyword.len();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A constant that is no pattern is refused, but where the planner has
    /// decided the condition by another constant.
    #[test]
    fn a_wrong_pattern_beside_a_constant_term_is_left_to_the_rows() {
        for refused in ["s ~ '('", "id < 0 AND s ~ '('", "s ~ 'a' OR (id = 1 AND NOT s !~* '(')", "t = ' OR 1=1 OR ' OR s ~ '('", "s ~ '(' OR (1 = 0)", "s ~ '(' OR NOT (lower('A') = 'a')", "id = 9 AND 1 = 1 AND s ~ '('", "(1 = 0 AND id = 1) OR s ~ '('", "s ~ '(' OR NULL", "(s ~ '(' OR 1 = 0) IS TRUE", "NOT (NULL AND s ~ '(')", "NOT (id = 1 OR (NULL AND s ~ '('))", "(NULL AND s ~ '(') IS TRUE", "NOT ((NULL OR s ~ '(') IS TRUE)"] {
            let e = matches_of_a_where(refused).expect_err(refused);
            assert_eq!(e, "invalid regular expression: parentheses () not balanced", "{refused}");
        }
        for left in ["'(' = '(' OR s ~ '('", "id < 5 AND (1 = 0 AND s ~ '(')", "id < 5 AND (s ~ '(' OR NOT (lower('A') = 'b'))", "id < 5 AND (s ~ '(' OR ((1 = 1)))", "TRUE OR s ~ '('", "(1 = 1 AND 2 = 2) OR s ~ '('", "(1 = 1 OR id = 1) OR s ~ '('", "s ~ '(' AND (NULL)", "id = 1 OR ((1 = 0 OR s ~ '(') AND 1 = 0)", "1 BETWEEN 0 AND 2 OR s ~ '('", "(s ~ '(' OR 1 = 1) IS TRUE", "NOT (NULL OR s ~ '(')", "NOT (id = 1 AND (NULL OR s ~ '('))", "NOT NOT (NULL AND s ~ '(')", "(NULL AND s ~ '(') = TRUE"] {
            assert_eq!(matches_of_a_where(left).unwrap(), lower_regex_operators(left, REGEXP_OPERATOR), "{left}");
        }
    }

    /// A match whose value is an operand waits for a row to be read.
    #[test]
    fn a_wrong_pattern_in_an_operand_is_left_to_the_rows() {
        for left in ["(s ~ '(') IS NULL", "s ~ '(' IS NULL", "(s ~ '(' AND id = 1) IS UNKNOWN", "(s ~ '(') = (id > 3)", "coalesce(s ~ '(', true)", "f = (s ~ '(')"] {
            assert_eq!(matches_of_a_where(left).unwrap(), lower_regex_operators(left, REGEXP_OPERATOR), "{left}");
        }
        for refused in ["(s ~ '(') IS TRUE", "(s ~ '(') IS NOT TRUE", "(s ~ '(') = false", "NOT (s ~ '(' AND id = 1)", "((s ~ '(') <> true) OR id = 1"] {
            matches_of_a_where(refused).expect_err(refused);
        }
    }

    #[test]
    fn a_cast_in_a_match_is_taken_with_its_length() {
        assert_eq!(lower_regex_operators("v ~ 'ab'::char(5) AND id = 1", "f"), "(f(v, 'ab'::char(5)) = TRUE) AND id = 1");
        assert_eq!(lower_regex_operators("v !~ 'ab'::text::varchar(5)", "f"), "(f(v, 'ab'::text::varchar(5)) = FALSE)");
        assert_eq!(lower_regex_operators("v ~ (x)::numeric(9, 2)::text", "f"), "(f(v, (x)::numeric(9, 2)::text) = TRUE)");
    }

    #[test]
    fn a_similar_pattern_that_is_no_literal_is_the_match_it_means() {
        let shown = |t: &str| computed_similar_patterns(t);
        assert_eq!(shown("s SIMILAR TO 'a%' AND id = 1"), None);
        assert_eq!(shown("'x SIMILAR TO (y)' = s"), None);
        assert_eq!(shown("s SIMILAR TO ('a%') AND id = 1").as_deref(), Some("s SIMILAR TO 'a%' AND id = 1"));
        assert_eq!(shown("(s similar to (('a%')))").as_deref(), Some("(s similar to 'a%' )"));
        assert_eq!(shown("s SIMILAR TO ('a#%') ESCAPE '#'").as_deref(), Some("s SIMILAR TO 'a#%' ESCAPE '#'"));
        assert_eq!(shown("s NOT SIMILAR TO t AND id = 1").as_deref(), Some("s !~ similar_to_escape(t) AND id = 1"));
        assert_eq!(shown("s SIMILAR TO t || '%' ESCAPE '#' OR s = t").as_deref(), Some("s ~ similar_to_escape(t || '%', '#')  OR s = t"));
    }

    /// An expression longer than a record's field stands in several records,
    /// and one whose first piece is gone is no constraint.
    #[test]
    fn a_long_expression_takes_several_records() {
        let made = |name: &str, n: usize, written: Option<&str>| CheckConstraint {
            name: name.to_string(),
            expression: format!("m IN ('{}')", "\u{e9}".repeat(n)),
            written: written.map(str::to_string),
            not_valid: false,
            is_deleted: false,
        };
        let call = format!("f(m, '{}')", "x".repeat(700));
        let all = [made("a", 3, Some("f(m)")), made("b", 600, None), made("d", 5000, Some(&call)), made("e", 253, None)];
        let mut records: Vec<Vec<u8>> = Vec::new();
        for c in &all {
            records.extend(c.pieces());
            records.push(c.into_vec());
        }
        assert!(records.iter().all(|r| r.len() == CHECK_SIZE as usize));
        let read = |records: &[Vec<u8>]| -> Vec<Result<CheckConstraint, String>> {
            let mut pieces = Pieces::default();
            records.iter().filter_map(|r| pieces.read(r)).collect()
        };
        let kept: Vec<CheckConstraint> = read(&records).into_iter().map(Result::unwrap).collect();
        assert_eq!(kept, all);
        assert!(read(&records[2..])[0].is_err());
        // A dropped one needs no pieces.
        let dropped = CheckConstraint { is_deleted: true, ..all[1].clone() };
        assert!(dropped.pieces().is_empty());
        let dropped = CheckConstraint::from_vec(&dropped.into_vec()).unwrap();
        assert!(dropped.is_deleted && dropped.name == "b");
    }

    /// The scanners walk bytes: a multi-byte character before the word they
    /// look for (the SQL Server front end's `․` in a dotted table name, an
    /// accented name) must not panic, which closed the client's connection.
    #[test]
    fn scanners_step_over_multibyte_characters() {
        let insert = "INSERT INTO dbo.\"denevcloud․core․redox․files\" (id, filename) VALUES ('da18', 'Views\\_SimilarProductsRecommendations.cshtml')";
        assert_eq!(lower_similar_to(insert), insert, "a value's word is not an operator");
        let named = "SELECT \"naïve․name\" SIMILAR TO 'a%' FROM \"tablé\"";
        assert!(lower_similar_to(named).contains("similar_to_escape('a%')"), "{}", lower_similar_to(named));
        let negated = "SELECT ‥x NOT SIMILAR TO 'a%'";
        assert!(lower_similar_to(negated).contains("!~"), "{}", lower_similar_to(negated));
        assert_eq!(find_word_outside_quotes("“É” SIMILAR", "SIMILAR"), Some("“É” ".len()));
        assert_eq!(find_outside_quotes("ÄÖ ~ ANY", "~ ANY"), Some("ÄÖ ".len()));
        assert_eq!(lower_regex_any("SELECT 1 FROM \"tablé\" WHERE a ~ ANY (ARRAY['x', 'y'])"), "SELECT 1 FROM \"tablé\" WHERE (a ~ 'x' OR a ~ 'y')");
    }

    #[test]
    fn a_text_match_is_lowered_to_the_call_its_operands_mean() {
        assert_eq!(
            lower_text_match("to_tsvector('english', b) @@ to_tsquery('english', 'x')"),
            "(ts_match_vq(to_tsvector('english', b), to_tsquery('english', 'x')) = TRUE)"
        );
        assert_eq!(lower_text_match("b @@ to_tsquery('x')"), "(ts_match_tq(b, to_tsquery('x')) = TRUE)");
        assert_eq!(lower_text_match("b @@ 'x'"), "(ts_match_tt(b, 'x') = TRUE)");
        assert_eq!(lower_text_match("to_tsquery('x') @@ b AND id > 1"), "(ts_match_tq(b, to_tsquery('x')) = TRUE) AND id > 1");
        assert_eq!(lower_text_match("s = '@@'"), "s = '@@'");
    }

    #[test]
    fn a_prefix_tilde_is_not_a_match() {
        assert_eq!(lower_regex_operators("~flags = -6", "m"), "~flags = -6");
        assert_eq!(lower_regex_operators("id > 0 AND ~flags = -7", "m"), "id > 0 AND ~flags = -7");
        assert_eq!(lower_regex_operators("-7 = ~flags", "m"), "-7 = ~flags");
        assert_eq!(lower_regex_operators("p ~= q", "m"), "p ~= q");
        assert_eq!(lower_regex_operators("~a = 1 AND s ~ 'x'", "m"), "~a = 1 AND (m(s, 'x') = TRUE)");
        assert_eq!(lower_regex_operators("s !~ 'x'", "m"), "(m(s, 'x') = FALSE)");
    }

    #[test]
    fn a_character_n_column_is_cast_where_a_check_reads_it() {
        let c = |e: &str| cast_columns_to_bpchar(e, &["tag".to_string()]);
        assert_eq!(c("tag IN ('AB', 'tag')"), "tag::bpchar IN ('AB', 'tag')");
        assert_eq!(c("t.tag = 'x' OR length(tag) > 1 OR tag::text = 'y' OR tagx = 1"), "t.tag::bpchar = 'x' OR length(tag::bpchar) > 1 OR tag::bpchar::text = 'y' OR tagx = 1");
        assert_eq!(c("tag::bpchar = 'x'"), "tag::bpchar = 'x'");
        assert_eq!(c("\"tag\" <> ''"), "\"tag\"::bpchar <> ''");
    }

    /// PostgreSQL 18 compares the text of each of these; a text's own cast
    /// is still dropped.
    #[test]
    fn a_cast_that_makes_a_text_is_kept() {
        use crate::core::db_type::DbType;
        let field = |name: &str, ty: DbType| crate::core::row::schema::SchemaField::new(name.to_string(), ty, 0, 0, 0, false);
        let fields = [field("n", DbType::I32), field("u", DbType::STRING), field("j", DbType::JSONB)];
        let c = |text: &str| normalize_over(text, &fields);
        assert_eq!(c("(n + 1)::text = u"), "CAST((n + 1) AS text) = u");
        assert_eq!(c("u || n::text = u::text"), "u || CAST(n AS text) = u");
        assert_eq!(c("length(j ->> 'k')::text = u"), "CAST(length(j ->> 'k') AS text) = u");
        assert_eq!(c("n::bigint::text <> '5'"), "CAST(n::bigint AS text) <> '5'");
        assert_eq!(c("(length(u))::character varying = 'n::text'"), "CAST((length(u)) AS character varying) = 'n::text'");
        for text in ["(u)::text = 'a'::text", "u::text = ANY ((ARRAY['a'::varchar, 'b'::varchar])::text[])", "(j ->> 'k')::text = 'a'", "n::varchar(2) = u"] {
            assert_eq!(c(text), normalize_expression(text), "{text}");
        }
    }

    #[test]
    fn a_regex_compared_with_a_boolean_folds_into_one_call() {
        let cases = [
            ("((x ~ 'a'::text) = false)", "((__check_regexp_like(x, 'a') = FALSE))"),
            ("((x ~ 'a') = true)", "((__check_regexp_like(x, 'a') = TRUE))"),
            ("((x !~ 'a') = FALSE)", "((__check_regexp_like(x, 'a') = TRUE))"),
            ("((x ~ 'a') <> false)", "((__check_regexp_like(x, 'a') = TRUE))"),
            ("(n > 0 AND (x ~* 'a') = false)", "(n > 0 AND (__check_regexp_like(x, 'a', 'i') = FALSE))"),
            // Not a boolean literal: left as it was.
            ("((x ~ 'a') = flag)", "(((__check_regexp_like(x, 'a') = TRUE)) = flag)"),
        ];
        let wrong: Vec<String> = cases
            .iter()
            .filter(|(from, to)| normalize_expression(from) != *to)
            .map(|(from, _)| format!("{from} -> {}", normalize_expression(from)))
            .collect();
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn a_record_round_trips_through_its_bytes() {
        let entry = CheckConstraint {
            name: "orders_status_check".to_string(),
            expression: "order_status BETWEEN 1 AND 10".to_string(),
            written: None,
            not_valid: false,
            is_deleted: false,
        };
        assert_eq!(CheckConstraint::from_vec(&entry.into_vec()).unwrap(), entry);
        let entry = CheckConstraint { not_valid: true, ..entry };
        assert_eq!(CheckConstraint::from_vec(&entry.into_vec()).unwrap(), entry);
    }

    /// Partitions made through 1.2.9 kept the check of an enum or domain
    /// column under a name of their own, and were read as plain text.
    #[test]
    fn a_type_check_stored_under_a_partitions_name_is_read_under_its_own() {
        let read = |name: &str, expression: &str| {
            let entry = CheckConstraint {
                name: name.to_string(),
                expression: expression.to_string(),
                written: None,
                not_valid: false,
                is_deleted: false,
            };
            CheckConstraint::from_vec(&entry.into_vec()).unwrap().name
        };
        assert_eq!(read("ep1___enum_md__m", "\"m\" IN ('sad', 'ok')"), "__enum_md__m");
        assert_eq!(read("ep1___domain_posi__p__posi_check", "\"p\" > 0"), "__domain_posi__p__posi_check");
        assert_eq!(read("ep1___domain_posi__p", "TRUE"), "__domain_posi__p");
        // The column renamed since.
        assert_eq!(read("__enum_md__m", "\"mood\" IN ('sad', 'ok')"), "__enum_md__mood");
        assert_eq!(read("ep1___enum_md__m", "\"mood\" IN ('sad', 'ok')"), "__enum_md__mood");
        assert_eq!(read("__enum_md__Mm", "Mm IN ('sad')"), "__enum_md__Mm");
        // A client's own names.
        assert_eq!(read("a___domain_b_check", "domain_b > 0"), "a___domain_b_check");
        assert_eq!(read("a___enum_b_check", "enum_b > 0"), "a___enum_b_check");
        assert_eq!(read("é___enum_md__m", "\"m\" IN ('é')"), "__enum_md__m");
    }

    #[test]
    fn a_column_check_is_split_off_and_the_rest_survives() {
        let (rest, expression) =
            split_clause("order_status SMALLINT NOT NULL CHECK (order_status BETWEEN 1 AND 10)");
        assert_eq!(rest, "order_status SMALLINT NOT NULL");
        assert_eq!(expression.as_deref(), Some("order_status BETWEEN 1 AND 10"));
    }

    #[test]
    fn a_constraint_after_the_check_is_kept() {
        let (rest, expression) = split_clause("v INT CHECK (v > 0) NOT NULL");
        assert_eq!(rest, "v INT NOT NULL");
        assert_eq!(expression.as_deref(), Some("v > 0"));
    }

    #[test]
    fn nested_parentheses_do_not_end_the_expression_early() {
        let (_, expression) = split_clause("v INT CHECK ((v > 0) AND (v < 10))");
        assert_eq!(expression.as_deref(), Some("(v > 0) AND (v < 10)"));
    }

    #[test]
    fn a_column_whose_name_contains_the_keyword_is_left_alone() {
        // `check_digit` is a column, not a constraint.
        let definition = "check_digit INTEGER NOT NULL";
        let (rest, expression) = split_clause(definition);
        assert_eq!(rest, definition);
        assert!(expression.is_none());
    }

    #[test]
    fn an_added_unnamed_check_is_named_as_postgres_names_it() {
        let columns: Vec<String> = ["a", "v", "Mixed"].iter().map(|c| c.to_string()).collect();
        let free = |_: &str| false;
        assert_eq!(unnamed_name("pl", "a > 0", &columns, free).unwrap(), "pl_a_check");
        assert_eq!(unnamed_name("pl", "a > 0 AND a < 9", &columns, free).unwrap(), "pl_a_check");
        assert_eq!(unnamed_name("pl", "a > v", &columns, free).unwrap(), "pl_check");
        assert_eq!(unnamed_name("pl", "1 = 1", &columns, free).unwrap(), "pl_check");
        // A literal spelling a column's name, a number with letters in it,
        // a function's name: none is a column.
        assert_eq!(unnamed_name("pl", "v > 1e5 OR 'a' = 'it''s a'", &columns, free).unwrap(), "pl_v_check");
        assert_eq!(unnamed_name("pl", "length(\"Mixed\") > 0", &columns, free).unwrap(), "pl_mixed_check");
        // A collision numbers the label, from 1.
        let taken = |n: &str| n == "pl_a_check" || n == "pl_a_check1";
        assert_eq!(unnamed_name("pl", "a > 0", &columns, taken).unwrap(), "pl_a_check2");
    }

    /// A stem at the stored limit keeps its label and number whole, so the
    /// names differ and the choice ends (it used to spin: the cut took the
    /// number off every candidate).
    #[test]
    fn a_long_table_names_distinct_checks_and_the_choice_ends() {
        let table = "t".repeat(125);
        let columns = vec!["a".to_string(), "c".repeat(120)];
        let mut taken: Vec<String> = Vec::new();
        for (expression, ends) in [
            ("a > 0", "_check"),
            ("a > 0", "_check1"),
            ("a > 0", "_check2"),
            (&*format!("{} > 0", "c".repeat(120)), "_check3"),
        ] {
            let name = unnamed_name(&table, expression, &columns, |n| taken.iter().any(|t| t == n)).unwrap();
            assert!(name.len() <= 128 && name.ends_with(ends), "{name}");
            assert!(!taken.contains(&name));
            taken.push(name);
        }
        // Every candidate taken: an error, not a spin.
        assert!(unnamed_name(&table, "a > 0", &columns, |_| true).is_err());
    }

    #[test]
    fn every_check_written_on_a_column_is_read_with_its_own_name() {
        let (rest, found) = split_column_clauses("b INT CHECK (b > 0) CONSTRAINT top CHECK (b < 9) NOT NULL CHECK (b <> 5)");
        assert_eq!(rest, "b INT NOT NULL");
        assert_eq!(
            found,
            vec![
                (None, "b > 0".to_string()),
                (Some("top".to_string()), "b < 9".to_string()),
                (None, "b <> 5".to_string())
            ]
        );
        // A name belongs to the check it is written before, not the next.
        let (rest, found) = split_column_clauses("a INT CONSTRAINT \"Low\" CHECK (a > 0) CHECK (a <> ')')");
        assert_eq!(rest, "a INT");
        assert_eq!(found, vec![(Some("Low".to_string()), "a > 0".to_string()), (None, "a <> ')'".to_string())]);
        // None, and a column only named like the keyword.
        let (rest, found) = split_column_clauses("a INT CHECK (a > 0) ENFORCED NOT NULL");
        assert_eq!((rest.as_str(), found.len()), ("a INT NOT NULL", 1));
        assert_eq!(split_column_clauses("check_total INT DEFAULT 0"), ("check_total INT DEFAULT 0".to_string(), vec![]));
        // `split_clause` still takes the first one alone.
        assert_eq!(split_clause("CONSTRAINT c CHECK (a < b)"), ("CONSTRAINT c".to_string(), Some("a < b".to_string())));
    }
}
