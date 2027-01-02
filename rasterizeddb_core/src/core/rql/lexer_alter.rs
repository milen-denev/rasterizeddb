//! `ALTER TABLE`, `DROP TABLE`, and the DDL the engine deliberately accepts
//! without acting on.
//!
//! Migrations are the first thing a real application runs, and they are mostly
//! DDL. A statement the engine cannot honour has exactly two acceptable
//! answers: do it, or say why not. Silently accepting one that changes nothing
//! is the failure mode to avoid — except where the engine's design makes the
//! statement genuinely unnecessary, which is the case for index DDL, and is
//! recorded here rather than left implicit.

use crate::core::db_type::DbType;

/// What an `ALTER TABLE` statement asks for.
#[derive(Debug, Clone, PartialEq)]
pub enum AlterAction {
    AddColumn {
        name: String,
        db_type: DbType,
        nullable: bool,
        if_not_exists: bool,
        /// The `DEFAULT` expression, as written.
        default: Option<String>,
        /// Declared `JSON`/`JSONB` while `json_shadow_tables` is on, so it is
        /// shredded: stored as a `UUID` pointing at a table of its own — the
        /// same mapping `CREATE TABLE` applies under the knob. Off (the
        /// default), it is false and `db_type` is `JSONB` or `JSONTEXT`.
        ///
        /// `CREATE TABLE t (payload JSONB)` has worked since the JSON layer
        /// landed; `ALTER TABLE t ADD COLUMN payload JSONB` refused with "no
        /// JSON type", which was both wrong and inconsistent with the statement
        /// beside it.
        json: bool,
        /// `NUMERIC(p, s)`'s precision and scale. Dropped before, so the column
        /// stored every value at the engine's scale, 9.
        modifier: Option<(u16, u16)>,
        /// `GENERATED ALWAYS AS (…) STORED`'s expression. Dropped before, so
        /// the column was added and never given a value.
        generated: Option<String>,
        /// `COMPRESSION zstd(9)`: the level, `None` for none, absent or
        /// `default`. Not read before, so the clause was accepted and the
        /// column stored its values uncompressed.
        compression: Option<i32>,
        /// A declared `character(n)` / `character varying(n)` length
        /// (`type_modifier::TextTypmod`).
        text_typmod: Option<crate::core::rql::type_modifier::TextTypmod>,
    },
    DropColumn {
        name: String,
        if_exists: bool,
        /// The generated columns that read it go too.
        cascade: bool,
    },
    RenameColumn {
        from: String,
        to: String,
    },
    /// A table-level constraint clause, as written.
    ///
    /// The executor decides what to do with it: each kind there is is stored
    /// and enforced, and any other clause is a syntax error.
    ConstraintClause {
        /// Whether the statement drops the constraint rather than adding one.
        ///
        /// Both spellings lose their leading keyword here, so
        /// `ADD CONSTRAINT c UNIQUE (a)` and `DROP CONSTRAINT c` would
        /// otherwise arrive as the same `description` — and an `ADD` would be
        /// read as a request to remove the constraint it names.
        drop: bool,
        description: String,
    },
    /// `ALTER TABLE … RENAME TO`, which renames the table itself.
    ///
    /// Distinguished from `RENAME COLUMN` by what follows `RENAME`: a bare
    /// `TO` renames the relation, anything else names a column. Getting this
    /// wrong is not a parse detail — `ALTER TABLE role RENAME TO roles` was
    /// reported as "RENAME COLUMN must be followed by TO", which is both a
    /// refusal of valid DDL and a misleading message about a statement that
    /// mentions no column.
    RenameTable {
        to: String,
    },
    /// `ALTER COLUMN`, which changes a column in place.
    AlterColumn {
        name: String,
        detail: String,
    },
    /// `ALTER COLUMN … SET DEFAULT`, or `DROP DEFAULT` when the expression is
    /// `None`.
    SetDefault {
        name: String,
        expression: Option<String>,
    },
    /// `VALIDATE CONSTRAINT name`: the rows already in the table checked
    /// against a key added `NOT VALID` (phase 3 P4 round 2).
    ValidateConstraint {
        name: String,
    },
    /// `RENAME CONSTRAINT from TO to`.
    RenameConstraint {
        from: String,
        to: String,
    },
    /// `RENAME INDEX from TO to` (MySQL's spelling, and what `ALTER INDEX
    /// from RENAME TO to` is run as once its table is known).
    RenameIndex {
        from: String,
        to: String,
    },
    /// `SET (row_compression = 'zstd(9)')` / `RESET (row_compression)`: the
    /// table stores each row's variable-width values as one frame
    /// (`core::compression`), at this level, or stops (`None`). Values
    /// written from then on.
    SetRowCompression {
        level: Option<i32>,
    },
    /// `SET ACCESS METHOD columnar` / `heap` (or `DEFAULT`): a plain table
    /// made columnar, or the other way. The row files are the same either
    /// way, so no row is rewritten: the header says which it is, and the row
    /// groups are made, or dropped.
    SetAccessMethod {
        kind: crate::core::row::schema::SpecialTable,
    },
    /// `REPLICA IDENTITY …` (`rql::replica_identity`): what the change stream
    /// names an old row by.
    ReplicaIdentity {
        to: crate::core::rql::replica_identity::Wanted,
    },
    /// `RECOMPRESS`: every row rewritten under the table's compression as it
    /// stands now, with dictionaries trained from the values the table holds
    /// (`core::compression::train`).
    Recompress,
    /// `SET (json_storage = inline)`: the JSON columns that
    /// `--json-shadow-tables` keeps in tables of their own are stored in the
    /// table's rows again.
    InlineJson,
    /// Accepted and not acted on, with the reason.
    ///
    /// PostgreSQL storage tuning — `SET COMPRESSION`, `SET (autovacuum_…)` —
    /// describes machinery this engine does not have.
    /// Failing them would stop a migration over a statement whose whole effect
    /// is advisory, and a real schema is full of them: 12 sites in the
    /// application this compatibility work is modelled on.
    NoOp {
        reason: &'static str,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct AlterTable {
    pub table_name: String,
    pub action: AlterAction,
}

/// Strips quoting and any schema qualification from a relation or column name.
pub(crate) fn bare_name(raw: &str) -> String {
    crate::core::sql_scan::bare_name(raw.trim().trim_end_matches(&[',', ';'][..]))
}

/// `ALTER INDEX [IF EXISTS] name RENAME TO new`: the index, whether `IF
/// EXISTS` was written, and its new name. `None` for any other statement;
/// `Err` for an `ALTER INDEX … RENAME` that names nothing.
pub fn parse_alter_index_rename(sql: &str) -> Option<Result<(String, bool, String), String>> {
    if !crate::core::sql_scan::starts_with_keyword(sql.trim_start(), "ALTER") {
        return None;
    }
    let words: Vec<&str> = sql.trim().trim_end_matches(';').split_whitespace().collect();
    let is = |at: usize, word: &str| words.get(at).is_some_and(|w| w.eq_ignore_ascii_case(word));
    if !(is(0, "ALTER") && is(1, "INDEX")) {
        return None;
    }
    let (if_exists, at) = if is(2, "IF") && is(3, "EXISTS") { (true, 4) } else { (false, 2) };
    if !(is(at + 1, "RENAME") && is(at + 2, "TO")) {
        return None;
    }
    let (Some(from), Some(to), None) = (words.get(at), words.get(at + 3), words.get(at + 4)) else {
        return Some(Err("ALTER INDEX … RENAME TO needs the index and its new name".to_string()));
    };
    Some(Ok((bare_name(from), if_exists, bare_name(to))))
}

/// Parses `ALTER TABLE …`.
/// The next whitespace-delimited token at or after `from`, with the offset
/// just past it. Offsets are kept because the action list has to be split on
/// the original text: joining whitespace-separated tokens back together loses
/// where one action ends and the next begins.
fn token_at(s: &str, from: usize) -> Option<(&str, usize)> {
    let start = s[from..].find(|c: char| !c.is_whitespace())? + from;
    let end = s[start..]
        .find(char::is_whitespace)
        .map(|i| i + start)
        .unwrap_or(s.len());
    Some((&s[start..end], end))
}

/// The words of `text` between its white space, a quoted run whole: cut at
/// the spaces in it and joined again, `USING 'a  b'` gave every row `a b`.
pub(crate) fn words_of(text: &str) -> Vec<&str> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut from = None;
    let mut i = 0;
    while let Some(c) = text.get(i..).and_then(|rest| rest.chars().next()) {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            from.get_or_insert(i);
            i = end.max(i + 1);
            continue;
        }
        if c.is_whitespace() {
            if let Some(from) = from.take() {
                out.push(&text[from..i]);
            }
        } else {
            from.get_or_insert(i);
        }
        i += c.len_utf8();
    }
    if let Some(from) = from {
        out.push(&text[from..]);
    }
    out
}

/// Parses an `ALTER TABLE` into one `AlterTable` per action.
///
/// PostgreSQL allows a comma-separated action list in a single statement, and
/// sea-orm emits one: a single `alter_table` carrying two `add_foreign_key`
/// calls becomes `ALTER TABLE t ADD CONSTRAINT …, ADD CONSTRAINT …`. Reading
/// only the first action would apply half the statement and report success,
/// so a list that cannot be fully accounted for is refused instead — the same
/// rule the `VALUES` clause follows.
///
/// The split is on top-level commas only: a comma inside `REFERENCES t (a, b)`
/// or inside a quoted identifier or default expression is data, not a
/// separator, which is why `split_definitions` does the work rather than
/// `split(',')`.
impl AlterAction {
    /// The clause as a ledger policy is asked about it
    /// (`ledger_hooks::WriteKind::Alter`). An `ADD COLUMN` says whether the
    /// column is nullable with no default, the only kind that leaves every
    /// existing row's digest as it was.
    pub fn ledger_label(&self) -> &'static str {
        match self {
            AlterAction::AddColumn { nullable: true, default: None, generated: None, .. } => "ADD COLUMN NULL",
            AlterAction::AddColumn { .. } => "ADD COLUMN",
            AlterAction::DropColumn { .. } => "DROP COLUMN",
            AlterAction::RenameColumn { .. } => "RENAME COLUMN",
            AlterAction::ConstraintClause { .. } => "CONSTRAINT",
            AlterAction::RenameTable { .. } => "RENAME",
            // Which sequence numbers it, and nothing in a row.
            AlterAction::AlterColumn { detail, .. }
                if ["SET GENERATED", "DROP IDENTITY"]
                    .iter()
                    .any(|w| detail.trim_start().get(..w.len()).is_some_and(|d| d.eq_ignore_ascii_case(w))) =>
            {
                "ALTER COLUMN IDENTITY"
            }
            AlterAction::AlterColumn { .. } => "ALTER COLUMN",
            AlterAction::SetDefault { .. } => "SET DEFAULT",
            AlterAction::ValidateConstraint { .. } => "VALIDATE CONSTRAINT",
            AlterAction::RenameConstraint { .. } => "RENAME CONSTRAINT",
            AlterAction::RenameIndex { .. } => "RENAME INDEX",
            AlterAction::SetRowCompression { .. } => "SET COMPRESSION",
            AlterAction::SetAccessMethod { .. } => "SET ACCESS METHOD",
            AlterAction::ReplicaIdentity { .. } => "REPLICA IDENTITY",
            AlterAction::Recompress => "RECOMPRESS",
            AlterAction::InlineJson => "SET JSON STORAGE",
            AlterAction::NoOp { .. } => "NO-OP",
        }
    }

    /// Whether it makes a column-only table one that keeps its rows in its
    /// row files.
    pub fn leaves_column_only(&self) -> bool {
        matches!(self, AlterAction::SetAccessMethod { kind } if !kind.is_column_only())
    }

    /// The clause as a column-only table is asked about it
    /// (`columnar::admit`). Not [`Self::ledger_label`]: such a table takes
    /// what changes its schema alone, and a ledger table does not. `fields`
    /// are the table's.
    pub fn column_only_label(&self, fields: &[crate::core::row::schema::SchemaField]) -> &'static str {
        match self {
            // Nothing is done for a column that is there, whatever it is
            // written with.
            AlterAction::AddColumn { name, if_not_exists: true, .. }
                if fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name)) =>
            {
                "NO-OP"
            }
            AlterAction::AlterColumn { detail, .. } => {
                let upper = detail.to_ascii_uppercase();
                let words: Vec<&str> = upper.split_whitespace().collect();
                match words.as_slice() {
                    // Which sequence numbers it, and nothing in a row.
                    ["SET" | "ADD", "GENERATED", ..] | ["DROP", "IDENTITY", ..] => "ALTER COLUMN IDENTITY",
                    // How it is planned for and stored, which is not asked
                    // about here.
                    ["SET", "STATISTICS" | "STORAGE" | "COMPRESSION", ..] => "ALTER COLUMN SETTING",
                    ["SET" | "RESET", options, ..] if options.starts_with('(') => "ALTER COLUMN SETTING",
                    ["SET", "NOT", "NULL"] => "SET NOT NULL",
                    ["DROP", "NOT", "NULL"] => "DROP NOT NULL",
                    ["DROP", "EXPRESSION", ..] => "DROP EXPRESSION",
                    ["SET", "EXPRESSION", ..] => "SET EXPRESSION",
                    ["TYPE", ..] => "ALTER COLUMN TYPE",
                    _ => "ALTER COLUMN",
                }
            }
            // Its documents are in its row groups already.
            AlterAction::InlineJson => "NO-OP",
            AlterAction::ConstraintClause { drop: true, .. } => "DROP CONSTRAINT",
            // What a `CREATE UNIQUE INDEX` is run as.
            AlterAction::ConstraintClause { drop: false, description }
                if crate::core::rql::join::find_keyword(description, crate::core::rql::unique_key::AS_INDEX, 0).is_some() =>
            {
                "UNIQUE INDEX"
            }
            AlterAction::ConstraintClause { drop: false, description }
                if crate::core::rql::unique_key::split_constraint_name(description)
                    .is_ok_and(|(_, rest)| crate::core::sql_scan::starts_with_keyword(rest.trim_start(), "CHECK")) =>
            {
                "ADD CHECK"
            }
            AlterAction::ConstraintClause { drop: false, description }
                if crate::core::rql::unique_key::split_constraint_name(description)
                    .is_ok_and(|(_, rest)| crate::core::sql_scan::starts_with_keyword(rest.trim_start(), "FOREIGN")) =>
            {
                "ADD FOREIGN KEY"
            }
            // Checked against the rows where they are, and kept in the schema.
            AlterAction::ConstraintClause { drop: false, description }
                if matches!(
                    crate::core::rql::unique_key::parse_clause(
                        &crate::core::rql::unique_key::strip_if_not_exists(description).0,
                        ""
                    ),
                    Ok(Some(_))
                ) || crate::core::rql::exclusion::is_clause(&crate::core::rql::unique_key::strip_if_not_exists(description).0) =>
            {
                "ADD KEY"
            }
            _ => self.ledger_label(),
        }
    }
}

/// Whether the storage options `inner` are `json_storage = inline`; an error
/// for another value, for `RESET`, and beside other options, which are acted
/// on by themselves.
fn asks_inline_json(inner: &str, set: bool) -> Result<bool, String> {
    const NAME: &str = "json_storage";
    if !crate::core::sql_scan::contains_ignore_ascii_case(inner, NAME.as_bytes()) {
        return Ok(false);
    }
    let options = crate::core::rql::lexer_ct::split_definitions(inner);
    let mut value = None;
    for option in &options {
        let (key, given) = match option.split_once('=') {
            Some((key, given)) => (key, given.trim()),
            None => (option.as_str(), ""),
        };
        if key.trim().trim_matches('"').eq_ignore_ascii_case(NAME) {
            value = Some(given.trim_matches('\''));
        }
    }
    let Some(value) = value else { return Ok(false) };
    if !set {
        return Err(format!("0A000: RESET ({NAME}) is not supported: a table's documents are not taken apart again"));
    }
    if !value.eq_ignore_ascii_case("inline") {
        return Err(format!("22023: invalid value for parameter \"{NAME}\": \"{value}\" (the one value is inline)"));
    }
    if options.len() > 1 {
        return Err(format!("0A000: {NAME} beside other options is not supported: write them in a SET (…) of their own"));
    }
    Ok(true)
}

pub fn parse_alter_table_actions(sql: &str) -> Result<Vec<AlterTable>, String> {
    Ok(parse_alter_table_actions_tagged(sql)?.into_iter().map(|(action, _)| action).collect())
}

/// [`parse_alter_table_actions`], with each action marked `true` when it is a
/// constraint written on the `ADD COLUMN` before it. Those belong to the
/// column's definition: when `ADD COLUMN IF NOT EXISTS` finds the column
/// already there, PostgreSQL adds neither, and neither may run here.
pub fn parse_alter_table_actions_tagged(sql: &str) -> Result<Vec<(AlterTable, bool)>, String> {
    let trimmed = sql.trim().trim_end_matches(';');
    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("ALTER TABLE") {
        return Err("not an ALTER TABLE statement".to_string());
    }

    // Walk `ALTER TABLE [IF EXISTS] [ONLY] name`, keeping the offset, so the
    // remainder is the action list as written.
    let no_relation = || "ALTER TABLE names no relation".to_string();
    let (_, pos) = token_at(trimmed, 0).ok_or_else(no_relation)?;
    let (_, pos) = token_at(trimmed, pos).ok_or_else(no_relation)?;
    let (mut table_token, mut pos) = token_at(trimmed, pos).ok_or_else(no_relation)?;
    if table_token.eq_ignore_ascii_case("IF") {
        let (_, after_exists) = token_at(trimmed, pos).ok_or_else(no_relation)?;
        let (name, after_name) = token_at(trimmed, after_exists).ok_or_else(no_relation)?;
        table_token = name;
        pos = after_name;
    }
    if table_token.eq_ignore_ascii_case("ONLY") {
        let (name, after_name) = token_at(trimmed, pos).ok_or_else(no_relation)?;
        table_token = name;
        pos = after_name;
    }

    let rest = &trimmed[pos..];
    // `split_definitions` drops a trailing empty segment, so a dangling comma
    // would otherwise pass as a well-formed list one action shorter.
    if rest.trim_end().ends_with(',') {
        return Err(
            "the ALTER TABLE action list could not be fully parsed (trailing comma); \
             refusing rather than applying the actions that were understood"
                .to_string(),
        );
    }

    let segments = crate::core::rql::lexer_ct::split_definitions(rest);
    if segments.len() <= 1 {
        let action = parse_alter_table(sql)?;
        let inline = inline_constraints(&action, rest)?;
        return Ok(std::iter::once((action, false)).chain(inline.into_iter().map(|c| (c, true))).collect());
    }

    let mut actions = Vec::with_capacity(segments.len());
    for segment in &segments {
        let segment = segment.trim();
        if segment.is_empty() {
            return Err(
                "the ALTER TABLE action list could not be fully parsed (empty action); \
                 refusing rather than applying the actions that were understood"
                    .to_string(),
            );
        }
        let action = parse_alter_table(&format!("ALTER TABLE {} {}", table_token, segment))?;
        // A rename is a statement of its own: what follows it would look for
        // the table under the name it had.
        if matches!(
            action.action,
            AlterAction::RenameTable { .. }
                | AlterAction::RenameColumn { .. }
                | AlterAction::RenameConstraint { .. }
                | AlterAction::RenameIndex { .. }
        ) {
            let near = if actions.is_empty() { "," } else { segment.split_whitespace().next().unwrap_or("RENAME") };
            return Err(format!("42601: syntax error at or near \"{near}\""));
        }
        let inline = inline_constraints(&action, segment)?;
        actions.push((action, false));
        actions.extend(inline.into_iter().map(|c| (c, true)));
    }
    let actions = in_passes(actions);
    reads_what_it_changed(&actions)?;
    Ok(actions)
}

/// `actions` in the order PostgreSQL does them in: what is dropped, the
/// types, the added columns, their attributes, the constraints. `ADD CHECK (u
/// > 0), ALTER u TYPE int USING f(u)` asks the check of the new values. (A
/// column is not dropped before a type: a `USING` may read it.)
fn in_passes(actions: Vec<(AlterTable, bool)>) -> Vec<(AlterTable, bool)> {
    let pass = |action: &AlterAction| {
        let starts = |detail: &str, word: &str| crate::core::sql_scan::starts_with_keyword(detail.trim_start(), word);
        match action {
            AlterAction::ConstraintClause { drop: true, .. } | AlterAction::SetDefault { expression: None, .. } => 0,
            AlterAction::AlterColumn { detail, .. } if starts(detail, "DROP") => 0,
            AlterAction::AlterColumn { detail, .. } if starts(detail, "TYPE") => 1,
            AlterAction::DropColumn { .. } => 1,
            AlterAction::AddColumn { .. } => 2,
            AlterAction::AlterColumn { .. } | AlterAction::SetDefault { .. } => 3,
            AlterAction::ConstraintClause { drop: false, .. } => 4,
            _ => 5,
        }
    };
    // A column's own constraints stay behind it.
    let mut with_theirs: Vec<Vec<(AlterTable, bool)>> = Vec::with_capacity(actions.len());
    for one in actions {
        match with_theirs.last_mut() {
            Some(before) if one.1 => before.push(one),
            _ => with_theirs.push(vec![one]),
        }
    }
    with_theirs.sort_by_key(|one| pass(&one[0].0.action));
    with_theirs.into_iter().flatten().collect()
}

/// Refuses a `USING` that reads a column the same statement gave other values
/// before it: every `USING` reads the rows as they were before the statement
/// in PostgreSQL, and the actions run one after the other here.
fn reads_what_it_changed(actions: &[(AlterTable, bool)]) -> Result<(), String> {
    let mut changed: Vec<String> = Vec::new();
    for (plan, _) in actions {
        let AlterAction::AlterColumn { name, detail } = &plan.action else { continue };
        if !crate::core::sql_scan::starts_with_keyword(detail.trim_start(), "TYPE") {
            continue;
        }
        if changed.contains(name) {
            return Err(format!("0A000: cannot alter type of column \"{name}\" twice"));
        }
        if let Some(at) = crate::core::rql::join::find_keyword(detail, "USING", 0)
            && let Some(read) = crate::core::rql::check::columns_read(&detail[at + "USING".len()..], &changed).first()
        {
            return Err(format!(
                "0A000: a USING that reads column \"{read}\", whose type the same ALTER TABLE changes before it, is not supported: write it \
                 first, or as a statement of its own"
            ));
        }
        changed.push(name.clone());
    }
    Ok(())
}

/// The constraints written on an added column — `UNIQUE`, `PRIMARY KEY`,
/// `REFERENCES …`, `CHECK (…)` — as the constraint actions that follow it.
/// [`parse_alter_table`] reads only nullability from the words after the
/// type, so each was dropped: duplicates went in, and orphans, and values
/// the check forbids.
///
/// Unnamed unless `CONSTRAINT name` is written before one, so the
/// constraint path names it as it names every unnamed one, numbering on a
/// collision as PostgreSQL does. They belong to the column: under `IF NOT
/// EXISTS` the executor runs them only when the column is added
/// ([`parse_alter_table_actions_tagged`]), and if one fails it drops the
/// columns the statement added.
fn inline_constraints(action: &AlterTable, segment: &str) -> Result<Vec<AlterTable>, String> {
    let AlterAction::AddColumn { name, .. } = &action.action else {
        return Ok(Vec::new());
    };
    let table = &action.table_name;
    let quote = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let clause = |description: String| AlterTable {
        table_name: table.clone(),
        action: AlterAction::ConstraintClause { drop: false, description },
    };
    let named = |name: Option<String>| name.map(|n| format!("CONSTRAINT {} ", quote(&n))).unwrap_or_default();

    // `CONSTRAINT x` names the constraint whose keyword follows it. Read
    // from the words as written, before the CHECK clauses come out: taken
    // after, a check's name was left in front of whatever followed it.
    let mut names: Vec<(String, String)> = Vec::new();
    let raw: Vec<&str> = segment.split_whitespace().collect();
    for i in 0..raw.len().saturating_sub(2) {
        if raw[i].eq_ignore_ascii_case("CONSTRAINT") {
            let kind = raw[i + 2].to_ascii_uppercase();
            let kind = ["CHECK", "UNIQUE", "PRIMARY", "REFERENCES"].into_iter().find(|k| kind.starts_with(k));
            if let Some(kind) = kind {
                names.push((kind.to_string(), bare_name(raw[i + 1])));
            }
        }
    }
    let mut name_for = |kind: &str| {
        let at = names.iter().position(|(k, _)| k == kind)?;
        Some(names.remove(at).1)
    };

    // Every clause that carries an expression or a literal comes out first,
    // so a DEFAULT 'UNIQUE' or a CHECK naming the word is not read as a key.
    let (mut text, _) = crate::core::rql::generated::split_clause(segment);
    let mut checks = Vec::new();
    loop {
        let (rest, check) = crate::core::rql::check::split_clause(&text);
        text = rest;
        match check {
            Some(expression) => checks.push(expression),
            None => break,
        }
    }
    let (text, _) = crate::core::rql::column_default::split_clause(&text);
    let words: Vec<&str> = text.split_whitespace().collect();
    let Some(at) = words.iter().position(|w| bare_name(w).eq_ignore_ascii_case(name)) else {
        return Ok(Vec::new());
    };
    // The words after the column's name, without `CONSTRAINT x` (read above)
    // and without the target a REFERENCES names: `REFERENCES p (unique)` is a
    // column called unique.
    let mut after: Vec<&str> = Vec::new();
    let mut references: Option<usize> = None;
    let mut i = at + 1;
    while i < words.len() {
        let word = words[i];
        if word.eq_ignore_ascii_case("CONSTRAINT") {
            i += 2;
            continue;
        }
        if word.eq_ignore_ascii_case("REFERENCES") && references.is_none() {
            references = Some(i);
            // The table, then its column list: attached (`p(id)`) or apart.
            let parens = |w: &str| w.matches('(').count() as i32 - w.matches(')').count() as i32;
            i += 1;
            let mut depth = words.get(i).map_or(0, |w| parens(w));
            i += 1;
            if depth == 0 && words.get(i).is_some_and(|w| w.starts_with('(')) {
                depth = parens(words[i]);
                i += 1;
            }
            while i < words.len() && depth > 0 {
                depth += parens(words[i]);
                i += 1;
            }
            continue;
        }
        after.push(word);
        i += 1;
    }
    let upper: Vec<String> = after.iter().map(|w| w.to_ascii_uppercase()).collect();
    let has = |seq: &[&str]| upper.windows(seq.len()).any(|w| w.iter().map(String::as_str).eq(seq.iter().copied()));
    let nulls = if has(&["NULLS", "NOT", "DISTINCT"]) { " NULLS NOT DISTINCT" } else { "" };
    let when = crate::core::rql::unique_key::inline_deferral(&words[at + 1..])?.sql();

    let mut out = Vec::new();
    // A primary key is unique already; written both ways, it is the one key.
    if has(&["PRIMARY", "KEY"]) {
        out.push(clause(format!("{}PRIMARY KEY ({}){when}", named(name_for("PRIMARY")), quote(name))));
    } else if upper.iter().any(|w| w == "UNIQUE") {
        out.push(clause(format!("{}UNIQUE{nulls} ({}){when}", named(name_for("UNIQUE")), quote(name))));
    }
    if let Some(k) = references {
        // From `REFERENCES` to the end: the target, its columns, the
        // actions. The foreign key parser reads what it needs.
        out.push(clause(format!(
            "{}FOREIGN KEY ({}) {}",
            named(name_for("REFERENCES")),
            quote(name),
            words[k..].join(" ")
        )));
    }
    for expression in checks {
        out.push(clause(format!("{}CHECK ({})", named(name_for("CHECK")), expression)));
    }
    Ok(out)
}

/// PostgreSQL's refusal of what stands at `word`, or of the end there.
fn near(word: Option<&&str>) -> String {
    match word {
        Some(word) => format!("42601: syntax error at or near \"{word}\""),
        None => "42601: syntax error at end of input".to_string(),
    }
}

pub fn parse_alter_table(sql: &str) -> Result<AlterTable, String> {
    let sql = sql.trim().trim_end_matches(';');
    let upper = sql.to_ascii_uppercase();

    if !upper.starts_with("ALTER TABLE") {
        return Err("not an ALTER TABLE statement".to_string());
    }

    let mut tokens = words_of(sql).into_iter().skip(2).peekable();

    // `ALTER TABLE [IF EXISTS] [ONLY] name`
    let mut table_token = tokens.next().ok_or("ALTER TABLE names no relation")?;
    if table_token.eq_ignore_ascii_case("IF") {
        // IF EXISTS
        tokens.next();
        table_token = tokens.next().ok_or("ALTER TABLE names no relation")?;
    }
    if table_token.eq_ignore_ascii_case("ONLY") {
        table_token = tokens.next().ok_or("ALTER TABLE names no relation")?;
    }
    let table_name = bare_name(table_token);

    // The DEFAULT clause is removed before the action is read, so its
    // expression cannot be mistaken for a type or a constraint. A generation
    // expression goes first: it is a parenthesised group the DEFAULT and
    // constraint readers would both take pieces of, as in `CREATE TABLE`.
    let remainder: String = tokens.collect::<Vec<_>>().join(" ");
    let (remainder, generated) = if remainder.trim_start().to_ascii_uppercase().starts_with("ADD") {
        crate::core::rql::generated::split_clause(&remainder)
    } else {
        (remainder, None)
    };
    // `GENERATED … AS IDENTITY` on an added column would have to number the
    // rows already there; until it does, it is refused rather than read as
    // no clause (a plain nullable column, NULL in every row).
    if remainder.trim_start().to_ascii_uppercase().starts_with("ADD")
        && crate::core::rql::sequence::split_identity_clause(&remainder)?.1.is_some()
    {
        return Err("ALTER TABLE ... ADD COLUMN ... GENERATED AS IDENTITY is not supported yet; \
                    create the table with the identity column instead"
            .to_string());
    }
    // `SET COMPRESSION default` names a method, not a DEFAULT clause: split
    // off, `default` left a bare `SET COMPRESSION`.
    let sets_compression = remainder
        .to_ascii_uppercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .windows(2)
        .any(|w| w == ["SET", "COMPRESSION"]);
    // `ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY` (pg_dump's
    // identity columns): `BY DEFAULT` is the identity's kind, not a DEFAULT
    // clause. Split off, the column's default became the text `AS identity
    // …`, every insert stored 0, and no sequence existed.
    let identity_kind = remainder
        .to_ascii_uppercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .windows(3)
        .any(|w| w == ["GENERATED", "BY", "DEFAULT"]);
    let (remainder, default) = if sets_compression || identity_kind {
        (remainder, None)
    } else {
        crate::core::rql::column_default::split_clause(&remainder)
    };
    let rest: Vec<&str> = words_of(&remainder);
    if rest.is_empty() {
        return Err("ALTER TABLE has no action".to_string());
    }
    let rest_upper: Vec<String> = rest.iter().map(|t| t.to_ascii_uppercase()).collect();

    let action = match rest_upper[0].as_str() {
        "ADD" => {
            let mut i = 1usize;
            let column_word = rest_upper.get(i).map(String::as_str) == Some("COLUMN");
            if column_word {
                i += 1;
            }

            // `ADD CONSTRAINT …`, `ADD FOREIGN KEY …`, `ADD PRIMARY KEY …`,
            // `ADD UNIQUE …` all declare constraints rather than columns.
            // So does `ADD IF NOT EXISTS CONSTRAINT c …`, the word order some
            // tools write (`unique_key::strip_if_not_exists` takes it out in
            // either place): read as a column, it was a column called
            // CONSTRAINT of the type its name spelled ("column type 'C' is
            // not supported yet").
            // (`UNIQUE(v)` is one word here.)
            let constraint_word = |at: usize| {
                matches!(
                    rest_upper.get(at).and_then(|word| word.split('(').next()),
                    Some("CONSTRAINT") | Some("FOREIGN") | Some("PRIMARY") | Some("UNIQUE") | Some("CHECK") | Some("EXCLUDE")
                )
            };
            let if_not_exists_first = !column_word
                && rest_upper.get(i).map(String::as_str) == Some("IF")
                && rest_upper.get(i + 1).map(String::as_str) == Some("NOT")
                && rest_upper.get(i + 2).map(String::as_str) == Some("EXISTS")
                && constraint_word(i + 3);
            let not_null = !column_word
                && rest_upper.get(i).map(String::as_str) == Some("NOT")
                && rest_upper.get(i + 1).map(String::as_str) == Some("NULL");
            if constraint_word(i) || if_not_exists_first || not_null {
                let mut description = rest[i..].join(" ");
                if let Some(open) = rest[i].find('(') {
                    description.insert(open, ' ');
                }
                // `[CONSTRAINT c] NOT NULL a` is the column's own.
                if let Some(name) = crate::core::rql::unique_key::not_null_clause(&description)? {
                    return Ok(AlterTable { table_name, action: AlterAction::AlterColumn { name, detail: "SET NOT NULL".to_string() } });
                }
                return Ok(AlterTable { table_name, action: AlterAction::ConstraintClause { drop: false, description } });
            }

            let mut if_not_exists = false;
            if rest_upper.get(i).map(String::as_str) == Some("IF")
                && rest_upper.get(i + 1).map(String::as_str) == Some("NOT")
                && rest_upper.get(i + 2).map(String::as_str) == Some("EXISTS")
            {
                if_not_exists = true;
                i += 3;
            }

            let name = bare_name(rest.get(i).ok_or_else(|| near(None))?);
            i += 1;

            let type_tokens: Vec<&str> = rest[i..].to_vec();
            // A shredded JSON column is a `UUID` on this side of the mapping;
            // the shadow table is registered by the executor, as it is for
            // CREATE. Shredded only when `json_shadow_tables` is on, exactly
            // as at CREATE (`lexer_ct`): otherwise `jsonb` is a stored
            // document (`DbType::JSONB`) and `json` its text as written
            // (`DbType::JSONTEXT`), both from `parse_column_type`.
            //
            // `jsonb` used to be shredded here whatever the knob said, so a
            // migration's `ADD COLUMN x JSONB` made a different column from
            // `CREATE TABLE … (x JSONB)`: refused outright on a partitioned
            // table, refused an array `DEFAULT '[]'`, and grew a shadow column
            // per document key. A column's kind is read from its schema (a
            // `json_columns` entry or not), so columns added the old way keep
            // reading as they were.
            // (Nor in a table whose rows go into row groups:
            // `json_map::shreds_new_columns`.)
            let json = crate::core::rql::json_map::shreds_new_columns()
                && type_tokens
                    .first()
                    .map(|t| {
                        let head = t.split('(').next().unwrap_or(t).to_ascii_uppercase();
                        head == "JSONB" || head == "JSON"
                    })
                    .unwrap_or(false);
            // The type as written, its array suffix and a modifier however
            // it is spaced included, and refused when what follows it is no
            // constraint, as at CREATE (`lexer_ct::column_type_span`).
            let (phrase, written, used) =
                crate::core::rql::lexer_ct::column_type_span(&type_tokens)?.ok_or("ADD COLUMN names no type")?;
            // A SERIAL added here got no sequence: every row, old and new,
            // read NULL in a column PostgreSQL makes NOT NULL and numbers.
            if crate::core::rql::sequence::serial_type(&phrase).is_some() {
                return Err(format!(
                    "ALTER TABLE ... ADD COLUMN ... {} is not supported yet; create the table with the serial column \
                     instead",
                    phrase.split_whitespace().next().unwrap_or("SERIAL").to_ascii_uppercase()
                ));
            }
            let db_type = if json {
                DbType::UUID
            } else {
                parse_column_type(&phrase.split_whitespace().collect::<Vec<_>>())?.0
            };
            // Without its CHECKs: `CHECK (c IS NOT NULL OR …)` made it NOT NULL.
            let mut constraints = rest_upper[i + used..].join(" ");
            while let (left, Some(_)) = crate::core::rql::check::split_clause(&constraints) {
                constraints = left;
            }
            let nullable =
                !(constraints.contains("NOT NULL") || constraints.contains("PRIMARY KEY"));
            let compression = match crate::core::compression::clause_in(&rest[i + used..]) {
                Some(Err(reason)) => return Err(reason),
                Some(Ok(level)) => level,
                None => None,
            };
            if compression.is_some() && db_type.physical() != DbType::STRING {
                return Err(format!(
                    "column data type {} does not support compression",
                    phrase.to_ascii_lowercase()
                ));
            }
            let declared = written;
            if let Some(reason) = crate::core::rql::type_modifier::array_element_refusal(&declared) {
                return Err(reason);
            }
            let text_typmod = match crate::core::rql::type_modifier::parse_text_typmod(&declared)
                .or_else(|| crate::core::rql::type_modifier::parse_time_precision(&declared))
                .or_else(|| crate::core::rql::type_modifier::parse_bit_typmod(&declared))
                .or_else(|| crate::core::rql::type_modifier::parse_catalogue_type(&declared).map(Ok))
                .or_else(|| crate::core::rql::type_modifier::parse_array_element(&declared).map(Ok))
            {
                Some(Ok(t)) if !json => Some(t),
                Some(Err(reason)) => return Err(reason),
                _ => None,
            };
            let modifier = match crate::core::rql::type_modifier::parse_numeric_modifier(&declared) {
                Some(Ok(pair)) => Some(pair),
                Some(Err(reason)) => return Err(reason),
                None => None,
            };
            if let Some(expression) = generated.as_deref() {
                if expression.len() > crate::core::rql::generated::MAX_EXPRESSION_LEN {
                    return Err(format!(
                        "a generation expression may be at most {} characters",
                        crate::core::rql::generated::MAX_EXPRESSION_LEN
                    ));
                }
            }

            AlterAction::AddColumn {
                name,
                db_type,
                nullable,
                if_not_exists,
                default,
                json,
                modifier,
                generated,
                compression,
                text_typmod,
            }
        }
        "DROP" => {
            let mut i = 1usize;
            if rest_upper.get(i).map(String::as_str) == Some("COLUMN") {
                i += 1;
            }
            if matches!(rest_upper.get(i).map(String::as_str), Some("CONSTRAINT")) {
                return Ok(AlterTable {
                    table_name,
                    action: AlterAction::ConstraintClause {
                        drop: true,
                        description: rest[i..].join(" "),
                    },
                });
            }

            let mut if_exists = false;
            if rest_upper.get(i).map(String::as_str) == Some("IF")
                && rest_upper.get(i + 1).map(String::as_str) == Some("EXISTS")
            {
                if_exists = true;
                i += 2;
            }

            let name = bare_name(rest.get(i).ok_or("DROP COLUMN names no column")?);
            let cascade = rest_upper.get(i + 1).map(String::as_str) == Some("CASCADE");
            AlterAction::DropColumn { name, if_exists, cascade }
        }
        "RENAME" => {
            let mut i = 1usize;
            // `RENAME TO x` renames the table; `RENAME [COLUMN] a TO b` renames
            // a column. The keyword right after RENAME is what tells them apart.
            if rest_upper.get(i).map(String::as_str) == Some("TO") {
                let to = bare_name(rest.get(i + 1).ok_or("RENAME TO has no new name")?);
                return Ok(AlterTable {
                    table_name,
                    action: AlterAction::RenameTable { to },
                });
            }
            // `RENAME CONSTRAINT a TO b`, `RENAME INDEX a TO b`: read as a
            // column, it was a column called CONSTRAINT ("RENAME COLUMN must
            // be followed by TO").
            if let Some(kind @ ("CONSTRAINT" | "INDEX" | "KEY")) = rest_upper.get(i).map(String::as_str)
                && rest_upper.get(i + 2).map(String::as_str) == Some("TO")
            {
                let from = crate::core::rql::unique_key::stored_name(&bare_name(&rest[i + 1]));
                let to = crate::core::rql::unique_key::stored_name(&bare_name(
                    rest.get(i + 3).ok_or_else(|| format!("RENAME {kind} has no new name"))?,
                ));
                if from.is_empty() || to.is_empty() {
                    return Err(format!("RENAME {kind} needs two names"));
                }
                return Ok(AlterTable {
                    table_name,
                    action: if kind == "CONSTRAINT" {
                        AlterAction::RenameConstraint { from, to }
                    } else {
                        AlterAction::RenameIndex { from, to }
                    },
                });
            }
            if rest_upper.get(i).map(String::as_str) == Some("COLUMN") {
                i += 1;
            }
            let from = bare_name(rest.get(i).ok_or("RENAME names no column")?);
            if rest_upper.get(i + 1).map(String::as_str) != Some("TO") {
                return Err("RENAME COLUMN must be followed by TO".to_string());
            }
            let to = bare_name(rest.get(i + 2).ok_or("RENAME has no new name")?);
            AlterAction::RenameColumn { from, to }
        }
        "ALTER" => {
            let mut i = 1usize;
            if rest_upper.get(i).map(String::as_str) == Some("COLUMN") {
                i += 1;
            }
            let name = bare_name(rest.get(i).ok_or("ALTER COLUMN names no column")?);
            let detail = rest[i + 1..].join(" ");
            let detail_upper = detail.to_ascii_uppercase();

            // `SET DEFAULT` arrives with the clause already split off, leaving
            // a bare `SET`; `DROP DEFAULT` keeps its keyword. Only that `SET`:
            // `SET NOT NULL` starts with it too, and matched here it became
            // `DROP DEFAULT`, so the statement dropped the column's default
            // and enforced nothing, reporting success.
            if default.is_some() || detail_upper.trim() == "SET" || detail_upper.starts_with("SET DEFAULT") {
                return Ok(AlterTable {
                    table_name,
                    action: AlterAction::SetDefault {
                        name,
                        expression: default,
                    },
                });
            }
            if detail_upper.starts_with("DROP DEFAULT") {
                return Ok(AlterTable {
                    table_name,
                    action: AlterAction::SetDefault {
                        name,
                        expression: None,
                    },
                });
            }

            // PostgreSQL's long form of `TYPE`. It used to match the bare
            // `SET` above and drop the column's default instead.
            let detail = if detail_upper.starts_with("SET DATA TYPE") {
                format!("TYPE{}", &detail["SET DATA TYPE".len()..])
            } else {
                detail
            };
            // Any other word was taken for a change that asks for nothing.
            let words: Vec<&str> = detail.split_whitespace().collect();
            let known = |i: usize, of: &[&str]| words.get(i).is_some_and(|w| w.starts_with('(') || of.iter().any(|k| w.eq_ignore_ascii_case(k)));
            if !known(0, &["TYPE", "ADD", "DROP", "SET", "RESET", "RESTART"]) || words[0].starts_with('(') {
                return Err(near(words.first()));
            }
            const SET: [&str; 19] = [
                "NOT", "DATA", "DEFAULT", "EXPRESSION", "STATISTICS", "STORAGE", "COMPRESSION", "GENERATED", "INCREMENT", "START", "MINVALUE", "MAXVALUE",
                "NO", "CACHE", "CYCLE", "RESTART", "SEQUENCE", "AS", "OWNED",
            ];
            if words[0].eq_ignore_ascii_case("SET") && !known(1, &SET) && !words.get(1).is_some_and(|w| w.to_ascii_uppercase().ends_with("LOGGED")) {
                return Err(near(words.get(1)));
            }
            AlterAction::AlterColumn { name, detail }
        }
        // Storage tuning and constraint validation: accepted, not acted on.
        // `SET` here is the *table-level* form — `ALTER COLUMN … SET DEFAULT`
        // was matched earlier and still does what it says.
        // `SET (…)` / `RESET (…)`: `row_compression` is acted on, the
        // other storage options accepted and ignored.
        "SET" | "RESET" if rest.get(1).is_some_and(|t| t.starts_with('(')) => {
            let group = rest[1..].join(" ");
            let inner = group.trim().trim_end_matches(';').trim();
            let inner = inner.strip_prefix('(').and_then(|g| g.strip_suffix(')')).ok_or_else(|| {
                format!("syntax error at or near \"{}\": a storage option list is parenthesised", rest[1])
            })?;
            if asks_inline_json(inner, rest_upper[0] == "SET")? {
                return Ok(AlterTable { table_name, action: AlterAction::InlineJson });
            }
            match crate::core::compression::row_compression_option(inner)? {
                Some(level) if rest_upper[0] == "SET" => AlterAction::SetRowCompression { level },
                Some(_) => AlterAction::SetRowCompression { level: None },
                None => AlterAction::NoOp {
                    reason: "table storage options: RasterizedDB manages its own storage",
                },
            }
        }
        "SET" if rest_upper.get(1).map(String::as_str) == Some("ACCESS")
            && rest_upper.get(2).map(String::as_str) == Some("METHOD") =>
        {
            let [method] = &rest[3..] else {
                return Err("42601: syntax error: SET ACCESS METHOD takes one access method name".to_string());
            };
            let kind = if method.eq_ignore_ascii_case("DEFAULT") {
                crate::core::row::schema::SpecialTable::None
            } else if let Some(quoted) = method.strip_prefix('"').and_then(|m| m.strip_suffix('"')) {
                crate::core::rql::lexer_ct::access_method_named(quoted)?
            } else {
                crate::core::rql::lexer_ct::access_method_named(&method.to_ascii_lowercase())?
            };
            AlterAction::SetAccessMethod { kind }
        }
        "SET" if !matches!(rest_upper.get(1).map(String::as_str), Some("LOGGED" | "UNLOGGED" | "SCHEMA" | "TABLESPACE" | "WITHOUT")) => {
            return Err(near(rest.get(1)));
        }
        "SET" => AlterAction::NoOp {
            reason: "table storage options: RasterizedDB manages its own storage",
        },
        "RESET" => AlterAction::NoOp {
            reason: "table storage options: RasterizedDB manages its own storage",
        },
        "RECOMPRESS" if rest.len() == 1 => AlterAction::Recompress,
        "VALIDATE" if rest_upper.get(1).map(String::as_str) == Some("CONSTRAINT") => {
            // The name read as every constraint name is (bare or quoted, cut
            // to its stored form).
            match crate::core::rql::unique_key::split_constraint_name(&rest[1..].join(" "))? {
                (Some(name), _) => AlterAction::ValidateConstraint { name },
                (None, _) => return Err("VALIDATE CONSTRAINT names no constraint".to_string()),
            }
        }
        "INHERIT" => return Err("0A000: ALTER TABLE ... INHERIT is not supported: RasterizedDB has no table inheritance".to_string()),
        "CLUSTER" | "OWNER" | "ENABLE" | "DISABLE" | "NO" => AlterAction::NoOp {
            reason: "PostgreSQL table machinery RasterizedDB does not have",
        },
        "REPLICA" if rest_upper.get(1).map(String::as_str) == Some("IDENTITY") => {
            let to = crate::core::rql::replica_identity::parse(&rest[2..]).map_err(|at| near(rest.get(2 + at)))?;
            AlterAction::ReplicaIdentity { to }
        }
        other @ ("OF" | "NOT" | "IN" | "ATTACH" | "DETACH" | "SPLIT" | "MERGE" | "FORCE" | "RECOMPRESS" | "EXPORT" | "IMPORT") => {
            return Err(format!("ALTER TABLE ... {} is not supported yet", other));
        }
        _ => return Err(near(rest.first())),
    };

    Ok(AlterTable { table_name, action })
}

/// Maps a SQL type phrase to a storage type, returning how many tokens it used.
pub fn parse_column_type(tokens: &[&str]) -> Result<(DbType, usize), String> {
    if tokens.is_empty() {
        return Err("column has no type".to_string());
    }

    let norm = |t: &str| {
        t.split(['(', '['])
            .next()
            .unwrap_or(t)
            .trim_matches(',')
            .to_ascii_uppercase()
    };

    // An array is written as brackets after the element type — `TEXT[]`,
    // `REAL[]`, `DOUBLE PRECISION[][]` — and the brackets may sit on any word
    // of a multi-word type name. One storage type serves every element type and
    // every dimension count, so all that is needed here is to notice them.
    let is_array = |count: usize| {
        tokens[..count.min(tokens.len())]
            .iter()
            .any(|t| t.contains('['))
    };

    // Multi-word type names, longest first.
    let two = if tokens.len() >= 2 {
        format!("{} {}", norm(tokens[0]), norm(tokens[1]))
    } else {
        String::new()
    };
    let four = if tokens.len() >= 4 {
        format!(
            "{} {} {} {}",
            norm(tokens[0]),
            norm(tokens[1]),
            norm(tokens[2]),
            norm(tokens[3])
        )
    } else {
        String::new()
    };

    // `timestamp without time zone` is `timestamp`, `DbType::TIMESTAMP`: a
    // `DATETIME` whose literals keep their wall-clock time (see
    // `SchemaField::without_time_zone`). Both were `DATETIME`, so a zone in a
    // literal was applied to a column that has none: `'10:00+02'` stored 08:00.
    if four == "TIMESTAMP WITH TIME ZONE" || four == "TIMESTAMP WITHOUT TIME ZONE" {
        return Ok((
            if is_array(4) {
                DbType::ARRAY
            } else if four == "TIMESTAMP WITHOUT TIME ZONE" {
                DbType::TIMESTAMP
            } else {
                DbType::DATETIME
            },
            4,
        ));
    }
    // `TIME WITH TIME ZONE` is `timetz` and `TIME WITHOUT TIME ZONE` is `time`.
    // They were both reaching the one-word arm as `TIME`, so a column declared
    // with an offset lost it.
    if four == "TIME WITH TIME ZONE" {
        return Ok((
            if is_array(4) {
                DbType::ARRAY
            } else {
                DbType::TIMETZ
            },
            4,
        ));
    }
    if four == "TIME WITHOUT TIME ZONE" {
        return Ok((
            if is_array(4) {
                DbType::ARRAY
            } else {
                DbType::TIME
            },
            4,
        ));
    }
    if two == "DOUBLE PRECISION" {
        return Ok((
            if is_array(2) {
                DbType::ARRAY
            } else {
                DbType::F64
            },
            2,
        ));
    }
    if two == "CHARACTER VARYING" {
        return Ok((
            if is_array(2) {
                DbType::ARRAY
            } else {
                DbType::STRING
            },
            2,
        ));
    }
    if two == "BIT VARYING" {
        return Ok((
            if is_array(2) {
                DbType::ARRAY
            } else {
                DbType::VARBIT
            },
            2,
        ));
    }

    let one = norm(tokens[0]);

    let db_type = match one.as_str() {
        // Postgres spellings first, then the engine's own aliases. Unsigned
        // types and the explicit bit widths are not Postgres-native; they are
        // kept because the engine has always accepted them.
        "BIGINT" | "INT8" | "INT64" | "BIGSERIAL" | "SERIAL8" => DbType::I64,
        // An object id, PostgreSQL's unsigned 32-bit integer: held in a
        // bigint, which every value fits. Liquibase maps a BLOB to it on
        // PostgreSQL (Keycloak's CLUSTER_EVENT.EVENT_DATA).
        "OID" => DbType::I64,
        // The oid of a named object (`rql::reg_columns`).
        "REGCLASS" | "REGTYPE" | "REGPROC" | "REGPROCEDURE" | "REGROLE" | "REGNAMESPACE" if !tokens[0].contains(['[', '(']) => DbType::I64,
        "REGCLASS" | "REGTYPE" | "REGPROC" | "REGPROCEDURE" | "REGROLE" | "REGNAMESPACE" => {
            return Err(format!("a column of {}[] is not supported: a column of text[] holds the names, one of oid[] the oids", one.to_ascii_lowercase()));
        }
        "REGOPER" | "REGOPERATOR" | "REGCOLLATION" | "REGCONFIG" | "REGDICTIONARY" => {
            return Err(format!("a column of {} is not supported: a text column holds the name", one.to_ascii_lowercase()));
        }
        "INT" | "INTEGER" | "INT4" | "INT32" | "SERIAL" | "SERIAL4" => DbType::I32,
        "SMALLINT" | "INT2" | "INT16" | "SMALLSERIAL" | "SERIAL2" => DbType::I16,
        "TINYINT" | "INT1" | "INT8S" => DbType::I8,

        "UBIGINT" | "UINT64" | "UINT8" => DbType::U64,
        "UINT" | "UINT32" | "UINT4" => DbType::U32,
        "USMALLINT" | "UINT16" | "UINT2" => DbType::U16,
        "UTINYINT" | "UINT1" => DbType::U8,
        // 128-bit integers. `SHOW CREATE TABLE` already wrote these names for
        // such a column, but nothing parsed them back.
        "HUGEINT" | "INT128" => DbType::I128,
        "UHUGEINT" | "UINT128" => DbType::U128,

        "REAL" | "FLOAT4" => DbType::F32,
        // Postgres treats a bare FLOAT as double precision.
        "FLOAT8" | "FLOAT" | "DOUBLE" => DbType::F64,
        "TEXT" | "VARCHAR" | "STRING" | "NAME" | "CITEXT" => DbType::STRING,
        // `search_text`, as `search::sql::rewrite_ddl` writes it.
        "RDB_SEARCH_E" | "RDB_SEARCH_EB" | "RDB_SEARCH_EI" | "RDB_SEARCH_S" | "RDB_SEARCH_SB" | "RDB_SEARCH_SI" => DbType::STRING,
        // `character(n)` — `char`, `char(1)` and `nchar` included — is text
        // held to its length (`type_modifier::TextTypmod`), stored without
        // its trailing spaces. `CHAR(n)` once mapped to the engine's `CHAR`,
        // a single codepoint: `'ABCDE'` in a `CHAR(5)` came back as
        // `'ABCD'`, and `'x '` in a bare `CHAR` was stored as the codepoint
        // its two bytes spell (`⁸`). Columns created that way keep it.
        "CHARACTER" | "BPCHAR" | "CHAR" | "NCHAR" => DbType::STRING,
        // One byte, the type of the catalogues' flags.
        "\"CHAR\"" => DbType::STRING,
        "NUMERIC" | "DECIMAL" | "MONEY" => DbType::DECIMAL,
        "BOOL" | "BOOLEAN" => DbType::BOOL,
        "UUID" => DbType::UUID,
        "INET" => DbType::INET,
        "CIDR" => DbType::CIDR,
        // `DATE`, `TIME` and `TIMETZ` were all `DATETIME`, so each advertised
        // `timestamptz` on the wire and a client asking to decode a date or a
        // time of day refused the column. They are their own types now, stored
        // in the layout Postgres sends them in.
        // `TIMESTAMP` alone is PostgreSQL's `timestamp without time zone`.
        // `DATETIME` is this engine's own word and keeps meaning what it
        // always did, `timestamptz`.
        "TIMESTAMP" => DbType::TIMESTAMP,
        "TIMESTAMPTZ" | "DATETIME" => DbType::DATETIME,
        "DATE" => DbType::DATE,
        "TIME" => DbType::TIME,
        "TIMETZ" => DbType::TIMETZ,
        "INTERVAL" => DbType::INTERVAL,
        "MACADDR" => DbType::MACADDR,
        "MACADDR8" => DbType::MACADDR8,
        // Quoted, as `format_type` writes a `bit` with no length.
        "BIT" | "\"BIT\"" => DbType::BIT,
        "VARBIT" => DbType::VARBIT,
        "POINT" => DbType::POINT,
        "LINE" => DbType::LINE,
        "LSEG" => DbType::LSEG,
        "BOX" => DbType::BOX,
        "PATH" => DbType::PATH,
        "VECTOR" => DbType::VECTOR,
        "HALFVEC" => DbType::HALFVEC,
        "SPARSEVEC" => DbType::SPARSEVEC,
        "TSVECTOR" => DbType::TSVECTOR,
        // (No client may write this name: a table's column is never one.)
        crate::core::rql::records::TYPE_NAME => DbType::RECORD,
        "POLYGON" => DbType::POLYGON,
        "CIRCLE" => DbType::CIRCLE,
        "INT4RANGE" => DbType::INT4RANGE,
        "INT8RANGE" => DbType::INT8RANGE,
        "NUMRANGE" => DbType::NUMRANGE,
        "TSRANGE" => DbType::TSRANGE,
        "TSTZRANGE" => DbType::TSTZRANGE,
        "DATERANGE" => DbType::DATERANGE,
        "BYTEA" => DbType::BYTEA,
        "ARRAY" => DbType::ARRAY,
        // A stored document. When `json_shadow_tables` is on, `CREATE TABLE`
        // and `ADD COLUMN` intercept the declaration before it reaches here and
        // build the shredded form instead, so this arm is the stored one.
        // `json` keeps its text as written (`DbType::JSONTEXT`); `jsonb` is a
        // stored document.
        "JSON" => DbType::JSONTEXT,
        "JSONB" => DbType::JSONB,
        other => return Err(format!("column type '{}' is not supported yet", other)),
    };

    // The brackets turn any of the above into an array of it.
    if is_array(1) && db_type != DbType::ARRAY {
        return Ok((DbType::ARRAY, 1));
    }

    Ok((db_type, 1))
}

/// The `n` of a `TYPE(n)` or `TYPE(n, m)` declaration.
///
/// Only the first number is read: the callers here want a width, and the two
/// numbers of a `NUMERIC(p, s)` are parsed by
/// [`crate::core::rql::type_modifier::parse_numeric_modifier`] instead.
pub fn declared_width(token: &str) -> Option<u32> {
    let open = token.find('(')?;
    let close = token[open..].find(')')? + open;
    token[open + 1..close]
        .split(',')
        .next()?
        .trim()
        .parse()
        .ok()
}

/// `DROP TABLE [IF EXISTS] a, b, … [CASCADE | RESTRICT]` as one `DROP
/// TABLE` per relation, each with the statement's `IF EXISTS` and trailing
/// option; `None` for a statement that is not a drop of several. Run in one
/// transaction (the simple protocol's implicit block), they drop all or none,
/// as PostgreSQL's one statement does.
pub fn expand_multi_drop(sql: &str) -> Option<Vec<String>> {
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    trimmed.get(..10).filter(|h| h.eq_ignore_ascii_case("DROP TABLE"))?;
    let mut rest = trimmed[10..].trim_start();
    if !trimmed[10..].starts_with(char::is_whitespace) {
        return None;
    }
    let mut prefix = String::from("DROP TABLE ");
    if rest.get(..9).is_some_and(|h| h.eq_ignore_ascii_case("IF EXISTS")) && rest[9..].starts_with(char::is_whitespace) {
        prefix.push_str("IF EXISTS ");
        rest = rest[9..].trim_start();
    }
    // A trailing `CASCADE` / `RESTRICT` applies to every relation.
    let mut suffix = "";
    for option in ["CASCADE", "RESTRICT"] {
        if rest.len() > option.len()
            && rest.as_bytes()[rest.len() - option.len()..].eq_ignore_ascii_case(option.as_bytes())
            && rest[..rest.len() - option.len()].ends_with(char::is_whitespace)
        {
            suffix = option;
            rest = rest[..rest.len() - option.len()].trim_end();
        }
    }
    let names: Vec<&str> = crate::core::sql_scan::split_top_level(rest, b',').into_iter().map(str::trim).collect();
    if names.len() < 2 || names.iter().any(|n| n.is_empty()) {
        return None;
    }
    Some(
        names
            .iter()
            .map(|name| if suffix.is_empty() { format!("{prefix}{name}") } else { format!("{prefix}{name} {suffix}") })
            .collect(),
    )
}

/// The relation a `DROP TABLE` names, or `None` when the statement is malformed.
pub fn parse_drop_table(sql: &str) -> Result<(String, bool), String> {
    drop_table_parts(sql).map(|(name, if_exists, _)| (name, if_exists))
}

/// Whether a `DROP TABLE` of one table ends in `FORCE`: the table goes though
/// it is not open (`Database::drop_unopened`).
pub(crate) fn drop_is_forced(sql: &str) -> bool {
    drop_table_parts(sql).is_ok_and(|(_, _, forced)| forced)
}

/// [`parse_drop_table`], and whether the statement ends in `FORCE`.
fn drop_table_parts(sql: &str) -> Result<(String, bool, bool), String> {
    let sql = sql.trim().trim_end_matches(';');
    let upper = sql.to_ascii_uppercase();
    if !upper.starts_with("DROP TABLE") {
        return Err("not a DROP TABLE statement".to_string());
    }

    let mut rest = sql["DROP TABLE".len()..].trim_start();
    let mut if_exists = false;
    let word_is = |text: &str, w: &str| {
        text.len() >= w.len()
            && text.as_bytes()[..w.len()].eq_ignore_ascii_case(w.as_bytes())
            && text.as_bytes().get(w.len()).is_none_or(|b| b.is_ascii_whitespace())
    };
    if word_is(rest, "IF") {
        rest = rest[2..].trim_start();
        if !word_is(rest, "EXISTS") {
            return Err(syntax_error_near(rest));
        }
        rest = rest[6..].trim_start();
        if_exists = true;
    }
    if rest.is_empty() {
        return Err("DROP TABLE names no relation".to_string());
    }

    // Several names are `expand_multi_drop`'s; a comma inside a quoted name
    // is the name's.
    if crate::core::sql_scan::split_top_level(sql, b',').len() > 1 {
        return Err("dropping several tables in one statement is not supported yet".to_string());
    }

    // The name runs to the first space outside quotes: `"my table"` and
    // `"s"."t"` whole. After it only `CASCADE` or `RESTRICT` may stand, and
    // `FORCE` last.
    // Anything else was ignored, and `DROP TABLE t junk` dropped `t` where
    // PostgreSQL answers a syntax error (protocheck's wire fuzzer).
    let bytes = rest.as_bytes();
    let mut end = 0;
    let mut quoted = false;
    while end < bytes.len() {
        match bytes[end] {
            b'"' => quoted = !quoted,
            b if b.is_ascii_whitespace() && !quoted => break,
            _ => {}
        }
        end += 1;
    }
    if quoted {
        return Err("unterminated quoted identifier".to_string());
    }
    let name = &rest[..end];
    // Outside quotes a name holds only what an identifier can: a control
    // byte or a stray symbol ends a word in PostgreSQL's lexer, so the
    // statement is a syntax error there. Taken here as part of the name, the
    // drop named a relation the statement's lock set (`lock_set`, which
    // splits at that byte) never locked: `DROP TABLE IF EXISTS t1_n\x01t`
    // reached the drop without its ACCESS EXCLUSIVE (protocheck's wire
    // fuzzer, a debug assertion).
    let mut in_quotes = false;
    for (at, ch) in name.char_indices() {
        match ch {
            '"' => in_quotes = !in_quotes,
            _ if in_quotes => {}
            c if c.is_alphanumeric() || c == '_' || c == '$' || c == '.' => {}
            _ => return Err(syntax_error_near(&name[at..])),
        }
    }
    let tail = rest[end..].trim();
    let mut words: Vec<&str> = tail.split_whitespace().collect();
    let forced = words.pop_if(|last| last.eq_ignore_ascii_case("FORCE")).is_some();
    if !(words.is_empty() || matches!(words[..], [w] if w.eq_ignore_ascii_case("CASCADE") || w.eq_ignore_ascii_case("RESTRICT"))) {
        return Err(syntax_error_near(tail));
    }
    // An unquoted name cannot start with a digit: `1_pg` is a number and a
    // word, which PostgreSQL refuses.
    let last = crate::core::sql_scan::last_name_segment(name);
    if last.as_bytes().first().is_some_and(u8::is_ascii_digit) {
        return Err(syntax_error_near(last));
    }

    Ok((bare_name(name), if_exists, forced))
}

/// PostgreSQL's wording for a statement that goes wrong at `text`.
fn syntax_error_near(text: &str) -> String {
    let word = text.split_whitespace().next().unwrap_or("");
    format!("syntax error at or near \"{word}\"")
}

/// Rewrites `CREATE UNIQUE INDEX name ON t (cols)` as the equivalent
/// `ALTER TABLE t ADD CONSTRAINT name UNIQUE (cols) AS INDEX`, the key the
/// engine enforces marked as an index (`unique_key::AS_INDEX`).
///
/// A unique index is a **constraint**, not merely an access path, so treating
/// it like other index DDL silently dropped a guarantee the schema asked for —
/// a duplicate insert succeeded after one had been created. Expressing it as
/// the constraint the engine already enforces keeps one implementation.
///
/// A **partial** unique index (`… WHERE pred`) keeps its predicate:
/// `ALTER TABLE t ADD CONSTRAINT name UNIQUE (cols) WHERE pred`, which is not
/// PostgreSQL syntax but is what [`crate::core::rql::unique_key::parse_clause`]
/// reads as a key that holds among the rows `pred` is true for. It used to be
/// a declared no-op, and a table that asked for one live account per email
/// stored any number of them.
///
/// `ALTER TABLE t ADD [COLUMN] [IF NOT EXISTS] c SERIAL …` (Gitea's and
/// Grafana's "add a surrogate key" migrations) as the two statements that do
/// it here: the column's sequence made, then the column added as its integer
/// type, NOT NULL, defaulting to that sequence's next value, which numbers
/// the rows already there in order (as PostgreSQL does) and every later one.
/// `None` for any other statement, and for an action list (one ALTER, one
/// action). The refusal in the ALTER parser stays for what this does not take.
/// `ALTER TABLE t ADD [CONSTRAINT c] {PRIMARY KEY | UNIQUE} USING INDEX i`
/// (n8n, pg_dump), alone or among other actions (`DROP CONSTRAINT IF EXISTS
/// old, ADD CONSTRAINT new PRIMARY KEY USING INDEX new`): the table, the
/// statement of the other actions (`ALTER TABLE t …`, when there are any),
/// and each constraint: its name (the index's when none is written), kind
/// (`PRIMARY KEY` or `UNIQUE`) and index. `None` when no action is one.
#[allow(clippy::type_complexity)]
pub fn using_index_constraint(sql: &str) -> Option<(String, Option<String>, Vec<(String, &'static str, String)>)> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    if !crate::core::sql_scan::starts_with_keyword(text, "ALTER") {
        return None;
    }
    let words: Vec<&str> = text.split_whitespace().collect();
    let is = |i: usize, w: &str| words.get(i).is_some_and(|x| x.eq_ignore_ascii_case(w));
    if !(is(0, "ALTER") && is(1, "TABLE")) || !crate::core::sql_scan::contains_ignore_ascii_case(text, b"USING INDEX") {
        return None;
    }
    let mut i = 2;
    if is(i, "IF") && is(i + 1, "EXISTS") {
        i += 2;
    }
    if is(i, "ONLY") {
        i += 1;
    }
    let unquote = |w: &str| -> String {
        let last = w.rsplit('.').next().unwrap_or(w);
        if last.starts_with('"') { last.trim_matches('"').to_string() } else { last.to_ascii_lowercase() }
    };
    let table_word = *words.get(i)?;
    let table = unquote(table_word);
    // The actions: the text after the table's name.
    // (Counted, not searched for: a table `t` is in the word `ALTER` too.)
    let at = (0..=i).try_fold(0, |at, _| token_at(text, at).map(|(_, next)| next))?;
    let head = &text[..at];
    let mut others = Vec::new();
    let mut constraints = Vec::new();
    for action in crate::core::rql::join::split_top_level_commas(&text[at..]) {
        let a: Vec<&str> = action.split_whitespace().collect();
        let ai = |k: usize, w: &str| a.get(k).is_some_and(|x| x.eq_ignore_ascii_case(w));
        let mut k = 0;
        let parsed = (|| {
            if !ai(k, "ADD") {
                return None;
            }
            k += 1;
            let mut name = None;
            if ai(k, "CONSTRAINT") {
                name = Some(unquote(a.get(k + 1)?));
                k += 2;
            }
            let kind = if ai(k, "PRIMARY") && ai(k + 1, "KEY") {
                k += 2;
                "PRIMARY KEY"
            } else if ai(k, "UNIQUE") {
                k += 1;
                "UNIQUE"
            } else {
                return None;
            };
            if !(ai(k, "USING") && ai(k + 1, "INDEX")) {
                return None;
            }
            let index = unquote(a.get(k + 2)?);
            Some((name.unwrap_or_else(|| index.clone()), kind, index))
        })();
        match parsed {
            Some(c) => constraints.push(c),
            None => others.push(action.trim().to_string()),
        }
    }
    if constraints.is_empty() {
        return None;
    }
    let rest = (!others.is_empty()).then(|| format!("{head} {}", others.join(", ")));
    Some((table, rest, constraints))
}

/// What is written behind the columns of a `CREATE [UNIQUE] INDEX` and is
/// none of its clauses, or is not where that clause goes (`(a) DEFERRABLE`).
/// What reads the statement looks for the clauses it knows and passes over
/// the rest, so an index was made that is not the one asked for.
pub fn misplaced_in_index(sql: &str) -> Option<String> {
    use crate::core::rql::lock_set::{Tok, is_kw, tokens_spanned};
    if !crate::core::sql_scan::starts_with_keyword(crate::core::sql_scan::after_leading_comments(sql).trim_start(), "CREATE") {
        return None;
    }
    let (toks, spans) = tokens_spanned(sql);
    let kw = |i: usize, w: &str| toks.get(i).is_some_and(|t| is_kw(t, w));
    let open = |i: usize| matches!(toks.get(i), Some(Tok::Punct('(')));
    // Behind the group that opens at `i`.
    let behind = |i: usize| {
        let mut depth = 0usize;
        (i..toks.len()).find_map(|k| {
            match &toks[k] {
                Tok::Punct('(') => depth += 1,
                Tok::Punct(')') => depth = depth.saturating_sub(1),
                _ => {}
            }
            (depth == 0).then_some(k + 1)
        })
    };
    if !(kw(1, "INDEX") || (kw(1, "UNIQUE") && kw(2, "INDEX"))) {
        return None;
    }
    let on = (2..toks.len()).find(|&i| kw(i, "ON"))?;
    let columns = (on..toks.len()).find(|&i| open(i))?;
    // A conversion to a partitioned table, which reads its own words.
    if kw(columns - 1, "PARTITION") {
        return None;
    }
    let mut i = behind(columns)?;
    if kw(i, "INCLUDE") && open(i + 1) {
        i = behind(i + 1)?;
    }
    if kw(i, "NULLS") {
        i += match (kw(i + 1, "DISTINCT"), kw(i + 1, "NOT") && kw(i + 2, "DISTINCT")) {
            (true, _) => 2,
            (_, true) => 3,
            _ => 0,
        };
    }
    if kw(i, "WITH") && open(i + 1) {
        i = behind(i + 1)?;
    }
    if kw(i, "TABLESPACE") && matches!(toks.get(i + 1), Some(Tok::Word { .. })) {
        i += 2;
    }
    if kw(i, "WHERE") || matches!(toks.get(i), Some(Tok::Punct(';'))) {
        return None;
    }
    let word = sql.get(spans.get(i)?.clone())?;
    Some(format!("syntax error at or near \"{word}\""))
}

/// `None` when the statement is not one.
pub fn unique_index_as_constraint(sql: &str) -> Option<String> {
    use crate::core::sql_scan::starts_with_keyword;
    if !starts_with_keyword(sql.trim_start(), "CREATE") {
        return None;
    }
    // `CREATE /* … */ UNIQUE INDEX`: a comment is blanks.
    let plain = match sql.contains("/*") || sql.contains("--") {
        true => std::borrow::Cow::Owned(crate::core::rql::lexer_s1::strip_sql_comments(sql)),
        false => std::borrow::Cow::Borrowed(sql),
    };
    let trimmed = plain.trim().trim_end_matches(';');
    let mut after = trimmed;
    for word in ["CREATE", "UNIQUE", "INDEX"] {
        after = after.trim_start();
        if !starts_with_keyword(after, word) {
            return None;
        }
        after = &after[word.len()..];
    }
    // `CONCURRENTLY` changes how PostgreSQL builds the index, not what it
    // enforces.
    let after = {
        let t = after.trim_start();
        if t.to_ascii_uppercase().starts_with("CONCURRENTLY ") {
            &t["CONCURRENTLY".len()..]
        } else {
            t
        }
    };
    // `IF NOT EXISTS` is carried into the constraint rather than dropped.
    // Losing it made a re-run of a migration fail on the second pass with
    // "constraint already exists" — the exact outcome the clause is written to
    // prevent, and the reason a migration that seeds data can be re-applied.
    let (after, if_not_exists) = {
        let t = after.trim_start();
        let upper = t.to_ascii_uppercase();
        if upper.starts_with("IF NOT EXISTS") {
            (&t["IF NOT EXISTS".len()..], true)
        } else {
            (t, false)
        }
    };

    let on_at = crate::core::rql::join::find_keyword(after, "ON", 0)?;
    let name = after[..on_at].trim().trim_matches('"');
    if name.is_empty() {
        // `IF NOT EXISTS` needs a name, as in PostgreSQL.
        let named = if if_not_exists { None } else { crate::core::rql::expression_key::named(trimmed) };
        return named.and_then(|sql| unique_index_as_constraint(&sql));
    }
    // Quoted again when it is not a bare identifier (a space, a quote): the
    // constraint arm reads the name it is given (`split_constraint_name`),
    // and `"mix é 1"` unquoted would be three words.
    let name = if name.chars().all(|c| c.is_alphanumeric() || c == '_') {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    };

    let mut rest = after[on_at + "ON".len()..].trim_start();
    if rest.to_ascii_uppercase().starts_with("ONLY ") {
        rest = rest["ONLY".len()..].trim_start();
    }
    let open = rest.find('(')?;
    // `ON t USING btree (…)`, which is how `pg_dump` writes every index. A
    // unique index is a B-tree in PostgreSQL, so the method says nothing more.
    let mut head = rest[..open].trim();
    if let Some(using_at) = crate::core::rql::join::find_keyword(head, "USING", 0) {
        head = head[..using_at].trim();
    }
    // `public."user"` (pg_dump qualifies every table, and quotes a reserved
    // name): the table is the last part. Trimming the quotes off the whole
    // left `public."user`, "relation does not exist", and Grafana's unique
    // keys on its user table were never made.
    let (qualifier, last) = match head.rfind(|c: char| c == '.') {
        Some(dot) if head[..dot].matches('"').count() % 2 == 0 => (Some(head[..dot].trim()), &head[dot + 1..]),
        _ => (None, head),
    };
    let bare = last.trim().trim_matches('"');
    if bare.is_empty() {
        return None;
    }
    let qualified;
    let table = match qualifier {
        Some(q) => {
            qualified = format!("{}.{}", q, bare);
            qualified.as_str()
        }
        None => bare,
    };
    // The parenthesis that closes the column list, not the last one in the
    // statement: a predicate has parentheses of its own, and `pg_dump` writes
    // it as `WHERE (deleted_at IS NULL)`.
    let close = open + matching_close(&rest[open..])?;
    let columns = rest[open + 1..close].trim();
    if columns.is_empty() {
        return None;
    }
    let tail = rest[close + 1..].trim();
    let where_at = crate::core::rql::join::find_keyword(tail, "WHERE", 0);
    let predicate = match where_at {
        Some(at) => Some(tail[at + "WHERE".len()..].trim()).filter(|p| !p.is_empty()),
        None => None,
    };
    // `… (cols) NULLS NOT DISTINCT` is carried into the constraint.
    let nulls = tail[..where_at.unwrap_or(tail.len())]
        .split_whitespace()
        .map(|w| w.to_ascii_uppercase())
        .collect::<Vec<_>>()
        .windows(3)
        .any(|w| w == ["NULLS", "NOT", "DISTINCT"]);

    // `AS INDEX` marks the key as the index it was created as
    // (`unique_key::AS_INDEX`): `DROP INDEX` drops it and `DROP CONSTRAINT`
    // does not know it, as in PostgreSQL.
    Some(format!(
        "ALTER TABLE {} ADD CONSTRAINT {}{} UNIQUE ({}) {}{}{}",
        table,
        if if_not_exists { "IF NOT EXISTS " } else { "" },
        name,
        columns,
        crate::core::rql::unique_key::AS_INDEX,
        if nulls { " NULLS NOT DISTINCT" } else { "" },
        match predicate {
            Some(p) => format!(" WHERE {}", p),
            None => String::new(),
        }
    ))
}

/// The offset of the `)` closing the `(` that `text` starts with, outside
/// quotes.
fn matching_close(text: &str) -> Option<usize> {
    let mut depth = 0usize;
    let mut quote: Option<char> = None;
    for (i, c) in text.char_indices() {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None => match c {
                '\'' | '"' => quote = Some(c),
                '(' => depth += 1,
                ')' => {
                    depth = depth.checked_sub(1)?;
                    if depth == 0 {
                        return Some(i);
                    }
                }
                _ => {}
            },
        }
    }
    None
}

/// PostgreSQL's `ANALYZE [VERBOSE | (options)] [[ONLY] table [*] [(columns)], …]`
/// (or `ANALYSE`), which the engine accepts without acting on: `None` for
/// any other statement, `Some(Ok(tables))` for the tables it names, as
/// written (unquoted names folded to lower case, quoted ones kept), and
/// `Some(Err(message))` for a statement written after it.
///
/// `ANALYZE SELECT …` is not `EXPLAIN ANALYZE SELECT …`: PostgreSQL refuses
/// it as a syntax error. Taken for the no-op, it answered success having
/// run nothing, and a console showed "0 rows affected" for a query plan
/// asked for.
pub fn parse_analyze(sql: &str) -> Option<Result<Vec<String>, String>> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    let word_end = text
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(text.len());
    let first = &text[..word_end];
    if !(first.eq_ignore_ascii_case("ANALYZE") || first.eq_ignore_ascii_case("ANALYSE")) {
        return None;
    }
    let mut rest = text[word_end..].trim_start();

    // `(VERBOSE, SKIP_LOCKED)` or the bare `VERBOSE`.
    if let Some(inner) = rest.strip_prefix('(') {
        let Some(close) = inner.find(')') else {
            return Some(Err("syntax error at end of input: the option list is not closed".into()));
        };
        rest = inner[close + 1..].trim_start();
    } else {
        let end = rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(rest.len());
        if rest[..end].eq_ignore_ascii_case("VERBOSE") {
            rest = rest[end..].trim_start();
        }
    }

    const STATEMENTS: &[&str] = &[
        "SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE", "VALUES", "TABLE", "EXPLAIN",
        "CREATE", "DROP", "ALTER",
    ];
    let mut tables = Vec::new();
    while !rest.is_empty() {
        // `ONLY t` and `ONLY (t)`: the partitions of `t` are left out, which
        // asks nothing here.
        let only = crate::core::sql_scan::starts_with_keyword(rest, "ONLY");
        let mut bracketed = false;
        if only {
            rest = rest["ONLY".len()..].trim_start();
            if let Some(inner) = rest.strip_prefix('(') {
                bracketed = true;
                rest = inner.trim_start();
            }
            if rest.is_empty() {
                return Some(Err("syntax error at end of input".into()));
            }
        }
        // One name, possibly qualified, each part quoted or not.
        let mut name = String::new();
        loop {
            let part;
            if let Some(quoted) = rest.strip_prefix('"') {
                let mut out = String::new();
                let mut chars = quoted.char_indices();
                let mut end = None;
                while let Some((i, c)) = chars.next() {
                    if c == '"' {
                        if quoted[i + 1..].starts_with('"') {
                            out.push('"');
                            chars.next();
                        } else {
                            end = Some(i + 1);
                            break;
                        }
                    } else {
                        out.push(c);
                    }
                }
                let Some(end) = end else {
                    return Some(Err("unterminated quoted identifier".into()));
                };
                part = out;
                rest = &quoted[end..];
            } else {
                let end = rest
                    .find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
                    .unwrap_or(rest.len());
                let word = &rest[..end];
                if word.is_empty() {
                    let near = rest.split_whitespace().next().unwrap_or(rest);
                    return Some(Err(format!("syntax error at or near \"{near}\"")));
                }
                if name.is_empty()
                    && tables.is_empty()
                    && STATEMENTS.iter().any(|s| s.eq_ignore_ascii_case(word))
                {
                    return Some(Err(format!(
                        "syntax error at or near \"{word}\": ANALYZE collects statistics for tables \
                         and runs no statement; EXPLAIN ANALYZE {word} … runs it and shows its plan",
                        word = word.to_ascii_uppercase()
                    )));
                }
                part = word.to_lowercase();
                rest = &rest[end..];
            }
            name = part;
            match rest.strip_prefix('.') {
                // The schema is dropped: there is one namespace.
                Some(after) => rest = after,
                None => break,
            }
        }
        rest = rest.trim_start();
        if bracketed {
            let Some(after) = rest.strip_prefix(')') else {
                let near = rest.split_whitespace().next().unwrap_or("end of input");
                return Some(Err(format!("syntax error at or near \"{near}\"")));
            };
            rest = after.trim_start();
        } else if !only && let Some(after) = rest.strip_prefix('*') {
            rest = after.trim_start();
        }
        // A column list, which names columns of that table.
        if let Some(inner) = rest.strip_prefix('(') {
            let Some(close) = inner.find(')') else {
                return Some(Err("syntax error at end of input: the column list is not closed".into()));
            };
            rest = inner[close + 1..].trim_start();
        }
        tables.push(name);
        match rest.strip_prefix(',') {
            Some(after) => rest = after.trim_start(),
            None if rest.is_empty() => break,
            None => {
                let near = rest.split_whitespace().next().unwrap_or(rest);
                return Some(Err(format!("syntax error at or near \"{near}\"")));
            }
        }
    }
    Some(Ok(tables))
}

/// Statements the engine accepts without acting on, with the reason.
///
/// Returns `None` when the statement is not one of them.
pub fn no_op_reason(sql: &str) -> Option<&'static str> {
    // Every statement is asked; only these five verbs can be a no-op, and
    // the rest are not upper-cased and parsed three times to learn that.
    let head = sql.trim_start();
    if !["CREATE", "DROP", "COMMENT", "ANALYZE", "ANALYSE"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(head, w)) {
        return None;
    }
    let upper = sql.trim_start().to_ascii_uppercase();

    // A non-partial `CREATE UNIQUE INDEX` is a constraint and is rewritten into
    // one; only the rest of index DDL is a no-op.
    if unique_index_as_constraint(sql).is_some() {
        return None;
    }
    // An index over a document path is a real statement — see
    // `path_index::parse_create`. Left to the executor rather than swallowed
    // here, which is where every other index DDL still goes.
    if crate::core::rql::path_index::parse_create(sql).is_some()
        || crate::core::rql::path_index::parse_drop(sql).is_some()
    {
        return None;
    }
    // A plain-column `CREATE INDEX` builds a real index now; see
    // `crate::core::index::ddl`. Partial and expression indexes still fall
    // through to the no-op below.
    if crate::core::index::ddl::parse_create(sql).is_some() {
        return None;
    }
    // A partial index that is not unique only narrows an access path, so
    // accepting it without building anything loses no guarantee: queries
    // scan, or use another index, and return the same rows. Named apart from
    // the rest so the log says which kind was set aside.
    if upper.starts_with("CREATE INDEX")
        && crate::core::rql::join::find_keyword(sql, "WHERE", 0).is_some()
    {
        return Some("partial index: accepted and not built; it constrains nothing, and queries answer the same without it");
    }
    // Never a unique one: what cannot be read here is refused, since a key
    // that is not made is a guarantee the client believes it has.
    if upper.starts_with("CREATE INDEX")
        || upper.starts_with("DROP INDEX")
    {
        // Not a silent no-op: the engine maintains its own bit-sliced filter
        // index and leaf structures over every eligible column, so a declared
        // index has nothing to add.
        return Some("index DDL: RasterizedDB maintains its own indexes");
    }
    if upper.starts_with("CREATE EXTENSION") || upper.starts_with("DROP EXTENSION") {
        return Some("extensions: RasterizedDB has no extension mechanism");
    }
    if upper.starts_with("CREATE SCHEMA") || upper.starts_with("DROP SCHEMA") {
        return Some("schemas: RasterizedDB has a single namespace");
    }
    if upper.starts_with("COMMENT ON") {
        return Some("comments are not stored");
    }
    if parse_analyze(sql).is_some() {
        return Some("statistics are maintained automatically");
    }
    // `VACUUM` is deliberately absent. The engine implements it — reclamation
    // and, with `FULL`, compaction — as `QueryPurpose::Vacuum`. Listing it here
    // made the PostgreSQL listener answer `CommandComplete("VACUUM")` without
    // running anything, while the same statement over the native protocol did
    // the work: a no-op reported as success, differing by which wire it arrived
    // on. Nothing in this list may name a statement the engine implements; see
    // `no_op_reason_never_shadows_a_real_statement`.

    None
}

#[cfg(test)]
mod tests {
    /// `USING` reads the rows of before the statement: refused where it would
    /// read what an action before it wrote.
    #[test]
    fn a_using_does_not_read_what_the_statement_changed() {
        for (actions, taken) in [
            ("ALTER v TYPE INT USING w, ALTER w TYPE INT USING v", false),
            ("ALTER v TYPE BIGINT, ALTER w TYPE INT USING w + v", false),
            ("ALTER v TYPE BIGINT, ALTER v TYPE INT", false),
            ("ALTER w TYPE INT USING w + v, ALTER v TYPE BIGINT", true),
            ("ALTER v TYPE INT USING v + 1, ALTER w TYPE TEXT USING 'v' || w", true),
            ("ALTER v SET NOT NULL, ALTER w TYPE INT USING v", true),
        ] {
            let parsed = super::parse_alter_table_actions(&format!("ALTER TABLE t {actions}"));
            assert_eq!(parsed.is_ok(), taken, "{actions}: {parsed:?}");
            assert!(taken || parsed.unwrap_err().starts_with("0A000"), "{actions}");
        }
    }

    /// The words of a `CHECK` say nothing about the column itself.
    #[test]
    fn a_check_does_not_make_an_added_column_not_null() {
        for (sql, want) in [
            ("ALTER TABLE t ADD COLUMN u INT CHECK (u IS NOT NULL OR id = 1)", true),
            ("ALTER TABLE t ADD COLUMN u INT CONSTRAINT c CHECK (u IS NOT NULL) CHECK (u > 0)", true),
            ("ALTER TABLE t ADD COLUMN u INT CHECK (u > 0) NOT NULL", false),
        ] {
            let a = parse_alter_table(sql).unwrap();
            assert!(matches!(a.action, AlterAction::AddColumn { nullable, .. } if nullable == want), "{sql}");
        }
    }

    /// What a column-only table is asked under.
    #[test]
    fn a_column_only_table_is_asked_clause_by_clause() {
        let label = |sql: &str| parse_alter_table(sql).unwrap().action.column_only_label(&[]);
        for (clause, want) in [
            ("ALTER COLUMN v SET NOT NULL", "SET NOT NULL"),
            ("ALTER v DROP NOT NULL", "DROP NOT NULL"),
            ("ALTER COLUMN v SET STATISTICS 100", "ALTER COLUMN SETTING"),
            ("ALTER COLUMN v SET (n_distinct = 5)", "ALTER COLUMN SETTING"),
            ("ALTER COLUMN v ADD GENERATED ALWAYS AS IDENTITY", "ALTER COLUMN IDENTITY"),
            ("ALTER COLUMN v TYPE BIGINT", "ALTER COLUMN TYPE"),
            ("ALTER COLUMN v SET DATA TYPE BIGINT", "ALTER COLUMN TYPE"),
            ("ALTER COLUMN v DROP EXPRESSION", "DROP EXPRESSION"),
            ("ALTER COLUMN v SET EXPRESSION AS (id + 1)", "SET EXPRESSION"),
            ("ADD CONSTRAINT i UNIQUE (v) AS INDEX", "UNIQUE INDEX"),
            ("ADD CONSTRAINT i UNIQUE (v) AS INDEX WHERE v > 0", "UNIQUE INDEX"),
            ("ADD CONSTRAINT i UNIQUE (v)", "ADD KEY"),
            ("ADD CHECK (v > 0)", "ADD CHECK"),
            ("ADD CHECK(v > 0)", "ADD CHECK"),
            ("ADD unique(v)", "ADD KEY"),
            ("ADD PRIMARY KEY(v)", "ADD KEY"),
            ("ADD CONSTRAINT \"my check\" CHECK (v > 0)", "ADD CHECK"),
            ("ADD CONSTRAINT \"check\" UNIQUE (v)", "ADD KEY"),
            ("ADD CONSTRAINT IF NOT EXISTS k PRIMARY KEY (v)", "ADD KEY"),
            ("ADD CONSTRAINT k UNIQUE USING INDEX i", "CONSTRAINT"),
            ("ADD FOREIGN KEY (v) REFERENCES p", "ADD FOREIGN KEY"),
            ("ADD CONSTRAINT \"foreign\" FOREIGN KEY (v) REFERENCES p (id) NOT VALID", "ADD FOREIGN KEY"),
            ("DROP CONSTRAINT c", "DROP CONSTRAINT"),
            ("DROP COLUMN v", "DROP COLUMN"),
        ] {
            assert_eq!(label(&format!("ALTER TABLE t {clause}")), want, "{clause}");
        }
    }

    /// `SET NOT NULL` is the nullability arm, never `SET DEFAULT`: matched as
    /// the bare `SET` that `SET DEFAULT` leaves, it dropped the column's
    /// default and enforced nothing.
    #[test]
    fn set_not_null_is_not_a_default() {
        let a = parse_alter_table("ALTER TABLE t ALTER COLUMN d SET NOT NULL").unwrap();
        match a.action {
            AlterAction::AlterColumn { name, detail } => {
                assert_eq!(name, "d");
                assert!(detail.eq_ignore_ascii_case("SET NOT NULL"), "{detail}");
            }
            other => panic!("SET NOT NULL parsed as {other:?}"),
        }
        let a = parse_alter_table("ALTER TABLE t ALTER COLUMN d SET DEFAULT 5").unwrap();
        assert!(
            matches!(&a.action, AlterAction::SetDefault { expression: Some(e), .. } if e == "5"),
            "{:?}",
            a.action
        );
        let a = parse_alter_table("ALTER TABLE t ALTER COLUMN d DROP DEFAULT").unwrap();
        assert!(matches!(a.action, AlterAction::SetDefault { expression: None, .. }), "{:?}", a.action);
        let a = parse_alter_table("ALTER TABLE t ALTER COLUMN d SET DATA TYPE bigint").unwrap();
        assert!(
            matches!(&a.action, AlterAction::AlterColumn { detail, .. } if detail.eq_ignore_ascii_case("TYPE bigint")),
            "{:?}",
            a.action
        );
    }

    use super::*;

    /// Anything answered here is answered *instead of* the engine, so an entry
    /// naming a statement the engine implements silently replaces real work
    /// with a success report. `VACUUM` did exactly that.
    #[test]
    fn no_op_reason_never_shadows_a_real_statement() {
        for sql in [
            "CREATE INDEX i ON t (a)",
            "DROP INDEX i",
            "CREATE EXTENSION pgcrypto",
            "DROP EXTENSION pgcrypto",
            "CREATE SCHEMA s",
            "DROP SCHEMA s",
            "COMMENT ON TABLE t IS 'x'",
            "ANALYZE",
            "ANALYZE t",
            "VACUUM",
            "VACUUM FULL",
            "VACUUM t",
            "VACUUM FULL t",
        ] {
            let no_op = no_op_reason(sql).is_some();
            let implemented = crate::core::rql::lexer_s1::recognize_query_purpose(sql).is_some();
            assert!(
                !(no_op && implemented),
                "{sql:?} is treated as a no-op while the engine implements it"
            );
        }
    }

    #[test]
    fn analyze_names_tables_and_refuses_a_statement() {
        assert_eq!(parse_analyze("ANALYZE"), Some(Ok(vec![])));
        assert_eq!(parse_analyze("analyse;"), Some(Ok(vec![])));
        assert_eq!(parse_analyze("ANALYZE VERBOSE t"), Some(Ok(vec!["t".to_string()])));
        assert_eq!(
            parse_analyze("ANALYZE (VERBOSE, SKIP_LOCKED) Orders (a, b), public.\"Line Items\""),
            Some(Ok(vec!["orders".to_string(), "Line Items".to_string()]))
        );
        for sql in [
            "ANALYZE SELECT a FROM t WHERE a = 1",
            "analyze select 1",
            "ANALYZE VERBOSE SELECT 1",
            "ANALYZE WITH x AS (SELECT 1) SELECT * FROM x",
            "ANALYZE UPDATE t SET a = 1",
        ] {
            let Some(Err(message)) = parse_analyze(sql) else {
                panic!("{sql:?} was accepted as ANALYZE: {:?}", parse_analyze(sql));
            };
            assert!(message.contains("EXPLAIN ANALYZE"), "{sql:?}: {message}");
        }
        assert!(matches!(parse_analyze("ANALYZE t u"), Some(Err(_))));
        assert_eq!(
            parse_analyze("ANALYZE VERBOSE ONLY a (x), only (public.b), c *, \"only\""),
            Some(Ok(["a", "b", "c", "only"].map(String::from).to_vec()))
        );
        for sql in ["ANALYZE ONLY", "ANALYZE ONLY (a", "ANALYZE ONLY a *"] {
            assert!(matches!(parse_analyze(sql), Some(Err(_))), "{sql}");
        }
        assert_eq!(parse_analyze("ANALYZED"), None);
        assert_eq!(parse_analyze("EXPLAIN ANALYZE SELECT 1"), None);
        // Still the no-op, so the PostgreSQL listener answers it, and only it.
        assert!(no_op_reason("ANALYZE t").is_some());
        assert!(no_op_reason("ANALYSE").is_some());
        assert!(no_op_reason("ANALYZE SELECT 1").is_some());
        assert!(no_op_reason("ANALYZED_THINGS").is_none());
    }

    #[test]
    fn splits_a_comma_separated_action_list() {
        // sea-orm emits exactly this for one `alter_table` with two
        // `add_foreign_key` calls.
        let actions = parse_alter_table_actions(
            "ALTER TABLE ccm ADD CONSTRAINT fk_a FOREIGN KEY (context_id) REFERENCES context (id) ON DELETE CASCADE ON UPDATE CASCADE, \
             ADD CONSTRAINT fk_b FOREIGN KEY (case_model_id) REFERENCES case_model (id) ON DELETE CASCADE ON UPDATE CASCADE",
        )
        .unwrap();
        assert_eq!(
            actions.len(),
            2,
            "both constraints must be parsed, not just the first"
        );
        assert!(actions.iter().all(|a| a.table_name == "ccm"));
        for action in &actions {
            match &action.action {
                AlterAction::ConstraintClause { drop, description } => {
                    assert!(!drop);
                    // The comma must not ride along into the action text; that
                    // is what made a supported CASCADE report as unsupported.
                    assert!(
                        !description.trim_end().ends_with(','),
                        "got {:?}",
                        description
                    );
                }
                other => panic!("expected a constraint clause, got {:?}", other),
            }
        }
    }

    #[test]
    fn a_comma_inside_parens_is_not_a_separator() {
        let actions = parse_alter_table_actions(
            "ALTER TABLE t ADD CONSTRAINT c FOREIGN KEY (a, b) REFERENCES u (x, y)",
        )
        .unwrap();
        assert_eq!(actions.len(), 1);
    }

    #[test]
    fn a_comma_inside_a_quoted_default_is_not_a_separator() {
        let actions =
            parse_alter_table_actions("ALTER TABLE t ADD COLUMN c TEXT DEFAULT 'a, b'").unwrap();
        assert_eq!(actions.len(), 1);
    }

    /// Breaks when the words of a literal are cut at the spaces in it.
    #[test]
    fn the_spaces_of_a_literal_are_kept() {
        let actions = parse_alter_table_actions(
            "ALTER TABLE t  ALTER s\n TYPE text USING replace(s, 'a  b',  'it''s\n\tc'), ALTER s SET DEFAULT 'x   y'",
        )
        .unwrap();
        assert!(
            matches!(&actions[0].action, AlterAction::AlterColumn { name, detail }
                if name == "s" && detail == "TYPE text USING replace(s, 'a  b', 'it''s\n\tc')"),
            "{actions:?}"
        );
        assert!(
            matches!(&actions[1].action, AlterAction::SetDefault { expression: Some(e), .. } if e == "'x   y'"),
            "{actions:?}"
        );
    }

    #[test]
    fn a_single_action_still_parses() {
        let actions =
            parse_alter_table_actions(r#"ALTER TABLE "users" ADD COLUMN "nickname" TEXT"#).unwrap();
        assert_eq!(actions.len(), 1);
        assert_eq!(actions[0].table_name, "users");
    }

    #[test]
    fn a_rename_is_not_one_of_several_changes() {
        for (actions, near) in [
            ("RENAME TO u, ADD COLUMN c INT", ","),
            ("RENAME a TO z, RENAME b TO y", ","),
            ("ADD COLUMN c INT, rename a to z", "rename"),
            ("ADD COLUMN c INT, RENAME CONSTRAINT k TO l", "RENAME"),
        ] {
            let told = parse_alter_table_actions(&format!("ALTER TABLE t {actions}")).unwrap_err();
            assert_eq!(told, format!("42601: syntax error at or near \"{near}\""), "{actions}");
        }
        assert_eq!(parse_alter_table_actions("ALTER TABLE t RENAME a TO z").unwrap().len(), 1);
    }

    #[test]
    fn multiple_add_columns_are_all_parsed() {
        let actions =
            parse_alter_table_actions("ALTER TABLE t ADD COLUMN a INT, ADD COLUMN b TEXT").unwrap();
        assert_eq!(actions.len(), 2);
    }

    #[test]
    fn if_exists_and_only_prefixes_are_skipped() {
        let actions = parse_alter_table_actions(
            "ALTER TABLE IF EXISTS ONLY t ADD COLUMN a INT, ADD COLUMN b TEXT",
        )
        .unwrap();
        assert_eq!(actions.len(), 2);
        assert!(actions.iter().all(|a| a.table_name == "t"));
    }

    #[test]
    fn a_list_that_cannot_be_accounted_for_is_refused() {
        // Refusing beats applying the prefix that parsed: a partly-applied
        // ALTER reported as success is the failure mode being avoided.
        let trailing =
            parse_alter_table_actions("ALTER TABLE t ADD COLUMN a INT, ADD COLUMN b INT,");
        assert!(
            trailing.is_err(),
            "trailing comma must be refused, got {:?}",
            trailing
        );

        let empty = parse_alter_table_actions("ALTER TABLE t ADD COLUMN a INT, , ADD COLUMN b INT");
        assert!(
            empty.is_err(),
            "empty action must be refused, got {:?}",
            empty
        );
    }

    /// `ADD COLUMN … COMPRESSION` is read, not passed over: the clause was
    /// accepted and the column stored its values uncompressed.
    #[test]
    fn add_column_reads_its_compression() {
        let level = |sql: &str| match parse_alter_table(sql).map(|a| a.action) {
            Ok(AlterAction::AddColumn { compression, .. }) => Ok(compression),
            Ok(other) => panic!("{sql}: {other:?}"),
            Err(e) => Err(e),
        };
        assert_eq!(level("ALTER TABLE d ADD COLUMN body TEXT COMPRESSION zstd(9)"), Ok(Some(9)));
        assert!(matches!(level("ALTER TABLE d ADD COLUMN body TEXT NOT NULL DEFAULT '' COMPRESSION zstd"), Ok(Some(_))));
        assert_eq!(level("ALTER TABLE d ADD COLUMN body TEXT COMPRESSION none"), Ok(None));
        assert_eq!(level("ALTER TABLE d ADD COLUMN body TEXT"), Ok(None));
        assert!(level("ALTER TABLE d ADD COLUMN n INT COMPRESSION zstd").unwrap_err().contains("does not support compression"));
        assert!(level("ALTER TABLE d ADD COLUMN body TEXT COMPRESSION gzip").is_err());
    }

    #[test]
    fn parses_add_column() {
        let a = parse_alter_table(r#"ALTER TABLE "users" ADD COLUMN "nickname" TEXT"#).unwrap();
        assert_eq!(a.table_name, "users");
        assert_eq!(
            a.action,
            AlterAction::AddColumn {
                name: "nickname".into(),
                db_type: DbType::STRING,
                // Postgres defaults a column to nullable.
                nullable: true,
                if_not_exists: false,
                default: None,
                json: false,
                modifier: None,
                generated: None,
                compression: None,
                text_typmod: None,
            }
        );
    }

    #[test]
    fn add_column_reads_its_default() {
        let a = parse_alter_table("ALTER TABLE t ADD COLUMN n INTEGER NOT NULL DEFAULT 0").unwrap();
        match a.action {
            AlterAction::AddColumn {
                default,
                nullable,
                db_type,
                ..
            } => {
                assert_eq!(default.as_deref(), Some("0"));
                assert!(
                    !nullable,
                    "NOT NULL must survive the DEFAULT being split off"
                );
                assert_eq!(db_type, DbType::I32);
            }
            other => panic!("{:?}", other),
        }
    }

    #[test]
    fn set_and_drop_default_are_recognised() {
        assert_eq!(
            parse_alter_table("ALTER TABLE t ALTER COLUMN c SET DEFAULT 'x'")
                .unwrap()
                .action,
            AlterAction::SetDefault {
                name: "c".into(),
                expression: Some("'x'".into())
            }
        );
        assert_eq!(
            parse_alter_table("ALTER TABLE t ALTER COLUMN c DROP DEFAULT")
                .unwrap()
                .action,
            AlterAction::SetDefault {
                name: "c".into(),
                expression: None
            }
        );
    }

    #[test]
    fn add_column_honours_not_null() {
        let a = parse_alter_table(r#"ALTER TABLE users ADD COLUMN n INTEGER NOT NULL"#).unwrap();
        match a.action {
            AlterAction::AddColumn {
                nullable, db_type, ..
            } => {
                assert!(!nullable);
                assert_eq!(db_type, DbType::I32);
            }
            other => panic!("{:?}", other),
        }
    }

    #[test]
    fn parses_multi_word_types() {
        for (sql, expected) in [
            (
                "ALTER TABLE t ADD COLUMN c TIMESTAMP WITH TIME ZONE",
                DbType::DATETIME,
            ),
            (
                "ALTER TABLE t ADD COLUMN c TIMESTAMP WITHOUT TIME ZONE",
                DbType::TIMESTAMP,
            ),
            ("ALTER TABLE t ADD COLUMN c TIMESTAMP(3)", DbType::TIMESTAMP),
            ("ALTER TABLE t ADD COLUMN c TIMESTAMPTZ", DbType::DATETIME),
            ("ALTER TABLE t ADD COLUMN c DOUBLE PRECISION", DbType::F64),
            (
                "ALTER TABLE t ADD COLUMN c CHARACTER VARYING",
                DbType::STRING,
            ),
            ("ALTER TABLE t ADD COLUMN c NUMERIC(10, 2)", DbType::DECIMAL),
            ("ALTER TABLE t ADD COLUMN c UUID", DbType::UUID),
        ] {
            match parse_alter_table(sql).unwrap().action {
                AlterAction::AddColumn { db_type, .. } => assert_eq!(db_type, expected, "{}", sql),
                other => panic!("{:?}", other),
            }
        }
    }

    #[test]
    fn parses_drop_and_rename_column() {
        assert_eq!(
            parse_alter_table(r#"ALTER TABLE "t" DROP COLUMN "c""#)
                .unwrap()
                .action,
            AlterAction::DropColumn {
                name: "c".into(),
                if_exists: false,
                cascade: false
            }
        );
        assert_eq!(
            parse_alter_table("ALTER TABLE t DROP c CASCADE").unwrap().action,
            AlterAction::DropColumn {
                name: "c".into(),
                if_exists: false,
                cascade: true
            }
        );
        assert_eq!(
            parse_alter_table("ALTER TABLE t DROP COLUMN IF EXISTS c")
                .unwrap()
                .action,
            AlterAction::DropColumn {
                name: "c".into(),
                if_exists: true,
                cascade: false
            }
        );
        assert_eq!(
            parse_alter_table(r#"ALTER TABLE t RENAME COLUMN "a" TO "b""#)
                .unwrap()
                .action,
            AlterAction::RenameColumn {
                from: "a".into(),
                to: "b".into()
            }
        );
    }

    /// A constraint must be recognised as such, not parsed as a column named
    /// "CONSTRAINT".
    #[test]
    fn constraints_are_recognised_rather_than_read_as_columns() {
        for sql in [
            r#"ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (a) REFERENCES u (b)"#,
            r#"ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES u (b)"#,
            r#"ALTER TABLE t ADD UNIQUE (a)"#,
            r#"ALTER TABLE t DROP CONSTRAINT fk"#,
        ] {
            assert!(
                matches!(
                    parse_alter_table(sql).unwrap().action,
                    AlterAction::ConstraintClause { .. }
                ),
                "{}",
                sql
            );
        }
    }

    #[test]
    fn schema_qualified_and_quoted_names_resolve() {
        let a = parse_alter_table(r#"ALTER TABLE "public"."users" ADD COLUMN c TEXT"#).unwrap();
        assert_eq!(a.table_name, "users");
        let a = parse_alter_table("ALTER TABLE IF EXISTS ONLY users DROP COLUMN c").unwrap();
        assert_eq!(a.table_name, "users");
    }

    /// `JSON`/`JSONB` used to be refused here, because a JSON column was only
    /// ever a `UUID` pointing at the table its document had been shredded into
    /// and the shredding was arranged by the `CREATE TABLE` path. A document is
    /// now stored as itself, so the name has a type of its own — and the
    /// shredded form, still available behind `--json-shadow-tables`, is
    /// intercepted before it reaches here.
    #[test]
    fn json_names_a_stored_type_while_arrays_and_bytes_are_typed() {
        assert_eq!(parse_column_type(&["JSONB"]).unwrap().0, DbType::JSONB);
        // `json` keeps its text as written (`DbType::JSONTEXT`).
        assert_eq!(parse_column_type(&["JSON"]).unwrap().0, DbType::JSONTEXT);
        assert_eq!(parse_column_type(&["BYTEA"]).unwrap().0, DbType::BYTEA);
        assert_eq!(parse_column_type(&["TEXT[]"]).unwrap().0, DbType::ARRAY);
        assert_eq!(parse_column_type(&["UUID[]"]).unwrap().0, DbType::ARRAY);
    }

    #[test]
    fn parses_drop_table() {
        assert_eq!(
            parse_drop_table("DROP TABLE users").unwrap(),
            ("users".into(), false)
        );
        assert_eq!(
            parse_drop_table(r#"DROP TABLE IF EXISTS "public"."users""#).unwrap(),
            ("users".into(), true)
        );
        assert!(parse_drop_table("DROP TABLE a, b").is_err());
        // Trailing words were ignored and the table dropped.
        assert!(parse_drop_table("DROP TABLE t junk").is_err());
        assert!(parse_drop_table("DROP TABLE IF EXISTS t1  at").is_err());
        for (sql, forced) in [
            ("DROP TABLE t FORCE", Some(true)),
            ("drop table if exists t cascade force;", Some(true)),
            ("DROP TABLE t CASCADE", Some(false)),
            ("DROP TABLE force", Some(false)),
            ("DROP TABLE t FORCE CASCADE", None),
            ("DROP TABLE t FORCE FORCE", None),
        ] {
            assert_eq!(parse_drop_table(sql).is_ok(), forced.is_some(), "{sql}");
            assert_eq!(drop_is_forced(sql), forced == Some(true), "{sql}");
        }
        assert!(parse_drop_table("DROP TABLE IF EXISTS 1_pg").is_err());
        assert!(parse_drop_table("DROP TABLE IF t").is_err());
        // A control byte or symbol inside an unquoted name: the lock set
        // split there and locked another name than the one dropped.
        assert!(parse_drop_table("DROP TABLE IF EXISTS t1_n\x01t").is_err());
        assert!(parse_drop_table("DROP TABLE t1-x").is_err());
        assert!(parse_drop_table("DROP TABLE t\u{FFFD}x").is_err());
        assert_eq!(parse_drop_table("DROP TABLE \"t\x01x\"").unwrap(), ("t\x01x".to_string(), false));
        assert_eq!(parse_drop_table("DROP TABLE café$1").unwrap(), ("café$1".to_string(), false));
        assert_eq!(parse_drop_table("DROP TABLE t CASCADE").unwrap(), ("t".to_string(), false));
        assert_eq!(parse_drop_table("drop table if exists t restrict;").unwrap(), ("t".to_string(), true));
        assert_eq!(parse_drop_table(r#"DROP TABLE "my table""#).unwrap(), ("my table".to_string(), false));
        assert_eq!(parse_drop_table(r#"DROP TABLE "a,b""#).unwrap(), ("a,b".to_string(), false));
        assert_eq!(
            expand_multi_drop(r#"DROP TABLE IF EXISTS a, "b,c", s.d CASCADE;"#).unwrap(),
            vec!["DROP TABLE IF EXISTS a CASCADE", r#"DROP TABLE IF EXISTS "b,c" CASCADE"#, "DROP TABLE IF EXISTS s.d CASCADE"]
        );
        assert_eq!(expand_multi_drop("DROP TABLE a, b RESTRICT").unwrap(), vec!["DROP TABLE a RESTRICT", "DROP TABLE b RESTRICT"]);
        assert_eq!(expand_multi_drop("DROP TABLE a"), None);
        assert_eq!(expand_multi_drop(r#"DROP TABLE "a,b""#), None);
        assert_eq!(expand_multi_drop("DROP TABLESPACE a, b"), None);
    }

    /// An index over plain columns is a real B-tree or hash index (see
    /// `crate::core::index`), and so is one over a *document path*: both
    /// reach the executor. So does every `DROP INDEX`, since a drop names an
    /// index without saying what kind it is; the executor answers harmlessly
    /// for names it never stored. What stays a no-op is what no index here
    /// can honour: a partial index and an expression index.
    #[test]
    fn index_ddl_is_a_declared_no_op() {
        assert!(no_op_reason("CREATE INDEX idx ON t (a)").is_none());
        assert!(no_op_reason("CREATE INDEX idx ON t (a) WHERE a > 0").is_some());
        assert!(no_op_reason("CREATE INDEX idx ON t (lower(a))").is_some());
        assert!(
            no_op_reason("DROP INDEX idx").is_none(),
            "a drop has to reach the executor, which owns path indexes"
        );
        assert!(
            no_op_reason("CREATE INDEX ix ON t ((doc->>'k'))").is_none(),
            "an index over a document path is a real statement"
        );
        assert!(no_op_reason("CREATE EXTENSION IF NOT EXISTS pgcrypto").is_some());
        // A statement that does something is not one of these.
        assert!(no_op_reason("SELECT 1").is_none());
        assert!(no_op_reason("CREATE TABLE t (a INT)").is_none());
    }

    #[test]
    fn a_unique_index_is_a_constraint_not_an_index() {
        // It is not a no-op: accepting it silently dropped a guarantee the
        // schema asked for, and a duplicate insert then succeeded.
        assert!(no_op_reason("CREATE UNIQUE INDEX idx ON t (a)").is_none());
        assert_eq!(
            unique_index_as_constraint("CREATE UNIQUE INDEX idx ON t (a, b)").as_deref(),
            Some("ALTER TABLE t ADD CONSTRAINT idx UNIQUE (a, b) AS INDEX")
        );
        // pg_dump's qualified, quoted table.
        assert_eq!(
            unique_index_as_constraint("CREATE UNIQUE INDEX \"UQE_user_email\" ON public.\"user\" USING btree (email)").as_deref(),
            Some("ALTER TABLE public.user ADD CONSTRAINT UQE_user_email UNIQUE (email) AS INDEX")
        );
        // `IF NOT EXISTS` is carried through rather than dropped. Dropping it
        // made the second run of a migration fail with "constraint already
        // exists" — precisely what the clause is there to prevent, and what a
        // migration that seeds rows relies on to be re-runnable.
        assert_eq!(
            unique_index_as_constraint("CREATE UNIQUE INDEX IF NOT EXISTS \"mix é 1\" ON t (a)").as_deref(),
            Some("ALTER TABLE t ADD CONSTRAINT IF NOT EXISTS \"mix é 1\" UNIQUE (a) AS INDEX")
        );
        assert_eq!(
            unique_index_as_constraint("CREATE UNIQUE INDEX 名 ON t (a)").as_deref(),
            Some("ALTER TABLE t ADD CONSTRAINT 名 UNIQUE (a) AS INDEX")
        );
        assert_eq!(
            unique_index_as_constraint(
                "CREATE UNIQUE INDEX IF NOT EXISTS \"idx\" ON \"t\" (\"a\")"
            )
            .as_deref(),
            Some("ALTER TABLE t ADD CONSTRAINT IF NOT EXISTS idx UNIQUE (\"a\") AS INDEX")
        );
        // Without the clause it must stay intolerant: a name already in use is
        // an error, because the second constraint may cover different columns.
        assert!(
            !unique_index_as_constraint("CREATE UNIQUE INDEX idx ON t (a)")
                .unwrap()
                .contains("IF NOT EXISTS")
        );
    }

    /// Breaks when an index is made with words behind its columns that say
    /// nothing of an index.
    #[test]
    fn what_is_behind_an_index_is_its_clauses() {
        for (behind, word) in [
            ("", None),
            (";", None),
            (" include (b) nulls not distinct with (fillfactor = 70) tablespace pg_default where a > 0", None),
            (" NULLS DISTINCT /* x */ WHERE (a > 0) IS TRUE", None),
            (" deferrable", Some("deferrable")),
            (" nulls first", Some("nulls")),
            (" with (fillfactor = 70) include (b)", Some("include")),
            (" (b)", Some("(")),
            (" \"x\"", Some("\"x\"")),
        ] {
            for head in ["CREATE UNIQUE INDEX i ON t (a, lower(b))", "create index concurrently on only s.t using btree (a)"] {
                let said = word.map(|w| format!("syntax error at or near \"{w}\""));
                assert_eq!(misplaced_in_index(&format!("{head}{behind}")), said, "{head}{behind}");
            }
        }
        for other in ["CREATE INDEX p ON t USING partition (a) WITH (partitions = 4)", "CREATE TABLE t (a int) x", "DROP INDEX i"] {
            assert_eq!(misplaced_in_index(other), None, "{other}");
        }
    }

    #[test]
    fn a_partial_unique_index_keeps_its_predicate() {
        // It used to be a declared no-op, so duplicates PostgreSQL rejects
        // were stored. The predicate travels with the key now; enforcing the
        // key over every row instead would reject rows PostgreSQL accepts.
        assert_eq!(
            unique_index_as_constraint("CREATE UNIQUE INDEX i ON t (a) WHERE b IS NULL").as_deref(),
            Some("ALTER TABLE t ADD CONSTRAINT i UNIQUE (a) AS INDEX WHERE b IS NULL")
        );
        assert!(no_op_reason("CREATE UNIQUE INDEX i ON t (a) WHERE b IS NULL").is_none());
        // A constraint written on ADD COLUMN is the action after it, tagged
        // as the column's; the words of a DEFAULT or CHECK are not read as one.
        let keys = |sql: &str| -> Vec<String> {
            parse_alter_table_actions_tagged(sql)
                .unwrap()
                .into_iter()
                .filter_map(|(a, inline)| match a.action {
                    AlterAction::ConstraintClause { description, .. } => {
                        assert!(inline, "{description}");
                        Some(description)
                    }
                    _ => None,
                })
                .collect()
        };
        assert_eq!(keys("ALTER TABLE t ADD COLUMN e INT UNIQUE"), ["UNIQUE (\"e\")"]);
        assert_eq!(
            keys("ALTER TABLE t ADD COLUMN IF NOT EXISTS e INT CONSTRAINT e_u UNIQUE NOT NULL DEFAULT 0"),
            ["CONSTRAINT \"e_u\" UNIQUE (\"e\")"]
        );
        assert_eq!(keys("ALTER TABLE t ADD f INT PRIMARY KEY"), ["PRIMARY KEY (\"f\")"]);
        assert_eq!(
            keys("ALTER TABLE t ADD COLUMN a INT, ADD COLUMN b TEXT CONSTRAINT u UNIQUE NULLS NOT DISTINCT"),
            ["CONSTRAINT \"u\" UNIQUE NULLS NOT DISTINCT (\"b\")"]
        );
        assert_eq!(
            keys("ALTER TABLE t ADD COLUMN p INT REFERENCES par (id) ON DELETE CASCADE UNIQUE CHECK (p > 0)"),
            [
                "UNIQUE (\"p\")",
                "FOREIGN KEY (\"p\") REFERENCES par (id) ON DELETE CASCADE UNIQUE",
                "CHECK (p > 0)",
            ]
        );
        assert_eq!(
            keys("ALTER TABLE t ADD COLUMN c TEXT DEFAULT 'UNIQUE' CHECK (c <> 'PRIMARY KEY')"),
            ["CHECK (c <> 'PRIMARY KEY')"]
        );
        // A name belongs to the constraint after it, a check's included, and
        // never leaks onto the next one; every check is taken.
        assert_eq!(
            keys("ALTER TABLE t ADD COLUMN c INT CONSTRAINT c_pos CHECK (c > 0) UNIQUE CHECK (c < 9)"),
            ["UNIQUE (\"c\")", "CONSTRAINT \"c_pos\" CHECK (c > 0)", "CHECK (c < 9)"]
        );
        // The target's column list is no key, attached or apart.
        assert_eq!(keys("ALTER TABLE t ADD COLUMN q INT REFERENCES p(\"unique\")"), ["FOREIGN KEY (\"q\") REFERENCES p(\"unique\")"]);
        assert_eq!(keys("ALTER TABLE t ADD COLUMN q INT REFERENCES p ( unique ) ON DELETE SET NULL"), [
            "FOREIGN KEY (\"q\") REFERENCES p ( unique ) ON DELETE SET NULL"
        ]);
        // Written both ways, it is the one key.
        assert_eq!(keys("ALTER TABLE t ADD COLUMN k INT PRIMARY KEY UNIQUE"), ["PRIMARY KEY (\"k\")"]);
        assert!(keys("ALTER TABLE t ADD COLUMN unique_id INT").is_empty());
        // `NULLS NOT DISTINCT` travels to the constraint.
        assert_eq!(
            unique_index_as_constraint("CREATE UNIQUE INDEX i ON t (a, b) nulls not distinct WHERE c").as_deref(),
            Some("ALTER TABLE t ADD CONSTRAINT i UNIQUE (a, b) AS INDEX NULLS NOT DISTINCT WHERE c")
        );
        // `pg_dump`'s spelling: a method, and a predicate in parentheses. The
        // column list ends at its own parenthesis, not the predicate's.
        assert_eq!(
            unique_index_as_constraint(
                "CREATE UNIQUE INDEX users_email_live ON public.users USING btree (email) WHERE (deleted_at IS NULL);"
            )
            .as_deref(),
            Some("ALTER TABLE public.users ADD CONSTRAINT users_email_live UNIQUE (email) AS INDEX WHERE (deleted_at IS NULL)")
        );
        assert_eq!(
            unique_index_as_constraint(
                "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS p ON ONLY pages (tenant_id, slug) WHERE active"
            )
            .as_deref(),
            Some("ALTER TABLE pages ADD CONSTRAINT IF NOT EXISTS p UNIQUE (tenant_id, slug) AS INDEX WHERE active")
        );
        // A plain partial index still constrains nothing and is set aside,
        // saying so.
        assert!(
            no_op_reason("CREATE INDEX i ON t (a) WHERE b IS NULL")
                .is_some_and(|r| r.starts_with("partial index"))
        );
    }
}
