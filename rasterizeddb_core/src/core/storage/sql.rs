//! `STORAGE ...` and `SHOW STORAGE ...` — running the storage pool from SQL.
//!
//! ```text
//! STORAGE ADD LOCATION '/mnt/disk2'
//! STORAGE ADD LOCATION '/mnt/disk3' WITH (ROLE = 'primary', WEIGHT = 2)
//! STORAGE ADD LOCATION '/mnt/backup' WITH (ROLE = 'backup')
//! STORAGE ADD LOCATION '/mnt/disk2'          -- again: confirms one from before 1.2.10 (shared servers)
//! STORAGE DROP LOCATION '/mnt/disk3'
//! STORAGE DROP LOCATION '/mnt/other' FORCE   -- one that waits to be confirmed, with the tables recorded there
//! STORAGE ENABLE LOCATION '/mnt/disk2'
//! STORAGE DISABLE LOCATION '/mnt/disk2'      -- drain: keeps its tables, takes no new ones
//! STORAGE ALTER LOCATION '/mnt/disk2' SET ROLE = 'backup'
//! STORAGE ALTER LOCATION '/mnt/disk2' SET WEIGHT = 3
//!
//! STORAGE SET POLICY = 'free-space'          -- primary | round-robin | free-space
//! STORAGE SET MIN_FREE = '2GiB'
//!
//! STORAGE ADD STORE archive S3 WITH (ENDPOINT = '...', BUCKET = '...')
//! STORAGE ADD STORE scratch DIRECTORY WITH (PATH = '/mnt/fast/kv')
//! STORAGE ALTER STORE archive SET CACHE_BYTES = '512MiB'
//! STORAGE DROP STORE scratch
//!
//! STORAGE PLACE TABLE users AT '/mnt/disk2'  -- pin, before the table exists
//! STORAGE MOVE TABLE users TO '/mnt/disk2'   -- copy the bytes and flip
//! STORAGE MOVE TABLE users TO 'kv:archive'   -- ... to any backend, not only a directory
//! STORAGE MOVE TABLE users TO 'memory:'
//! STORAGE REBALANCE [DRY RUN]                -- move what the policy would move
//! STORAGE REBALANCE PARTITIONS [DRY RUN]     -- the same, for partitions
//!
//! SHOW STORAGE                               -- one summary line per location and store
//! SHOW STORAGE STATS                         -- the same facts as (metric, value, detail)
//! SHOW STORAGE LOCATIONS                     -- a row per location
//! SHOW STORAGE STORES                        -- a row per key/value store
//! SHOW STORAGE CACHES                        -- a row per disk cache of one
//! SHOW STORAGE PLACEMENTS                    -- a row per table
//! SHOW STORAGE POLICY
//! SHOW STORAGE KEYS                          -- what SET accepts
//! ```
//!
//! The two halves are deliberately different in what they persist *and* in what
//! they refuse. A location is a directory: a wrong one fails at the first
//! write. A store is an address: a wrong one is a prefix that reads as an empty
//! table. So the store statements in [`super::kv_sql`] refuse changes the
//! location ones allow.
//!
//! Unlike the replication surface, **these changes are persisted**. They have
//! to be: a location added at runtime and forgotten at restart would leave
//! every table created into it unfindable. The command line and the statements
//! therefore differ in role — a flag is applied on top of what the pool file
//! already says, and a statement rewrites the file.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::row::row::{Column, Row};

use super::{LocationRole, PlacementPolicy, StorageManager, human_bytes, parse_bytes};

/// One tunable, for `SHOW STORAGE KEYS`.
pub struct Key {
    pub name: &'static str,
    pub help: &'static str,
}

pub const KEYS: &[Key] = &[
    Key {
        name: "policy",
        help: "how a new table's directory is chosen: primary | round-robin | free-space",
    },
    Key {
        name: "min_free",
        help: "a location below this much free space is skipped (e.g. 512MB, 2GiB)",
    },
];

/// Whether this statement belongs to the storage surface.
///
/// Checked before the DDL and DML prefixes so that `SHOW STORAGE` is never read
/// as a `SHOW` of something called `STORAGE`, and before the filter surface,
/// which owns a bare `SET`.
pub fn is_storage_statement(sql: &str) -> bool {
    let upper = sql.trim().to_ascii_uppercase();
    let upper = upper.trim_end_matches(';').trim_end();

    upper == "STORAGE"
        || upper.starts_with("STORAGE ")
        || upper == "SHOW STORAGE"
        || upper.starts_with("SHOW STORAGE ")
}

/// A STORAGE statement's `FOR DATABASE <name>` tail: the statement without
/// it, and the database named (an unquoted name folded to lower case, as
/// `CREATE DATABASE` folds it). Locations and stores are per database
/// (docs/storage-pools.md); the tail lets the operator, connected to the
/// default database, give another database its own.
pub fn for_database(sql: &str) -> Option<(&str, String)> {
    let s = sql.trim().trim_end_matches(';').trim_end();
    if !is_storage_statement(s) {
        return None;
    }
    let (head, name) = if s.len() >= 2 && s.ends_with('"') {
        let open = s[..s.len() - 1].rfind('"')?;
        (&s[..open], s[open + 1..s.len() - 1].to_string())
    } else {
        // SQL's own spaces, each one byte: a path may hold others (U+00A0).
        let at = s.rfind(|c: char| c.is_ascii_whitespace())?;
        (&s[..at], s[at + 1..].to_ascii_lowercase())
    };
    if name.is_empty() {
        return None;
    }
    // ASCII upper-casing keeps byte offsets, so they index `head` too.
    let upper = head.trim_end().to_ascii_uppercase();
    let before = upper.strip_suffix("DATABASE")?;
    let spaced = before.trim_end();
    if spaced.len() == before.len() {
        return None;
    }
    let before_for = spaced.strip_suffix("FOR")?;
    let rest = before_for.trim_end();
    if rest.len() == before_for.len() || rest.is_empty() {
        return None;
    }
    // The end of a path is no such tail: `'/mnt/x for database y'`.
    if ends_in_quotes(rest) {
        return None;
    }
    Some((&head[..rest.len()], name))
}

/// Whether the end of `text` is inside a quoted value.
fn ends_in_quotes(text: &str) -> bool {
    text.bytes().fold(None, |open, b| match open {
        Some(q) if q == b => None,
        None if b == b'\'' || b == b'"' => Some(b),
        _ => open,
    })
    .is_some()
}

/// The table `STORAGE MOVE TABLE <t> TO …` or `STORAGE PLACE TABLE <t> AT
/// …` names, read as those statements read it: what its owner may move.
pub fn placed_table(sql: &str) -> Option<String> {
    let statement = sql.trim().trim_end_matches(';').trim_end();
    let tokens = words(without_options(statement));
    if !tokens.first()?.eq_ignore_ascii_case("STORAGE") {
        return None;
    }
    let keyword = match tokens.get(1)?.to_ascii_uppercase().as_str() {
        "MOVE" => "TO",
        "PLACE" => "AT",
        _ => return None,
    };
    if tokens.get(2).is_some_and(|w| w.eq_ignore_ascii_case("PARTITION")) {
        return None;
    }
    table_and_path(&tokens, keyword).ok().map(|(table, _)| table)
}

/// Strips one layer of `'` or `"` quoting.
fn unquote(value: &str) -> &str {
    let value = value.trim();
    for quote in ['\'', '"'] {
        if value.len() >= 2 && value.starts_with(quote) && value.ends_with(quote) {
            return &value[1..value.len() - 1];
        }
    }
    value
}

/// The text of a word [`words`] gave: without its quotes, and the quote
/// written twice inside them as one.
fn quoted_text(word: &str) -> String {
    let bare = unquote(word);
    match word.trim().chars().next() {
        Some(quote @ ('\'' | '"')) if bare.len() + 2 == word.trim().len() => {
            bare.replace(&format!("{quote}{quote}"), &quote.to_string())
        }
        _ => bare.to_string(),
    }
}

/// The path a word names. In double quotes it came as a name does, its spaces
/// and punctuation stood in for (`sql_scan::stored_identifiers`).
fn path_text(word: &str) -> String {
    let text = quoted_text(word);
    if word.trim().starts_with('"') {
        return crate::core::sql_scan::shown_spaces(&text).into_owned();
    }
    text
}

/// Splits a statement into words, keeping a quoted run together. A quote
/// written twice inside one is part of it.
///
/// A path is quoted and may contain spaces, so splitting on whitespace alone
/// would cut `'/mnt/my disk'` in half — and the halves would be created as two
/// directories rather than rejected.
fn words(statement: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;

    let mut chars = statement.chars().peekable();
    while let Some(ch) = chars.next() {
        match quote {
            Some(q) => {
                current.push(ch);
                if ch == q && chars.peek() == Some(&q) {
                    current.push(q);
                    chars.next();
                } else if ch == q {
                    quote = None;
                    out.push(std::mem::take(&mut current));
                }
            }
            None if ch == '\'' || ch == '"' => {
                if !current.is_empty() {
                    out.push(std::mem::take(&mut current));
                }
                current.push(ch);
                quote = Some(ch);
            }
            None if ch.is_whitespace() => {
                if !current.is_empty() {
                    out.push(std::mem::take(&mut current));
                }
            }
            None => current.push(ch),
        }
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

/// Reads a `WITH (KEY = value, ...)` tail, if there is one.
fn with_options(statement: &str) -> Result<Vec<(String, String)>, String> {
    let Some(at) = with_clause_at(statement) else {
        return Ok(Vec::new());
    };
    let tail = statement[at + " WITH".len()..].trim();
    let inner = tail
        .strip_prefix('(')
        .and_then(|rest| rest.strip_suffix(')'))
        .ok_or("expected WITH (KEY = value, ...)")?;

    let mut out = Vec::new();
    for part in split_outside_quotes(inner, ',')? {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        // Only the first `=` splits, so a base64 value ending in `=` survives.
        let (key, value) = part.split_once('=').ok_or_else(|| {
            // The key, never the part. A `WITH (...)` list carries credentials
            // now, and this is the one parse error whose offending text can be
            // a secret — an error message is a log line.
            format!(
                "expected KEY = value in WITH (...), near {:?}",
                part.split_whitespace()
                    .next()
                    .unwrap_or("")
                    .to_ascii_uppercase()
            )
        })?;
        out.push((key.trim().to_ascii_lowercase(), unquote(value).to_string()));
    }
    Ok(out)
}

/// The last ` WITH ` that is not inside a quoted value: on a line of its own
/// and with nothing before its `(` too. Those were not seen, and the location
/// was added without its options.
///
/// A plain `rfind` finds one written *inside* a value — `SECRET_ACCESS_KEY =
/// 'a WITH b'` — and cuts the statement there, which shifts every option after
/// it. `without_options` has to agree with this exactly: if the two disagree
/// the positional words and the options come from different splits of one
/// statement, and the store is defined from halves of two readings.
fn with_clause_at(statement: &str) -> Option<usize> {
    let bytes = statement.as_bytes();
    let mut quote: Option<u8> = None;
    let mut found = None;
    for (index, &byte) in bytes.iter().enumerate() {
        match quote {
            Some(open) => {
                if byte == open {
                    quote = None;
                }
            }
            None => {
                if byte == b'\'' || byte == b'"' {
                    quote = Some(byte);
                } else if bytes[index..].len() >= 6
                    && byte.is_ascii_whitespace()
                    && bytes[index + 1..index + 5].eq_ignore_ascii_case(b"with")
                    && (bytes[index + 5].is_ascii_whitespace() || bytes[index + 5] == b'(')
                {
                    found = Some(index);
                }
            }
        }
    }
    found
}

/// Splits on `separator`, ignoring ones inside a quoted value.
///
/// `inner.split(',')` cut a value that contained one in half and read the
/// remainder as another option: a store defined with a truncated value and an
/// unknown key, or — before the keys were checked — a truncated value and
/// nothing said at all. A secret is exactly the kind of value that contains
/// punctuation nobody thought about.
fn split_outside_quotes(text: &str, separator: char) -> Result<Vec<&str>, String> {
    let mut out = Vec::new();
    let mut quote: Option<char> = None;
    let mut start = 0;
    for (index, ch) in text.char_indices() {
        match quote {
            Some(open) => {
                if ch == open {
                    quote = None;
                }
            }
            None if ch == '\'' || ch == '"' => quote = Some(ch),
            None if ch == separator => {
                out.push(&text[start..index]);
                start = index + ch.len_utf8();
            }
            None => {}
        }
    }
    if quote.is_some() {
        // Named without quoting it: the unterminated value may be the secret.
        return Err(
            "a quoted value in WITH (...) is not closed. A value cannot contain the quote \
             character it is wrapped in — there is no escape sequence — so wrap one \
             containing ' in \" instead, or the other way round"
                .to_string(),
        );
    }
    out.push(&text[start..]);
    Ok(out)
}

/// Cuts the `WITH (...)` tail off, so the words before it can be read
/// positionally.
fn without_options(statement: &str) -> &str {
    match with_clause_at(statement) {
        Some(at) => statement[..at].trim_end(),
        None => statement,
    }
}

/// The pool of the database the statement was issued against.
fn pool(database: &Arc<Database>) -> Result<&StorageManager, String> {
    if database.storage.root().is_none() {
        return Err("this database is in memory and has no storage locations".to_string());
    }
    Ok(&database.storage)
}

/// Runs a statement whose answer is lines of text.
pub async fn execute(sql: &str, database: &Arc<Database>) -> Result<Vec<String>, String> {
    let statement = sql.trim().trim_end_matches(';').trim_end();
    let bare = without_options(statement);
    let tokens = words(bare);
    let keyword = |index: usize| {
        tokens
            .get(index)
            .map(|w| w.to_ascii_uppercase())
            .unwrap_or_default()
    };

    if keyword(0) == "SHOW" {
        return show(&tokens, database);
    }
    // A customer-controlled database keeps every byte in its own encrypted
    // directory: another location or a key/value store would hold its rows
    // outside its key (docs/customer-keys.md).
    #[cfg(feature = "tde")]
    if let Some(root) = database.storage.root()
        && crate::core::tde::is_customer_controlled_dir(std::path::Path::new(&root))
    {
        return Err(
            "a customer-controlled database keeps its tables in its own encrypted directory: STORAGE \
             statements other than SHOW are refused"
                .to_string(),
        );
    }

    // `STORE` and `LOCATION` share the ADD/ALTER/DROP verbs, and the noun is
    // what tells them apart. Read before the location forms because
    // `location_argument` tolerates the noun being left out, so
    // `STORAGE ADD STORE archive ...` would otherwise be read as adding a
    // location called `STORE`.
    let noun = keyword(2);
    match keyword(1).as_str() {
        "ADD" if noun == "STORE" => {
            super::kv_sql::add_store(&tokens, with_options(statement)?, database)
        }
        "DROP" | "REMOVE" if noun == "STORE" => super::kv_sql::drop_store(&tokens, database),
        "ALTER" if noun == "STORE" => super::kv_sql::alter_store(statement, &tokens, database),
        "ADD" => add_location(statement, &tokens, database),
        "DROP" | "REMOVE" => drop_location(&tokens, database).await,
        "ENABLE" => set_enabled(&tokens, database, true),
        "DISABLE" => set_enabled(&tokens, database, false),
        "ALTER" => alter_location(statement, &tokens, database),
        "SET" => set(&tokens, database),
        "PLACE" => place_table(&tokens, database),
        "MOVE" => move_table(&tokens, database).await,
        "REBALANCE" => rebalance(&tokens, database).await,
        "" => Err(help()),
        other => Err(format!(
            "unknown STORAGE statement {:?}. Try SHOW STORAGE KEYS, or one of: \
             ADD LOCATION, DROP LOCATION, ENABLE LOCATION, DISABLE LOCATION, \
             ALTER LOCATION, ADD STORE, ALTER STORE, DROP STORE, SET, PLACE TABLE, \
             MOVE TABLE, REBALANCE",
            other
        )),
    }
}

fn help() -> String {
    "STORAGE needs a verb: ADD LOCATION, DROP LOCATION, ENABLE LOCATION, \
     DISABLE LOCATION, ALTER LOCATION, ADD STORE, ALTER STORE, DROP STORE, SET, \
     PLACE TABLE, MOVE TABLE, REBALANCE. \
     SHOW STORAGE lists what this database has."
        .to_string()
}

/// `STORAGE ADD LOCATION '<path>' [WITH (ROLE = ..., WEIGHT = ..., ENABLED = ...)]`
fn add_location(
    statement: &str,
    tokens: &[String],
    database: &Arc<Database>,
) -> Result<Vec<String>, String> {
    let path = location_argument(tokens, 2)?;
    let mut role = LocationRole::Primary;
    let mut weight = 1u32;
    let mut enabled = true;

    for (key, value) in with_options(statement)? {
        match key.as_str() {
            "role" => {
                role = LocationRole::parse(&value).ok_or_else(|| {
                    format!("unknown ROLE {:?}: expected primary or backup", value)
                })?
            }
            "weight" => {
                weight = value
                    .parse()
                    .map_err(|_| format!("WEIGHT must be a positive number, not {:?}", value))?
            }
            "enabled" => {
                enabled = matches!(
                    value.to_ascii_lowercase().as_str(),
                    "true" | "yes" | "on" | "1"
                )
            }
            other => {
                return Err(format!(
                    "unknown option {:?}: WITH accepts ROLE, WEIGHT and ENABLED",
                    other
                ));
            }
        }
    }

    let pool = pool(database)?;
    // One that is there already and waits for the operator's word.
    if let Some(lines) = pool.confirm_location(&path)? {
        return Ok(lines);
    }
    let added = pool.add_location(&path, role, weight, enabled)?;

    let mut lines = vec![format!(
        "added {} as a {} location (weight {}, {})",
        added,
        role.as_str(),
        weight,
        if enabled { "enabled" } else { "disabled" }
    )];
    if role == LocationRole::Backup {
        // Said plainly, because the alternative is an operator believing an
        // existing table is protected when it is not. Whether a file is
        // mirrored is settled when it is opened, and a table that is already
        // open cannot have its providers swapped underneath it.
        lines.push(
            "tables created from now on are mirrored; tables already open, and the \
             catalogue itself, are mirrored from the next restart. \
             SHOW STORAGE PLACEMENTS reports which is which"
                .to_string(),
        );
    }
    Ok(lines)
}

/// `STORAGE DROP LOCATION '<path>' [FORCE]`
async fn drop_location(tokens: &[String], database: &Arc<Database>) -> Result<Vec<String>, String> {
    let path = location_argument(tokens, 2)?;
    let force = tokens.last().is_some_and(|word| word.eq_ignore_ascii_case("FORCE")) && tokens.len() > 3;
    let pool = pool(database)?;
    let (removed, let_go) = pool.drop_location_as(&pool.as_named(&path), force)?;
    let mut lines = vec![format!("{} is no longer a storage location", removed)];
    // One whose files are in the database's own directory opens from there
    // with the next start. The rest are in no place the database knows: left
    // in the catalogue, each was looked for at every start and held the
    // forgetting of old transactions back for good.
    let root = pool.root().unwrap_or_default();
    let (here, gone): (Vec<String>, Vec<String>) =
        let_go.into_iter().partition(|table| super::operator_locations::in_own_directory(root, table));
    if !here.is_empty() {
        lines.push(format!(
            "table(s) recorded there open from the database's own directory with the next start: {}",
            here.join(", ")
        ));
    }
    if gone.is_empty() {
        return Ok(lines);
    }
    if !force {
        lines.push(format!(
            "table(s) recorded there are not open and have no files here: {}. DROP TABLE <name> FORCE takes one out of \
             the database",
            gone.join(", ")
        ));
        return Ok(lines);
    }
    let mut dropped = Vec::new();
    for table in gone {
        let exclusive = [(table.clone(), crate::core::mvcc::table_locks::TableMode::AccessExclusive)];
        let done = match database.lock_names(&exclusive, crate::core::mvcc::owner::ensure()).await {
            Ok(()) => database.drop_unopened(&table, true).await.map_err(|e| e.to_string()),
            Err(e) => Err(e),
        };
        match done {
            Ok(_) => dropped.push(table),
            Err(e) => lines.push(format!("table {table} is still in the catalogue ({e}); DROP TABLE <name> FORCE takes it out")),
        }
    }
    if !dropped.is_empty() {
        lines.push(format!(
            "table(s) recorded there are this database's no longer: {}. No file was deleted",
            dropped.join(", ")
        ));
    }
    Ok(lines)
}

/// `STORAGE ENABLE|DISABLE LOCATION '<path>'`
fn set_enabled(
    tokens: &[String],
    database: &Arc<Database>,
    enabled: bool,
) -> Result<Vec<String>, String> {
    let path = location_argument(tokens, 2)?;
    let pool = pool(database)?;
    let changed = pool.set_enabled(&pool.as_named(&path), enabled)?;
    Ok(vec![if enabled {
        format!("{} takes new tables again", changed)
    } else {
        format!(
            "{} keeps the tables it holds and takes no new ones",
            changed
        )
    }])
}

/// `STORAGE ALTER LOCATION '<path>' SET ROLE|WEIGHT = <value>`
fn alter_location(
    statement: &str,
    tokens: &[String],
    database: &Arc<Database>,
) -> Result<Vec<String>, String> {
    let path = location_argument(tokens, 2)?;

    // `SET key = value`, with or without spaces around the `=`.
    let upper = statement.to_ascii_uppercase();
    let at = upper
        .rfind(" SET ")
        .ok_or("expected STORAGE ALTER LOCATION '<path>' SET <key> = <value>")?;
    let assignment = statement[at + " SET ".len()..].trim();
    let (key, value) = assignment
        .split_once('=')
        .ok_or_else(|| format!("expected <key> = <value>, found {:?}", assignment))?;
    let key = key.trim().to_ascii_lowercase();
    let value = unquote(value);

    let pool = pool(database)?;
    let path = pool.as_named(&path);
    match key.as_str() {
        "role" => {
            let role = LocationRole::parse(value)
                .ok_or_else(|| format!("unknown role {:?}: expected primary or backup", value))?;
            let changed = pool.set_role(&path, role)?;
            Ok(vec![format!(
                "{} is now a {} location",
                changed,
                role.as_str()
            )])
        }
        "weight" => {
            let weight: u32 = value
                .trim()
                .parse()
                .map_err(|_| format!("weight must be a positive number, not {:?}", value))?;
            let changed = pool.set_weight(&path, weight)?;
            Ok(vec![format!("{} now has weight {}", changed, weight)])
        }
        other => Err(format!(
            "unknown location setting {:?}: a location has ROLE and WEIGHT",
            other
        )),
    }
}

/// `STORAGE SET POLICY = '<policy>'` / `STORAGE SET MIN_FREE = '<size>'`
fn set(tokens: &[String], database: &Arc<Database>) -> Result<Vec<String>, String> {
    // `SET k = v`, `SET k=v` and `SET k v` all arrive here; the `=` is dropped
    // and the remainder joined, so every spelling reads the same.
    let rest: Vec<String> = tokens.iter().skip(2).cloned().collect();
    if rest.is_empty() {
        return Err(format!(
            "STORAGE SET needs a key and a value. Keys: {}",
            KEYS.iter().map(|k| k.name).collect::<Vec<_>>().join(", ")
        ));
    }

    let joined = rest.join(" ");
    let (key, value) = match joined.split_once('=') {
        Some((key, value)) => (key.trim().to_string(), value.trim().to_string()),
        None => {
            let mut parts = joined.splitn(2, ' ');
            (
                parts.next().unwrap_or("").trim().to_string(),
                parts.next().unwrap_or("").trim().to_string(),
            )
        }
    };
    let value = unquote(&value).to_string();
    if value.is_empty() {
        return Err(format!("STORAGE SET {} needs a value", key));
    }

    let pool = pool(database)?;
    match key.to_ascii_lowercase().as_str() {
        "policy" => {
            let policy = PlacementPolicy::parse(&value).ok_or_else(|| {
                format!(
                    "unknown policy {:?}: expected one of {}",
                    value,
                    PlacementPolicy::names()
                )
            })?;
            pool.set_policy(policy);
            let next = pool.would_place().unwrap_or_default();
            Ok(vec![
                format!("placement policy is now {}", policy.as_str()),
                format!("the next table created would go to {}", next),
            ])
        }
        "min_free" | "min_free_bytes" | "minfree" => {
            let bytes = parse_bytes(&value).ok_or_else(|| {
                format!(
                    "{:?} is not a size; write it as 512MB, 2GiB or a plain byte count",
                    value
                )
            })?;
            pool.set_min_free_bytes(bytes);
            Ok(vec![format!(
                "locations with less than {} free are skipped",
                human_bytes(bytes)
            )])
        }
        other => Err(format!(
            "unknown storage setting {:?}. Keys: {}",
            other,
            KEYS.iter().map(|k| k.name).collect::<Vec<_>>().join(", ")
        )),
    }
}

/// `text` with this database's directories named as a customer may name them:
/// its own is `disk` (see [`own_directory`]), another is `location <n>`.
pub(crate) fn without_paths(text: &str, database: &Arc<Database>) -> String {
    match pool(database) {
        Ok(pool) => {
            let mut paths = pool.all_paths();
            for waiting in pool.unconfirmed() {
                if !paths.contains(&waiting.path) {
                    paths.push(waiting.path);
                }
            }
            masked(text, &paths)
        }
        Err(_) => text.to_string(),
    }
}

/// [`without_paths`] over `paths`, the database's own first.
pub(super) fn masked(text: &str, paths: &[String]) -> String {
    let mut paths: Vec<(usize, &String)> = paths.iter().enumerate().filter(|(_, p)| !p.is_empty()).collect();
    // The longest first: one may begin another.
    paths.sort_by_key(|(_, p)| std::cmp::Reverse(p.len()));
    let mut out = text.to_string();
    for (n, path) in paths {
        let name = if n == 0 { "disk".to_string() } else { format!("location {n}") };
        out = out.replace(path.as_str(), &name);
    }
    out
}

/// `STORAGE PLACE TABLE <name> AT '<path>'`
/// `disk` (or `file:`, `default`): this database's own directory, by name
/// rather than by path (a tenant never sees the server's paths). Anything
/// else as it is.
fn own_directory(target: String, database: &Arc<Database>) -> String {
    if matches!(target.trim().to_ascii_lowercase().as_str(), "disk" | "file" | "file:" | "default") {
        if let Ok(pool) = pool(database)
            && let Some(root) = pool.root()
        {
            return root.to_string();
        }
    }
    target
}

/// `backend` with its directory under the name the pool has it by.
fn as_named(pool: &StorageManager, backend: super::TableBackend) -> super::TableBackend {
    match backend {
        super::TableBackend::Directory(path) => super::TableBackend::Directory(pool.as_named(&path)),
        other => other,
    }
}

fn place_table(tokens: &[String], database: &Arc<Database>) -> Result<Vec<String>, String> {
    let (table, target) = table_and_path(tokens, "AT")?;
    if let Some(why) = super::table_name_refusal(&table, true) {
        return Err(why);
    }
    let target = own_directory(target, database);
    let pool = pool(database)?;
    let backend = as_named(pool, super::TableBackend::parse(&target));

    // A partitioned table never takes a placement (§3.1): its partitions
    // open from their map entries. Refused for one whose schema could not be
    // read too, which has no shell in `tables`.
    database
        .refuse_partitioned(&table, "STORAGE PLACE TABLE")
        .map_err(|e| e.to_string())?;
    // Held to the pin, against a CREATE (or RENAME, or DROP) of the name in
    // flight: `has_table` below is false until a CREATE installs its table,
    // so a pin set meanwhile changed the placement after the files had gone
    // where the old one said, and a CREATE that then failed forgot the new
    // pin as its own. Refused instead; the operator runs it again.
    let _claim = database.claim_name(&table).map_err(|e| e.to_string())?;
    if database.has_table(&table) {
        // Reported from the backend rather than the directory: `location_of`
        // is `None` for a table that is not in one, and falling back to the
        // root would tell an operator their key/value table's files are in the
        // database directory.
        let holds = pool
            .backend_of(&table)
            .map(|backend| match backend {
                super::TableBackend::Directory(path) => path,
                other => other.as_spec(),
            })
            .unwrap_or_else(|| pool.root().unwrap_or("").to_string());
        return Err(format!(
            "{} already exists and is on {}. Use STORAGE MOVE TABLE {} TO '{}' to move it",
            table, holds, table, target
        ));
    }

    // Checked here rather than when the table is created, because that is where
    // the operator can still do something about it. A pin to a store that does
    // not exist would otherwise surface as a table that will not open.
    if let super::TableBackend::KeyValue(store) = &backend {
        check_kv_store(database, store)?;
    }

    if let super::TableBackend::Directory(path) = &backend
        && !pool.takes_tables(path)
    {
        return Err(format!("{path} takes no new tables until the operator confirms it with STORAGE ADD LOCATION"));
    }

    pool.pin_backend(&table, &backend)?;
    Ok(vec![match &backend {
        super::TableBackend::Directory(path) => {
            format!("{table} will be created in {path} when it is created")
        }
        super::TableBackend::Memory => format!(
            "{table} will be created in memory when it is created: its rows will not survive a \
             restart, a backup or a relocation (the table itself does, and comes back empty)"
        ),
        super::TableBackend::KeyValue(store) => format!(
            "{table} will be created in key/value store '{store}' when it is created; a \
             backup copies it as of each snapshot, with no point-in-time replay"
        ),
    }])
}

/// Refuses a key/value store this server cannot open.
#[cfg(feature = "kv_storage")]
fn check_kv_store(database: &Arc<Database>, store: &str) -> Result<(), String> {
    if database.kv.has(store) {
        return Ok(());
    }
    let known = database.kv.names();
    Err(if known.is_empty() {
        format!(
            "no key/value store named '{store}': {} configures none",
            crate::core::storage::kv_registry::KV_FILE
        )
    } else {
        format!(
            "no key/value store named '{store}'. {} configures: {}",
            crate::core::storage::kv_registry::KV_FILE,
            known.join(", ")
        )
    })
}

#[cfg(not(feature = "kv_storage"))]
fn check_kv_store(_database: &Arc<Database>, store: &str) -> Result<(), String> {
    Err(format!(
        "cannot place a table on key/value store '{store}': this server was built without \
         the kv_storage feature"
    ))
}

/// `STORAGE MOVE TABLE <name> TO '<spec>'`
///
/// `<spec>` is a backend, exactly as `PLACE` takes one: a directory, `memory:`
/// or `kv:<store>`. The parse is what makes this a conversion rather than only
/// a relocation, and it has to happen before the string is normalised —
/// `normalize` is a path function, and running it over `kv:archive` would turn
/// a store name into a relative directory.
async fn move_table(tokens: &[String], database: &Arc<Database>) -> Result<Vec<String>, String> {
    // Refused by name: read as a table, `MOVE PARTITION t FOR (…)` would name a
    // table called "PARTITION" and fail for a reason that says nothing.
    if tokens
        .get(2)
        .is_some_and(|word| word.eq_ignore_ascii_case("PARTITION"))
    {
        // The statement path runs it as a reshape before this surface sees
        // it (`executor::execute_storage`, `reshape::parse_move`); this one
        // has no ACCESS EXCLUSIVE to run it under.
        return Err("STORAGE MOVE PARTITION is not supported through this storage command surface: it is a reshape, \
                    run as an SQL statement"
            .to_string());
    }
    let (table, target) = table_and_path(tokens, "TO")?;
    if let Some(why) = super::table_name_refusal(&table, false) {
        return Err(why);
    }
    let target = own_directory(target, database);
    let destination = as_named(pool(database)?, super::TableBackend::parse(&target));
    database
        .refuse_partitioned(&table, "STORAGE MOVE TABLE (a partition moves with MOVE PARTITION, in a later version)")
        .map_err(|e| e.to_string())?;

    // Checked here for the same reason `PLACE` checks it: this is where the
    // operator can still do something about a store that is not configured, and
    // the alternative is a copy that fails partway with the table already
    // removed from the live map.
    if let super::TableBackend::KeyValue(store) = &destination {
        check_kv_store(database, store)?;
    }

    super::relocate::move_table(database, &table, &destination).await
}

/// `STORAGE REBALANCE [DRY RUN]`
async fn rebalance(tokens: &[String], database: &Arc<Database>) -> Result<Vec<String>, String> {
    let dry = tokens
        .iter()
        .skip(2)
        .any(|word| word.eq_ignore_ascii_case("DRY"));
    // `REBALANCE PARTITIONS`: the partitioned tables' partitions, which the
    // whole-table rebalance never moves (docs/partitioning.md §6.3).
    if tokens
        .iter()
        .skip(2)
        .any(|word| word.eq_ignore_ascii_case("PARTITIONS") || word.eq_ignore_ascii_case("PARTITION"))
    {
        return super::relocate::rebalance_partitions(database, dry).await;
    }
    super::relocate::rebalance(database, dry).await
}

/// Reads `LOCATION '<path>'`, tolerating the keyword being left out.
fn location_argument(tokens: &[String], index: usize) -> Result<String, String> {
    let mut index = index;
    if tokens
        .get(index)
        .is_some_and(|word| word.eq_ignore_ascii_case("LOCATION"))
    {
        index += 1;
    }
    let path = tokens
        .get(index)
        .ok_or("expected a path, as LOCATION '/mnt/disk2'")?;
    // What follows was passed over: `AS BACKUP` made a primary location, and
    // the end of a path cut short was not missed.
    if let Some(more) = tokens.get(index + 1)
        && !(tokens.get(1).is_some_and(|verb| verb.eq_ignore_ascii_case("ALTER")) && more.eq_ignore_ascii_case("SET"))
        && !(tokens.get(1).is_some_and(|verb| verb.eq_ignore_ascii_case("DROP") || verb.eq_ignore_ascii_case("REMOVE"))
            && more.eq_ignore_ascii_case("FORCE")
            && tokens.len() == index + 2)
    {
        return Err(format!(
            "unexpected {more:?} after the path; a location's options are written WITH (ROLE = 'backup', WEIGHT = 2)"
        ));
    }
    let path = path_text(path);
    // The pool's file holds one path a line and keeps neither: another
    // directory was made and used.
    let whole = path.trim_end_matches(['/', '\\']);
    if !whole.is_empty() && super::normalize(whole) != whole {
        return Err(format!("a storage location's path cannot begin or end with a space or a quote: {path:?}"));
    }
    Ok(path)
}

/// Reads `TABLE <name> <keyword> '<path>'`.
fn table_and_path(tokens: &[String], keyword: &str) -> Result<(String, String), String> {
    let mut index = 2;
    if tokens
        .get(index)
        .is_some_and(|word| word.eq_ignore_ascii_case("TABLE"))
    {
        index += 1;
    }
    let table = tokens.get(index).ok_or_else(|| {
        format!(
            "expected a table name, as TABLE users {} '/mnt/disk2'",
            keyword
        )
    })?;
    let table = quoted_text(table).trim_matches('"').to_string();

    let at = tokens
        .iter()
        .position(|word| word.eq_ignore_ascii_case(keyword))
        .ok_or_else(|| format!("expected {} '<path>'", keyword))?;
    let path = tokens
        .get(at + 1)
        .ok_or_else(|| format!("expected a path after {}", keyword))?;

    Ok((table, path_text(path)))
}

// ---------------------------------------------------------------------------
// SHOW
// ---------------------------------------------------------------------------

fn show(tokens: &[String], database: &Arc<Database>) -> Result<Vec<String>, String> {
    let what = tokens
        .get(2)
        .map(|w| w.to_ascii_uppercase())
        .unwrap_or_default();
    let pool = pool(database)?;

    match what.as_str() {
        "" => Ok(summary(pool, database)),
        // Answered by `execute_structured`; reaching here means the caller did
        // not check `is_structured` first.
        "STATS" => Err("SHOW STORAGE STATS returns rows, not text".to_string()),
        "POLICY" => Ok(vec![
            format!("policy: {}", pool.policy().as_str()),
            format!("min free: {}", human_bytes(pool.min_free_bytes())),
            format!(
                "the next table created would go to {}",
                pool.would_place().unwrap_or_default()
            ),
        ]),
        "KEYS" => {
            let mut lines: Vec<String> = KEYS
                .iter()
                .map(|key| format!("{:<20} {}", key.name, key.help))
                .collect();
            let stores = super::kv_sql::tunable_help();
            if !stores.is_empty() {
                lines.push(String::new());
                lines.push(
                    "-- per key/value store, in WITH (...) or ALTER STORE ... SET".to_string(),
                );
                lines.extend(stores);
            }
            Ok(lines)
        }
        // `LOCATIONS`, `STORES` and `PLACEMENTS` return columns, not lines, and
        // are answered by `execute_structured`. Reaching here means the caller
        // did not check `is_structured` first.
        "LOCATIONS" | "PLACEMENTS" | "STORES" | "CACHES" => {
            Err(format!("SHOW STORAGE {} returns rows, not text", what))
        }
        other => Err(format!(
            "unknown SHOW STORAGE {:?}: try SHOW STORAGE, SHOW STORAGE LOCATIONS, \
             SHOW STORAGE STORES, SHOW STORAGE CACHES, SHOW STORAGE PLACEMENTS, SHOW STORAGE POLICY or \
             SHOW STORAGE KEYS",
            other
        )),
    }
}

/// How many tables each location actually holds right now.
///
/// Counted from the live table list resolved through the placement map, not
/// from the map alone: a table created before this database had a pool file has
/// no entry and is a root table. The map's own count is a floor, and reporting
/// it as the answer would show a root directory full of tables as empty.
fn table_counts(
    pool: &StorageManager,
    database: &Arc<Database>,
) -> std::collections::HashMap<String, u64> {
    let placed: std::collections::HashMap<String, String> = pool.placements().into_iter().collect();
    let root = pool.root().unwrap_or("").to_string();

    let mut counts = std::collections::HashMap::new();
    for name in database.table_names() {
        let at = placed
            .get(&name)
            .cloned()
            .unwrap_or_else(|| root.clone());
        *counts.entry(at).or_insert(0u64) += 1;
    }
    // A partitioned table counts once, at the root where phase 2a keeps all
    // its files, whether or not its shell is in `tables` (a broken one's may
    // not be).
    let unshelled = database
        .partitioned_tables_all()
        .iter()
        .filter(|table| !database.has_table(table.name()))
        .count() as u64;
    if unshelled > 0 {
        *counts.entry(root).or_insert(0u64) += unshelled;
    }
    counts
}

fn summary(pool: &StorageManager, database: &Arc<Database>) -> Vec<String> {
    let mut lines = Vec::new();
    lines.push(format!(
        "policy {}, min free {}",
        pool.policy().as_str(),
        human_bytes(pool.min_free_bytes())
    ));

    let counts = table_counts(pool, database);
    for report in pool.locations() {
        let tables = counts.get(&report.location.path).copied().unwrap_or(0);
        let space = match (report.available_bytes, report.total_bytes) {
            (Some(free), Some(total)) if total > 0 => format!(
                "{} free of {} ({}%)",
                human_bytes(free),
                human_bytes(total),
                (free as f64 / total as f64 * 100.0).round() as u64
            ),
            _ => "free space unknown".to_string(),
        };
        lines.push(format!(
            "{}{}: {}, weight {}, {} table(s), {}{}{}",
            report.location.path,
            if report.is_root {
                " (database directory)"
            } else {
                ""
            },
            report.location.role.as_str(),
            report.location.weight,
            tables,
            space,
            if report.location.enabled {
                ""
            } else {
                ", disabled"
            },
            if report.location.confirmed { "" } else { ", not confirmed by the operator: takes no new tables" },
        ));
    }
    let used = pool.all_paths();
    for waiting in pool.unconfirmed().iter().filter(|l| !used.contains(&l.path)) {
        lines.push(format!(
            "{}: {}, not confirmed by the operator and not used (STORAGE ADD LOCATION confirms it)",
            waiting.path,
            waiting.role.as_str()
        ));
    }
    // Listed beside the directories, because "where are this database's bytes"
    // has had two answers since a table could be placed on a store, and a
    // summary that shows only one of them reads as a complete one.
    lines.extend(super::kv_sql::summary_lines(database));
    lines
}

// ---------------------------------------------------------------------------
// The structured forms
// ---------------------------------------------------------------------------
//
// A console aligns and sorts columns and colours a location that is nearly
// full; turning "12.4 GiB free of 100 GiB (12%)" back into numbers with a
// regular expression works until someone improves the wording. So the two forms
// an operator actually reads programmatically return rows, and the rest return
// prose.

#[derive(Clone, Copy, PartialEq, Eq)]
enum Structured {
    /// Pool-wide state as `(metric, value, detail)`, the same shape
    /// `SHOW REPLICATION STATS` uses.
    Stats,
    Locations,
    /// A row per key/value store, which is the only way to read a store's
    /// settings back: `db_kv.cfg` is on the server's disk, and the client
    /// asking is usually not on that machine.
    Stores,
    /// A row per key/value store with a disk cache this server has open.
    Caches,
    Placements,
}

fn structured_kind(sql: &str) -> Option<Structured> {
    let sql = for_database(sql).map_or(sql, |(rest, _)| rest);
    // The rest is for what may be one: a long text is not copied to tell.
    if !crate::core::sql_scan::starts_with_keyword(sql.trim_start(), "SHOW") {
        return None;
    }
    let upper = sql
        .trim()
        .trim_end_matches(';')
        .trim_end()
        .to_ascii_uppercase();
    let normalised = upper.split_whitespace().collect::<Vec<_>>().join(" ");
    match normalised.as_str() {
        "SHOW STORAGE STATS" => Some(Structured::Stats),
        "SHOW STORAGE LOCATIONS" => Some(Structured::Locations),
        "SHOW STORAGE STORES" => Some(Structured::Stores),
        "SHOW STORAGE CACHES" => Some(Structured::Caches),
        "SHOW STORAGE PLACEMENTS" | "SHOW STORAGE TABLES" => Some(Structured::Placements),
        _ => None,
    }
}

/// Whether this statement is one of the structured forms.
pub fn is_structured(sql: &str) -> bool {
    structured_kind(sql).is_some()
}

/// The columns a structured form returns, or `None` for the text ones.
pub fn structured_fields(sql: &str) -> Option<Vec<(String, DbType)>> {
    let text = |name: &str| (name.to_string(), DbType::STRING);
    let number = |name: &str| (name.to_string(), DbType::I64);
    let flag = |name: &str| (name.to_string(), DbType::BOOL);

    Some(match structured_kind(sql)? {
        Structured::Stats => vec![text("metric"), text("value"), text("detail")],
        Structured::Locations => vec![
            text("location"),
            text("role"),
            number("weight"),
            flag("enabled"),
            flag("is_database_directory"),
            number("tables"),
            number("available_bytes"),
            number("total_bytes"),
        ],
        Structured::Stores => vec![
            text("store"),
            text("kind"),
            text("endpoint"),
            text("region"),
            text("bucket"),
            text("prefix"),
            text("addressing"),
            text("settings"),
            // Where the store's credentials come from — `store` or
            // `environment` — never what they are. A console that wants to show
            // which stores carry their own can; nothing can print the secret,
            // because nothing here has it.
            text("credentials"),
            number("tables"),
            flag("opened"),
            flag("supported"),
            text("lease"),
        ],
        Structured::Caches => vec![
            text("store"),
            number("entries"),
            number("bytes"),
            number("max_bytes"),
            number("hits"),
            number("misses"),
            number("hit_bytes"),
            number("writes"),
            number("evictions"),
            number("corrupt"),
            number("write_errors"),
            number("skipped"),
        ],
        Structured::Placements => vec![text("table_name"), text("location"), flag("mirrored")],
    })
}

/// The single column the text forms return.
pub fn result_fields() -> Vec<(String, DbType)> {
    vec![("storage".to_string(), DbType::STRING)]
}

pub fn execute_structured(sql: &str, database: &Arc<Database>) -> Result<Vec<u8>, String> {
    let kind = structured_kind(sql).ok_or_else(|| format!("not a structured form: `{}`", sql))?;
    let pool = pool(database)?;

    let rows = match kind {
        Structured::Stats => stats_rows(pool, database),
        Structured::Locations => location_rows(pool, database),
        Structured::Stores => store_rows(database),
        Structured::Caches => cache_rows(database),
        Structured::Placements => placement_rows(pool, database)?,
    };

    let mut out = vec![2u8];
    for row in &rows {
        row.extend_serialized(&mut out);
    }
    Ok(out)
}

/// Pool-wide state, as one row per figure.
///
/// The summary line is prose and a console would have to parse it; these are
/// the same facts as fields. Both exist for the reason `SHOW REPLICATION` has
/// both: prose is right for `psql` and a runbook, columns are right for
/// anything that sorts or colours them.
fn stats_rows(pool: &StorageManager, database: &Arc<Database>) -> Vec<Row> {
    let reports = pool.locations();
    let counts = table_counts(pool, database);

    let primaries = reports
        .iter()
        .filter(|r| r.location.role == LocationRole::Primary && r.location.takes_new())
        .count();
    let backups = reports
        .iter()
        .filter(|r| r.location.role == LocationRole::Backup && r.location.takes_new())
        .count();
    let disabled = reports.iter().filter(|r| !r.location.takes_new()).count();
    let unconfirmed = pool.unconfirmed().len();

    // Summed over the primaries only, and once per filesystem. Free space on a
    // backup is not space a new table can be created in; and two directories on
    // one disk report the same bytes, so adding both claims twice the room the
    // machine has — which is the number an operator decides against when asking
    // whether a database will fit.
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let free: u64 = reports
        .iter()
        .filter(|r| r.location.role == LocationRole::Primary)
        .filter(|r| {
            // Falls back to the path when the filesystem cannot be identified,
            // which counts every location separately — the same answer as
            // before, for the platform that has no better one.
            let key = super::filesystem_id(&r.location.path)
                .map(|id| format!("fs:{id}"))
                .unwrap_or_else(|| format!("path:{}", r.location.path));
            seen.insert(key)
        })
        .filter_map(|r| r.available_bytes)
        .sum();
    let tight = reports
        .iter()
        .filter(|r| r.location.role == LocationRole::Primary && r.location.takes_new())
        .filter(|r| {
            r.available_bytes
                .is_some_and(|free| free < pool.min_free_bytes())
        })
        .count();

    let mut out = Vec::new();
    let mut push = |metric: &str, value: String, detail: &str| {
        out.push(structured_row(&[
            Cell::Text(metric.to_string()),
            Cell::Text(value),
            Cell::Text(detail.to_string()),
        ]));
    };

    push(
        "policy",
        pool.policy().as_str().to_string(),
        "how a new table's directory is chosen",
    );
    push(
        "min_free_bytes",
        pool.min_free_bytes().to_string(),
        "a location below this is not chosen for new tables",
    );
    push(
        "root",
        pool.root().unwrap_or("").to_string(),
        "the database's own directory",
    );
    push(
        "locations",
        reports.len().to_string(),
        "directories in the pool",
    );
    push(
        "primaries",
        primaries.to_string(),
        "enabled locations that hold tables",
    );
    push(
        "backups",
        backups.to_string(),
        "enabled locations that receive a mirrored copy",
    );
    push(
        "disabled",
        disabled.to_string(),
        "locations taking no new tables",
    );
    push(
        "tables",
        counts.values().sum::<u64>().to_string(),
        "tables this database holds",
    );
    push(
        "free_bytes",
        free.to_string(),
        "free space across the primaries, one count per filesystem",
    );
    push(
        "locations_below_floor",
        tight.to_string(),
        "enabled primaries with less free space than the floor",
    );
    push(
        "next_placement",
        pool.would_place().unwrap_or_default(),
        "where a table created now would go",
    );
    if unconfirmed > 0 {
        push(
            "unconfirmed",
            unconfirmed.to_string(),
            "locations that wait for the operator's STORAGE ADD LOCATION",
        );
    }
    out
}

fn location_rows(pool: &StorageManager, database: &Arc<Database>) -> Vec<Row> {
    let counts = table_counts(pool, database);
    pool.locations()
        .into_iter()
        .map(|report| {
            let tables = counts.get(&report.location.path).copied().unwrap_or(0);
            structured_row(&[
                Cell::Text(report.location.path.clone()),
                Cell::Text(report.location.role.as_str().to_string()),
                Cell::Number(report.location.weight as u64),
                Cell::Flag(report.location.takes_new()),
                Cell::Flag(report.is_root),
                Cell::Number(tables),
                // Unknown free space is reported as zero here rather than as
                // NULL: this column is a number and a console sorts on it. The
                // text form says "unknown" in words.
                Cell::Number(report.available_bytes.unwrap_or(0)),
                Cell::Number(report.total_bytes.unwrap_or(0)),
            ])
        })
        .collect()
}

/// One row per configured key/value store.
///
/// `opened` is the column worth reading twice: a store this server has never
/// opened has never been contacted, so a wrong endpoint or an absent credential
/// has not been discovered yet — the definition is only ever proved by a table
/// on it.
#[cfg(feature = "kv_storage")]
fn store_rows(database: &Arc<Database>) -> Vec<Row> {
    // A directory store's endpoint is a path of the server.
    let paths = crate::core::policy_hooks::session_may_use(
        &database.name,
        crate::core::policy_hooks::ProcessSurface::StoragePaths,
    );
    database
        .kv
        .list()
        .into_iter()
        .map(|store| {
            let tables = super::kv_sql::tables_on(database, &store.name).len() as u64;
            let endpoint = if !paths && store.kind == "dir" { String::new() } else { store.endpoint };
            structured_row(&[
                Cell::Text(store.name),
                Cell::Text(store.kind),
                Cell::Text(endpoint),
                Cell::Text(store.region),
                Cell::Text(store.bucket),
                Cell::Text(store.prefix),
                Cell::Text(store.addressing),
                Cell::Text(store.settings),
                Cell::Text(store.credentials.to_string()),
                Cell::Number(tables),
                Cell::Flag(store.opened),
                Cell::Flag(store.supported),
                Cell::Text(store.lease),
            ])
        })
        .collect()
}

#[cfg(feature = "kv_storage")]
fn cache_rows(database: &Arc<Database>) -> Vec<Row> {
    database
        .kv
        .disk_caches()
        .into_iter()
        .map(|(store, s)| {
            structured_row(&[
                Cell::Text(store),
                Cell::Number(s.entries),
                Cell::Number(s.bytes),
                Cell::Number(s.max_bytes),
                Cell::Number(s.hits),
                Cell::Number(s.misses),
                Cell::Number(s.hit_bytes),
                Cell::Number(s.writes),
                Cell::Number(s.evictions),
                Cell::Number(s.corrupt),
                Cell::Number(s.write_errors),
                Cell::Number(s.skipped),
            ])
        })
        .collect()
}

#[cfg(not(feature = "kv_storage"))]
fn cache_rows(_database: &Arc<Database>) -> Vec<Row> {
    Vec::new()
}

/// No stores exist in a build without the feature, so the form is empty rather
/// than an error: a console that lists them should show nothing, not fail.
#[cfg(not(feature = "kv_storage"))]
fn store_rows(_database: &Arc<Database>) -> Vec<Row> {
    Vec::new()
}

fn placement_rows(pool: &StorageManager, database: &Arc<Database>) -> Result<Vec<Row>, String> {
    let root = pool.root().unwrap_or("").to_string();
    let placed: std::collections::HashMap<String, String> = pool.placements().into_iter().collect();

    // A partitioned table whose schema could not be read has no shell; it
    // is still a table, at the root.
    let mut names: Vec<String> = database.relation_names();
    // Placements for tables that do not exist are worth showing rather than
    // hiding: a pinned name is how `STORAGE PLACE TABLE` works before the table
    // is created, and a leftover entry is something an operator wants to see.
    for name in placed.keys() {
        if !names.contains(name) {
            names.push(name.clone());
        }
    }
    names.sort_unstable();

    // Asked of the table's own provider rather than of the pool. Whether a
    // file is mirrored is decided when it is opened, so a backup location added
    // after a table was opened does not apply to it — and a column that
    // reported the pool's intent would say a table was protected when it is
    // not. A name with no table yet (a `STORAGE PLACE TABLE` pin) has nothing
    // to ask, so it reports what it *will* get.
    let intended = !pool.mirrors().is_empty();
    names
        .into_iter()
        .map(|name| {
            let at = placed.get(&name).cloned().unwrap_or_else(|| root.clone());
            let mirrored = match database.relation(&name) {
                // Never mirrored: a pool with mirrors refuses partitioned
                // tables, and its partitions' files are in the root (§3.1).
                Some(crate::core::database::Relation::Partitioned(_)) => false,
                // An orphan shell errs rather than reading as unmirrored.
                Some(crate::core::database::Relation::Plain(table)) => {
                    table.io_rows().map_err(|e| e.to_string())?.backup_count() > 0
                }
                None => intended,
            };
            Ok(structured_row(&[Cell::Text(name), Cell::Text(at), Cell::Flag(mirrored)]))
        })
        .collect()
}

enum Cell {
    Text(String),
    Number(u64),
    Flag(bool),
}

/// Builds one result row out of cells, in the same encoding a table row uses.
fn structured_row(cells: &[Cell]) -> Row {
    let mut columns = smallvec::SmallVec::new();
    for (index, cell) in cells.iter().enumerate() {
        let (column_type, bytes): (DbType, Vec<u8>) = match cell {
            Cell::Text(text) => (DbType::STRING, text.as_bytes().to_vec()),
            Cell::Number(value) => (
                DbType::I64,
                crate::core::value_codec::count_as_bigint(*value)
                    .to_le_bytes()
                    .to_vec(),
            ),
            Cell::Flag(value) => (DbType::BOOL, vec![*value as u8]),
        };
        let mut block = crate::memory_pool::MEMORY_POOL.acquire(bytes.len());
        block.into_slice_mut().copy_from_slice(&bytes);
        columns.push(Column {
            schema_id: crate::core::row::row::schema_id_of(index as u64),
            data: block,
            column_type,
        });
    }
    Row {
        position: 0,
        columns,
        length: 0,
    }
}

/// Wraps text lines in the result encoding a client reads as one column.
pub fn text_result(lines: &[String]) -> Vec<u8> {
    let mut result = vec![2u8];
    for line in lines {
        let mut block = crate::memory_pool::MEMORY_POOL.acquire(line.len());
        block.into_slice_mut().copy_from_slice(line.as_bytes());
        let row = Row {
            position: 0,
            columns: smallvec::smallvec![Column {
                schema_id: 0,
                data: block,
                column_type: DbType::STRING,
            }],
            length: 0,
        };
        row.extend_serialized(&mut result);
    }
    result
}
