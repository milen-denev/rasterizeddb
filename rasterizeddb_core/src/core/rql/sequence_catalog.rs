//! `CREATE SEQUENCE`, `ALTER SEQUENCE`, `DROP SEQUENCE`, and where those
//! sequences are kept.
//!
//! A sequence is a row of the system table [`SEQUENCE_TABLE`]: its parameters
//! and `last_value`/`is_called`, as PostgreSQL's sequence relation holds them.
//! The row is created and dropped in the statement's transaction, as a view's
//! is (`rql::views`). The counter itself lives in memory
//! (`sequence::ExplicitSequence`) and is written ahead of itself by
//! [`flush`]: the row says a value up to [`sequence::RESERVE_AHEAD`] steps past
//! the last one handed out, so a crash resumes past every value a client
//! could have seen, leaving a gap as PostgreSQL's does.

use std::sync::atomic::Ordering;

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::rql::sequence::{self, ExplicitSequence};

/// The system table sequences are kept in.
pub const SEQUENCE_TABLE: &str = "__rdb_sequences";

const SEQUENCE_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_sequences (name TEXT PRIMARY KEY, data_type TEXT NOT NULL, \
     increment BIGINT NOT NULL, minvalue BIGINT NOT NULL, maxvalue BIGINT NOT NULL, start_value BIGINT NOT NULL, \
     cache_size BIGINT NOT NULL, cycle BOOLEAN NOT NULL, last_value BIGINT NOT NULL, is_called BOOLEAN NOT NULL, \
     owned_by TEXT NOT NULL)";

/// A refusal: its SQLSTATE and message.
pub type Refusal = (&'static str, String);

/// A sequence's definition, as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceDef {
    pub name: String,
    pub data_type: String,
    pub increment: i64,
    pub min: i64,
    pub max: i64,
    pub start: i64,
    pub cache: i64,
    pub cycle: bool,
    pub last_value: i64,
    pub is_called: bool,
    /// `table.column` of `OWNED BY`, or "".
    pub owned_by: String,
}

/// The options of `CREATE` or `ALTER SEQUENCE`, each as written (`None` when
/// absent; `Some(None)` for `NO MINVALUE` and the like).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SequenceOptions {
    pub data_type: Option<String>,
    pub increment: Option<i64>,
    pub min: Option<Option<i64>>,
    pub max: Option<Option<i64>>,
    pub start: Option<i64>,
    /// `RESTART [WITH n]`: `Some(None)` restarts at `START`.
    pub restart: Option<Option<i64>>,
    pub cache: Option<i64>,
    pub cycle: Option<bool>,
    /// `OWNED BY t.c` (`Some("t.c")`) or `OWNED BY NONE` (`Some("")`).
    pub owned_by: Option<String>,
}

/// A sequence statement, parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SequenceStatement {
    Create { name: String, if_not_exists: bool, options: SequenceOptions },
    Alter { name: String, if_exists: bool, options: SequenceOptions, rename_to: Option<String> },
    Drop { names: Vec<String>, if_exists: bool, cascade: bool },
}

/// The bounds of a sequence's type.
fn type_bounds(data_type: &str) -> Option<(i64, i64)> {
    Some(match data_type {
        "smallint" => (i16::MIN as i64, i16::MAX as i64),
        "integer" => (i32::MIN as i64, i32::MAX as i64),
        "bigint" => (i64::MIN, i64::MAX),
        _ => return None,
    })
}

/// A type name as `AS` writes it, in PostgreSQL's spelling.
fn type_name(word: &str) -> Option<&'static str> {
    Some(match word.to_ascii_lowercase().as_str() {
        "smallint" | "int2" => "smallint",
        "integer" | "int" | "int4" => "integer",
        "bigint" | "int8" => "bigint",
        _ => return None,
    })
}

/// Splits a statement into words, keeping a quoted name whole and `,`/`.`
/// apart.
fn words(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
        } else if b == b'"' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
            out.push(sql[i..end].to_string());
            i = end;
        } else if b == b',' || b == b'.' || b == b';' {
            out.push((b as char).to_string());
            i += 1;
        } else {
            let start = i;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() && !matches!(bytes[i], b',' | b'.' | b';' | b'"') {
                i += 1;
            }
            out.push(sql[start..i].to_string());
        }
    }
    out
}

/// A name word: a quoted one as written, an unquoted one lowercased.
fn name_of(word: &str) -> String {
    if word.starts_with('"') && word.ends_with('"') && word.len() >= 2 {
        word[1..word.len() - 1].replace("\"\"", "\"")
    } else {
        word.to_ascii_lowercase()
    }
}

struct Words {
    w: Vec<String>,
    at: usize,
}

impl Words {
    fn peek(&self) -> Option<&str> {
        self.w.get(self.at).map(String::as_str)
    }
    fn eat(&mut self, kw: &str) -> bool {
        if self.peek().is_some_and(|w| w.eq_ignore_ascii_case(kw)) {
            self.at += 1;
            true
        } else {
            false
        }
    }
    fn eat_all(&mut self, kws: &[&str]) -> bool {
        let saved = self.at;
        if kws.iter().all(|k| self.eat(k)) {
            true
        } else {
            self.at = saved;
            false
        }
    }
    /// A possibly qualified name: its last segment.
    fn name(&mut self) -> Option<String> {
        let mut name = name_of(self.w.get(self.at)?);
        self.at += 1;
        while self.peek() == Some(".") {
            self.at += 1;
            name = name_of(self.w.get(self.at)?);
            self.at += 1;
        }
        Some(name)
    }
    fn number(&mut self, what: &str) -> Result<i64, Refusal> {
        let word = self.w.get(self.at).cloned().unwrap_or_default();
        self.at += 1;
        word.trim_start_matches('+')
            .parse::<i64>()
            .map_err(|_| ("22023", format!("{what} must be an integer, not \"{word}\"")))
    }
    fn done(&self) -> bool {
        self.at >= self.w.len() || (self.peek() == Some(";") && self.at + 1 == self.w.len())
    }
}

/// Parses `CREATE SEQUENCE`, `ALTER SEQUENCE` and `DROP SEQUENCE`; `None` for
/// any other statement.
pub fn parse_sequence_statement(sql: &str) -> Option<Result<SequenceStatement, Refusal>> {
    // Every statement is asked, and an INSERT can hold megabytes.
    let first = sql.trim_start();
    if !["CREATE", "ALTER", "DROP"].iter().any(|k| first.get(..k.len()).is_some_and(|w| w.eq_ignore_ascii_case(k))) {
        return None;
    }
    let mut w = Words { w: words(sql.trim()), at: 0 };
    if w.eat("CREATE") {
        let temporary = w.eat("TEMP") || w.eat("TEMPORARY");
        w.eat("UNLOGGED");
        if !w.eat("SEQUENCE") {
            return None;
        }
        if temporary {
            return Some(Err(("0A000", "CREATE TEMPORARY SEQUENCE is not supported yet".to_string())));
        }
        let if_not_exists = w.eat_all(&["IF", "NOT", "EXISTS"]);
        let Some(name) = w.name().filter(|n| !n.is_empty()) else {
            return Some(Err(("42601", "syntax error in CREATE SEQUENCE: expected a name".to_string())));
        };
        return Some(options(&mut w, false).map(|options| SequenceStatement::Create { name, if_not_exists, options }));
    }
    if w.eat("ALTER") {
        if !w.eat("SEQUENCE") {
            return None;
        }
        let if_exists = w.eat_all(&["IF", "EXISTS"]);
        let Some(name) = w.name() else {
            return Some(Err(("42601", "syntax error in ALTER SEQUENCE: expected a name".to_string())));
        };
        if w.eat_all(&["RENAME", "TO"]) {
            let Some(to) = w.name().filter(|n| !n.is_empty()) else {
                return Some(Err(("42601", "syntax error in ALTER SEQUENCE: expected the new name".to_string())));
            };
            return Some(Ok(SequenceStatement::Alter { name, if_exists, options: SequenceOptions::default(), rename_to: Some(to) }));
        }
        return Some(options(&mut w, true).map(|options| SequenceStatement::Alter { name, if_exists, options, rename_to: None }));
    }
    if w.eat("DROP") {
        if !w.eat("SEQUENCE") {
            return None;
        }
        let if_exists = w.eat_all(&["IF", "EXISTS"]);
        let mut names = Vec::new();
        loop {
            let Some(name) = w.name() else {
                return Some(Err(("42601", "syntax error in DROP SEQUENCE: expected a name".to_string())));
            };
            names.push(name);
            if !w.eat(",") {
                break;
            }
        }
        let cascade = w.eat("CASCADE");
        if !cascade {
            w.eat("RESTRICT");
        }
        if !w.done() {
            return Some(Err(("42601", format!("syntax error at or near \"{}\"", w.peek().unwrap_or("")))));
        }
        return Some(Ok(SequenceStatement::Drop { names, if_exists, cascade }));
    }
    None
}

fn options(w: &mut Words, alter: bool) -> Result<SequenceOptions, Refusal> {
    let mut o = SequenceOptions::default();
    while !w.done() {
        if w.eat("AS") {
            let word = w.w.get(w.at).cloned().unwrap_or_default();
            w.at += 1;
            o.data_type = Some(
                type_name(&word)
                    .ok_or_else(|| ("22023", "sequence type must be smallint, integer, or bigint".to_string()))?
                    .to_string(),
            );
        } else if w.eat("INCREMENT") {
            w.eat("BY");
            o.increment = Some(w.number("INCREMENT")?);
        } else if w.eat_all(&["NO", "MINVALUE"]) {
            o.min = Some(None);
        } else if w.eat_all(&["NO", "MAXVALUE"]) {
            o.max = Some(None);
        } else if w.eat_all(&["NO", "CYCLE"]) {
            o.cycle = Some(false);
        } else if w.eat("MINVALUE") {
            o.min = Some(Some(w.number("MINVALUE")?));
        } else if w.eat("MAXVALUE") {
            o.max = Some(Some(w.number("MAXVALUE")?));
        } else if w.eat("START") {
            w.eat("WITH");
            o.start = Some(w.number("START")?);
        } else if alter && w.eat("RESTART") {
            if w.eat("WITH") || w.peek().is_some_and(|p| p.trim_start_matches(['-', '+']).starts_with(|c: char| c.is_ascii_digit())) {
                o.restart = Some(Some(w.number("RESTART")?));
            } else {
                o.restart = Some(None);
            }
        } else if w.eat("CACHE") {
            o.cache = Some(w.number("CACHE")?);
        } else if w.eat("CYCLE") {
            o.cycle = Some(true);
        } else if w.eat_all(&["OWNED", "BY"]) {
            if w.eat("NONE") {
                o.owned_by = Some(String::new());
            } else {
                let mut parts = vec![name_of(w.w.get(w.at).map(String::as_str).unwrap_or(""))];
                w.at += 1;
                while w.eat(".") {
                    parts.push(name_of(w.w.get(w.at).map(String::as_str).unwrap_or("")));
                    w.at += 1;
                }
                if parts.len() < 2 {
                    return Err(("42601", "OWNED BY names a column as table.column".to_string()));
                }
                let n = parts.len();
                o.owned_by = Some(format!("{}.{}", parts[n - 2], parts[n - 1]));
            }
        } else {
            return Err(("42601", format!("syntax error at or near \"{}\"", w.peek().unwrap_or(""))));
        }
    }
    Ok(o)
}

/// The definition `options` give a new sequence `name`, with PostgreSQL's
/// defaults and checks (22023).
pub fn definition_of(name: &str, options: &SequenceOptions) -> Result<SequenceDef, Refusal> {
    let mut def = SequenceDef {
        name: name.to_string(),
        data_type: "bigint".to_string(),
        increment: 1,
        min: 1,
        max: i64::MAX,
        start: 1,
        cache: 1,
        cycle: false,
        last_value: 1,
        is_called: false,
        owned_by: String::new(),
    };
    apply(&mut def, options, true)?;
    Ok(def)
}

/// `options` applied to `def`: a new one's (`create`) or an `ALTER`'s.
pub fn apply(def: &mut SequenceDef, options: &SequenceOptions, create: bool) -> Result<(), Refusal> {
    let type_changed = options.data_type.is_some();
    if let Some(t) = &options.data_type {
        def.data_type = t.clone();
    }
    let (type_min, type_max) = type_bounds(&def.data_type).unwrap_or((i64::MIN, i64::MAX));
    if let Some(inc) = options.increment {
        if inc == 0 {
            return Err(("22023", "INCREMENT must not be zero".to_string()));
        }
        def.increment = inc;
    }
    let ascending = def.increment > 0;
    match options.min {
        Some(Some(v)) => def.min = v,
        Some(None) => def.min = if ascending { 1 } else { type_min },
        None if create || type_changed => def.min = if ascending { 1 } else { type_min },
        None => {}
    }
    match options.max {
        Some(Some(v)) => def.max = v,
        Some(None) => def.max = if ascending { type_max } else { -1 },
        None if create || type_changed => def.max = if ascending { type_max } else { -1 },
        None => {}
    }
    if def.min < type_min || def.max > type_max {
        let (which, value) = if def.min < type_min { ("MINVALUE", def.min) } else { ("MAXVALUE", def.max) };
        return Err(("22023", format!("{which} ({value}) is out of range for sequence data type {}", def.data_type)));
    }
    if def.min >= def.max {
        return Err(("22023", format!("MINVALUE ({}) must be less than MAXVALUE ({})", def.min, def.max)));
    }
    match options.start {
        Some(v) => def.start = v,
        None if create => def.start = if ascending { def.min } else { def.max },
        None => {}
    }
    if def.start < def.min {
        return Err(("22023", format!("START value ({}) cannot be less than MINVALUE ({})", def.start, def.min)));
    }
    if def.start > def.max {
        return Err(("22023", format!("START value ({}) cannot be greater than MAXVALUE ({})", def.start, def.max)));
    }
    if let Some(cache) = options.cache {
        if cache < 1 {
            return Err(("22023", format!("CACHE ({cache}) must be greater than zero")));
        }
        def.cache = cache;
    }
    if let Some(cycle) = options.cycle {
        def.cycle = cycle;
    }
    if let Some(owned) = &options.owned_by {
        def.owned_by = owned.clone();
    }
    if create {
        def.last_value = def.start;
        def.is_called = false;
    }
    if let Some(restart) = options.restart {
        let value = restart.unwrap_or(def.start);
        if value < def.min || value > def.max {
            return Err((
                "22023",
                format!("RESTART value ({value}) cannot be outside MINVALUE ({}) and MAXVALUE ({})", def.min, def.max),
            ));
        }
        def.last_value = value;
        def.is_called = false;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------

/// Runs `sql` in `tx`, or on a task of its own as a statement of its own;
/// boxed, as `views::run` is and for its reason.
fn run(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let database = database.clone();
    let sql = sql.to_string();
    Box::pin(async move {
        // Not inherited by the task spawned below, and taken along (`flush`).
        // Asked in here: the scope is around this future, and not around the
        // call that made it.
        #[cfg(feature = "sharding_raft")]
        let uncaptured = crate::core::shard::certified::is_uncaptured();
        let most = crate::core::cancel::locks_most();
        let purpose = recognize_query_purpose(&sql).ok_or_else(|| format!("could not parse: {sql}"))?;
        let response = match tx {
            Some(tx) => crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, executor::execute_in_txn(purpose, database, tx)).await,
            None => {
                let work = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Statement, purpose, database);
                #[cfg(feature = "sharding_raft")]
                let work: std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + Send>> = if uncaptured {
                    Box::pin(crate::core::shard::certified::uncaptured(work))
                } else {
                    Box::pin(work)
                };
                let work: std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + Send>> = match most {
                    Some(most) => Box::pin(crate::core::cancel::locks_at_most(most, work)),
                    None => Box::pin(work),
                };
                tokio::spawn(work).await.map_err(|e| format!("the sequence catalogue statement did not finish: {e}"))?
            }
        };
        if response.first() == Some(&3) {
            return Err(String::from_utf8_lossy(&response[1..]).to_string());
        }
        Ok(response)
    })
}

/// The sequences `tx` sees, by name (all of them for `None`).
pub async fn load(database: &Arc<Database>, names: Option<&[String]>, tx: Option<TxId>) -> Result<Vec<SequenceDef>, String> {
    if !database.has_table(SEQUENCE_TABLE) {
        return Ok(Vec::new());
    }
    let filter = match names {
        Some([]) => return Ok(Vec::new()),
        Some(names) => format!(
            " WHERE name IN ({})",
            names.iter().map(|n| crate::auth::quote(n)).collect::<Vec<_>>().join(", ")
        ),
        None => String::new(),
    };
    let sql = format!(
        "SELECT name, data_type, increment, minvalue, maxvalue, start_value, cache_size, cycle, last_value, \
         is_called, owned_by FROM {SEQUENCE_TABLE}{filter}"
    );
    let response = run(database, &sql, tx).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let bytes = |i: usize| row.columns.get(i).map(|c| c.data.into_slice().to_vec()).unwrap_or_default();
        let text = |i: usize| String::from_utf8_lossy(&bytes(i)).into_owned();
        let int = |i: usize| {
            let b = bytes(i);
            <[u8; 8]>::try_from(b.as_slice()).map(i64::from_le_bytes).unwrap_or(0)
        };
        let flag = |i: usize| bytes(i).first().copied().unwrap_or(0) != 0;
        out.push(SequenceDef {
            name: text(0),
            data_type: text(1),
            increment: int(2),
            min: int(3),
            max: int(4),
            start: int(5),
            cache: int(6),
            cycle: flag(7),
            last_value: int(8),
            is_called: flag(9),
            owned_by: text(10),
        });
    }
    Ok(out)
}

/// Writes `def` (a new row, or the one under `previous`'s name replaced).
pub async fn store(database: &Arc<Database>, def: &SequenceDef, previous: Option<&str>, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    if !database.has_table(SEQUENCE_TABLE) {
        run(database, SEQUENCE_TABLE_DDL, None).await?;
    }
    let sql = match previous {
        Some(previous) => format!(
            "UPDATE {SEQUENCE_TABLE} SET name = {}, data_type = {}, increment = {}, minvalue = {}, maxvalue = {}, \
             start_value = {}, cache_size = {}, cycle = {}, last_value = {}, is_called = {}, owned_by = {} WHERE name = {}",
            quote(&def.name),
            quote(&def.data_type),
            def.increment,
            def.min,
            def.max,
            def.start,
            def.cache,
            def.cycle,
            def.last_value,
            def.is_called,
            quote(&def.owned_by),
            quote(previous)
        ),
        None => format!(
            "INSERT INTO {SEQUENCE_TABLE} (name, data_type, increment, minvalue, maxvalue, start_value, cache_size, \
             cycle, last_value, is_called, owned_by) VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
            quote(&def.name),
            quote(&def.data_type),
            def.increment,
            def.min,
            def.max,
            def.start,
            def.cache,
            def.cycle,
            def.last_value,
            def.is_called,
            quote(&def.owned_by)
        ),
    };
    run(database, &sql, tx).await?;
    Ok(())
}

/// Deletes the sequence `name`'s row.
pub async fn remove(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), String> {
    let sql = format!("DELETE FROM {SEQUENCE_TABLE} WHERE name = {}", crate::auth::quote(name));
    run(database, &sql, tx).await.map(|_| ())
}

/// The in-memory counter for `def`, as its row says: resumed at its
/// reservation, so nothing handed out before a restart is handed out again.
pub fn register(database: &Database, def: &SequenceDef) {
    sequence::register_explicit(database.id, &def.name, counter_of(def));
}

/// The counter `def`'s row says, not registered yet.
fn counter_of(def: &SequenceDef) -> ExplicitSequence {
    ExplicitSequence {
        data_type: def.data_type.clone(),
        increment: def.increment,
        min: def.min,
        max: def.max,
        start: def.start,
        cache: def.cache,
        cycle: def.cycle,
        last: std::sync::atomic::AtomicI64::new(def.last_value),
        called: std::sync::atomic::AtomicBool::new(def.is_called),
        reserved: std::sync::atomic::AtomicI64::new(if def.is_called {
            def.last_value
        } else {
            def.last_value.saturating_sub(def.increment)
        }),
        log_cnt: std::sync::atomic::AtomicI64::new(0),
    }
}

/// The databases whose sequences this process has read, by id.
static LOADED: std::sync::LazyLock<dashmap::DashMap<u64, ()>> = std::sync::LazyLock::new(dashmap::DashMap::new);

/// Held while the sequences of a database are read: two sessions that did it
/// at once would each take up the prepared transactions.
static LOADING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Reads every committed sequence into memory, once per process, before a
/// statement may take a value from one.
pub async fn ensure_loaded(database: &Arc<Database>) -> Result<(), String> {
    if LOADED.contains_key(&database.id) || !database.has_table(SEQUENCE_TABLE) {
        return Ok(());
    }
    let _loading = LOADING.lock().await;
    if LOADED.contains_key(&database.id) {
        return Ok(());
    }
    // Listed before the committed rows are read: one that ends meanwhile is
    // found among them, or here.
    #[cfg(feature = "sharding_2pc")]
    let prepared = prepared_before_start(database);
    let committed = load(database, None, None).await?;
    // Read before a counter is registered: from then on the end of any
    // statement may write a reservation, which would look like a change of the
    // prepared transaction's.
    #[cfg(feature = "sharding_2pc")]
    let mut changed: Vec<(TxId, Vec<SequenceDef>)> = Vec::new();
    #[cfg(feature = "sharding_2pc")]
    for tx in prepared {
        match seen_by_prepared(database, tx).await {
            Ok(seen) => changed.push((tx, seen)),
            Err(e) => {
                log::warn!("Database \"{}\": the sequences that prepared transaction {tx} changed could not be read: {e}", database.name)
            }
        }
    }
    for def in &committed {
        if sequence::explicit(database.id, &def.name).is_none() {
            register(database, def);
        }
    }
    #[cfg(feature = "sharding_2pc")]
    for (tx, seen) in &changed {
        take_up_prepared(database, &committed, seen, *tx);
    }
    LOADED.insert(database.id, ());
    Ok(())
}

/// The transactions that were prepared before this start. What those of this
/// process changed is known ([`IN_BLOCKS`]).
#[cfg(feature = "sharding_2pc")]
fn prepared_before_start(database: &Database) -> Vec<TxId> {
    if database.location.is_none() {
        return Vec::new();
    }
    match database.prepared() {
        Ok(all) => all.into_values().filter(|tx| *tx < database.transactions.opened_at()).collect(),
        Err(e) => {
            log::warn!("Database \"{}\": its prepared transactions could not be read: {e}", database.name);
            Vec::new()
        }
    }
}

/// The sequences as `tx`, prepared before this start, sees them.
#[cfg(feature = "sharding_2pc")]
async fn seen_by_prepared(database: &Arc<Database>, tx: TxId) -> Result<Vec<SequenceDef>, String> {
    use crate::core::mvcc::owner::{OwnerKind, statement};
    // An owner of this read alone: it would leave the transaction with a
    // table lock more, kept to its end. And snapshots of its own: this runs
    // inside the first statement that names a sequence, whose reads, and those
    // of the next prepared transaction, would share the one taken here.
    let read = statement(&database.transactions, &database.row_locks, OwnerKind::Statement, load(database, None, Some(tx)));
    crate::core::rql::statement_snapshot::apart(read).await
}

/// The sequences whose rows `tx`, prepared before this start, has written
/// (`seen` against `committed`), as this process would know them had it run
/// `tx` itself: they are `tx`'s until it ends ([`held_by`]), so no statement
/// waits for it to write a reservation, and [`settle`] gives each the counter
/// its outcome leaves, past every value drawn meanwhile.
#[cfg(feature = "sharding_2pc")]
fn take_up_prepared(database: &Database, committed: &[SequenceDef], seen: &[SequenceDef], tx: TxId) {
    let gone: Vec<&SequenceDef> = committed.iter().filter(|c| !seen.iter().any(|s| s.name == c.name)).collect();
    let mut renamed: Vec<&str> = Vec::new();
    let mut marks: Vec<(String, Undo)> = Vec::new();
    for def in seen {
        let undo = match committed.iter().find(|c| c.name == def.name) {
            Some(before) if before == def => continue,
            Some(_) => {
                let was = sequence::explicit(database.id, &def.name);
                register(database, def);
                Undo::Counter(was, sequence::explicit(database.id, &def.name))
            }
            None => {
                // One that went while this came, alike in all but the name:
                // renamed. It is one counter by both names ([`rename`]). (One
                // dropped and another made may look so, and then the new one
                // starts late.)
                let from = gone.iter().find(|c| {
                    !renamed.contains(&c.name.as_str())
                        && c.data_type == def.data_type
                        && (c.increment, c.min, c.max, c.start, c.cache, c.cycle)
                            == (def.increment, def.min, def.max, def.start, def.cache, def.cycle)
                });
                match from.and_then(|c| Some((c, sequence::explicit(database.id, &c.name)?))) {
                    Some((from, live)) => {
                        renamed.push(from.name.as_str());
                        go_on_from(&live, &counter_of(def));
                        // Neither row covers what comes next: written ahead
                        // once `tx` has ended.
                        live.reserved.store(live.last.load(Ordering::SeqCst).saturating_sub(live.increment), Ordering::SeqCst);
                        sequence::put_explicit(database.id, &def.name, live);
                    }
                    None => register(database, def),
                }
                Undo::Counter(None, None)
            }
        };
        marks.push((def.name.clone(), undo));
    }
    for def in gone {
        marks.push((def.name.clone(), Undo::Dropped(sequence::explicit(database.id, &def.name))));
    }
    let mut all = IN_BLOCKS.lock();
    all.extend(marks.into_iter().map(|(name, undo)| InBlock { database: database.id, name, tx, undo }));
    IN_BLOCKS_LEN.store(all.len(), Ordering::SeqCst);
}

/// What the end of a block undoes of a sequence it changed, when it is
/// rolled back.
enum Undo {
    /// Not known yet ([`mark`], before [`changing`]), or nothing.
    Nothing,
    /// The counter the name had (none for a sequence the block made), and the
    /// one that goes on from it ([`went_on`]).
    Counter(Option<std::sync::Arc<ExplicitSequence>>, Option<std::sync::Arc<ExplicitSequence>>),
    /// Nothing: the name is the block's to give up, and its counter goes when
    /// the block commits ([`dropped`]).
    Dropped(Option<std::sync::Arc<ExplicitSequence>>),
    /// A reservation written in the block is not there any more.
    Reservation,
}

/// A sequence whose row a transaction still open has written: no statement
/// of another may write it, its own reservation least of all.
struct InBlock {
    database: u64,
    name: String,
    tx: TxId,
    undo: Undo,
}

/// The sequences of open blocks, in the order they were changed.
static IN_BLOCKS: parking_lot::Mutex<Vec<InBlock>> = parking_lot::Mutex::new(Vec::new());

/// How many there are: nearly always none, and then nothing is locked.
static IN_BLOCKS_LEN: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Held (shared) while a reservation is written by itself, so that a block
/// which marks a sequence can wait for the one under way. By the sequence
/// ([`reserving`]): one that waits, as for a transaction prepared before a
/// restart, keeps no others waiting.
static RESERVING: [tokio::sync::RwLock<()>; 64] = [const { tokio::sync::RwLock::const_new(()) }; 64];

fn reserving(database: u64, name: &str) -> &'static tokio::sync::RwLock<()> {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    (database, name).hash(&mut hasher);
    &RESERVING[hasher.finish() as usize % RESERVING.len()]
}

/// The most steps a reservation written in a block reaches ahead: each is
/// another version of the row until the block ends, so a long block writes
/// fewer.
const RESERVE_IN_BLOCK: i64 = 32 * sequence::RESERVE_AHEAD;

/// Before the block `tx` writes the row of the sequence `name`: from here to
/// the block's end no other transaction writes its reservation. Without it
/// `ALTER SEQUENCE` in a block never answered: the reservation after it
/// waited for the block it was itself a statement of.
pub async fn mark(database: &Database, name: &str, tx: Option<TxId>) {
    let Some(tx) = tx else {
        return;
    };
    {
        let mut all = IN_BLOCKS.lock();
        all.push(InBlock { database: database.id, name: name.to_string(), tx, undo: Undo::Nothing });
        IN_BLOCKS_LEN.store(all.len(), Ordering::SeqCst);
    }
    drop(reserving(database.id, name).write().await);
}

/// Once `tx` has written that row and before the counter is changed: the
/// counter as it is, which a rollback gives back.
pub fn changing(database: &Database, name: &str, tx: Option<TxId>) {
    // (The block that had the row until now may have been rolled back.)
    settle(database);
    note(database, name, tx, |was| Undo::Counter(was, None));
}

/// Once a counter that goes on from the one there was, as after any `ALTER`
/// but a `RESTART`, is in its place: other sessions draw from it before the
/// block ends, and after a rollback the old one goes on past their values.
pub fn went_on(database: &Database, name: &str, tx: Option<TxId>) {
    let Some(tx) = tx else {
        return;
    };
    let now = sequence::explicit(database.id, name);
    let mut all = IN_BLOCKS.lock();
    if let Some(mark) = all.iter_mut().rev().find(|m| m.database == database.id && m.tx == tx && m.name == name)
        && let Undo::Counter(_, on) = &mut mark.undo
    {
        *on = now;
    }
}

/// Once `tx` has dropped or renamed the sequence `name`: its counter goes,
/// for a block when it commits. Other sessions see the sequence until then,
/// and without its counter they were given its values from 1 again.
pub fn dropped(database: &Database, name: &str, tx: Option<TxId>) {
    settle(database);
    if tx.is_none() {
        sequence::forget_explicit(database.id, name);
    }
    note(database, name, tx, Undo::Dropped);
}

/// The counter of `name` under its new name, `def`'s, whose [`changing`] has
/// been called. It is one counter, whichever of the two a session draws by.
pub fn rename(database: &Database, name: &str, def: &SequenceDef, tx: Option<TxId>) {
    let live = sequence::explicit(database.id, name);
    let there = sequence::explicit(database.id, &def.name);
    match live {
        // (Not back to a name the block has given up, whose counter goes.)
        Some(live) if !there.as_ref().is_some_and(|there| std::sync::Arc::ptr_eq(there, &live)) => {
            sequence::put_explicit(database.id, &def.name, live.clone());
            // The row was written with the last value alone.
            let last = def.last_value.saturating_sub(if def.is_called { 0 } else { def.increment });
            live.reserved.store(last, Ordering::SeqCst);
        }
        live => {
            let mut def = def.clone();
            if let Some(live) = live {
                def.last_value = live.last.load(Ordering::SeqCst);
                def.is_called = live.called.load(Ordering::SeqCst);
            }
            register(database, &def);
            went_on(database, &def.name, tx);
        }
    }
    dropped(database, name, tx);
}

/// `undo`, of the counter there is, for the last [`mark`] of `tx` on `name`.
fn note(database: &Database, name: &str, tx: Option<TxId>, undo: impl FnOnce(Option<std::sync::Arc<ExplicitSequence>>) -> Undo) {
    let Some(tx) = tx else {
        return;
    };
    let was = sequence::explicit(database.id, name);
    let mut all = IN_BLOCKS.lock();
    if let Some(mark) = all.iter_mut().rev().find(|m| m.database == database.id && m.tx == tx && m.name == name) {
        mark.undo = undo(was);
    }
}

/// Forgets the open blocks of a database that is gone.
pub fn forget_blocks(database: u64) {
    let mut all = IN_BLOCKS.lock();
    all.retain(|m| m.database != database);
    IN_BLOCKS_LEN.store(all.len(), Ordering::SeqCst);
}

/// Lets go of the sequences whose block, or savepoint, has ended, and gives
/// those of one rolled back the counter they had.
pub fn settle(database: &Database) {
    if IN_BLOCKS_LEN.load(Ordering::SeqCst) == 0 {
        return;
    }
    let mut all = IN_BLOCKS.lock();
    // Asked about in their order, as a block may end meanwhile: a change is
    // never undone before one that came after it.
    let mut ended: Vec<(usize, bool)> = Vec::new();
    for (i, m) in all.iter().enumerate() {
        if m.database != database.id || database.transactions.unfinished(m.tx) {
            continue;
        }
        if let Ok(outcome) = database.transactions.recorded_outcome(m.tx) {
            ended.push((i, outcome == crate::core::mvcc::transaction::TxOutcome::Aborted));
        }
    }
    // The last change first: each undoes what came after what it kept.
    for (i, aborted) in ended.into_iter().rev() {
        let ended = all.remove(i);
        if !aborted {
            // (Another may have been made under the name since.)
            if let Undo::Dropped(Some(was)) = &ended.undo
                && sequence::explicit(database.id, &ended.name).is_some_and(|now| std::sync::Arc::ptr_eq(&now, was))
            {
                sequence::forget_explicit(database.id, &ended.name);
            }
            continue;
        }
        match ended.undo {
            Undo::Nothing | Undo::Dropped(_) => {}
            Undo::Counter(Some(was), now) => {
                if let Some(now) = now {
                    go_on_from(&was, &now);
                }
                sequence::put_explicit(database.id, &ended.name, was)
            }
            Undo::Counter(None, _) => sequence::forget_explicit(database.id, &ended.name),
            Undo::Reservation => {
                if let Some(s) = sequence::explicit(database.id, &ended.name) {
                    s.reserved.store(s.last.load(Ordering::SeqCst).saturating_sub(s.increment), Ordering::SeqCst);
                }
            }
        }
    }
    IN_BLOCKS_LEN.store(all.len(), Ordering::SeqCst);
}

/// The counter `was`, put back, past the values `now` has handed out since,
/// so far as its bounds go.
fn go_on_from(was: &ExplicitSequence, now: &ExplicitSequence) {
    let last = now.last.load(Ordering::SeqCst);
    let before = was.last.load(Ordering::SeqCst);
    let past = if was.increment > 0 { last >= before } else { last <= before };
    if past && now.called.load(Ordering::SeqCst) && last >= was.min && last <= was.max {
        was.last.store(last, Ordering::SeqCst);
        was.called.store(true, Ordering::SeqCst);
    }
}

/// Whose the row of `name` is: `None` when no open block has written it,
/// else whether that is the block `tx` belongs to, and the row still there.
/// One whose statement failed while it waited for the row has not written it.
fn held_by(database: &Database, name: &str, tx: Option<TxId>) -> Option<bool> {
    if IN_BLOCKS_LEN.load(Ordering::SeqCst) == 0 {
        return None;
    }
    let all = IN_BLOCKS.lock();
    let mut held = all.iter().rev().filter(|m| m.database == database.id && m.name == name).peekable();
    held.peek()?;
    let own = tx.map(|tx| database.transactions.top_level(tx));
    let written = held.find(|m| !matches!(m.undo, Undo::Nothing));
    Some(written.is_some_and(|m| !matches!(m.undo, Undo::Dropped(_)) && Some(database.transactions.top_level(m.tx)) == own))
}

/// Writes ahead, in the block `tx` that changed it, the reservation of the
/// sequence `name`: its row is the block's until it ends.
async fn reserve_in_block(database: &Arc<Database>, name: &str, tx: TxId) {
    let Some(s) = sequence::explicit(database.id, name) else {
        return;
    };
    let last = s.last.load(Ordering::SeqCst);
    let target = {
        let mut all = IN_BLOCKS.lock();
        let again = all.iter().any(|m| m.database == database.id && m.name == name && m.tx == tx && matches!(m.undo, Undo::Reservation));
        if !again {
            all.push(InBlock { database: database.id, name: name.to_string(), tx, undo: Undo::Reservation });
            IN_BLOCKS_LEN.store(all.len(), Ordering::SeqCst);
        }
        // (Not as far as a bound: after a restart the sequence was used up.)
        let far = sequence::reserve_target_by(&s, last, RESERVE_IN_BLOCK);
        if again && far != s.min && far != s.max { far } else { sequence::reserve_target(&s, last) }
    };
    let sql = format!(
        "UPDATE {SEQUENCE_TABLE} SET last_value = {target}, is_called = TRUE WHERE name = {}",
        crate::auth::quote(name)
    );
    match run(database, &sql, Some(tx)).await {
        Ok(_) => s.reserved.store(target, Ordering::SeqCst),
        Err(e) => log::warn!("sequence \"{name}\": its reservation could not be written ahead: {e}"),
    }
}

/// The longest [`flush`] waits for a sequence's row. Every statement ends
/// with it, so a sequence whose row another transaction keeps is left for the
/// next: its counter goes on, and `reserved` still says it needs one.
const FLUSH_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

/// Writes ahead every sequence of `database` whose values have reached past
/// its reservation: its row's `last_value` set [`sequence::RESERVE_AHEAD`]
/// steps on, on a statement of its own (a value is not transactional).
///
/// A sequence that an open block has made or changed is written in that
/// block, after its own statements (`tx`), and by nobody else: another
/// session's statement would wait for the block, or not see the row.
pub async fn flush(database: &Arc<Database>, tx: Option<TxId>) {
    settle(database);
    if !database.has_table(SEQUENCE_TABLE) {
        return;
    }
    for (name, _) in sequence::explicit_needing_reserve(database.id) {
        match (held_by(database, &name, tx), tx) {
            (Some(true), Some(tx)) => {
                reserve_in_block(database, &name, tx).await;
                continue;
            }
            (Some(_), _) => continue,
            (None, _) => {}
        }
        let _reserving = reserving(database.id, &name).read().await;
        // (Marked since.)
        if held_by(database, &name, tx).is_some() {
            continue;
        }
        // (Or changed, by a block that has ended.)
        let Some(s) = sequence::explicit(database.id, &name) else {
            continue;
        };
        let target = sequence::reserve_target(&s, s.last.load(Ordering::SeqCst));
        let sql = format!(
            "UPDATE {SEQUENCE_TABLE} SET last_value = {target}, is_called = TRUE WHERE name = {}",
            crate::auth::quote(&name)
        );
        let written = crate::core::cancel::locks_at_most(FLUSH_LOCK_WAIT, run(database, &sql, None)).await;
        // It goes to the other members, who have it when this one's data is
        // lost, and a `setval` with it. Under certified replication another
        // member's of the same sequence may fail it: this member's own row
        // takes it all the same, or a restart hands its values out again.
        #[cfg(feature = "sharding_raft")]
        let written = match written {
            Err(e) if crate::core::shard::certified::enabled() => {
                log::debug!("sequence \"{name}\": its reservation is written here alone: {e}");
                let again = crate::core::shard::certified::uncaptured(run(database, &sql, None));
                crate::core::cancel::locks_at_most(FLUSH_LOCK_WAIT, again).await
            }
            written => written,
        };
        match written {
            Ok(_) => {
                if let Some(s) = sequence::explicit(database.id, &name) {
                    let reached = if s.increment > 0 {
                        s.reserved.load(Ordering::SeqCst).max(target)
                    } else {
                        s.reserved.load(Ordering::SeqCst).min(target)
                    };
                    s.reserved.store(reached, Ordering::SeqCst);
                }
            }
            // (The next statement writes it.)
            Err(e) if e.contains("due to lock timeout") => {
                log::debug!("sequence \"{name}\": its row is another transaction's, its reservation waits: {e}")
            }
            Err(e) => log::warn!("sequence \"{name}\": its reservation could not be written ahead: {e}"),
        }
    }
}

/// The implicit sequences (`SERIAL`, identity, a `DEFAULT nextval`) the
/// tables of `database` read, as `(sequence, table, column)`.
pub fn implicit_sequences(database: &Database) -> Vec<(String, String, String)> {
    let mut out = Vec::new();
    for table in database.relation_names() {
        if table.starts_with("__") {
            continue;
        }
        let Some(view) = database.schema_view(&table) else {
            continue;
        };
        for d in view.schema().defaults.iter().filter(|d| !d.is_deleted) {
            if let Some(name) = sequence::read_by_default(&d.expression) {
                out.push((name, table.clone(), d.column.clone()));
            }
        }
    }
    out
}

/// The refusal when a column of `table` that `defaults` are for would take its
/// numbers from the sequence of a column of another role's table: `fj.k_no`
/// and `fj_k.no` both have `fj_k_no_seq`. The two tables count together, so a
/// high number in the one left the other none. Asked of the role making the
/// table or the column ([`sequence::session::maker`]), a superuser may; the
/// names there are already stay. PostgreSQL gives the second sequence a name
/// of its own.
///
/// Read from the defaults as the engine keeps them, whatever the statement
/// that declares them looked like and whichever way it came.
pub(crate) async fn numbers_of_another<'a>(
    database: &Arc<Database>,
    table: &str,
    defaults: impl Iterator<Item = (&'a str, &'a str)>,
    tx: Option<TxId>,
) -> Option<String> {
    use crate::core::rql::privileges;
    #[cfg(test)]
    if database.legacy_shared_sequences.load(std::sync::atomic::Ordering::Relaxed) {
        return None;
    }
    let made: Vec<String> = defaults
        .filter_map(|(column, expression)| {
            sequence::read_by_default(expression).filter(|name| *name == sequence::sequence_name(table, column))
        })
        .collect();
    if made.is_empty() {
        return None;
    }
    let role = sequence::session::maker()?;
    let gone = tx.map(|tx| database.block_drops_pending(database.transactions.top_level(tx))).unwrap_or_default();
    let mut read = implicit_sequences(database);
    read.retain(|(s, t, _)| {
        t != table
            && made.contains(s)
            && sequence::serial_column_of(t, s).is_some()
            && !gone.iter().any(|g| g.eq_ignore_ascii_case(t))
    });
    if read.is_empty() {
        return None;
    }
    let rows = match privileges::load_shared(database, tx).await {
        Ok(rows) => rows,
        Err(e) => return Some(e),
    };
    let (name, _, _) = read.iter().find(|(_, t, _)| privileges::owner_of(&rows, t) != Some(role.as_str()))?;
    Some(format!("relation \"{name}\" already exists"))
}

/// Whether `name` is a sequence `tx` can see: an explicit one, or one a
/// column default reads.
pub async fn exists(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> bool {
    matches!(load(database, Some(&[name.to_string()]), tx).await, Ok(v) if !v.is_empty())
        || implicit_sequences(database).iter().any(|(s, _, _)| s == name)
}

/// `sql` with each sequence it reads as a relation (`SELECT last_value FROM
/// s`, `SELECT * FROM s`) written as the one-row derived table PostgreSQL's
/// sequence relation is: `last_value`, `log_cnt`, `is_called`. `None` when it
/// reads none. It was 42P01: a sequence is no table here.
///
/// An explicit sequence is read off its counter (`sequence::explicit`). An
/// implicit one (a `SERIAL` or identity column's, a name ending `_seq`) off
/// its counter once seeded, else off its column, which is what the counter
/// would be seeded from: its largest value, or the start (1) and not called
/// for an empty table. A write to one is PostgreSQL's 42809.
pub fn relations_as_rows(database: &Database, sql: &str) -> Result<Option<String>, Refusal> {
    use crate::core::sql_scan::contains_ignore_ascii_case;
    // Every statement passes here: a statement naming no sequence pays one
    // scan for `_` and one load (`explicit_mentioned_in`).
    let implicit = contains_ignore_ascii_case(sql, b"_seq");
    let explicit = sequence::explicit_mentioned_in(database.id, sql) && database.has_table(SEQUENCE_TABLE);
    if !explicit && !implicit {
        return Ok(None);
    }
    if !(contains_ignore_ascii_case(sql, b"FROM")
        || contains_ignore_ascii_case(sql, b"INTO")
        || contains_ignore_ascii_case(sql, b"UPDATE"))
    {
        return Ok(None);
    }
    let mut implicit_names: Option<Vec<(String, String, String)>> = None;
    let mut replaced: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    for r in crate::core::rql::lock_set::relation_references(sql) {
        if database.has_table(&r.name)
            || database.views.contains(&r.name)
            || crate::core::rql::views::cte_names(sql).contains(&r.name.to_ascii_lowercase())
            || crate::core::rql::catalog_views::is_the_catalogues(&sql[r.span.clone()])
        {
            continue;
        }
        let explicit = explicit.then(|| sequence::explicit(database.id, &r.name)).flatten();
        if r.mode != crate::core::mvcc::table_locks::TableMode::AccessShare {
            let is_sequence = explicit.is_some()
                || implicit
                    && implicit_names.get_or_insert_with(|| implicit_sequences(database)).iter().any(|(s, _, _)| *s == r.name);
            if is_sequence {
                return Err(("42809", format!("cannot change sequence \"{}\"", r.name)));
            }
            continue;
        }
        let row = if let Some(s) = explicit {
            let called = s.called.load(Ordering::SeqCst);
            format!(
                "SELECT {}::bigint AS last_value, {}::bigint AS log_cnt, {} AS is_called",
                s.last.load(Ordering::SeqCst),
                if called { s.log_cnt.load(Ordering::Relaxed) } else { 0 },
                if called { "true" } else { "false" }
            )
        } else {
            let names = implicit_names.get_or_insert_with(|| implicit_sequences(database));
            let Some((_, table, column)) = names.iter().find(|(s, _, _)| *s == r.name) else {
                continue;
            };
            // `log_cnt` as PostgreSQL's would stand after `last` values from
            // 1 with no checkpoint between (see `ExplicitSequence::log_cnt`).
            match sequence::current(database.id, &r.name) {
                Some(last) if last > 0 => format!(
                    "SELECT {last}::bigint AS last_value, {}::bigint AS log_cnt, true AS is_called",
                    sequence::RESERVE_AHEAD - (last - 1) % (sequence::RESERVE_AHEAD + 1)
                ),
                Some(_) => "SELECT 1::bigint AS last_value, 0::bigint AS log_cnt, false AS is_called".to_string(),
                None => {
                    let (table, column) =
                        (crate::core::rql::views::quote_ident(table), crate::core::rql::views::quote_ident(column));
                    format!(
                        "SELECT coalesce(max({column}), 1)::bigint AS last_value, 0::bigint AS log_cnt, \
                         max({column}) IS NOT NULL AS is_called FROM {table}"
                    )
                }
            }
        };
        let derived = if r.aliased {
            format!("({row})")
        } else {
            format!("({row}) AS {}", crate::core::rql::views::quote_ident(&r.name))
        };
        replaced.push((r.span, derived));
    }
    if replaced.is_empty() {
        return Ok(None);
    }
    let mut text = sql.to_string();
    replaced.sort_by_key(|(span, _)| std::cmp::Reverse(span.start));
    for (span, derived) in replaced {
        text.replace_range(span, &derived);
    }
    Ok(Some(text))
}

/// The sequences a statement's `nextval`/`currval`/`setval` calls name, read
/// off its text (`nextval('s')`, `nextval('public.s'::regclass)`).
pub fn named_in(sql: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (_, name) in calls_in(sql) {
        if !out.contains(&name) {
            out.push(name);
        }
    }
    out
}

/// Each `nextval`/`currval`/`setval` call a statement makes, as (the
/// function, the sequence), once per pair.
pub fn calls_in(sql: &str) -> Vec<(&'static str, String)> {
    calls_and_rest(sql).0
}

/// Whether `sql` may call one of them on a sequence it does not name as a
/// plain literal.
pub fn computes_a_name(sql: &str) -> bool {
    calls_and_rest(sql).1
}

/// The sequence an argument names as a plain literal (`'s'`,
/// `'public.s'::regclass`); `None` for one that is computed (`'s' || '1'`).
pub(crate) fn literal_name(arg: &str) -> Option<String> {
    let arg = arg.trim();
    if !arg.starts_with('\'') {
        return None;
    }
    let end = crate::core::sql_scan::string_literal_end(arg.as_bytes(), 0, false);
    let cast = arg[end..].trim();
    // (To a type that keeps the whole text.)
    let keeps = |ty: &str| {
        let ty = ty.trim().to_ascii_lowercase();
        matches!(ty.strip_prefix("pg_catalog.").unwrap_or(&ty), "regclass" | "text" | "varchar" | "character varying")
    };
    let plain = cast.is_empty() || cast.starts_with("::") && cast.split("::").skip(1).all(keeps);
    (plain && end >= 2 && arg.as_bytes()[end - 1] == b'\'')
        .then(|| sequence::sequence_name_of(&arg[1..end - 1].replace("''", "'")))
}

/// [`calls_in`], and [`computes_a_name`].
fn calls_and_rest(sql: &str) -> (Vec<(&'static str, String)>, bool) {
    use crate::core::sql_scan::{skip_comment, skip_quoted};
    let lower = sql.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    // Where calls can be: a call written inside a string, a quoted name or a
    // comment (`'nextval(''t_id_seq'')'`, as a column default is reported)
    // names no sequence.
    let mut code = vec![true; bytes.len()];
    let mut i = 0;
    while i < bytes.len() {
        match skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            Some(end) => {
                let end = end.clamp(i + 1, bytes.len());
                code[i..end].fill(false);
                i = end;
            }
            None => i += 1,
        }
    }
    let mut out = Vec::new();
    let mut rest_too = false;
    for func in ["nextval", "currval", "setval"] {
        let mut from = 0;
        while let Some(at) = lower[from..].find(func).map(|a| a + from) {
            from = at + func.len();
            let before_ok = at == 0 || !(lower.as_bytes()[at - 1].is_ascii_alphanumeric() || lower.as_bytes()[at - 1] == b'_');
            let rest = lower[from..].trim_start();
            // (A quoted name is one, too.)
            let before = rest_too;
            rest_too |= before_ok && (code[at] || at > 0 && bytes[at - 1] == b'"');
            if !before_ok || !code[at] || !rest.starts_with('(') {
                continue;
            }
            let open = sql.len() - rest.len();
            let inner = &sql[open + 1..];
            // (The literal may hold a comma or a parenthesis.)
            let lead = inner.len() - inner.trim_start().len();
            let past = match inner[lead..].starts_with('\'') {
                true => crate::core::sql_scan::string_literal_end(inner.as_bytes(), lead, false),
                false => 0,
            };
            let arg_end = inner[past..].find([',', ')']).map_or(inner.len(), |end| past + end);
            if let Some(name) = literal_name(&inner[..arg_end]) {
                let call = (func, name);
                if !out.contains(&call) {
                    out.push(call);
                }
                rest_too = before;
            }
        }
    }
    (out, rest_too)
}

/// The default `expression` with the calls that name the sequence `from`
/// naming `to`, as a rename of the sequence changes it in PostgreSQL, which
/// keeps the sequence and not its name. `None` when it does not read `from`,
/// `Some(None)` when it does in a way that is not rewritten here.
pub(crate) fn default_renamed(expression: &str, from: &str, to: &str) -> Option<Option<String>> {
    use crate::core::sql_scan::{contains_ignore_ascii_case, skip_comment, skip_quoted};
    let reads = |text: &str, name: &str| {
        calls_in(text).iter().any(|(_, n)| n == name) || sequence::read_by_default(text).as_deref() == Some(name)
    };
    if !reads(expression, from) {
        // (A name that is computed may be this one.)
        let may = computes_a_name(expression) && contains_ignore_ascii_case(expression, from.as_bytes());
        return may.then_some(None);
    }
    let plain = to.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !to.starts_with(|c: char| c.is_ascii_digit());
    let written = crate::auth::quote(&if plain { to.to_string() } else { crate::core::rql::views::quote_ident(to) });
    let called = |before: &str| {
        let Some(before) = before.trim_end().strip_suffix('(').map(|b| b.trim_end().as_bytes()) else {
            return false;
        };
        ["nextval", "currval", "setval"].iter().any(|func| {
            before.len().checked_sub(func.len()).is_some_and(|at| {
                before[at..].eq_ignore_ascii_case(func.as_bytes())
                    && !before[..at].last().is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
            })
        })
    };
    let bytes = expression.as_bytes();
    let mut out = String::with_capacity(expression.len());
    let (mut i, mut copied) = (0, 0);
    while i < bytes.len() {
        let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) else {
            i += 1;
            continue;
        };
        let end = end.clamp(i + 1, bytes.len());
        if bytes[i] == b'\''
            && end >= i + 2
            && bytes[end - 1] == b'\''
            && called(&expression[..i])
            && sequence::sequence_name_of(&expression[i + 1..end - 1].replace("''", "'")) == from
        {
            out.push_str(&expression[copied..i]);
            out.push_str(&written);
            copied = end;
        }
        i = end;
    }
    out.push_str(&expression[copied..]);
    // Read back: a spelling this does not know is refused, not left behind.
    let follows = !reads(&out, from)
        && calls_in(&out).iter().any(|(_, n)| n == to)
        && sequence::read_by_default(&out).is_none_or(|n| n == to);
    Some(follows.then_some(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create(sql: &str) -> SequenceStatement {
        parse_sequence_statement(sql).expect("a sequence statement").expect("parses")
    }

    #[test]
    fn statements_and_defaults_are_postgresqls() {
        let SequenceStatement::Create { name, options, .. } =
            create("CREATE SEQUENCE IF NOT EXISTS public.s AS integer INCREMENT BY 5 START WITH 10 NO CYCLE OWNED BY t.id")
        else {
            panic!()
        };
        assert_eq!(name, "s");
        let def = definition_of(&name, &options).unwrap();
        assert_eq!((def.increment, def.min, def.max, def.start), (5, 1, i32::MAX as i64, 10));
        assert_eq!(def.owned_by, "t.id");
        let SequenceStatement::Create { options, .. } = create("CREATE SEQUENCE d INCREMENT -1") else { panic!() };
        let def = definition_of("d", &options).unwrap();
        assert_eq!((def.min, def.max, def.start), (i64::MIN, -1, -1));
        let SequenceStatement::Create { options, .. } = create("CREATE SEQUENCE z INCREMENT 0") else { panic!() };
        assert_eq!(definition_of("z", &options).unwrap_err().0, "22023");
        let SequenceStatement::Create { options, .. } = create("CREATE SEQUENCE z MINVALUE 5 START 1") else { panic!() };
        assert_eq!(definition_of("z", &options).unwrap_err().0, "22023");
        assert_eq!(
            create("DROP SEQUENCE IF EXISTS a, b CASCADE"),
            SequenceStatement::Drop { names: vec!["a".into(), "b".into()], if_exists: true, cascade: true }
        );
        let SequenceStatement::Alter { options, .. } = create("ALTER SEQUENCE s RESTART WITH 7") else { panic!() };
        assert_eq!(options.restart, Some(Some(7)));
        let SequenceStatement::Alter { options, .. } = create("ALTER SEQUENCE s RESTART") else { panic!() };
        assert_eq!(options.restart, Some(None));
        assert!(parse_sequence_statement("CREATE TABLE s (a INT)").is_none());
    }

    #[test]
    fn a_default_follows_its_sequences_new_name() {
        let to = |expression: &str, name: &str| default_renamed(expression, "q", name);
        let is = |text: &str| Some(Some(text.to_string()));
        assert_eq!(to("nextval('q')", "r"), is("nextval('r')"));
        assert_eq!(to("nextval('public.q'::regclass)", "r"), is("nextval('r'::regclass)"));
        assert_eq!(to("NEXTVAL ( 'Q' ) + 10", "r"), is("NEXTVAL ( 'r' ) + 10"));
        assert_eq!(to("'q' || nextval('q')::text", "r"), is("'q' || nextval('r')::text"));
        assert_eq!(to("nextval('q')", "Mixed"), is("nextval('\"Mixed\"')"));
        assert_eq!(default_renamed("nextval('\"Mixed\"')", "Mixed", "q"), is("nextval('q')"));
        // Another's, and a name in a text alone.
        for other in ["nextval('q2')", "nextval('\"Q\"')", "'nextval(''q'')'", "'q'", "xnextval('q')"] {
            assert_eq!(to(other, "r"), None, "{other}");
        }
        // It may read `q`, and how is not known: refused.
        assert_eq!(to("nextval('q' || '')", "r"), Some(None));
    }

    #[test]
    fn calls_name_their_sequences() {
        assert_eq!(
            named_in("SELECT nextval('public.s'::regclass), currval('\"S\"'), setval('t_id_seq', 5), xnextval('q')"),
            vec!["s", "S", "t_id_seq"]
        );
        // A call inside a string, a quoted name or a comment is text.
        assert!(named_in("SELECT 'nextval(''t_id_seq'')' AS d, \"currval('q')\" -- setval('r', 1)\n").is_empty());
        assert_eq!(named_in("SELECT 'x', nextval('s') /* currval('q') */"), vec!["s"]);
        for plain in ["nextval('s')", "nextval  ( 'public.s'::pg_catalog.regclass )", "setval('a,b)', 1)"] {
            assert!(!computes_a_name(plain) && !calls_in(plain).is_empty(), "{plain}");
        }
        for computed in ["nextval(('s'))", "nextval('s' || '1')", "nextval('s'::text || '1')", "nextval('st'::char)", "nextval(\"s\")"] {
            assert!(computes_a_name(computed) && calls_in(computed).is_empty(), "{computed}");
        }
    }
}
