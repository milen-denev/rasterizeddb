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
//! could have seen, leaving a gap as PostgreSQL's does. What a transaction
//! puts into rows is covered before it commits ([`cover_taken`]). A clean stop writes
//! the value reached instead ([`record_exact`]), and leaves no gap.
//!
//! In a group the row is written on other nodes too, and what is in memory is
//! good for as long as none of theirs has come: each that is applied here is
//! counted ([`arrived`]), and the next statement reads the rows again and
//! takes over what another node changed ([`ensure_loaded`]). Read once per
//! process, a member that had led, followed and led again went on from its old
//! counter and handed out what the leader between had.

use std::sync::atomic::Ordering;

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::mvcc::owner::StatementOwner;
use crate::core::mvcc::table_locks::{LockTimeout, TableMode};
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
        let if_not_exists = w.eat_all(&["IF", "NOT", "EXISTS"]);
        let Some(name) = w.name().filter(|n| !n.is_empty()) else {
            return Some(Err(("42601", "syntax error in CREATE SEQUENCE: expected a name".to_string())));
        };
        // (Its session has written it by its real name: `pgwire::temp_sequences`.)
        if temporary && name_of_temporary(&name).is_none() {
            return Some(Err(("42P16", "cannot create temporary relation in non-temporary schema".to_string())));
        }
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

/// `value` for the option `slot`, which is given once.
fn once<T>(slot: &mut Option<T>, value: T) -> Result<(), Refusal> {
    match slot.replace(value) {
        None => Ok(()),
        Some(_) => Err(("42601", "conflicting or redundant options".to_string())),
    }
}

fn options(w: &mut Words, alter: bool) -> Result<SequenceOptions, Refusal> {
    let mut o = SequenceOptions::default();
    while !w.done() {
        if w.eat("AS") {
            let word = w.w.get(w.at).cloned().unwrap_or_default();
            w.at += 1;
            let named = type_name(&word).ok_or_else(|| ("22023", "sequence type must be smallint, integer, or bigint".to_string()))?;
            once(&mut o.data_type, named.to_string())?;
        } else if w.eat("INCREMENT") {
            w.eat("BY");
            once(&mut o.increment, w.number("INCREMENT")?)?;
        } else if w.eat_all(&["NO", "MINVALUE"]) {
            once(&mut o.min, None)?;
        } else if w.eat_all(&["NO", "MAXVALUE"]) {
            once(&mut o.max, None)?;
        } else if w.eat_all(&["NO", "CYCLE"]) {
            once(&mut o.cycle, false)?;
        } else if w.eat("MINVALUE") {
            once(&mut o.min, Some(w.number("MINVALUE")?))?;
        } else if w.eat("MAXVALUE") {
            once(&mut o.max, Some(w.number("MAXVALUE")?))?;
        } else if w.eat("START") {
            w.eat("WITH");
            once(&mut o.start, w.number("START")?)?;
        } else if alter && w.eat("RESTART") {
            if w.eat("WITH") || w.peek().is_some_and(|p| p.trim_start_matches(['-', '+']).starts_with(|c: char| c.is_ascii_digit())) {
                once(&mut o.restart, Some(w.number("RESTART")?))?;
            } else {
                once(&mut o.restart, None)?;
            }
        } else if w.eat("CACHE") {
            once(&mut o.cache, w.number("CACHE")?)?;
        } else if w.eat("CYCLE") {
            once(&mut o.cycle, true)?;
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

/// `options` without `RESTART`, `OWNED BY` and those that leave a column's
/// counter as it is: it starts at 1, steps by 1 and counts in 64 bits. (Django
/// writes `AS bigint` where a key is widened.)
pub fn beyond_a_counter(options: &SequenceOptions) -> SequenceOptions {
    let mut rest = SequenceOptions { restart: None, owned_by: None, ..options.clone() };
    rest.data_type = rest.data_type.filter(|ty| ty != "bigint");
    rest.increment = rest.increment.filter(|by| *by != 1);
    rest.min = rest.min.filter(|min| !matches!(min, None | Some(1)));
    rest.max = rest.max.filter(|max| max.is_some());
    rest.start = rest.start.filter(|start| *start != 1);
    rest.cache = rest.cache.filter(|cache| *cache < 1);
    rest.cycle = rest.cycle.filter(|cycle| *cycle);
    rest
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
    // Another type takes its own bounds only where the sequence had the old
    // one's.
    let (mut new_min, mut new_max) = (false, false);
    if let Some(t) = &options.data_type {
        if !create && *t != def.data_type {
            let was = type_bounds(&def.data_type);
            new_min = was.is_some_and(|(min, _)| def.min == min);
            new_max = was.is_some_and(|(_, max)| def.max == max);
        }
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
        None if !create && !new_min => {}
        _ => def.min = if ascending && !new_min { 1 } else { type_min },
    }
    match options.max {
        Some(Some(v)) => def.max = v,
        None if !create && !new_max => {}
        _ => def.max = if ascending || new_max { type_max } else { -1 },
    }
    for (which, value) in [("MAXVALUE", def.max), ("MINVALUE", def.min)] {
        if !(type_min..=type_max).contains(&value) {
            return Err(("22023", format!("{which} ({value}) is out of range for sequence data type {}", def.data_type)));
        }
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
        def.last_value = restart.unwrap_or(def.start);
        def.is_called = false;
    }
    // Asked for or not: PostgreSQL leaves no sequence outside its bounds.
    if def.last_value < def.min {
        return Err(("22023", format!("RESTART value ({}) cannot be less than MINVALUE ({})", def.last_value, def.min)));
    }
    if def.last_value > def.max {
        return Err(("22023", format!("RESTART value ({}) cannot be greater than MAXVALUE ({})", def.last_value, def.max)));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------

tokio::task_local! {
    /// The statement writes a catalogue row for another one ([`run`]), which
    /// may hold [`writing`]: it takes no values, and is not to write any ahead
    /// ([`cover_taken`]), waiting for that.
    static FOR_ANOTHER: ();
}

/// Runs `sql` in `tx`, or on a task of its own as a statement of its own;
/// boxed, as `views::run` is and for its reason.
pub(crate) fn run(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let database = database.clone();
    let sql = sql.to_string();
    Box::pin(async move {
        // Not inherited by the task spawned below, and taken along
        // ([`write_value`]). Asked in here: the scope is around this future,
        // and not around the call that made it.
        #[cfg(feature = "sharding_raft")]
        let uncaptured = crate::core::shard::certified::is_uncaptured();
        let most = crate::core::cancel::locks_most();
        let purpose = recognize_query_purpose(&sql).ok_or_else(|| format!("could not parse: {sql}"))?;
        let response = match tx {
            Some(tx) => crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, executor::execute_in_txn(purpose, database, tx)).await,
            None => {
                let work = Box::pin(executor::execute_as(crate::core::mvcc::owner::OwnerKind::Statement, purpose, database));
                let work = FOR_ANOTHER.scope((), work);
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
                tokio::spawn(crate::core::statement_clock::as_the_session(work))
                    .await
                    .map_err(|e| format!("the sequence catalogue statement did not finish: {e}"))?
            }
        };
        if response.first() == Some(&3) {
            return Err(String::from_utf8_lossy(&response[1..]).to_string());
        }
        Ok(response)
    })
}

/// The names a row of sequence `name` may stand under, as SQL literals: the
/// one it is stored under now, and the one 1.2.9 and older gave it
/// (`sql_scan::once_stored`).
fn spellings(name: &str) -> String {
    let now = crate::core::sql_scan::stored_identifier(name);
    let once = crate::core::sql_scan::once_stored(name);
    if now == once {
        return crate::auth::quote(&now);
    }
    format!("{}, {}", crate::auth::quote(&now), crate::auth::quote(&once))
}

/// The temporary sequences sessions have made, by database and real name.
/// One is its counter alone, with no row: it is gone when its session is, so
/// nothing of it is written ahead, sent to another node or found again by the
/// next start. An entry stays when a rollback or a `DROP` takes the counter.
static TEMPORARY: std::sync::LazyLock<dashmap::DashSet<(u64, String)>> = std::sync::LazyLock::new(dashmap::DashSet::new);

/// How many entries [`TEMPORARY`] has, for the statements of a server with
/// none.
static TEMPORARIES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Notes that the sequence `name` of `database` is a temporary one, before it
/// is made.
pub(crate) fn note_temporary(database: u64, name: &str) {
    if TEMPORARY.insert((database, name.to_string())) {
        TEMPORARIES.fetch_add(1, Ordering::SeqCst);
    }
}

/// Whether `name` is a temporary sequence's, there or not.
pub(crate) fn is_temporary(database: u64, name: &str) -> bool {
    TEMPORARIES.load(Ordering::SeqCst) != 0 && TEMPORARY.contains(&(database, name.to_string()))
}

/// The temporary sequences that are counters of a temporary table's columns,
/// each with its table's real name: one that is started or stepped another way
/// than a counter with nothing kept (`pgwire::sequence_statements`).
static OF_COLUMNS: std::sync::LazyLock<dashmap::DashMap<(u64, String), String>> = std::sync::LazyLock::new(dashmap::DashMap::new);

/// [`note_temporary`] of the counter `name` of a column of `table`.
pub(crate) fn note_temporary_of(database: u64, name: &str, table: &str) {
    OF_COLUMNS.insert((database, name.to_string()), table.to_string());
    note_temporary(database, name);
}

/// Whether the temporary sequence `name` is a column's own.
pub(crate) fn is_of_a_column(database: u64, name: &str) -> bool {
    is_temporary(database, name) && OF_COLUMNS.contains_key(&(database, name.to_string()))
}

/// Those of the columns of the temporary table `table`.
pub(crate) fn temporaries_of(database: u64, table: &str) -> Vec<String> {
    if TEMPORARIES.load(Ordering::SeqCst) == 0 {
        return Vec::new();
    }
    OF_COLUMNS.iter().filter(|e| e.key().0 == database && e.value() == table).map(|e| e.key().1.clone()).collect()
}

/// Drops them, whose table is gone.
pub(crate) fn forget_temporaries_of(database: u64, table: &str) {
    for name in temporaries_of(database, table) {
        let key = (database, name);
        OF_COLUMNS.remove(&key);
        if TEMPORARY.remove(&key).is_some() {
            TEMPORARIES.fetch_sub(1, Ordering::SeqCst);
        }
        sequence::forget_explicit(database, &key.1);
    }
}

/// The temporary sequences whose real names begin with `session`, in order.
pub(crate) fn temporaries(database: &Database, session: &str) -> Vec<SequenceDef> {
    if TEMPORARIES.load(Ordering::SeqCst) == 0 {
        return Vec::new();
    }
    let names: Vec<String> = TEMPORARY.iter().filter(|e| e.0 == database.id && e.1.starts_with(session)).map(|e| e.1.clone()).collect();
    let mut out: Vec<SequenceDef> = names.iter().filter_map(|name| temporary_def(database, name)).collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// Drops the temporary sequences whose real names begin with `session`: it
/// has ended, or discards them.
pub(crate) fn forget_temporaries(database: u64, session: &str) {
    if TEMPORARIES.load(Ordering::SeqCst) == 0 {
        return;
    }
    TEMPORARY.retain(|(of, name)| {
        let kept = *of != database || !name.starts_with(session);
        if !kept {
            TEMPORARIES.fetch_sub(1, Ordering::SeqCst);
            sequence::forget_explicit(database, name);
        }
        kept
    });
    OF_COLUMNS.retain(|(of, name), _| *of != database || !name.starts_with(session));
}

/// The temporary sequence `name` as its counter stands; `None` when there is
/// none.
pub(crate) fn temporary_def(database: &Database, name: &str) -> Option<SequenceDef> {
    if !is_temporary(database.id, name) {
        return None;
    }
    // One whose block has rolled back is not there.
    crate::core::rql::executor::settle_restarts(database);
    let s = sequence::explicit(database.id, name)?;
    Some(SequenceDef {
        name: name.to_string(),
        data_type: s.data_type.clone(),
        increment: s.increment,
        min: s.min,
        max: s.max,
        start: s.start,
        cache: s.cache,
        cycle: s.cycle,
        last_value: s.last.load(Ordering::SeqCst),
        is_called: s.called.load(Ordering::SeqCst),
        owned_by: String::new(),
    })
}

/// The sequences `tx` sees, by name (all of them for `None`, but the
/// temporary ones: [`temporaries`]).
pub async fn load(database: &Arc<Database>, names: Option<&[String]>, tx: Option<TxId>) -> Result<Vec<SequenceDef>, String> {
    let mut out: Vec<SequenceDef> = names.unwrap_or_default().iter().filter_map(|name| temporary_def(database, name)).collect();
    if !database.has_table(SEQUENCE_TABLE) || names.is_some_and(|names| !names.is_empty() && names.len() == out.len()) {
        return Ok(out);
    }
    let filter = match names {
        Some([]) => return Ok(Vec::new()),
        Some(names) => format!(
            " WHERE name IN ({})",
            names.iter().map(|n| spellings(n)).collect::<Vec<_>>().join(", ")
        ),
        None => String::new(),
    };
    let sql = format!(
        "SELECT name, data_type, increment, minvalue, maxvalue, start_value, cache_size, cycle, last_value, \
         is_called, owned_by FROM {SEQUENCE_TABLE}{filter}"
    );
    let response = run(database, &sql, tx).await?;
    if response.first() != Some(&2) {
        return Ok(out);
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    out.reserve(rows.len());
    for row in rows {
        let bytes = |i: usize| row.columns.get(i).map(|c| c.data.into_slice().to_vec()).unwrap_or_default();
        let text = |i: usize| String::from_utf8_lossy(&bytes(i)).into_owned();
        let int = |i: usize| {
            let b = bytes(i);
            <[u8; 8]>::try_from(b.as_slice()).map(i64::from_le_bytes).unwrap_or(0)
        };
        let flag = |i: usize| bytes(i).first().copied().unwrap_or(0) != 0;
        out.push(SequenceDef {
            name: crate::core::sql_scan::stored_identifier(&text(0)).into_owned(),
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
    if is_temporary(database.id, &def.name) {
        return Ok(());
    }
    if !database.has_table(SEQUENCE_TABLE) {
        crate::core::rql::user_types::there_now(database, SEQUENCE_TABLE, run(database, SEQUENCE_TABLE_DDL, None).await)?;
    }
    let sql = match previous {
        Some(previous) => format!(
            "UPDATE {SEQUENCE_TABLE} SET name = {}, data_type = {}, increment = {}, minvalue = {}, maxvalue = {}, \
             start_value = {}, cache_size = {}, cycle = {}, last_value = {}, is_called = {}, owned_by = {} WHERE name IN ({})",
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
            spellings(previous)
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

/// The sequences with rows of their own that `TRUNCATE … RESTART IDENTITY` of
/// `table` restarts, as `tx` sees them: those `OWNED BY` one of its columns.
/// One that a default merely reads is not, as in PostgreSQL, whatever its
/// name.
pub async fn restarted_with(database: &Arc<Database>, table: &str, tx: TxId) -> Result<Vec<SequenceDef>, String> {
    let mut defs = load(database, None, Some(tx)).await?;
    defs.retain(|def| owner_table(&def.owned_by).is_some_and(|owner| same_table(owner, table)));
    Ok(defs)
}

/// The table of an `owned_by`; `None` for a sequence no column owns.
pub fn owner_table(owned_by: &str) -> Option<&str> {
    owned_by.rsplit_once('.').map(|(table, _)| table)
}

/// Whether two spellings are one table's (or one column's).
pub fn same_table(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b) || crate::core::sql_scan::same_stored_name(a, b)
}

/// Starts `def` again at its `START` for `tx`: its row first, which takes
/// effect with `tx`, then the counter ([`sequence::restart_explicit`]).
pub async fn restart(database: &Arc<Database>, mut def: SequenceDef, tx: TxId) -> Result<(), String> {
    let name = def.name.clone();
    // Another node's statement: its rows are written here, and the counters
    // read from them ([`arrived`]). Nor may an apply wait for a session here
    // ([`hold`]).
    let applied = crate::core::rql::executor::applied_here(database, tx);
    if !applied {
        hold(database, &name, tx).await?;
        // Altered or dropped, perhaps, by the transaction that was waited for.
        let now = load(database, Some(std::slice::from_ref(&name)), Some(tx)).await?;
        match now.into_iter().find(|now| now.name == name) {
            Some(now) => def = now,
            None => return Ok(()),
        }
    }
    def.last_value = def.start;
    def.is_called = false;
    store(database, &def, Some(&name), Some(tx)).await?;
    if applied {
        return Ok(());
    }
    if sequence::explicit(database.id, &name).is_none() {
        register(database, &def);
    }
    sequence::restart_explicit(database.id, &name, tx, database.transactions.top_level(tx));
    Ok(())
}

/// Locks the sequence `name` for `owner`. Not under its own name: a table's
/// lock is what a serializable transaction's reads are judged by, and a
/// sequence's values are no transaction's.
async fn lock(database: &Arc<Database>, name: &str, mode: TableMode, owner: Option<StatementOwner>) -> Result<(), String> {
    const BEFORE: &str = "__rdb_sequences/";
    let locked = database.lock_names(&[(format!("{BEFORE}{name}"), mode)], owner).await;
    locked.map_err(|e| e.replace(BEFORE, ""))
}

/// Before `tx` changes the sequence `name`: no other transaction is changing
/// it, and none will until `tx`'s ends. Every session writes the rows of all
/// sequences ahead ([`flush`]), and one that met a row changed here and not
/// committed waited for this block, whatever its own statement was about.
pub async fn hold(database: &Arc<Database>, name: &str, tx: TxId) -> Result<(), String> {
    let block = database.transactions.top_level(tx);
    lock(database, name, TableMode::Exclusive, crate::core::mvcc::owner::ensure()).await?;
    crate::core::rql::executor::settle_restarts(database);
    if sequence::changed_by(database.id, name) == Some(block) {
        return Ok(());
    }
    // Alone: a write ahead that is under way has ended, and the next finds the
    // change.
    let alone = until_stopped(Some(name), writing(database.id).write_owned()).await?;
    // What other nodes wrote during these waits: once the change is noted, it
    // is not taken over.
    ensure_loaded(database).await?;
    // Before the counter is looked at: who takes a value from here on finds
    // the change, and fails (`sequence::take`).
    sequence::note_change(database.id, name, tx, block);
    // What was handed out past the reservation, by a statement that has not
    // come to its write: this change may roll back.
    if let Some(s) = sequence::explicit(database.id, name)
        && past(&s)
    {
        record_ahead(database, name, &s, alone, true).await?;
    }
    Ok(())
}

/// Waits for `turn`, or for the statement to be asked to stop. `sequence`:
/// what it wants to change, where its `lock_timeout` counts too.
pub(super) async fn until_stopped<T>(sequence: Option<&str>, turn: impl std::future::Future<Output = T>) -> Result<T, String> {
    let started = tokio::time::Instant::now();
    tokio::pin!(turn);
    loop {
        match tokio::time::timeout(LOOK, &mut turn).await {
            Ok(turn) => return Ok(turn),
            Err(_) => given_up(sequence, started)?,
        }
    }
}

/// How often [`until_stopped`] looks.
const LOOK: std::time::Duration = std::time::Duration::from_millis(20);

/// The error of a wait since `started` that is to end ([`until_stopped`]).
fn given_up(sequence: Option<&str>, started: tokio::time::Instant) -> Result<(), String> {
    if let Some(reason) = crate::core::cancel::tripped() {
        return Err(reason.eval_error().to_string());
    }
    if let Some(name) = sequence
        && let LockTimeout::After(limit) = crate::core::cancel::lock_timeout()
        && started.elapsed() >= limit
    {
        return Err(format!("canceling statement due to lock timeout (waiting for sequence \"{name}\")"));
    }
    Ok(())
}

/// Whether a value was handed out past the reservation, not only near it.
fn past(s: &ExplicitSequence) -> bool {
    let (last, reserved) = (s.last.load(Ordering::SeqCst), s.reserved.load(Ordering::SeqCst));
    s.called.load(Ordering::SeqCst) && if s.increment > 0 { last > reserved } else { last < reserved }
}

/// Writes the row of `s`, the sequence `name`, ahead of where it is. `turn` (of
/// [`writing`], `alone` or shared) is held by the write itself, which goes on
/// when the statement that asked for it is cancelled: who has it next finds
/// what came of it.
async fn record_ahead(
    database: &Arc<Database>,
    name: &str,
    s: &std::sync::Arc<ExplicitSequence>,
    turn: impl Send + 'static,
    alone: bool,
) -> Result<(), String> {
    let from = s.last.load(Ordering::SeqCst);
    let target = sequence::reserve_target(s, from);
    // (Come round, it is behind its row.)
    let ahead = if alone && is_written_alone(database, s) { String::new() } else { ahead_of(s, target) };
    let (database, name, s) = (database.clone(), name.to_string(), s.clone());
    tokio::spawn(async move {
        let _turn = turn;
        write_value(&database, &name, target, true, &ahead).await?;
        // The counter the target was of: one an `ALTER` put in its place
        // since has a reservation of its own.
        written_to(database.id, &name, &s, from, target);
        Ok(())
    })
    .await
    .unwrap_or_else(|e| Err(format!("the write did not finish: {e}")))
}

/// The row of `s` reaches as far as `target` now.
fn reserved_to(s: &ExplicitSequence, target: i64) {
    if s.increment > 0 {
        s.reserved.fetch_max(target, Ordering::SeqCst);
    } else {
        s.reserved.fetch_min(target, Ordering::SeqCst);
    }
}

/// [`reserved_to`] once the row is written that was meant for the counter at
/// `from`: not of one that has come round since, whose row is of before.
fn written_to(database: u64, name: &str, s: &ExplicitSequence, from: i64, target: i64) {
    sequence::alone_with(database, name, s, |s| {
        let last = s.last.load(Ordering::SeqCst);
        let back = if s.increment > 0 { last < from } else { last > from };
        if !(s.cycle && back) {
            reserved_to(s, target);
        }
    });
}

/// Whether the row of `s` is written by one session at a time ([`writing`]):
/// it comes round (`CYCLE`), and the row goes back then, past what
/// [`only_ahead`] lets through. Not where other nodes count too: to them a row
/// that goes back was started again.
fn is_written_alone(database: &Database, s: &ExplicitSequence) -> bool {
    s.cycle && !counted_elsewhere(database)
}

/// Before a statement of `tx` takes or sets a value of the sequence `name`:
/// waits for the transaction that is changing it, as PostgreSQL does. Its
/// values are that transaction's until it ends, and one handed out here was
/// handed out again after its rollback. Its own statements do not wait, and
/// nothing waits between a session and the apply of another node's changes:
/// that takes no value and changes no counter with a row, and what it waits
/// for itself could be this statement's.
///
/// After a wait the rows are read again ([`ensure_loaded`]): a rollback puts
/// back the counter of before it, and another leader may have given values
/// meanwhile.
pub async fn wait_until_free(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), String> {
    use crate::core::rql::executor::applied_here;
    if tx.is_some_and(|tx| applied_here(database, tx)) {
        return Ok(());
    }
    let own = tx.map(|tx| database.transactions.top_level(tx));
    let (mut found, mut waited) = (false, false);
    let started = tokio::time::Instant::now();
    loop {
        if !sequence::any_changed() {
            break;
        }
        crate::core::rql::executor::settle_restarts(database);
        let Some(block) = sequence::changed_by(database.id, name) else { break };
        if own == Some(block) || applied_here(database, block) {
            break;
        }
        found = true;
        match crate::core::mvcc::owner::ensure() {
            // Its lock, so that a cycle is found; given back, or held to the
            // end of the block that asked, as the lock of a table is.
            Some(owner) if !waited => {
                lock(database, name, TableMode::RowExclusive, Some(owner)).await?;
                waited = true;
            }
            // The lock goes a moment before or after the transaction's end is
            // known; and a prepared one has kept no lock of a restart.
            _ => {
                given_up(Some(name), started)?;
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
        }
    }
    if found { ensure_loaded(database).await } else { Ok(()) }
}

/// Whether `tx`, which is about to commit in `database`, has taken values that
/// no row says of ([`cover_taken`]). One load for nearly all.
#[inline]
pub(crate) fn has_taken_uncovered(database: &Database, tx: TxId) -> bool {
    sequence::any_past() && is_uncovered_in(database, tx)
}

fn is_uncovered_in(database: &Database, tx: TxId) -> bool {
    FOR_ANOTHER.try_with(|_| ()).is_err() && !sequence::taken_past(database.id, database.transactions.top_level(tx)).is_empty()
}

/// Before the transaction `tx`, which has taken values of sequences, commits
/// them in rows: those past what their sequences' rows cover are written ahead
/// now. [`reserve_next`] has covered the first of an `INSERT`; the others of
/// one of many rows, those many sessions take at once, and those a branch or a
/// stop has lowered the reservation under were left to the statement's end
/// ([`flush`]), and a crash, a branch's copy or another leader before that
/// gave the ids in its rows again.
///
/// Its own values alone: a sequence whose row cannot be written fails those
/// who took of it, and no other write of the database.
pub(crate) async fn cover_taken(database: &Arc<Database>, tx: TxId) -> Result<(), String> {
    let block = database.transactions.top_level(tx);
    let mut tries = 0;
    loop {
        if sequence::any_changed() {
            crate::core::rql::executor::settle_restarts(database);
        }
        let Some((name, _)) = to_cover(database.id, block).into_iter().next() else {
            return Ok(());
        };
        // (A follower commits nothing of its own.)
        #[cfg(feature = "sharding_raft")]
        if crate::core::shard::raft_apply::hands_out_values().is_err() {
            return Ok(());
        }
        if tries == 2 {
            return Err(format!(
                "57P03: the values taken of the sequence \"{name}\" could not be recorded, and might be given again after a restart; \
                 retry"
            ));
        }
        tries += 1;
        // This waits for who is changing the sequence, too, and has it to
        // itself until what was taken before is written ([`hold`]). (Again,
        // where that could not write it and has rolled back since.)
        write_ahead(database).await?;
    }
}

/// What [`cover_taken`] is to have written: of [`sequence::taken_past`], not
/// what `block` took of a sequence it changed, which [`reserve_with`] writes;
/// nor of a counter that is there no more. Whoever put another in its place
/// has written it first ([`hold`]), or it went with a savepoint.
fn to_cover(database: u64, block: TxId) -> Vec<(String, std::sync::Arc<ExplicitSequence>)> {
    let mut taken = sequence::taken_past(database, block);
    taken.retain(|(name, s)| {
        let there = match sequence::before_changes(database, name) {
            None => sequence::explicit(database, name),
            Some(_) if sequence::is_own(database, name, Some(block)) == Some(true) => None,
            Some(before) => before,
        };
        there.is_some_and(|there| std::sync::Arc::ptr_eq(&there, s))
    });
    taken
}

/// Whether an open transaction put `s` in the place of the sequence `name`.
fn is_an_open_blocks(database: u64, name: &str, s: &std::sync::Arc<ExplicitSequence>) -> bool {
    match sequence::before_changes(database, name) {
        None => false,
        Some(before) => !before.is_some_and(|before| std::sync::Arc::ptr_eq(&before, s)),
    }
}

/// Before the block `block` commits: what its statements took of the
/// sequences it changed is written ahead with its other rows. No session
/// writes them while it is open, and after the commit a crash could come
/// first: every id the block gave out was given out again. And what they took
/// of any other ([`cover_taken`]).
pub async fn reserve_with(database: &Arc<Database>, block: TxId) -> Result<(), String> {
    if has_taken_uncovered(database, block) {
        cover_taken(database, block).await?;
    }
    if has_peers(database) && database.block_ddl_len(block) > 0 {
        // Those that `tell_set` left to the commit, as they stand by now: the
        // peers put them there after the block's rows, whose ids may be past
        // what was set.
        let told = database.replication.captured(block, is_a_counters);
        let mut names: Vec<String> = told.iter().filter_map(|sql| read_where(sql)).map(|(name, _, _)| name).collect();
        names.sort_unstable();
        names.dedup();
        note_where(database, block, &names);
    }
    if !sequence::any_changed() {
        return Ok(());
    }
    crate::core::rql::executor::settle_restarts(database);
    // And of the counters without a row that it has started again.
    #[cfg(feature = "sharding_raft")]
    Box::pin(crate::core::rql::serial_records::record_with(database, block)).await?;
    let elsewhere = counted_elsewhere(database);
    let peers = has_peers(database);
    if peers {
        // What a `RESTART` or a `setval` of the block did to those is known in
        // memory alone.
        note_where(database, block, &sequence::moved_in(database.id, block));
    }
    for (name, s) in sequence::changed_in(database.id, block) {
        let called = s.called.load(Ordering::SeqCst);
        // Held and not replaced (its table was renamed), this very counter
        // stays when the commit fails, or a prepared one is rolled back, and
        // its row as it was: not taken to reach further than that.
        let kept = !is_an_open_blocks(database.id, &name, &s);
        // The peers go on after the row, also from further back.
        let set_back = peers && called && s.placed.load(Ordering::SeqCst) && !is_temporary(database.id, &name);
        let needed = sequence::reserve_needed(&s);
        if set_back && needed.is_none() {
            let target = sequence::reserve_target(&s, s.last.load(Ordering::SeqCst));
            run(database, &value_update(&name, target, true, ""), Some(block)).await?;
            s.reserved.store(target, Ordering::SeqCst);
        } else if called && let Some(target) = needed {
            run(database, &value_update(&name, target, true, ""), Some(block)).await?;
            if !kept {
                reserved_to(&s, target);
            }
        } else if !elsewhere && !is_temporary(database.id, &name) && !as_its_row(&s) {
            // `setval` put it back since: nobody else takes values of it.
            let last = s.last.load(Ordering::SeqCst);
            run(database, &value_update(&name, last, called, ""), Some(block)).await?;
            let reaches = if called { last } else { last.saturating_sub(s.increment) };
            if !kept || s.covers(reaches) {
                s.reserved.store(reaches, Ordering::SeqCst);
            }
        }
    }
    Ok(())
}

/// Before a statement takes values of the sequences `names` and commits them in
/// rows: a value whose sequence's row does not cover the next one is written
/// ahead now. Left to the statement's end ([`flush`]), a crash after the commit
/// came before that, and the id in the row was given again.
///
/// Not one an open transaction has changed: its commit writes that
/// ([`reserve_with`]).
pub(crate) async fn reserve_next(database: &Arc<Database>, names: &[String]) -> Result<(), String> {
    for name in names {
        if !sequence::is_used_up(database.id, name) {
            continue;
        }
        // (A follower takes none.)
        #[cfg(feature = "sharding_raft")]
        if crate::core::shard::raft_apply::hands_out_values().is_err() {
            return Ok(());
        }
        // (Written before the commit, as all it takes: [`cover_taken`].)
        if sequence::explicit(database.id, name).is_some_and(|s| is_written_alone(database, &s)) {
            continue;
        }
        let turn = until_stopped(None, writing(database.id).read_owned()).await?;
        // Changed or written by another session meanwhile.
        if sequence::changed_by(database.id, name).is_some() || !sequence::is_used_up(database.id, name) {
            continue;
        }
        let Some(s) = sequence::explicit(database.id, name) else { continue };
        if let Err(e) = record_ahead(database, name, &s, turn, false).await {
            if !in_a_led_group() {
                return Err(e);
            }
            log::warn!("sequence \"{name}\": its reservation could not be written ahead: {e}");
            return Err(format!(
                "57P03: the next value of the sequence \"{name}\" could not be reserved with this shard's Raft group, and the next \
                 leader would give it again; retry"
            ));
        }
    }
    Ok(())
}

/// Whether the row of `s` says just where it is: no value was taken since,
/// and none is reserved.
fn as_its_row(s: &ExplicitSequence) -> bool {
    let last = s.last.load(Ordering::SeqCst);
    let at = if s.called.load(Ordering::SeqCst) { last } else { last.saturating_sub(s.increment) };
    s.reserved.load(Ordering::SeqCst) == at
}

/// Writes the rows of the sequences `set` that a session's `setval` moved, to
/// say just that. Past the reservation it was written ahead as a value taken
/// is; to one that is covered, or back, only this node knew of it, and a crash
/// or the next leader went on after the reservation.
///
/// Peers go on after what the row says, whichever way it was set: theirs says
/// at once how far this node may go. Told of the value itself, one gave the
/// next ones too until it was told of the reservation. Not in a certified
/// group, where a row that goes back is another node's restart.
/// `block`: the session's open one, which is not to have changed any of them.
async fn record_set(
    database: &Arc<Database>,
    set: std::collections::HashMap<usize, (String, std::sync::Arc<ExplicitSequence>)>,
    block: Option<TxId>,
) -> Result<(), String> {
    for (name, s) in set.into_values() {
        if is_temporary(database.id, &name) {
            continue;
        }
        let alone = loop {
            wait_until_free(database, &name, block).await?;
            let alone = until_stopped(Some(&name), writing(database.id).write_owned()).await?;
            match sequence::changed_by(database.id, &name) {
                // Changed while this waited for its turn: the row is that
                // block's now. The write met it and waited for the block's
                // end, and the block's commit for this turn.
                Some(by) if block != Some(by) && !crate::core::rql::executor::applied_here(database, by) => drop(alone),
                _ => break alone,
            }
        };
        // Altered or dropped since: that one's row is not of this counter.
        if !sequence::explicit(database.id, &name).is_some_and(|now| std::sync::Arc::ptr_eq(&now, &s)) {
            continue;
        }
        // Goes on when the statement is cancelled, as in [`record_ahead`].
        let (own, shown) = (database.clone(), name.clone());
        let written = tokio::spawn(async move {
            let _alone = alone;
            let (last, called) = sequence::alone_with(own.id, &name, &s, lowered);
            let (to, called) = if has_peers(&own) { (sequence::reserve_target(&s, last), true) } else { (last, called) };
            write_value(&own, &name, to, called, "").await?;
            if called {
                written_to(own.id, &name, &s, last, to);
            }
            Ok(())
        })
        .await
        .unwrap_or_else(|e| Err(format!("the write did not finish: {e}")));
        if let Err(e) = written {
            if !in_a_led_group() {
                return Err(e);
            }
            log::warn!("sequence \"{shown}\": where it was set to could not be recorded: {e}");
            return Err(format!(
                "57P03: the value the sequence \"{shown}\" was set to could not be recorded with this shard's Raft group, and the \
                 next leader may not know of it: set it again"
            ));
        }
    }
    Ok(())
}

/// Where `s` is, for its row to say just that. The reservation is lowered in
/// memory before the counter is read. A value taken after that read then finds
/// itself past the reservation, and is written ahead ([`flush`]) once the
/// exact one has been, before any client is told of it; one taken before it is
/// in what was read. Left so when the write fails: the row may be there.
fn lowered(s: &ExplicitSequence) -> (i64, bool) {
    s.reserved.store(s.last.load(Ordering::SeqCst).saturating_sub(s.increment), Ordering::SeqCst);
    // `called` first: a first value taken between the two reads leaves it
    // unset here, and is past the reservation as any later one is.
    let called = s.called.load(Ordering::SeqCst);
    (s.last.load(Ordering::SeqCst), called)
}

/// Puts `def` in the place of the sequence `was` (`None`: a new one) for `tx`,
/// its row and its counter; a rollback of `tx` puts both back, but for the
/// values given meanwhile when it only took another name.
///
/// `placed`: it was told where to go on ([`ExplicitSequence::placed`]), as one
/// it takes the place of may have been.
pub async fn replace(database: &Arc<Database>, was: Option<&str>, def: &SequenceDef, placed: bool, tx: TxId) -> Result<(), String> {
    let block = database.transactions.top_level(tx);
    let renamed = was.filter(|was| *was != def.name);
    for name in renamed.into_iter().chain([def.name.as_str()]) {
        hold(database, name, tx).await?;
    }
    store(database, def, was, Some(tx)).await?;
    let placed = placed || was.is_some_and(|was| sequence::is_placed(database.id, was));
    let counter = counter_of(def);
    counter.placed.store(placed, Ordering::SeqCst);
    if is_temporary(database.id, &def.name) {
        // No row to write ahead: all of it is covered.
        counter.reserved.store(if def.increment > 0 { i64::MAX } else { i64::MIN }, Ordering::SeqCst);
    }
    match renamed {
        Some(was) => sequence::rename_explicit(database.id, was, &def.name, tx, block, counter),
        None => sequence::change_explicit(database.id, &def.name, tx, block, Some(counter)),
    }
    Ok(())
}

/// Drops the sequence `name` for `tx`, its row and its counter; a rollback of
/// `tx` puts both back.
pub async fn drop_in(database: &Arc<Database>, name: &str, tx: TxId) -> Result<(), String> {
    hold(database, name, tx).await?;
    remove(database, name, Some(tx)).await?;
    sequence::change_explicit(database.id, name, tx, database.transactions.top_level(tx), None);
    Ok(())
}

/// Writes the column that owns the sequence `name`: `table.column`, or
/// nothing.
pub async fn set_owned_by(database: &Arc<Database>, name: &str, owned_by: &str, tx: Option<TxId>) -> Result<(), String> {
    if let Some(tx) = tx {
        hold(database, name, tx).await?;
    }
    let sql = format!("UPDATE {SEQUENCE_TABLE} SET owned_by = {} WHERE name IN ({})", crate::auth::quote(owned_by), spellings(name));
    run(database, &sql, tx).await.map(|_| ())
}

/// Deletes the sequence `name`'s row.
pub async fn remove(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), String> {
    if is_temporary(database.id, name) {
        return Ok(());
    }
    let sql = format!("DELETE FROM {SEQUENCE_TABLE} WHERE name IN ({})", spellings(name));
    run(database, &sql, tx).await.map(|_| ())
}

/// The in-memory counter for `def`, as its row says: resumed at its
/// reservation, so nothing handed out before a restart is handed out again.
pub fn register(database: &Database, def: &SequenceDef) {
    sequence::register_explicit(database.id, &def.name, counter_of(def));
}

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
        reserved: std::sync::atomic::AtomicI64::new(reach(def)),
        log_cnt: std::sync::atomic::AtomicI64::new(0),
        placed: std::sync::atomic::AtomicBool::new(false),
    }
}

/// The value up to which `row` covers the counter.
fn reach(row: &SequenceDef) -> i64 {
    if row.is_called { row.last_value } else { row.last_value.saturating_sub(row.increment) }
}

/// The databases whose sequences this process has read, by id, each with how
/// many changes from elsewhere had come before it was read ([`ARRIVED`]).
static LOADED: std::sync::LazyLock<dashmap::DashMap<u64, u64>> = std::sync::LazyLock::new(dashmap::DashMap::new);

/// What transactions of other nodes that wrote [`SEQUENCE_TABLE`] have
/// committed here, by database id.
static ARRIVED: std::sync::LazyLock<dashmap::DashMap<u64, Arrived>> = std::sync::LazyLock::new(dashmap::DashMap::new);

#[derive(Default)]
struct Arrived {
    /// How many there were.
    count: u64,
    /// The last of them that may have written any row.
    any: u64,
    /// The last that wrote a sequence's own, by its name, of those not read
    /// since.
    names: std::collections::HashMap<String, u64>,
}

/// What was read while a transaction here had changed a sequence and not
/// ended, by database id: that one is to be read again after it, and nothing
/// before then.
static READ_BUT: std::sync::LazyLock<dashmap::DashMap<u64, ReadBut>> = std::sync::LazyLock::new(dashmap::DashMap::new);

struct ReadBut {
    /// As in [`LOADED`].
    at: u64,
    /// [`sequence::changes`] when it was read.
    changes: u64,
    /// The transactions.
    open: Vec<TxId>,
}

/// A transaction of another node that wrote [`SEQUENCE_TABLE`] has committed
/// here: the counters are read again before the next value is taken. After
/// the commit, or the rows read would be those before it. `names`: the
/// sequences whose rows it wrote; `None` when it may have been any.
pub(crate) fn arrived(database: &Database, names: Option<Vec<String>>) {
    {
        let mut arrived = ARRIVED.entry(database.id).or_default();
        arrived.count += 1;
        let count = arrived.count;
        match names {
            None => arrived.any = count,
            Some(names) => arrived.names.extend(names.into_iter().map(|name| (name, count))),
        }
    }
    sequence::others_count();
}

/// Whether another node has written the row of the sequence `name` since the
/// rows were read here ([`LOADED`]).
fn written_elsewhere(database: u64, name: &str) -> bool {
    let read = LOADED.get(&database).map_or(0, |at| *at);
    ARRIVED.get(&database).is_some_and(|a| a.any > read || a.names.get(name).is_some_and(|at| *at > read))
}

/// Forgets that the rows of `database` were read: its counters are gone
/// (`sequence::forget_database`).
pub(super) fn forget_read(database: u64) {
    LOADED.remove(&database);
    READ_BUT.remove(&database);
    OF_COLUMNS.retain(|(of, _), _| *of != database);
}

fn arrivals(database: u64) -> u64 {
    // (All that a server on its own looks at.)
    if sequence::signs() & sequence::ELSEWHERE == 0 {
        return 0;
    }
    ARRIVED.get(&database).map_or(0, |a| a.count)
}

/// [`arrived`], for an entry of a Raft group that wrote `ops`. A schema change
/// counts whatever it is: a `TRUNCATE … RESTART IDENTITY` writes the rows too.
#[cfg(feature = "sharding_raft")]
pub(crate) fn entry_applied(database: &Database, ops: &[crate::core::shard::capture::Op]) {
    use crate::core::shard::capture::Op;
    let elsewhere = |table: &str| !table.eq_ignore_ascii_case(SEQUENCE_TABLE);
    let view = std::cell::OnceCell::new();
    // The name in a row of it.
    let name_in = |row: &crate::core::shard::capture::Image| {
        let column = view.get_or_init(|| {
            let view = database.schema_view(SEQUENCE_TABLE)?;
            view.schema().fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case("name")).map(|f| f.write_order)
        });
        let (_, _, bytes) = row.iter().find(|(order, _, _)| Some(u64::from(*order)) == *column)?;
        Some(crate::core::sql_scan::stored_identifier(std::str::from_utf8(bytes).ok()?).into_owned())
    };
    let mut written = Vec::new();
    let mut names = Some(Vec::new());
    for op in ops {
        match op {
            Op::Insert { table, .. } | Op::Update { table, .. } | Op::Delete { table, .. } | Op::DeleteRows { table, .. }
                if elsewhere(table) =>
            {
                continue
            }
            Op::Ddl { sql } if crate::core::introspect::is_shard_statement(sql) => continue,
            Op::Insert { row, .. } | Op::Delete { old: row, .. } => written.push(name_in(row)),
            Op::Update { old, new, .. } => written.extend([name_in(old), name_in(new)]),
            _ => written.push(None),
        }
    }
    if written.is_empty() {
        return;
    }
    for name in written {
        match name {
            Some(name) => names.iter_mut().for_each(|names| names.push(name.clone())),
            None => names = None,
        }
    }
    arrived(database, names);
}

/// [`arrived`], for a replicated transaction that ran `statements`. The
/// counters that it says were set are put there now, once it is applied: one
/// that failed and came again put them back each time, and this node's own
/// rows had the same ids again and again.
pub(crate) fn statements_applied(database: &Database, statements: &[String]) {
    for statement in statements {
        counter_told(database, crate::core::rql::triggers::unmarked(crate::core::session_zone::unmarked(statement).0).0);
    }
    let mut names = Some(Vec::new());
    let mut wrote = false;
    for statement in statements.iter().map(|s| crate::core::session_zone::unmarked(s).0).filter(|s| writes_the_rows(s)) {
        wrote = true;
        if statement.trim_start().get(..8).is_some_and(|verb| verb.eq_ignore_ascii_case("TRUNCATE")) {
            names = None;
        }
        if let Some(names) = names.as_mut() {
            names.extend(strings_in(statement));
        }
    }
    if wrote {
        arrived(database, names);
    }
}

/// The strings in `statement`, a write of [`SEQUENCE_TABLE`]: the names of the
/// sequences it is of are among them.
fn strings_in(statement: &str) -> Vec<String> {
    let bytes = statement.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'\'' {
            i += 1;
            continue;
        }
        let end = crate::core::sql_scan::quoted_end(bytes, i, b'\'').max(i + 1);
        if end >= i + 2 && bytes[end - 1] == b'\'' {
            out.push(crate::core::sql_scan::stored_identifier(&statement[i + 1..end - 1].replace("''", "'")).into_owned());
        }
        i = end;
    }
    out
}

/// Whether `statement` may write [`SEQUENCE_TABLE`], as `TRUNCATE … RESTART
/// IDENTITY` does.
fn writes_the_rows(statement: &str) -> bool {
    // (A statement may carry megabytes of rows; its table is at its start.)
    let mut words = statement.split_ascii_whitespace().take(3);
    words.any(|w| {
        let name = w.split('(').next().unwrap_or(w).trim_matches('"');
        name.eq_ignore_ascii_case(SEQUENCE_TABLE) || w.eq_ignore_ascii_case("TRUNCATE")
    })
}

/// Whether sequences of `database` changed on another node since they were
/// read here. One load on a server of its own.
pub(crate) fn is_behind(database: &Database) -> bool {
    arrivals(database.id) != 0 && database.has_table(SEQUENCE_TABLE) && !is_read(database)
}

/// Whether the rows were read since the last change from elsewhere, as far as
/// they can be ([`READ_BUT`]).
fn is_read(database: &Database) -> bool {
    let arrived = arrivals(database.id);
    if LOADED.get(&database.id).is_some_and(|at| *at >= arrived) {
        return true;
    }
    arrived != 0
        && READ_BUT.get(&database.id).is_some_and(|read| {
            read.at >= arrived && read.changes == sequence::changes(database.id) && read.open.iter().all(|tx| database.transactions.unfinished(*tx))
        })
}

/// Reads every committed sequence into memory before a statement may take a
/// value from one: once per process, and again after another node changed one.
/// One statement reads, and those that come meanwhile wait for what it finds.
///
/// Not for the apply of another node's changes: it hands out no value, and
/// would read the rows without its own.
pub async fn ensure_loaded(database: &Arc<Database>) -> Result<(), String> {
    // Before it is asked what was read: a change that a savepoint's rollback
    // undid is of a block that goes on ([`READ_BUT`]), and the counter put
    // back is of before what has come since.
    crate::core::rql::executor::settle_restarts(database);
    if !database.has_table(SEQUENCE_TABLE) || is_read(database) {
        return Ok(());
    }
    // Boxed: rare, and part of every statement's future otherwise.
    Box::pin(async {
        let _turn = sequence::Reading::of(database.id, SEQUENCE_TABLE).await?;
        if is_read(database) { Ok(()) } else { read_rows(database).await }
    })
    .await
}

async fn read_rows(database: &Arc<Database>) -> Result<(), String> {
    // Again when a statement here changed one meanwhile. Not given up while
    // rows are unread: a sequence without its counter would begin again at 1,
    // and hand out what is in rows already.
    let mut tries = 0u32;
    #[cfg(feature = "sharding_2pc")]
    let mut prepared: Option<Vec<ChangedByPrepared>> = None;
    loop {
        if tries >= 3 {
            given_up(None, tokio::time::Instant::now())?;
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        tries += 1;
        // Before the rows, as what is in memory: a change that comes while
        // they are read is read again, and a reservation written meanwhile
        // only makes a row further than it was.
        let at = arrivals(database.id);
        // A counter that a rollback puts back is of before what is read here:
        // put back after it, it was the one of this node's last lead.
        crate::core::rql::executor::settle_restarts(database);
        let changes = sequence::changes(database.id);
        // One a block here has made, altered or dropped and not committed is
        // that block's until it ends.
        let mut open = Vec::new();
        let kept: Vec<_> = sequence::explicit_all(database.id)
            .into_iter()
            .map(|(name, s)| {
                let reserved = s.reserved.load(Ordering::SeqCst);
                let by = sequence::changed_by(database.id, &name);
                open.extend(by);
                (name, s, reserved, by.is_some())
            })
            .collect();
        // Listed before the committed rows are read: one that ends meanwhile is
        // found among them, or here.
        #[cfg(feature = "sharding_2pc")]
        let listed = match prepared.is_none() && !LOADED.contains_key(&database.id) {
            // (A database in memory has none.)
            true => database.prepared().unwrap_or_default().into_values().collect(),
            false => Vec::new(),
        };
        let rows = load(database, None, None).await?;
        // Read before a counter is there: from then on the end of any statement
        // may write a row ahead, which would look like a change of theirs.
        #[cfg(feature = "sharding_2pc")]
        if prepared.is_none() {
            let mut changed = Vec::new();
            for tx in listed {
                changed.extend(changed_by(&rows, seen_by_prepared(database, tx).await?, tx));
            }
            prepared = Some(changed);
        }
        let mut whole = true;
        for (name, s, reserved, _) in kept.iter().filter(|(name, _, _, open)| at != 0 && !open && !is_temporary(database.id, name)) {
            whole &= match rows.iter().find(|row| row.name == *name) {
                None => sequence::put_explicit(database.id, name, Some(s), None),
                Some(row) => match told(s, *reserved, row, behind_by(), written_elsewhere(database.id, name)) {
                    Told::Nothing => true,
                    Told::Further(to) => {
                        s.raise(to, reach(row));
                        sequence::explicit(database.id, name).is_some_and(|now| std::sync::Arc::ptr_eq(&now, s))
                    }
                    Told::Another => sequence::put_explicit(database.id, name, Some(s), Some(counter_of(row))),
                },
            };
        }
        for row in rows.iter().filter(|row| !kept.iter().any(|(name, ..)| row.name == *name)) {
            // (Dropped by a block that is open: its row is still there.)
            if let Some(by) = sequence::changed_by(database.id, &row.name) {
                open.push(by);
                continue;
            }
            // (Dropped since: the row is of before that.)
            if changes != sequence::changes(database.id) {
                whole = false;
                break;
            }
            whole &= sequence::put_explicit(database.id, &row.name, None, Some(counter_of(row)));
        }
        // (One dropped, or its drop committed, while the rows were read.)
        whole &= changes == sequence::changes(database.id);
        let done = whole && (at == 0 || open.is_empty());
        #[cfg(feature = "sharding_2pc")]
        if (done || whole) && !LOADED.contains_key(&database.id) {
            for (tx, name, def) in prepared.take().unwrap_or_default() {
                if sequence::changed_by(database.id, &name) != Some(tx) {
                    sequence::change_explicit(database.id, &name, tx, tx, def.as_ref().map(counter_of));
                }
            }
        }
        if done {
            {
                let mut loaded = LOADED.entry(database.id).or_insert(at);
                *loaded = (*loaded).max(at);
            }
            READ_BUT.remove(&database.id);
            if let Some(mut arrived) = ARRIVED.get_mut(&database.id) {
                arrived.names.retain(|_, written| *written > at);
            }
            return Ok(());
        }
        if whole {
            READ_BUT.insert(database.id, ReadBut { at, changes, open });
            return Ok(());
        }
    }
}

/// What a transaction still prepared has changed, found again after a restart
/// of the server: the transaction, the sequence, and what it is to it, `None`
/// for one it dropped. Their rows are theirs until the outcome comes, and a
/// session that wrote one ahead waited for that with every statement.
#[cfg(feature = "sharding_2pc")]
type ChangedByPrepared = (TxId, String, Option<SequenceDef>);

#[cfg(feature = "sharding_2pc")]
fn changed_by(committed: &[SequenceDef], theirs: Vec<SequenceDef>, tx: TxId) -> Vec<ChangedByPrepared> {
    let gone = committed.iter().filter(|def| !theirs.iter().any(|t| t.name == def.name));
    let mut out: Vec<ChangedByPrepared> = gone.map(|def| (tx, def.name.clone(), None)).collect();
    out.extend(theirs.into_iter().filter(|def| !committed.contains(def)).map(|def| (tx, def.name.clone(), Some(def))));
    out
}

/// The sequences as the prepared `tx` sees them.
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

/// How many steps behind a row that another node wrote ahead this node goes
/// on. In a certified group each node hands out values of its own class, so a
/// row's reach, at which another node's counter is not yet, need not be passed
/// over: every write ahead would push all the other nodes one further.
/// Otherwise the values up to there may have been handed out.
fn behind_by() -> i64 {
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::certified::enabled() {
        return sequence::RESERVE_AHEAD;
    }
    0
}

/// Whether other nodes take values of `database`'s sequences while this one
/// does: in a certified group, and among replication peers.
pub(crate) fn counted_elsewhere(database: &Database) -> bool {
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::certified::enabled() {
        return true;
    }
    database.replication.is_active()
}

/// Whether peers that replicate `database`'s statements follow its sequences:
/// they are told where a `setval` put one. Not a certified group, each node of
/// which counts values of its own.
fn has_peers(database: &Database) -> bool {
    behind_by() == 0 && counted_elsewhere(database)
}

/// Where the statement that says so begins ([`where_it_is`]).
const COUNTER_AT: &str = "DROP TABLE IF EXISTS \"__rdb_counter_";

/// Whether `sql` is what only a node says to its peers ([`where_it_is`]).
pub(crate) fn is_a_counters(sql: &str) -> bool {
    sql.starts_with(COUNTER_AT)
}

/// The statement that tells the peers where `database`'s counter `name`, which
/// has no row of its own, stands: `None` for any other sequence, and for a
/// temporary table's. The drop of a table that no node has, with the value,
/// `t` or `f` (still to be given) and the bytes of the name in what it calls
/// it: a 1.2.9 node runs that and changes nothing, where it would stop at
/// anything it does not know.
fn where_it_is(database: u64, name: &str) -> Option<String> {
    if name.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX) || sequence::explicit(database, name).is_some() {
        return None;
    }
    let last = sequence::current(database, name)?;
    let (value, called) = match sequence::is_uncalled(database, name) {
        true => (last.saturating_add(1), 'f'),
        false => (last, 't'),
    };
    let name: String = name.bytes().map(|b| format!("{b:02x}")).collect();
    Some(format!("{COUNTER_AT}{value}_{called}_{name}\""))
}

/// What [`where_it_is`] made, read: the counter, its value and whether that
/// was given.
fn read_where(statement: &str) -> Option<(String, i64, bool)> {
    let mut parts = statement.strip_prefix(COUNTER_AT)?.strip_suffix('"')?.splitn(3, '_');
    let value = parts.next()?.parse().ok()?;
    let called = match parts.next()? {
        "t" => true,
        "f" => false,
        _ => return None,
    };
    let digits = parts.next()?.as_bytes();
    let bytes = digits.chunks(2).map(|two| u8::from_str_radix(std::str::from_utf8(two).ok()?, 16).ok()).collect::<Option<Vec<u8>>>()?;
    Some((String::from_utf8(bytes).ok()?, value, called))
}

/// Puts a counter where `statement`, of a peer's transaction, says that it was
/// put there ([`where_it_is`]), if it says so. One whose table is gone here is
/// passed over.
fn counter_told(database: &Database, statement: &str) {
    let Some((name, value, called)) = read_where(statement) else { return };
    let mut readers = implicit_sequences(database);
    readers.retain(|(s, _, _)| s.eq_ignore_ascii_case(&name));
    if sequence::explicit(database.id, &name).is_some() || readers.is_empty() {
        return;
    }
    if sequence::set_value(database.id, &name, value, called).is_err() {
        return;
    }
    // It goes on from there whatever rows its tables hold, as where it was
    // set, which had read them first (`executor::ready_sequence`): not marked,
    // the first insert here raised it above them again. After the counter: who
    // sees a mark takes a value at once.
    readers.extend(parents_sequences(database).into_iter().filter(|(s, _, _)| s.eq_ignore_ascii_case(&name)));
    for (_, table, _) in &readers {
        sequence::mark_floored(database.id, &name, table);
    }
    // (And for a `nextval`, which asks under no table's name.)
    sequence::mark_floored(database.id, &name, "");
}

/// Notes in `block` where those of `names` that have no row stand, for the
/// peers.
fn note_where(database: &Database, block: TxId, names: &[String]) {
    crate::core::statement_clock::for_no_client(|| {
        for sql in names.iter().filter_map(|name| where_it_is(database.id, name)) {
            database.replication.note_statement(block, &sql, None);
        }
    });
}

/// Tells the peers where `names`, counters without a row that a `setval` of
/// this statement moved, stand. `block`: the session's open one. A `setval` is
/// not taken back with it, so it is told now; but with its commit where the
/// block has changed the schema, for the peers may not have the table yet
/// ([`reserve_with`] says it again).
async fn tell_set(database: &Arc<Database>, names: Vec<String>, block: Option<TxId>) -> Result<(), String> {
    let statements: Vec<String> = names.iter().filter_map(|name| where_it_is(database.id, name)).collect();
    if statements.is_empty() {
        return Ok(());
    }
    let note = |tx| crate::core::statement_clock::for_no_client(|| statements.iter().for_each(|sql| database.replication.note_statement(tx, sql, None)));
    if let Some(block) = block.filter(|block| database.block_ddl_len(*block) > 0) {
        note(block);
        return Ok(());
    }
    // As any write is under strict replication.
    database.replication.admit_write()?;
    if block.is_some() {
        // Nobody waits for the peers with a block's locks in hand.
        database.tell_peers(&statements);
        return Ok(());
    }
    let tx = database.transactions.begin();
    note(tx);
    let family = database.commit_transaction(tx);
    database.publish_transaction(family).await
}

/// Whether `row` says of values further on than those `s` has handed out.
pub(crate) fn is_past(row: &SequenceDef, s: &ExplicitSequence) -> bool {
    let last = s.last.load(Ordering::SeqCst);
    row.is_called && if row.increment > 0 { row.last_value > last } else { row.last_value < last }
}

/// What a sequence's row, read again, says of its counter here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Told {
    /// Nothing new: the row is as this node last wrote or read it.
    Nothing,
    /// Another node went further: go on after this value.
    Further(i64),
    /// It was altered, restarted or made again elsewhere: as the row says.
    Another,
}

/// See [`Told`]. `reserved`: how far the row was known to reach before it was
/// read. A row only ever goes further by itself; one that is behind that was
/// started again, and is not held to what was handed out before.
///
/// `elsewhere`: another node wrote the row since it was read. It may have
/// started the sequence again and counted just as far as the row was known to
/// reach, which is common, since rows are written ahead by steps: where
/// that node's values are not of a class of their own (`behind_by` 0), this
/// one goes on after the row.
fn told(s: &ExplicitSequence, reserved: i64, row: &SequenceDef, behind_by: i64, elsewhere: bool) -> Told {
    let same = (s.increment, s.min, s.max, s.start, s.cache, s.cycle) == (row.increment, row.min, row.max, row.start, row.cache, row.cycle)
        && s.data_type == row.data_type;
    let further = |a: i64, b: i64| if row.increment > 0 { a > b } else { a < b };
    let (called, last) = (s.called.load(Ordering::SeqCst), s.last.load(Ordering::SeqCst));
    let at = reach(row);
    // (Restarted at just the value after the reservation, it reaches as far.)
    if same && at == reserved && (row.is_called || !further(row.last_value, last)) {
        return match elsewhere && behind_by == 0 && row.is_called {
            false => Told::Nothing,
            true if called => Told::Further(at),
            true => Told::Another,
        };
    }
    if !same || !row.is_called || !called || !further(at, reserved) {
        return Told::Another;
    }
    if behind_by == 0 {
        return Told::Further(at);
    }
    let step = i128::from(row.increment);
    let mut to = i128::from(at) - step * i128::from(behind_by);
    // Cut off at the bound, it is no value the sequence counts through.
    if at == if step > 0 { row.max } else { row.min } {
        to -= (to - i128::from(row.start)) * step.signum() % step.abs() * step.signum();
    }
    Told::Further(i64::try_from(to).ok().filter(|to| (row.min..=row.max).contains(to)).unwrap_or(last))
}

/// A row that came from another node, about to be written to a table with
/// `schema`: the counters behind its `SERIAL` and identity columns are raised
/// to the values it holds, so that this node, when it leads, goes on after
/// them. The write then records them ahead as one of this node's own does.
///
/// Not left to the first insert as after a start (`seed_sequences`): a node
/// that has led is done with that, and the rows say nothing of one that was
/// deleted. Not in a certified group, whose nodes each count values of their
/// own.
pub(crate) fn row_arrived(database: u64, schema: &crate::core::row::schema::TableSchema, row: &crate::core::row::row::RowWrite) {
    if schema.defaults.is_empty() {
        return;
    }
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::certified::enabled() {
        return;
    }
    for default in schema.defaults.iter().filter(|d| !d.is_deleted) {
        let Some(name) = sequence::parse_nextval(&default.expression) else { continue };
        // (One with a row of its own follows that.)
        if sequence::explicit(database, &name).is_some() {
            continue;
        }
        let value = schema
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&default.column))
            .and_then(|f| {
                let cell = row.columns_writing_data.iter().find(|c| u64::from(c.write_order) == f.write_order)?;
                sequence::value_in(cell.data.into_slice(), &f.db_type)
            })
            .and_then(sequence::count_of);
        if let Some(value) = value.filter(|v| *v > 0) {
            id_came(database, &name, value);
        }
    }
}

/// The id `value` of the counter `name` came from another node.
fn id_came(database: u64, name: &str, value: i64) {
    sequence::seed(database, name, value);
    #[cfg(feature = "sharding_raft")]
    {
        crate::core::rql::serial_records::id_came(database, name, value);
        ids_came();
    }
}

/// Counts [`IDS_ARRIVED`].
#[cfg(feature = "sharding_raft")]
pub(super) fn ids_came() {
    IDS_ARRIVED.fetch_add(1, Ordering::SeqCst);
}

/// The counters of the parents that `table`, attached to one as a partition,
/// does not read itself, by its columns that hold their ids: `(sequence,
/// column)`. A row given to the parent has its id from there, whichever
/// partition it goes to. From memory alone, so that an apply may ask too:
/// looking the parent up in the catalogue, the entry that writes that
/// waited for itself. A partition that was detached still counts, a gap at
/// most.
pub(crate) fn parents_counters(
    database: &Database,
    table: &str,
    schema: &crate::core::row::schema::TableSchema,
) -> Vec<(String, String)> {
    use crate::core::rql::column_default::expression_for;
    use crate::core::rql::declared_partitions::noted_parent;
    let mut out: Vec<(String, String)> = Vec::new();
    let mut parent = noted_parent(database, table);
    // (A partition may be partitioned itself. Bounded: names are only noted.)
    for _ in 0..16 {
        let Some(name) = parent else { break };
        if let Some(view) = database.schema_view(&name) {
            for default in view.schema().defaults.iter().filter(|d| !d.is_deleted) {
                let Some(sequence) = sequence::parse_nextval(&default.expression) else { continue };
                let own = expression_for(&default.column, &schema.defaults).and_then(sequence::parse_nextval);
                if own.as_ref() != Some(&sequence) && !out.iter().any(|(s, c)| *s == sequence && *c == default.column) {
                    out.push((sequence, default.column.clone()));
                }
            }
        }
        parent = noted_parent(database, &name);
    }
    out
}

/// The tables that hold ids of their parent's counters and do not read them
/// themselves ([`parents_counters`]), as [`implicit_sequences`] gives those
/// that do. The names of the partitions are to be known.
pub(crate) fn parents_sequences(database: &Database) -> Vec<(String, String, String)> {
    if !database.has_table(crate::core::rql::declared_partitions::PART_TABLE) {
        return Vec::new();
    }
    let mut out = Vec::new();
    for table in database.relation_names() {
        let Some(view) = database.schema_view(&table) else { continue };
        for (name, column) in parents_counters(database, &table, view.schema()) {
            out.push((name.to_ascii_lowercase(), table.clone(), column));
        }
    }
    out
}

/// The entry of another leader's that wrote `ops` is committed here, and with
/// it the names of the partitions it made: the ids in the rows of partitions
/// raise the counters of their parents ([`parents_counters`]), as
/// [`row_arrived`] does those a table reads itself.
#[cfg(feature = "sharding_raft")]
pub(crate) fn parents_ids_applied(database: &Database, ops: &[crate::core::shard::capture::Op]) {
    use crate::core::shard::capture::Op;
    if crate::core::shard::certified::enabled() || !database.has_table(crate::core::rql::declared_partitions::PART_TABLE) {
        return;
    }
    // By table: the sequence, and the place and type of the column.
    let mut counters: std::collections::HashMap<&str, Vec<(String, u64, crate::core::db_type::DbType)>> = Default::default();
    for op in ops {
        let (Op::Insert { table, row } | Op::Update { table, new: row, .. }) = op else { continue };
        let of = counters.entry(table.as_str()).or_insert_with(|| {
            let Some(view) = database.schema_view(table) else { return Vec::new() };
            let fields = &view.schema().fields;
            parents_counters(database, table, view.schema())
                .into_iter()
                // (One with a row of its own follows that.)
                .filter(|(name, _)| sequence::explicit(database.id, name).is_none())
                .filter_map(|(name, column)| {
                    let field = fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&column))?;
                    Some((name, field.write_order, field.db_type.clone()))
                })
                .collect()
        });
        for (name, column, db_type) in of.iter() {
            let value = row
                .iter()
                .find(|(order, _, _)| u64::from(*order) == *column)
                .and_then(|(_, _, bytes)| sequence::value_in(bytes, db_type))
                .and_then(sequence::count_of);
            if let Some(value) = value.filter(|v| *v > 0) {
                id_came(database.id, name, value);
            }
        }
    }
}

/// A block takes an id from the counter behind a `SERIAL` or identity column
/// on a Raft leader: by database and transaction, how many ids of other
/// leaders had come before it ([`IDS_ARRIVED`]), and the counters it took of.
/// Entries are taken out by the commit, those of others now and then
/// ([`note_drawn`]).
#[cfg(feature = "sharding_raft")]
static DREW: std::sync::LazyLock<dashmap::DashMap<(u64, TxId), (u64, Vec<String>)>> = std::sync::LazyLock::new(dashmap::DashMap::new);

/// How many rows of other leaders have held an id of such a counter.
#[cfg(feature = "sharding_raft")]
static IDS_ARRIVED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// `tx` is about to take values of the counter `name`, before it does. Only
/// for one without a row of its own, whose values nobody hears of before they
/// are committed in one ([`drew_before_others`]). Asked only of a node that is
/// not on its own ([`sequence::signs`]).
pub(crate) fn note_drawn(database: &Database, name: &str, tx: TxId) {
    #[cfg(feature = "sharding_raft")]
    {
        if !crate::core::shard::capture::active()
            || crate::core::shard::certified::enabled()
            || tx == crate::core::mvcc::transaction::FROZEN_TX
            || sequence::explicit(database.id, name).is_some()
        {
            return;
        }
        if DREW.len() >= 4096 {
            DREW.retain(|(db, tx), _| *db != database.id || database.transactions.is_running(*tx));
        }
        let block = database.transactions.top_level(tx);
        let mut drew = DREW.entry((database.id, block)).or_insert_with(|| (IDS_ARRIVED.load(Ordering::SeqCst), Vec::new()));
        if !drew.1.iter().any(|known| known == name) {
            drew.1.push(name.to_string());
        }
    }
    #[cfg(not(feature = "sharding_raft"))]
    let _ = (database, name, tx);
}

/// The refusal of a block that [`drew_before_others`].
#[cfg(feature = "sharding_raft")]
pub(crate) const IDS_REPEAT: &str = "40001: could not serialize access: the block took values of a serial column before another \
     member led the shard, which may have given the same; retry";

/// Whether the committing block `tx` took ids before another leader's came:
/// that one did not know of them, and may have given the same. Forgets it.
#[cfg(feature = "sharding_raft")]
pub(crate) fn drew_before_others(database: u64, tx: TxId) -> bool {
    DREW.remove(&(database, tx)).is_some_and(|(_, (before, _))| before != IDS_ARRIVED.load(Ordering::SeqCst))
}

/// The counters without a row of their own that the block `tx` took ids of.
#[cfg(all(feature = "sharding_raft", feature = "sharding_2pc"))]
pub(super) fn drawn_by(database: u64, tx: TxId) -> Vec<String> {
    DREW.get(&(database, tx)).map(|drew| drew.1.clone()).unwrap_or_default()
}

/// Writes ahead every sequence of `database` whose values have reached past
/// its reservation: its row's `last_value` set [`sequence::RESERVE_AHEAD`]
/// steps on, on a statement of its own (a value is not transactional).
///
/// `session`: whose statement ended. `Err` when it took values that its Raft
/// group did not come to know of: the next leader would give them again, so
/// its client is not to have them. `tx`: that session's open transaction.
pub async fn flush(
    database: &Arc<Database>,
    session: Option<&std::sync::Mutex<sequence::session::SessionSequences>>,
    tx: Option<TxId>,
) -> Result<(), String> {
    let grouped = sequence::signs() & sequence::ELSEWHERE != 0;
    // This statement's, whatever comes of it (but for a `setval`, only in a
    // group: `drawn`).
    let (drawn, set, counted) = match session {
        Some(session) if grouped || sequence::session::any_set() => session.lock().unwrap_or_else(|e| e.into_inner()).take_moved(),
        _ => Default::default(),
    };
    // Of the counters without a row, those a `setval` moved, for the peers.
    let told: Vec<String> = match !counted.is_empty() && has_peers(database) {
        true => counted.iter().filter(|(_, c)| c.set.is_some()).map(|(name, _)| name.clone()).collect(),
        false => Vec::new(),
    };
    // The counters without a row here.
    #[cfg(feature = "sharding_raft")]
    if grouped {
        // A restart that has committed leaves its record outdated.
        if sequence::any_changed() {
            crate::core::rql::executor::settle_restarts(database);
        }
        if !counted.is_empty() || crate::core::rql::serial_records::any_outdated(database) {
            // Boxed: rare, and part of every statement's future otherwise.
            Box::pin(crate::core::rql::serial_records::settle(database, counted, tx.map(|tx| database.transactions.top_level(tx)))).await?;
        }
    }
    #[cfg(not(feature = "sharding_raft"))]
    let _ = (grouped, counted);
    if !told.is_empty() {
        // Boxed: rare, and part of every statement's future otherwise.
        Box::pin(tell_set(database, told, tx.map(|tx| database.transactions.top_level(tx)))).await?;
    }
    if !database.has_table(SEQUENCE_TABLE) {
        return Ok(());
    }
    if !set.is_empty() && (has_peers(database) || !counted_elsewhere(database)) {
        let block = tx.map(|tx| database.transactions.top_level(tx));
        if sequence::any_changed() {
            crate::core::rql::executor::settle_restarts(database);
        }
        // One this session's block has changed since, in a trigger say, is of
        // before that: waited for, the block waited for itself. It is written
        // after the block if that rolls back, and is no more if it commits.
        let (own, set): (std::collections::HashMap<_, _>, std::collections::HashMap<_, _>) =
            set.into_iter().partition(|(_, (name, _))| sequence::is_own(database.id, name, block) == Some(true));
        if !own.is_empty()
            && let Some(session) = session
        {
            session.lock().unwrap_or_else(|e| e.into_inner()).put_back(own);
        }
        Box::pin(record_set(database, set, block)).await?;
    }
    let (mut short, being_written) = needing_reserve(database);
    if being_written {
        short = Box::pin(after_the_writes(database)).await?;
    }
    if !short.is_empty() {
        // A follower takes no value, and its rows are the leader's to write.
        #[cfg(feature = "sharding_raft")]
        let writes = crate::core::shard::raft_apply::hands_out_values().is_ok();
        #[cfg(not(feature = "sharding_raft"))]
        let writes = true;
        if writes {
            // Boxed: rare, and part of every statement's future otherwise.
            Box::pin(write_ahead(database)).await?;
        }
    }
    if sequence::any_past() {
        let transactions = &database.transactions;
        // (In this order, as an owner is registered before its transaction ends.)
        sequence::forget_past(database.id, |by| transactions.unfinished(by) || transactions.outlives(by));
    }
    if in_a_led_group() && let Some(name) = uncovered(&drawn) {
        return Err(format!(
            "57P03: a value of the sequence \"{name}\" could not be recorded with this shard's Raft group, and the next leader may \
             give it again: take another one"
        ));
    }
    Ok(())
}

/// [`needing_reserve`] once the writes ahead that are under way have ended: a
/// value taken just before another transaction's change of the sequence is
/// written by that one ([`hold`]), and no client is told of it before it is.
/// On any server, or a crash comes first.
async fn after_the_writes(database: &Arc<Database>) -> Result<Vec<(String, i64)>, String> {
    let _written = until_stopped(None, writing(database.id).read_owned()).await?;
    Ok(needing_reserve(database).0)
}

/// Whether another member hands out this node's sequences' values after it.
pub(super) fn in_a_led_group() -> bool {
    #[cfg(feature = "sharding_raft")]
    return crate::core::shard::raft_apply::group().is_some() && !crate::core::shard::certified::enabled();
    #[cfg(not(feature = "sharding_raft"))]
    false
}

/// A sequence of which `drawn` holds a value that the row does not cover.
/// Not one that `setval(…, false)` set last, whose value is still to be given.
/// Asked of the counter the value is of: whoever has changed the sequence
/// since wrote that one's row first ([`hold`]), or could not.
fn uncovered(drawn: &std::collections::HashMap<usize, sequence::session::Drawn>) -> Option<&str> {
    drawn.values().find(|d| d.of.called.load(Ordering::SeqCst) && !d.of.accounts_for(d.value)).map(|d| d.name.as_str())
}

/// [`sequence::explicit_needing_reserve`], without those an open transaction
/// has changed: their rows are its own to write ([`reserve_with`]), and any
/// session that did would wait for it, itself included. And whether values of
/// one of those were handed out before the change and are not written yet.
fn needing_reserve(database: &Database) -> (Vec<(String, i64)>, bool) {
    let mut short = sequence::explicit_needing_reserve(database.id);
    // One just made or set, with no value taken since, is left as its row
    // says. (Where other nodes count, they are to stay behind this one's.)
    if !short.is_empty() && !counted_elsewhere(database) {
        short.retain(|(name, _)| sequence::explicit(database.id, name).is_none_or(|s| !as_its_row(&s)));
    }
    let mut being_written = false;
    if !short.is_empty() && sequence::any_changed() {
        crate::core::rql::executor::settle_restarts(database);
        being_written = leave_changed(database.id, &mut short);
    }
    (short, being_written)
}

fn leave_changed(database: u64, short: &mut Vec<(String, i64)>) -> bool {
    let mut being_written = false;
    short.retain(|(name, _)| match sequence::before_changes(database, name) {
        None => true,
        Some(before) => {
            being_written |= before.is_some_and(|s| past(&s));
            false
        }
    });
    being_written
}

/// Writes ahead every sequence that needs it. An `Err` is of the wait; a row
/// that could not be written is logged, and stays short.
async fn write_ahead(database: &Arc<Database>) -> Result<(), String> {
    // Not while a stop writes the exact values ([`record_exact`]); asked
    // again once it has, for it lowers what is reserved first.
    let turn = std::sync::Arc::new(until_stopped(None, writing(database.id).read_owned()).await?);
    if !write_those(database, turn, false).await {
        return Ok(());
    }
    let turn = std::sync::Arc::new(until_stopped(None, writing(database.id).write_owned()).await?);
    write_those(database, turn, true).await;
    Ok(())
}

/// [`write_ahead`] in its `turn`, of the sequences that are written `alone` or
/// of the others ([`is_written_alone`]); whether there are any of the former.
async fn write_those<T: Send + Sync + 'static>(database: &Arc<Database>, turn: std::sync::Arc<T>, alone: bool) -> bool {
    let mut any_alone = false;
    for (name, _) in needing_reserve(database).0 {
        let Some(s) = sequence::explicit(database.id, &name) else {
            continue;
        };
        let by_itself = is_written_alone(database, &s);
        any_alone |= by_itself;
        if by_itself == alone
            && let Err(e) = record_ahead(database, &name, &s, turn.clone(), alone).await
        {
            log::warn!("sequence \"{name}\": its reservation could not be written ahead: {e}");
        }
    }
    any_alone
}

/// The condition that keeps a reservation from lowering its row: sessions
/// write theirs at once, and one that waited while others went further would
/// otherwise leave the row behind values they have handed out.
fn only_ahead(increment: i64, target: i64) -> String {
    let before = if increment > 0 { '<' } else { '>' };
    format!(" AND (last_value {before} {target} OR (last_value = {target} AND is_called = FALSE))")
}

/// [`only_ahead`] for the row of `s`. In a certified group, where the write is
/// tried again after another node's, it must not undo a restart made there
/// either: a row that is behind what this node knows of it.
fn ahead_of(s: &ExplicitSequence, target: i64) -> String {
    let ahead = only_ahead(s.increment, target);
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::certified::enabled() {
        let not_behind = if s.increment > 0 { ">=" } else { "<=" };
        return format!("{ahead} AND last_value {not_behind} {}", s.reserved.load(Ordering::SeqCst));
    }
    ahead
}

fn value_update(name: &str, last_value: i64, is_called: bool, also: &str) -> String {
    format!(
        "UPDATE {SEQUENCE_TABLE} SET last_value = {last_value}, is_called = {} WHERE name IN ({}){also}",
        if is_called { "TRUE" } else { "FALSE" },
        spellings(name)
    )
}

/// Sets the row of the sequence `name`, on a statement of its own; `also` is
/// what else must hold of the row.
async fn write_value(database: &Arc<Database>, name: &str, last_value: i64, is_called: bool, also: &str) -> Result<(), String> {
    let sql = value_update(name, last_value, is_called, also);
    // In a Raft group the row goes to every member, in either mode: one that
    // takes over from the leader, or that starts from another's snapshot,
    // goes on past every value handed out. The nodes of a certified group
    // write it at once and all but one give way; each asks again, and has
    // nothing to write if the row is far enough by then ([`only_ahead`]).
    #[cfg(feature = "sharding_raft")]
    let written = crate::core::shard::certified::until_it_holds(|| run(database, &sql, None)).await;
    // Where it did not go through all the same, this member's own row takes it:
    // a restart would hand its values out again.
    #[cfg(feature = "sharding_raft")]
    let written = match written {
        Err(e) if crate::core::shard::certified::enabled() => {
            log::debug!("sequence \"{name}\": its reservation is written here alone: {e}");
            crate::core::shard::certified::uncaptured(run(database, &sql, None)).await
        }
        written => written,
    };
    #[cfg(not(feature = "sharding_raft"))]
    let written = run(database, &sql, None).await;
    written.map(|_| ())
}

/// Who writes sequences' rows ahead, by database id: [`flush`] shares it,
/// [`record_exact`] has it alone. An exact value written over a reservation
/// made meanwhile would hand that reservation's values out again.
static WRITING: std::sync::LazyLock<dashmap::DashMap<u64, std::sync::Arc<tokio::sync::RwLock<()>>>> =
    std::sync::LazyLock::new(dashmap::DashMap::new);

fn writing(database: u64) -> std::sync::Arc<tokio::sync::RwLock<()>> {
    WRITING.entry(database).or_default().clone()
}

/// How long a stop waits for one database's [`record_exact`]. What it leaves
/// resumes at its reservation, a gap.
const EXACT_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// The clean stop's write: each sequence's row at exactly the value it has
/// reached, so the next start goes on without a gap. After the sessions have
/// ended, but sound with statements still running. Errors are logged, never
/// fatal: a row left as it was is past every value handed out.
///
/// Not on a node that replicates, whose peers would be given the lower value
/// for sequences they take values of too.
///
/// `until`: when the stop goes on without it, all databases together. One
/// whose rows cannot be written must not hold up every database's stop.
pub async fn record_exact(database: &Arc<Database>, until: tokio::time::Instant) {
    let wait = EXACT_WAIT.min(until.saturating_duration_since(tokio::time::Instant::now()));
    if wait.is_zero()
        || !database.has_table(SEQUENCE_TABLE)
        || sequence::explicit_all(database.id).is_empty()
        || database.replication.is_active()
    {
        return;
    }
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::raft_apply::group().is_some() || crate::core::shard::certified::enabled() {
        return;
    }
    write_exact(database, wait).await;
}

/// [`record_exact`] of the leader of a Raft group, before it hands the lead
/// over: afterwards the rows are another's to write. Each row is written as a
/// `setval` writes it ([`record_set`]), and the others go by it; a value that
/// is taken meanwhile is written ahead after it, before any client is told or
/// a row with it commits ([`cover_taken`]).
/// The counters without a row too (`serial_records::record_exact`).
///
/// Nothing on a member that follows, nor in a certified group, whose nodes
/// all take values. A write cut short, by `until` or the loss of the lead,
/// leaves the row as it was: a gap.
#[cfg(feature = "sharding_raft")]
pub async fn record_exact_as_leader(database: &Arc<Database>, until: tokio::time::Instant) {
    let left = || EXACT_WAIT.min(until.saturating_duration_since(tokio::time::Instant::now()));
    if !in_a_led_group() || database.replication.is_active() || crate::core::shard::raft_apply::hands_out_values().is_err() {
        return;
    }
    // As the next statement here would find them, had another led between.
    match tokio::time::timeout(left(), ensure_loaded(database)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return log::warn!("the exact values of the sequences were not recorded: {e}"),
        Err(_) => return,
    }
    if database.has_table(SEQUENCE_TABLE) && !sequence::explicit_all(database.id).is_empty() && !left().is_zero() {
        write_exact(database, left()).await;
    }
    if !left().is_zero() {
        crate::core::rql::serial_records::record_exact(database, left()).await;
    }
}

/// Writes each row as its counter stands, for `wait` at most.
async fn write_exact(database: &Arc<Database>, wait: std::time::Duration) {
    // On a task of its own, which keeps the lock until its last write has
    // ended even when the stop no longer waits for it.
    let own = database.clone();
    let recording = tokio::spawn(async move {
        let _alone = writing(own.id).write_owned().await;
        record_exact_alone(&own).await
    });
    match tokio::time::timeout(wait, recording).await {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(e))) => log::warn!("the exact values of the sequences were not recorded: {e}"),
        Ok(Err(e)) => log::warn!("the exact values of the sequences were not recorded: {e}"),
        Err(_) => log::warn!("the exact values of the sequences were not recorded within {wait:?}"),
    }
}

async fn record_exact_alone(database: &Arc<Database>) -> Result<(), String> {
    use futures::StreamExt;
    // A restart that rolled back since the last insert.
    crate::core::rql::executor::settle_restarts(database);
    let rows = load(database, None, None).await?;
    // Several at a time: each waits for a sync, and one serves them all.
    futures::stream::iter(rows)
        .for_each_concurrent(16, |row| async move {
            // One a transaction still open has changed is its own to write.
            if sequence::changed_by(database.id, &row.name).is_some() {
                return;
            }
            let Some(s) = sequence::explicit(database.id, &row.name) else {
                return;
            };
            let Some((last, called)) = sequence::alone_with(database.id, &row.name, &s, |s| exact_value(&row, s)) else {
                return;
            };
            match write_value(database, &row.name, last, called, "").await {
                Ok(()) if called => written_to(database.id, &row.name, &s, last, last),
                Ok(()) => {}
                Err(e) => log::warn!("sequence \"{}\": its exact value could not be written: {e}", row.name),
            }
        })
        .await;
    Ok(())
}

/// What `row` is to say of the sequence `s` for the next start to go on
/// exactly where it is, `None` when it says so already or is better left.
///
/// Read by [`lowered`], for the statements that still run.
fn exact_value(row: &SequenceDef, s: &ExplicitSequence) -> Option<(i64, bool)> {
    let at = s.last.load(Ordering::SeqCst);
    // A definition other than the committed one: an ALTER that did not
    // commit. And a row further on than a reservation reaches: a `setval`
    // back, or such an ALTER. Left as they are, past what was handed out.
    // Not one that began again at its other end (`CYCLE`), nor a row that is
    // behind, whose reservation could not be written: values just handed out
    // would be again.
    let reach = (s.increment as i128).abs() * sequence::RESERVE_AHEAD as i128;
    let behind = if s.increment > 0 { row.last_value < at } else { row.last_value > at };
    let far = (row.last_value as i128 - at as i128).abs() > reach;
    if row.increment != s.increment || (far && !behind && !s.cycle) {
        return None;
    }
    if row.last_value == at && row.is_called == s.called.load(Ordering::SeqCst) {
        return None;
    }
    Some(lowered(s))
}

/// The implicit sequences (`SERIAL`, identity, a `DEFAULT nextval`) the
/// tables of `database` read, as `(sequence, table, column)`: by sequence,
/// the column it is of before any other that reads it (the partitions of a
/// `PARTITION BY` table number their rows from the parent's).
pub fn implicit_sequences(database: &Database) -> Vec<(String, String, String)> {
    let mut out = Vec::new();
    for table in database.relation_names() {
        if crate::core::rql::catalog_views::is_internal(&table) {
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
    // A parent's stays its own when the parent is renamed: its partitions
    // read it too, so it keeps its name.
    out.sort_by_cached_key(|(name, table, column)| {
        let owns = database.declared_partitions.contains(table) || *name == sequence::sequence_name(table, column);
        (name.clone(), !owns, table.clone(), column.clone())
    });
    out
}

/// [`implicit_sequences`], each once, with the column it is of.
pub fn owned_sequences(database: &Database) -> Vec<(String, String, String)> {
    let mut all = implicit_sequences(database);
    all.dedup_by(|next, first| next.0 == first.0);
    all
}

/// The counters the serial and identity columns of the temporary table
/// `table` (its real name) read: each with its column. They are listed to
/// their session alone, so [`implicit_sequences`] has none of them.
pub(crate) fn temporary_counters(database: &Database, table: &str) -> Vec<(String, String)> {
    if !table.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX) {
        return Vec::new();
    }
    let Some(view) = database.schema_view(table) else { return Vec::new() };
    let read = view.schema().defaults.iter().filter(|d| !d.is_deleted);
    // (Not a permanent sequence that a default of it names.)
    read.filter_map(|d| Some((sequence::parse_nextval(&d.expression)?.to_ascii_lowercase(), d.column.clone())))
        .filter(|(name, _)| name.starts_with(crate::core::rql::cte::SESSION_TABLE_PREFIX))
        .collect()
}

/// The table and the column whose [`temporary_counters`] `name` is among.
pub(crate) fn temporary_counter(database: &Database, name: &str) -> Option<(String, String)> {
    of_a_temporary(database, name)
}

/// The table whose column the implicit sequence `name` of `all`
/// ([`implicit_sequences`]) is: the one it is named by, not one that reads it
/// too (`CREATE TABLE … (LIKE …)`), which may be another role's.
pub fn table_of<'a>(all: &'a [(String, String, String)], name: &str) -> Option<&'a str> {
    named_for(all, name).or_else(|| all.iter().find(|(s, _, _)| s == name).map(|(_, table, _)| table.as_str()))
}

/// The table whose column reads the sequence `name` and that it is named by
/// (`<table>_<column>_seq`), whether it has a row of its own or not.
pub fn named_for<'a>(all: &'a [(String, String, String)], name: &str) -> Option<&'a str> {
    all.iter()
        .find(|(s, table, column)| s == name && *s == sequence::sequence_name(table, column))
        .map(|(_, table, _)| table.as_str())
}

/// The implicit sequences that are columns' of `table`: they have no rows of
/// their own in the catalogue, and are made, renamed and dropped with it.
pub fn of_table(database: &Database, table: &str) -> Vec<String> {
    let all = implicit_sequences(database);
    let mut names: Vec<String> = all
        .iter()
        .filter(|(s, t, _)| t == table && sequence::explicit(database.id, s).is_none() && table_of(&all, s) == Some(table))
        .map(|(s, _, _)| s.clone())
        .collect();
    names.dedup();
    names
}

/// Whether `role` may do `what` with the sequence `name`, as PostgreSQL asks
/// it: `nextval` needs USAGE or UPDATE, `currval` USAGE or SELECT, a read of
/// it as a relation (`select`) SELECT, and `setval` UPDATE.
///
/// An implicit one (of `all`, [`implicit_sequences`]) has no owner of its own
/// here: it is its table's, or that of all the tables that count by it
/// (`sequence_rights::allowed`). One `ADD COLUMN … SERIAL` made has a row, and
/// through 1.2.9 no owner: it is its table's too, until it is given one
/// (`privileges::assign_owners`).
pub fn allowed(
    database: &Database,
    rows: &[crate::core::rql::privileges::AclRow],
    role: &str,
    what: &str,
    name: &str,
    all: &[(String, String, String)],
) -> bool {
    use crate::core::rql::{privileges, sequence_rights};
    // Its session's own, which no other has a name for.
    if is_temporary(database.id, name) || of_a_temporary(database, name).is_some() {
        return true;
    }
    let rows = &*sequence_rights::rows_of(database, rows, name);
    let explicit = sequence::explicit(database.id, name).is_some();
    let tables = || {
        let mut tables = sequence_rights::tables_of(all, name);
        // (One that a default merely reads is not its table's.)
        tables.retain(|table| !explicit || sequence::serial_column_of(table, name).is_some());
        tables
    };
    if what == "select" {
        return match privileges::owner_of(rows, name) {
            Some(_) => privileges::allows(rows, role, name, "SELECT"),
            None => {
                let tables = tables();
                privileges::granted(rows, role, name, "SELECT")
                    || !tables.is_empty() && tables.iter().all(|table| privileges::allows(rows, role, table, "SELECT"))
            }
        };
    }
    sequence_rights::allowed(rows, role, what, name, tables)
}

/// How far plain table `table` recorded its implicit sequence `name` to have
/// got, when the counter itself is not seeded yet and that is past the start.
pub fn implicit_floor(database: &Database, table: &str, name: &str) -> Option<i64> {
    match database.relation(table)? {
        crate::core::database::Relation::Plain(table) => table.serial_floor(name).filter(|floor| *floor > 0),
        crate::core::database::Relation::Partitioned(_) => None,
    }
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
        || temporary_counter(database, name).is_some()
}

/// `sql` with each sequence it reads as a relation (`SELECT last_value FROM
/// s`, `SELECT * FROM s`) written as the one-row derived table PostgreSQL's
/// sequence relation is: `last_value`, `log_cnt`, `is_called`. `None` when it
/// reads none. It was 42P01: a sequence is no table here.
///
/// An explicit sequence is read off its counter (`sequence::explicit`). An
/// implicit one (a `SERIAL` or identity column's, a name ending `_seq`) off
/// its counter once seeded, else off what the counter would be seeded from:
/// the column's largest value or the table's record of it
/// ([`implicit_floor`]), or the start (1) and not called for a table with
/// neither. A write to one is PostgreSQL's 42809.
///
/// With the names of those it reads, which the text no longer has: whoever
/// runs it asks for the role's right to ([`allowed`]).
pub fn relations_as_rows(database: &Database, sql: &str) -> Result<Option<(String, Vec<String>)>, Refusal> {
    use crate::core::sql_scan::contains_ignore_ascii_case;
    // Every statement passes here: a statement naming no sequence pays one
    // scan for `_` and one load (`explicit_mentioned_in`).
    let implicit = contains_ignore_ascii_case(sql, b"_seq");
    let explicit = sequence::explicit_mentioned_in(database.id, sql)
        && (database.has_table(SEQUENCE_TABLE) || TEMPORARIES.load(Ordering::SeqCst) != 0);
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
    let mut read: Vec<String> = Vec::new();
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
                    && (implicit_names.get_or_insert_with(|| implicit_sequences(database)).iter().any(|(s, _, _)| *s == r.name)
                        || of_a_temporary(database, &r.name).is_some());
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
            let listed = names.iter().find(|(s, _, _)| *s == r.name).map(|(_, table, column)| (table.clone(), column.clone()));
            let Some((table, column)) = listed.or_else(|| of_a_temporary(database, &r.name)) else {
                continue;
            };
            let (table, column) = (&table, &column);
            // `log_cnt` as PostgreSQL's would stand after `last` values from
            // 1 with no checkpoint between (see `ExplicitSequence::log_cnt`).
            match sequence::current(database.id, &r.name) {
                Some(last) if last > 0 => format!(
                    "SELECT {last}::bigint AS last_value, {}::bigint AS log_cnt, true AS is_called",
                    sequence::RESERVE_AHEAD - (last - 1) % (sequence::RESERVE_AHEAD + 1)
                ),
                Some(_) => "SELECT 1::bigint AS last_value, 0::bigint AS log_cnt, false AS is_called".to_string(),
                None => {
                    let floor = implicit_floor(database, table, &r.name);
                    let (table, column) =
                        (crate::core::rql::views::quote_ident(table), crate::core::rql::views::quote_ident(column));
                    match floor {
                        Some(floor) => format!(
                            "SELECT greatest(coalesce(max({column}), 1), {floor})::bigint AS last_value, \
                             0::bigint AS log_cnt, true AS is_called FROM {table}"
                        ),
                        None => format!(
                            "SELECT coalesce(max({column}), 1)::bigint AS last_value, 0::bigint AS log_cnt, \
                             max({column}) IS NOT NULL AS is_called FROM {table}"
                        ),
                    }
                }
            }
        };
        let derived = if r.aliased {
            format!("({row})")
        } else {
            format!("({row}) AS {}", crate::core::rql::views::quote_ident(&r.name))
        };
        replaced.push((r.span, derived));
        read.push(r.name);
    }
    if replaced.is_empty() {
        return Ok(None);
    }
    let mut text = sql.to_string();
    replaced.sort_by_key(|(span, _)| std::cmp::Reverse(span.start));
    for (span, derived) in replaced {
        text.replace_range(span, &derived);
    }
    Ok(Some((text, read)))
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
    let mut out = Vec::new();
    for (func, argument) in call_arguments(sql) {
        if let Some(name) = literal_name(&sql[argument]) {
            let call = (func, name);
            if !out.contains(&call) {
                out.push(call);
            }
        }
    }
    out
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

/// Whether `sql` may call one of them on a sequence it does not name as a
/// plain literal, which only running the statement tells.
pub fn computes_a_name(sql: &str) -> bool {
    let (calls, others) = calls_and_mentions(sql);
    others || calls.into_iter().any(|(_, argument)| literal_name(&sql[argument]).is_none())
}

/// What the session writes for `real`, the sequence of a column of one of
/// its temporary tables (`pgwire::temp_sequences`); `None` for any other.
pub(crate) fn name_of_temporary(real: &str) -> Option<&str> {
    // The prefix, the session in sixteen digits, `_`.
    let rest = real.strip_prefix(crate::core::rql::cte::SESSION_TABLE_PREFIX)?;
    (rest.as_bytes().get(16) == Some(&b'_')).then(|| rest.get(17..)).flatten()
}

/// The table and the column of the temporary table's sequence `name`. None
/// of the catalogues' lists ([`implicit_sequences`]) has it.
pub(crate) fn of_a_temporary(database: &Database, name: &str) -> Option<(String, String)> {
    name_of_temporary(name)?;
    let session = &name[..crate::core::rql::cte::SESSION_TABLE_PREFIX.len() + 17];
    database.relation_names().into_iter().filter(|table| table.starts_with(session)).find_map(|table| {
        let view = database.schema_view(&table)?;
        let reads = |d: &&crate::core::rql::column_default::ColumnDefault| {
            !d.is_deleted && sequence::parse_nextval(&d.expression).is_some_and(|read| read.eq_ignore_ascii_case(name))
        };
        let column = view.schema().defaults.iter().find(reads).map(|d| d.column.clone());
        column.map(|column| (table, column))
    })
}

/// A column's default as a catalogue shows it: a sequence it names is written
/// as PostgreSQL's deparser does, `nextval('t_id_seq'::regclass)`. TypeORM,
/// Rails and Prisma tell a serial column by that text.
pub(crate) fn as_catalogued(default: &str) -> String {
    let mut calls = call_arguments(default);
    calls.sort_by_key(|(_, argument)| std::cmp::Reverse(argument.start));
    let mut out = default.to_string();
    for (_, argument) in calls {
        if let Some(name) = literal_name(&default[argument.clone()]) {
            let name = crate::core::rql::catalog_views::pg_ident(&name).replace('\'', "''");
            out.replace_range(argument, &format!("'{name}'::regclass"));
        }
    }
    out
}

/// Each `nextval`/`currval`/`setval` call a statement makes: the function,
/// and where its first argument stands.
pub fn call_arguments(sql: &str) -> Vec<(&'static str, std::ops::Range<usize>)> {
    calls_and_mentions(sql).0
}

/// [`call_arguments`], and whether one of the functions is named in another
/// way than those calls do (a quoted name is one, too).
fn calls_and_mentions(sql: &str) -> (Vec<(&'static str, std::ops::Range<usize>)>, bool) {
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
    let mut others = false;
    for func in ["nextval", "currval", "setval"] {
        let mut from = 0;
        while let Some(at) = lower[from..].find(func).map(|a| a + from) {
            from = at + func.len();
            let before_ok = at == 0 || !(lower.as_bytes()[at - 1].is_ascii_alphanumeric() || lower.as_bytes()[at - 1] == b'_');
            let rest = lower[from..].trim_start();
            if !before_ok || !code[at] || !rest.starts_with('(') {
                others |= before_ok && (code[at] || at > 0 && bytes[at - 1] == b'"');
                continue;
            }
            let open = sql.len() - rest.len();
            let close = crate::core::sql_scan::matching_close(sql, open).unwrap_or(sql.len());
            if let Some(first) = crate::core::sql_scan::split_top_level(&sql[open + 1..close], b',').first() {
                let start = first.as_ptr() as usize - sql.as_ptr() as usize;
                out.push((func, start..start + first.len()));
            }
        }
    }
    (out, others)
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
    fn where_a_counter_stands_is_read_as_it_was_written() {
        let database = u64::MAX - 7;
        for (name, value, called) in [("t_id_seq", 100, true), ("it's \"é\"_id_seq", 7, false), ("n_seq", -3, true)] {
            sequence::set_value(database, name, value, called).unwrap();
            let told = where_it_is(database, name).expect("it has no row");
            assert!(is_a_counters(&told), "{told}");
            assert_eq!(read_where(&told), Some((name.to_string(), value, called)), "{told}");
            // What 1.2.9 makes of it: a table it does not have.
            let (table, if_exists) = crate::core::rql::lexer_alter::parse_drop_table(&told).unwrap();
            assert!(if_exists && table.starts_with("__rdb_counter_"), "{table}");
        }
        for other in ["DROP TABLE t", "DROP TABLE IF EXISTS \"__rdb_counter_1_t_6g\"", "DROP TABLE IF EXISTS \"__rdb_counter_1_x_61\"", "DROP TABLE IF EXISTS \"__rdb_counter_1_t_61\";"] {
            assert_eq!(read_where(other), None, "{other}");
        }
        assert_eq!(where_it_is(database, &format!("{}00000000000000a1_t_id_seq", crate::core::rql::cte::SESSION_TABLE_PREFIX)), None);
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
        for (written, taken) in [
            ("AS bigint", true),
            ("AS int8 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 20 NO CYCLE RESTART WITH 5 OWNED BY t.id", true),
            ("INCREMENT BY 10", false),
            ("MAXVALUE 100", false),
            ("AS smallint", false),
        ] {
            let SequenceStatement::Alter { options, .. } = create(&format!("ALTER SEQUENCE t_id_seq {written}")) else { panic!() };
            assert_eq!(beyond_a_counter(&options) == SequenceOptions::default(), taken, "{written}");
        }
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
        // Two literals joined are no name: read as one, it was `c'||'s`.
        assert!(named_in("SELECT nextval('c'||'s'), setval(n, 5), nextval('c'::text || 's')").is_empty());
        for (written, shown) in [
            ("nextval('t_id_seq')", "nextval('t_id_seq'::regclass)"),
            ("nextval('public.s'::regclass) + 1", "nextval('s'::regclass) + 1"),
            ("nextval('\"Odd\"'::regclass)", "nextval('\"Odd\"'::regclass)"),
            ("nextval('a') * nextval('b')", "nextval('a'::regclass) * nextval('b'::regclass)"),
            ("'nextval(''x'')'", "'nextval(''x'')'"),
            ("now()", "now()"),
        ] {
            assert_eq!(as_catalogued(written), shown);
        }
        assert!(computes_a_name("SELECT nextval('c'||'s')") && computes_a_name("SELECT nextval((SELECT n FROM t))"));
        assert!(!computes_a_name("SELECT nextval('s'::regclass), setval('t', 5, false), 'nextval(n)'"));
        for plain in ["nextval('s')", "nextval  ( 'public.s'::pg_catalog.regclass )", "setval('a,b)', 1)"] {
            assert!(!computes_a_name(plain) && !calls_in(plain).is_empty(), "{plain}");
        }
        for computed in ["nextval(('s'))", "nextval('s' || '1')", "nextval('s'::text || '1')", "nextval('st'::char)", "nextval(\"s\")"] {
            assert!(computes_a_name(computed) && calls_in(computed).is_empty(), "{computed}");
        }
    }

    fn counter(increment: i64, last: i64, called: bool, reserved: i64) -> ExplicitSequence {
        ExplicitSequence {
            data_type: "bigint".into(),
            increment,
            min: i64::MIN,
            max: i64::MAX,
            start: 1,
            cache: 1,
            cycle: false,
            last: std::sync::atomic::AtomicI64::new(last),
            called: std::sync::atomic::AtomicBool::new(called),
            reserved: std::sync::atomic::AtomicI64::new(reserved),
            log_cnt: std::sync::atomic::AtomicI64::new(0),
            placed: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn row(increment: i64, last_value: i64, is_called: bool) -> SequenceDef {
        SequenceDef {
            name: "s".into(),
            data_type: "bigint".into(),
            increment,
            min: i64::MIN,
            max: i64::MAX,
            start: 1,
            cache: 1,
            cycle: false,
            last_value,
            is_called,
            owned_by: String::new(),
        }
    }

    /// What another node's write of the row does to a counter here that was
    /// at 5 of a reservation to 34.
    #[test]
    fn a_row_another_node_wrote_is_followed() {
        let s = || counter(1, 5, true, 34);
        let alone = |r: &SequenceDef| told(&s(), 34, r, 0, false);
        // This node's own reservation.
        assert_eq!(alone(&row(1, 34, true)), Told::Nothing);
        // Further: the values between may have been handed out.
        assert_eq!(alone(&row(1, 98, true)), Told::Further(98));
        // Started again, before or after, and at just the next value.
        for r in [row(1, 1, false), row(1, 1000, false), row(1, 35, false), row(1, 33, true)] {
            assert_eq!(alone(&r), Told::Another, "{r:?}");
        }
        // Another definition, though it reaches as far.
        assert_eq!(alone(&row(2, 34, true)), Told::Another);
        assert_eq!(alone(&SequenceDef { cycle: true, ..row(1, 34, true) }), Told::Another);
        // A value taken of a new one whose row is not written ahead yet.
        assert_eq!(told(&counter(1, 3, true, 0), 0, &row(1, 1, false), 0, true), Told::Nothing);
        assert_eq!(told(&counter(1, 1, false, 0), 0, &row(1, 33, true), 0, true), Told::Another);
        // Written elsewhere and just as far: started again there, perhaps.
        assert_eq!(told(&s(), 34, &row(1, 34, true), 0, true), Told::Further(34));
        assert_eq!(told(&s(), 34, &row(1, 34, true), sequence::RESERVE_AHEAD, true), Told::Nothing);
        // Downwards.
        let down = counter(-2, -10, true, -74);
        assert_eq!(told(&down, -74, &row(-2, -200, true), 0, true), Told::Further(-200));
        assert_eq!(told(&down, -74, &row(-2, -20, true), 0, true), Told::Another);
    }

    /// In a certified group a node goes on from where the other one is, not
    /// from the end of what that one reserved.
    #[test]
    fn a_certified_node_stays_behind_anothers_reservation() {
        let behind = |s: &ExplicitSequence, r: &SequenceDef| told(s, s.reserved.load(Ordering::SeqCst), r, sequence::RESERVE_AHEAD, true);
        assert_eq!(behind(&counter(1, 5, true, 34), &row(1, 60, true)), Told::Further(28));
        assert_eq!(behind(&counter(10, 51, true, 371), &row(10, 1321, true)), Told::Further(1001));
        // Cut off at the bound: still a value the sequence counts through.
        let r = SequenceDef { max: 1000, ..row(10, 1000, true) };
        let s = ExplicitSequence { max: 1000, ..counter(10, 51, true, 371) };
        assert_eq!(behind(&s, &r), Told::Further(671));
        // Nor outside the bounds.
        let r = SequenceDef { min: 1, ..row(1, 20, true) };
        let s = ExplicitSequence { min: 1, ..counter(1, 5, true, 10) };
        assert_eq!(behind(&s, &r), Told::Further(5));
        assert_eq!(behind(&counter(i64::MAX, 1, true, 2), &row(i64::MAX, i64::MAX, true)), Told::Further(1));
        // A raise never takes a counter back.
        s.raise(3, 20);
        assert_eq!((s.last.load(Ordering::SeqCst), s.reserved.load(Ordering::SeqCst)), (5, 20));
        s.raise(28, 60);
        assert_eq!((s.last.load(Ordering::SeqCst), s.reserved.load(Ordering::SeqCst)), (28, 60));
    }

    #[test]
    fn a_counter_is_replaced_only_as_it_was_found() {
        const DB: u64 = u64::MAX - 77;
        let now = || sequence::explicit(DB, "s").map(|s| s.last.load(Ordering::SeqCst));
        assert!(sequence::put_explicit(DB, "s", None, Some(counter(1, 5, true, 34))));
        assert!(!sequence::put_explicit(DB, "s", None, Some(counter(1, 9, true, 34))), "there is one");
        let was = sequence::explicit(DB, "s").unwrap();
        sequence::register_explicit(DB, "s", counter(1, 7, true, 34));
        assert!(!sequence::put_explicit(DB, "s", Some(&was), Some(counter(1, 9, true, 34))));
        assert!(!sequence::put_explicit(DB, "s", Some(&was), None));
        assert_eq!(now(), Some(7), "one altered here meanwhile is left");
        let was = sequence::explicit(DB, "s").unwrap();
        assert!(sequence::put_explicit(DB, "s", Some(&was), Some(counter(1, 9, true, 34))));
        assert_eq!(now(), Some(9));
        let was = sequence::explicit(DB, "s").unwrap();
        assert!(sequence::put_explicit(DB, "s", Some(&was), None));
        assert_eq!(now(), None);
    }

    /// A `setval` past the reservation is written ahead, and until then the
    /// reservation is still what the row says.
    #[test]
    fn a_setval_leaves_the_reservation_to_its_write() {
        const DB: u64 = u64::MAX - 78;
        sequence::register_explicit(DB, "s", counter(1, 5, true, 34));
        sequence::set_value(DB, "s", 300, true).unwrap();
        assert_eq!(sequence::explicit(DB, "s").unwrap().reserved.load(Ordering::SeqCst), 34);
        assert_eq!(sequence::explicit_needing_reserve(DB), vec![("s".to_string(), 332)]);
    }

    #[test]
    fn a_replicated_write_of_the_rows_is_known_by_its_table() {
        for (sql, writes) in [
            ("UPDATE __rdb_sequences SET last_value = 5", true),
            ("INSERT INTO __rdb_sequences(name) VALUES ('s')", true),
            ("DELETE FROM __rdb_sequences WHERE name = 's'", true),
            ("TRUNCATE t RESTART IDENTITY", true),
            ("INSERT INTO t (a) VALUES ('__rdb_sequences')", false),
            ("UPDATE t SET a = 1", false),
        ] {
            assert_eq!(writes_the_rows(sql), writes, "{sql}");
        }
        assert_eq!(
            strings_in("UPDATE __rdb_sequences SET last_value = 5, is_called = TRUE WHERE name IN ('it''s', 's') AND last_value < 5"),
            ["it_0x27_s", "s"],
            "as names are stored"
        );
        assert!(strings_in("UPDATE __rdb_sequences SET last_value = 5 WHERE name = 'cut").len() <= 1);
    }

    #[test]
    fn a_row_covers_the_values_up_to_its_own() {
        assert!(counter(1, 34, true, 34).covers(34) && !counter(1, 35, true, 34).covers(35));
        assert!(counter(-1, -34, true, -34).covers(-34) && !counter(-1, -35, true, -34).covers(-35));
    }

    /// Mutations: `leave_changed` that keeps all (another session's flush
    /// finds no row and counts it as written, and the block waits for
    /// itself); `settle_restarts` that leaves the change (never written).
    #[test]
    fn a_sequence_made_in_an_open_block_is_written_ahead_after_it() {
        const DB: u64 = u64::MAX - 79;
        let short = || {
            let mut short = sequence::explicit_needing_reserve(DB);
            leave_changed(DB, &mut short);
            short
        };
        // Made in the block, or altered in it; a value taken, or none.
        for (created, last) in [(true, 1), (true, 5), (false, 1), (false, 5)] {
            if !created {
                sequence::register_explicit(DB, "s", counter(1, 1, false, 0));
            }
            sequence::change_explicit(DB, "s", 7, 7, Some(counter(1, last, last != 1, 0)));
            assert!(short().is_empty(), "the block's own to write");
            sequence::settle_restarts(DB, |tx| (tx == 7).then_some(true));
            assert_eq!(short(), vec![("s".to_string(), last + 32)], "the block has ended");
            sequence::forget_explicit(DB, "s");
        }
    }

    /// Values taken past the reservation just before another transaction's
    /// change: every session waits for that one's write of them, and a value
    /// is held to the counter it is of.
    ///
    /// Mutation: `leave_changed` that answers `false`.
    #[test]
    fn a_value_from_before_a_change_is_waited_for() {
        const DB: u64 = u64::MAX - 80;
        sequence::register_explicit(DB, "s", counter(1, 133, true, 33));
        let of = sequence::explicit(DB, "s").unwrap();
        let drawn = |value| {
            let drawn = sequence::session::Drawn { name: "s".into(), value, of: of.clone() };
            std::collections::HashMap::from([(0, drawn)])
        };
        sequence::note_change(DB, "s", 7, 7);
        let mut short = sequence::explicit_needing_reserve(DB);
        assert!(leave_changed(DB, &mut short) && short.is_empty());
        assert_eq!((uncovered(&drawn(33)), uncovered(&drawn(133))), (None, Some("s")));
        reserved_to(&of, 165);
        sequence::change_explicit(DB, "s", 7, 7, Some(counter(1, 1, true, 0)));
        let mut short = sequence::explicit_needing_reserve(DB);
        assert!(!leave_changed(DB, &mut short) && short.is_empty(), "the block's own are its commit's");
        assert_eq!(uncovered(&drawn(133)), None);
        sequence::settle_restarts(DB, |_| Some(true));
        sequence::forget_explicit(DB, "s");
    }

    /// Mutations: `lowered` that leaves the reservation (6 to 34 would be
    /// given with the row at 5, and again after a crash); `as_its_row` that
    /// is never true (the row just written is moved on at once).
    #[test]
    fn a_sequence_just_set_is_left_as_its_row_says() {
        let s = counter(1, 5, true, 34);
        assert!(!as_its_row(&s));
        assert_eq!(lowered(&s), (5, true));
        assert!(!s.covers(5), "not before the row is written");
        reserved_to(&s, 5);
        assert!(as_its_row(&s) && s.covers(5) && !s.covers(6));
        // The next value is the one set.
        let s = counter(1, 7, false, 34);
        assert_eq!(lowered(&s), (7, false));
        assert!(as_its_row(&s) && !s.covers(7));
        // Downwards.
        let s = counter(-2, -10, true, -74);
        assert_eq!(lowered(&s), (-10, true));
        assert!(!s.covers(-10));
        reserved_to(&s, -10);
        assert!(as_its_row(&s) && s.covers(-10) && !s.covers(-12));
    }

    /// Mutation: `next_is_uncovered` that asks of the last value (a sequence
    /// just set passes for covered).
    #[test]
    fn a_sequence_whose_next_value_has_no_row_is_used_up() {
        const DB: u64 = u64::MAX - 81;
        let used_up = |s: ExplicitSequence| {
            sequence::register_explicit(DB, "s", s);
            sequence::is_used_up(DB, "s")
        };
        assert!(used_up(counter(1, 100, true, 100)) && used_up(counter(1, 1, false, 0)));
        assert!(!used_up(counter(1, 100, true, 101)) && !used_up(counter(1, 100, false, 100)));
        assert!(used_up(counter(-2, -10, true, -10)) && !used_up(counter(-2, -10, true, -12)));
        // It has no next value.
        assert!(!used_up(ExplicitSequence { max: 100, ..counter(1, 100, true, 100) }));
        sequence::forget_explicit(DB, "s");
        assert!(!sequence::is_used_up(DB, "s"));
    }

    #[test]
    fn a_clean_stop_records_the_value_reached() {
        let s = counter(1, 7, true, 33);
        assert_eq!(exact_value(&row(1, 33, true), &s), Some((7, true)));
        // Lowered first: the next value is written ahead again.
        assert_eq!(s.reserved.load(Ordering::SeqCst), 6);
        // Downwards, and by more than one.
        assert_eq!(exact_value(&row(-5, -165, true), &counter(-5, -10, true, -165)), Some((-10, true)));
        // `setval(s, 9, false)`: the next value is 9 itself.
        let put = counter(1, 9, false, 33);
        assert_eq!(exact_value(&row(1, 33, true), &put), Some((9, false)));
        // Which no row covers once it is given.
        assert!(!put.covers(9));
        // Said already, or never used.
        assert_eq!(exact_value(&row(1, 7, true), &counter(1, 7, true, 7)), None);
        assert_eq!(exact_value(&row(1, 1, false), &counter(1, 1, false, 0)), None);
        // Another definition than the committed one, or far behind the row:
        // left where nothing is handed out twice.
        for (r, c) in [(row(2, 33, true), counter(1, 7, true, 33)), (row(1, 1000, true), counter(1, 7, true, 1000))] {
            let reserved = c.reserved.load(Ordering::SeqCst);
            assert_eq!(exact_value(&r, &c), None);
            assert_eq!(c.reserved.load(Ordering::SeqCst), reserved);
        }
        // Not one the row is behind, by however much, nor one that began
        // again at its other end.
        assert_eq!(exact_value(&row(1, 33, true), &counter(1, 900, true, 33)), Some((900, true)));
        assert_eq!(exact_value(&row(-1, -33, true), &counter(-1, -900, true, -33)), Some((-900, true)));
        let again = ExplicitSequence { cycle: true, ..counter(1, 3, true, 1000) };
        assert_eq!(exact_value(&row(1, 1000, true), &again), Some((3, true)));
        // The ends of the range do not overflow.
        assert_eq!(exact_value(&row(i64::MAX, i64::MAX, true), &counter(i64::MAX, i64::MIN, true, 0)), Some((i64::MIN, true)));
    }
}
