//! The task that embeds what statements left for later.
//!
//! A semantic column's vector companion is NULL after the statement that
//! wrote its text (`__rdb_search_vector_later`), and after one that could
//! not embed it (no model files, `semantic.enabled` off). The statement
//! names its table here ([`mark`]); this task reads the table's rows whose
//! vector is missing, embeds their texts and stores each vector with an
//! `UPDATE` that holds only while the row still has that text and no vector.
//! So the row is found by its words at once and by its meaning a moment
//! later, and a text changed in between is simply read again.
//!
//! Nothing is queued anywhere but in the rows themselves: a vector that is
//! NULL beside a text is the work to do. After a restart every table with a
//! semantic column is looked at once, which finds what a crash interrupted;
//! the same look is repeated every [`RECHECK`], which finds rows another
//! node replicated here before embedding them.
//!
//! A page is read in the table's own order, without a sort: rows already
//! embedded are skipped by the scan, which costs far less than the pass over
//! the model that each of the page's rows then takes.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;

use crate::core::database::Database;
use crate::core::search;

/// Rows read at a time.
const PAGE: usize = 64;
/// How often every table with a semantic column is looked at unasked.
const RECHECK: Duration = Duration::from_secs(600);
/// How long the task lets marks gather before it reads their tables: a
/// table is read whole to find its texts without a vector, so a steady
/// trickle of writes costs one read a second, not one a write.
const GATHER: Duration = Duration::from_secs(1);
/// When a table that was marked is looked at again after its sweep: a row
/// written in a transaction still open then was not there to read, and
/// nothing marks the table when it commits.
const REVISIT: [Duration; 2] = [Duration::from_secs(5), Duration::from_secs(60)];
/// How long the task waits before trying again what failed.
const RETRY: Duration = Duration::from_secs(30);

/// Vectors this task stored, and texts it could not store one for.
pub static STORED: AtomicU64 = AtomicU64::new(0);
pub static FAILED: AtomicU64 = AtomicU64::new(0);

/// Why the last table that could not be embedded could not, until one is.
pub fn last_error() -> Option<String> {
    LAST_ERROR.lock().clone()
}

static LAST_ERROR: Mutex<Option<String>> = Mutex::new(None);

/// Texts without a vector yet, per (database, table, column): counted when
/// the task takes the table up and taken down as it stores each vector.
/// `pg_rdb_search_columns` shows it as `pending`.
///
/// Beside each count, how many rows were ever marked: a count is made by a
/// statement that takes time, and the rows written while it ran are added
/// to what it found instead of being lost under it.
fn pending() -> &'static Mutex<std::collections::HashMap<(u64, String, String), (u64, u64)>> {
    static PENDING: std::sync::OnceLock<Mutex<std::collections::HashMap<(u64, String, String), (u64, u64)>>> = std::sync::OnceLock::new();
    PENDING.get_or_init(|| Mutex::new(std::collections::HashMap::new()))
}

/// How many texts of `column` wait for their vector, when the task has
/// counted them.
pub fn pending_of(database: u64, table: &str, column: &str) -> Option<u64> {
    pending().lock().iter().find(|((d, t, c), _)| *d == database && t == table && c.eq_ignore_ascii_case(column)).map(|(_, n)| n.0)
}

/// One more text of `column` waits: a row was written without its vector.
/// The count is the task's to make exact when it takes the table up; until
/// then a load shows as what it wrote, not as nothing.
pub fn mark_text(database: u64, table: &str, column: &str) {
    {
        let mut all = pending().lock();
        match all.iter_mut().find(|((d, t, c), _)| *d == database && t == table && c.eq_ignore_ascii_case(column)) {
            Some((_, n)) => *n = (n.0 + 1, n.1 + 1),
            None => {
                all.insert((database, table.to_string(), column.to_string()), (1, 1));
            }
        }
    }
    mark(database, table);
}

/// Rows of `column` marked so far: read before a count, given to
/// [`set_pending`] after it.
fn marked(database: u64, table: &str, column: &str) -> u64 {
    pending().lock().iter().find(|((d, t, c), _)| *d == database && t == table && c.eq_ignore_ascii_case(column)).map_or(0, |(_, n)| n.1)
}

/// `count` texts were found waiting by a statement that began when `before`
/// rows had been marked: those marked since are waiting too.
///
/// `floor`: the table was just written to, and the statement that wrote it
/// may not have committed, so its rows were not there to count. What was
/// found then only raises the figure; the look after it ([`REVISIT`]) sets
/// it.
fn set_pending(database: u64, table: &str, column: &str, count: u64, before: u64, floor: bool) {
    let mut all = pending().lock();
    match all.iter_mut().find(|((d, t, c), _)| *d == database && t == table && c.eq_ignore_ascii_case(column)) {
        Some((_, n)) => {
            let found = count + n.1.saturating_sub(before);
            n.0 = if floor { found.max(n.0) } else { found };
        }
        None => {
            all.insert((database, table.to_string(), column.to_string()), (count, 0));
        }
    }
}

/// Counts the texts of each semantic column of `table` that have no vector.
async fn count(database: &rclite::Arc<Database>, table: &str, floor: bool) {
    let columns: Vec<search::Decl> = {
        let Some(view) = database.schema_view(table) else { return };
        let schema = view.schema();
        search::declared(&schema.fields, &schema.generated).into_iter().filter(|d| d.semantic.is_some()).collect()
    };
    for column in columns {
        let sql = format!(
            "SELECT count(*)::text FROM {} WHERE {} IS NULL AND {} IS NOT NULL AND {} <> ''",
            ident(table),
            ident(&vector_column_name(&column)),
            ident(&column.column),
            ident(&column.column),
        );
        let before = marked(database.id, table, &column.column);
        let counted = match run(database, &sql).await {
            Ok(response) if response.first() == Some(&2) => crate::core::row::row::vec_into_rows(&response[1..])
                .ok()
                .and_then(|rows| rows.first().and_then(|row| row.columns.first().map(|c| String::from_utf8_lossy(c.data.into_slice()).to_string())))
                .and_then(|text| text.trim().parse::<u64>().ok()),
            _ => None,
        };
        if let Some(counted) = counted {
            set_pending(database.id, table, &column.column, counted, before, floor);
        }
    }
}

fn dirty() -> &'static Mutex<HashSet<(u64, String)>> {
    static DIRTY: std::sync::OnceLock<Mutex<HashSet<(u64, String)>>> = std::sync::OnceLock::new();
    DIRTY.get_or_init(|| Mutex::new(HashSet::new()))
}

fn notify() -> &'static tokio::sync::Notify {
    static NOTIFY: std::sync::OnceLock<tokio::sync::Notify> = std::sync::OnceLock::new();
    NOTIFY.get_or_init(tokio::sync::Notify::new)
}

/// `table` of the database `database` has a text without its vector.
pub fn mark(database: u64, table: &str) {
    let fresh = {
        let mut all = dirty().lock();
        // Looked up before it is made a `String`: a bulk load marks its
        // table once per row.
        if all.iter().any(|(d, t)| *d == database && t == table) { false } else { all.insert((database, table.to_string())) }
    };
    if fresh {
        notify().notify_one();
    }
}

/// Wakes the task: something it waits for may have changed.
pub fn wake() {
    notify().notify_one();
}

/// Tables marked and not yet finished.
pub fn waiting() -> usize {
    dirty().lock().len()
}

/// Starts the task over `databases` (the catalogue's map, held weakly), as
/// `auto_compact::spawn` starts its own.
/// Loads the model and runs one pass through it, once, off the runtime's
/// threads: a catalogue with a semantic column is about to be searched by
/// meaning, and the first such search should not be the one that waits for
/// the model's files.
fn warm() {
    static WARMED: std::sync::Once = std::sync::Once::new();
    if !super::enabled() {
        return;
    }
    WARMED.call_once(|| {
        tokio::task::spawn_blocking(|| {
            if let Err(reason) = super::embed_query("warm") {
                log::warn!("the embedding model did not load at the start: {reason}");
            }
        });
    });
}

pub fn spawn<M>(databases: std::sync::Weak<M>, all: fn(&M) -> Vec<rclite::Arc<Database>>)
where
    M: Send + Sync + 'static,
{
    if !cfg!(feature = "semantic") {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    handle.spawn(async move {
        let mut looked: Option<std::time::Instant> = None;
        // Tables to look at again, when, and which of [`REVISIT`] comes next.
        let mut revisits: Vec<((u64, String), std::time::Instant, usize)> = Vec::new();
        loop {
            let Some(map) = databases.upgrade() else { return };
            let all_databases = all(&map);
            drop(map);
            // Every table with a semantic column, at the start and now and
            // then.
            // Tables this look put in itself: no statement wrote to them, so
            // they are not looked at again after it.
            let mut unasked: Vec<(u64, String)> = Vec::new();
            if looked.is_none_or(|at| at.elapsed() >= RECHECK) {
                looked = Some(std::time::Instant::now());
                for database in &all_databases {
                    for table in database.table_names() {
                        let semantic = database.schema_view(&table).is_some_and(|view| {
                            let schema = view.schema();
                            search::declared(&schema.fields, &schema.generated).iter().any(|d| d.semantic.is_some())
                        });
                        if semantic {
                            if dirty().lock().insert((database.id, table.clone())) {
                                unasked.push((database.id, table));
                            }
                            warm();
                        }
                    }
                }
            }
            // This catalogue's tables only: a process may hold several
            // catalogues (an embedded engine's, a test's), each with its own
            // task over the one set of marks.
            let ours = |id: u64| all_databases.iter().any(|d| d.id == id);
            // What a statement marked starts its revisits over; what is due
            // for one is work now.
            let marked_now: Vec<(u64, String)> = dirty().lock().iter().filter(|(id, _)| ours(*id)).cloned().collect();
            let now = std::time::Instant::now();
            let due: Vec<((u64, String), usize)> = revisits.iter().filter(|(_, at, _)| *at <= now).map(|(k, _, step)| (k.clone(), *step)).collect();
            revisits.retain(|(k, at, _)| *at > now && !marked_now.contains(k));
            for (key, step) in due {
                if !marked_now.contains(&key) {
                    dirty().lock().insert(key.clone());
                    if let Some(wait) = REVISIT.get(step + 1) {
                        revisits.push((key, now + *wait, step + 1));
                    }
                }
            }
            // Written to just now: counted as a floor.
            let mut fresh: Vec<(u64, String)> = Vec::new();
            for key in marked_now {
                if !unasked.contains(&key) {
                    fresh.push(key.clone());
                    revisits.push((key, now + REVISIT[0], 0));
                }
            }
            let work: Vec<(u64, String)> = dirty().lock().iter().filter(|(id, _)| ours(*id)).cloned().collect();
            let mut again = false;
            if super::enabled() {
                // Every table's count first: one that waits behind another
                // shows what it waits with.
                for (id, table) in &work {
                    if let Some(database) = all_databases.iter().find(|d| d.id == *id) {
                        count(database, table, fresh.iter().any(|(d, t)| d == id && t == table)).await;
                    }
                }
                for (id, table) in work {
                    let Some(database) = all_databases.iter().find(|d| d.id == id) else { continue };
                    // Taken out first: a statement that marks the table
                    // while it is read marks it again.
                    dirty().lock().remove(&(id, table.clone()));
                    match sweep(database, &table, fresh.iter().any(|(d, t)| *d == id && *t == table)).await {
                        Ok(()) => {
                            // Only its own error is cleared by a table.
                            let mut last = LAST_ERROR.lock();
                            if last.as_ref().is_some_and(|e| e.starts_with(&format!("\"{table}\": "))) {
                                *last = None;
                            }
                        }
                        Err(reason) => {
                            *LAST_ERROR.lock() = Some(format!("\"{table}\": {reason}"));
                            log::warn!("embedding the texts of \"{table}\": {reason}; it is tried again");
                            dirty().lock().insert((id, table));
                            again = true;
                        }
                    }
                }
            }
            let waiting = dirty().lock().iter().any(|(id, _)| ours(*id));
            // Nothing of a database is kept while this waits: held through
            // the minute below, a stopped server's databases, their files
            // and their log stayed open that long after it ("the stopped
            // server's log is still held" in eleven compat tests, and a
            // reopened table sealed by the old one in six more).
            drop(all_databases);
            if waiting && !again && super::enabled() {
                tokio::time::sleep(GATHER).await;
                continue;
            }
            let mut wait = if again { RETRY } else { Duration::from_secs(60) };
            if let Some(next) = revisits.iter().map(|(_, at, _)| *at).min() {
                wait = wait.min(next.saturating_duration_since(std::time::Instant::now()).max(Duration::from_millis(100)));
            }
            if tokio::time::timeout(wait, notify().notified()).await.is_ok() {
                tokio::time::sleep(GATHER).await;
            }
            if databases.strong_count() == 0 {
                return;
            }
        }
    });
}

fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

async fn run(database: &rclite::Arc<Database>, sql: &str) -> Result<Vec<u8>, String> {
    run_waiting(database, sql, crate::synchronous_commit()).await
}

/// [`run`], with the caller saying whether the statement waits for the
/// log's sync. A vector is stored without the wait: its record is in the
/// log and synced with the next ones, and a crash before that leaves a text
/// without its vector, which is this task's work again.
async fn run_waiting(database: &rclite::Arc<Database>, sql: &str, wait: bool) -> Result<Vec<u8>, String> {
    // Read as a client's statement is (casts, quoted names).
    let sql = crate::pgwire::rewrite_statement_text(database, sql).map_err(|(_, reason)| reason)?;
    let purpose =
        crate::core::rql::lexer_s1::recognize_query_purpose(&sql).ok_or_else(|| format!("could not read {sql}"))?;
    let response = crate::core::rql::executor::execute_with_sync(purpose, database.clone(), wait).await;
    match response.first() {
        Some(3) => Err(String::from_utf8_lossy(&response[1..]).to_string()),
        _ => Ok(response),
    }
}

/// Embeds the texts of `table` that have no vector.
async fn sweep(database: &rclite::Arc<Database>, table: &str, floor: bool) -> Result<(), String> {
    let (columns, key) = {
        let Some(view) = database.schema_view(table) else { return Ok(()) };
        let schema = view.schema();
        let columns: Vec<search::Decl> =
            search::declared(&schema.fields, &schema.generated).into_iter().filter(|d| d.semantic.is_some()).collect();
        let key = crate::core::rql::unique_key::primary_key_of_named(schema, table).map(|k| k.columns);
        (columns, key)
    };
    if columns.is_empty() {
        return Ok(());
    }
    let Some(key) = key.filter(|k| !k.is_empty()) else {
        return Err("the table has no primary key to store a vector by".to_string());
    };
    let key_list: Vec<String> = key.iter().map(|k| format!("{}::text", ident(k))).collect();
    for column in columns {
        let vector = column.vector_column().expect("semantic");
        loop {
            let select = format!(
                "SELECT {}, {} FROM {} WHERE {} IS NULL AND {} IS NOT NULL AND {} <> '' LIMIT {PAGE}",
                key_list.join(", "),
                ident(&column.column),
                ident(table),
                ident(&vector),
                ident(&column.column),
                ident(&column.column),
            );
            let before = marked(database.id, table, &column.column);
            let response = run(database, &select).await?;
            if response.first() != Some(&2) {
                return Err("the texts to embed were not answered as rows".to_string());
            }
            let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
            if rows.is_empty() {
                set_pending(database.id, table, &column.column, 0, before, floor);
                break;
            }
            // Found work: only now is the model needed.
            if let Some(reason) = super::unavailable_reason() {
                return Err(reason);
            }
            let mut jobs: Vec<(Vec<String>, String)> = Vec::with_capacity(rows.len());
            for row in &rows {
                if row.columns.len() != key.len() + 1 {
                    return Err("a page of texts came back in another shape".to_string());
                }
                let text = |i: usize| String::from_utf8_lossy(row.columns[i].data.into_slice()).to_string();
                jobs.push(((0..key.len()).map(text).collect(), text(key.len())));
            }
            // The page's texts, [`super::threads`] at a time, off the
            // runtime's threads.
            let vectors = tokio::task::spawn_blocking(move || {
                let threads = super::threads().min(jobs.len()).max(1);
                let next = std::sync::atomic::AtomicUsize::new(0);
                let out: Mutex<Vec<Option<Result<Option<Vec<f32>>, String>>>> = Mutex::new(vec![None; jobs.len()]);
                std::thread::scope(|scope| {
                    for _ in 0..threads {
                        scope.spawn(|| {
                            loop {
                                let at = next.fetch_add(1, Ordering::Relaxed);
                                let Some((_, text)) = jobs.get(at) else { break };
                                let vector = super::embed_document(text);
                                out.lock()[at] = Some(vector);
                            }
                        });
                    }
                });
                let vectors = out.into_inner();
                (jobs, vectors)
            })
            .await
            .map_err(|e| e.to_string())?;
            let (jobs, vectors) = vectors;
            let mut stored = 0usize;
            for ((keys, text), vector) in jobs.into_iter().zip(vectors) {
                let vector = match vector {
                    Some(Ok(Some(vector))) => vector,
                    Some(Ok(None)) | None => continue,
                    Some(Err(reason)) => {
                        FAILED.fetch_add(1, Ordering::Relaxed);
                        return Err(reason);
                    }
                };
                let by_key: Vec<String> = key
                    .iter()
                    .zip(&keys)
                    .map(|(k, v)| format!("{} = {}", ident(k), crate::core::value_codec::quote_sql(v)))
                    .collect();
                let update = format!(
                    "UPDATE {} SET {} = {}('{}') WHERE {} AND {} IS NULL AND {} = {}",
                    ident(table),
                    ident(&vector_column_name(&column)),
                    search::STORE_FUNCTION,
                    super::vector_text(&vector),
                    by_key.join(" AND "),
                    ident(&vector_column_name(&column)),
                    ident(&column.column),
                    crate::core::value_codec::quote_sql(&text),
                );
                let response = run_waiting(database, &update, false).await?;
                if affected(&response) != Some(0) {
                    stored += 1;
                    STORED.fetch_add(1, Ordering::Relaxed);
                    if let Some(left) = pending().lock().iter_mut().find(|((d, t, c), _)| *d == database.id && t == table && *c == column.column) {
                        left.1.0 = left.1.0.saturating_sub(1);
                    }
                }
            }
            // A page none of whose rows took its vector would be read again
            // as it is: left for the next look.
            if stored == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    }
    Ok(())
}

fn vector_column_name(column: &search::Decl) -> String {
    column.vector_column().expect("semantic")
}

/// Rows a write's response says it changed, when it says.
fn affected(response: &[u8]) -> Option<u64> {
    match response {
        [0, rest @ ..] if rest.len() >= 8 => Some(u64::from_le_bytes(rest[..8].try_into().ok()?)),
        _ => None,
    }
}
