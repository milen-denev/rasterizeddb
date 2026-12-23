//! The traffic ledger (feature `traffic_ledger`): every byte between the
//! shards and this gateway, per database and per UTC hour, kept durably in
//! the configuration store's `traffic` table, for billing. The shard →
//! gateway direction (`in_*`) is what a cloud provider bills as egress.
//!
//! Unlike the client statistics (`stats`), the ledger is never reset and
//! never folds clients together: its only bound is the in-memory part,
//! which a flush empties.
//!
//! **What is counted.** An [`Observer`]: each statement's shard bytes
//! (`StatementStats`), as framed (`plain`) and as sent (`wire`, after
//! compression); a PostgreSQL session's COPY data and its close (pooled
//! reset included); the native front end's requests (each a statement),
//! its session opens and closes. The gateway's own shard calls, which no
//! client's statement makes (Hello and the compression handshake, map
//! fetches, the LISTEN poller, the deadlock detector, the pool's sweep, the
//! configuration API's own statements and status probes), are booked under
//! the database `(gateway)` ([`GATEWAY_TRAFFIC`]).
//!
//! **What is not.** A statement that reached no shard (refused at login,
//! answered by the gateway itself) adds nothing, its statement count
//! included. The Redis front end (`kv_listen`) and the TCP relay mode carry
//! their bytes on connections of their own, outside rshard, and are not
//! counted. Bytes of a request lost with its connection (no reply) are not
//! counted.
//!
//! **Durable, exactly once.** Counts are added to an in-memory map keyed by
//! (hour, database); every `flush` interval (and on a clean shutdown, and
//! when the map holds over [`MAX_ENTRIES`] entries) they are written with
//! an UPSERT that adds to the stored row, a statement per chunk of rows.
//! Only the counts a statement that succeeded wrote are taken out of the
//! map, so a failed flush keeps its counts for the next one, and nothing is
//! written twice. A flush that keeps failing lets the map grow to ten times
//! the bound; past that, new keys of the hour are booked under
//! `(overflow)` (the bytes are kept, their database is not).

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use rasterizeddb_gateway::hooks::{ClientInfo, GATEWAY_TRAFFIC, Observer, StatementStats};
use rasterizeddb_gateway::meter::Traffic;

/// The ledger's table in the configuration store.
pub const TRAFFIC_TABLE: &str = "CREATE TABLE IF NOT EXISTS traffic (hour BIGINT, database TEXT, in_wire BIGINT, in_plain BIGINT, \
    out_wire BIGINT, out_plain BIGINT, statements BIGINT, PRIMARY KEY (hour, database))";

/// Over this many (hour, database) entries in memory, a flush is started.
pub const MAX_ENTRIES: usize = 10_000;

/// Where new keys go once the map is ten times [`MAX_ENTRIES`] (the store
/// failing for long).
pub const OVERFLOW: &str = "(overflow)";

/// Rows per UPSERT statement.
const CHUNK: usize = 200;

/// One (hour, database)'s counts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub in_wire: u64,
    pub in_plain: u64,
    pub out_wire: u64,
    pub out_plain: u64,
    pub statements: u64,
}

impl Counts {
    fn of(t: &Traffic) -> Counts {
        Counts { in_wire: t.in_wire, in_plain: t.in_plain, out_wire: t.out_wire, out_plain: t.out_plain, statements: t.statements }
    }

    fn add(&mut self, o: &Counts) {
        self.in_wire += o.in_wire;
        self.in_plain += o.in_plain;
        self.out_wire += o.out_wire;
        self.out_plain += o.out_plain;
        self.statements += o.statements;
    }

    /// `self - o`; `o` was taken from `self` earlier, so never below zero.
    fn subtract(&mut self, o: &Counts) {
        self.in_wire = self.in_wire.saturating_sub(o.in_wire);
        self.in_plain = self.in_plain.saturating_sub(o.in_plain);
        self.out_wire = self.out_wire.saturating_sub(o.out_wire);
        self.out_plain = self.out_plain.saturating_sub(o.out_plain);
        self.statements = self.statements.saturating_sub(o.statements);
    }

    fn is_zero(&self) -> bool {
        *self == Counts::default()
    }
}

/// (hour start, UTC unix seconds; database).
pub type Key = (i64, String);

fn now_secs() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

/// The start of the UTC hour `t` is in.
pub fn hour_of(t: i64) -> i64 {
    t.div_euclid(3600) * 3600
}

fn sql_text(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// One thread's counts not yet drained into the ledger: by hour, then by
/// database, so adding to a known one allocates nothing.
#[derive(Default)]
struct Partial {
    by_hour: HashMap<i64, HashMap<String, Counts>>,
    entries: usize,
}

static NEXT_LEDGER: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// This thread's partial of each ledger (by the ledger's id).
    static PARTIALS: RefCell<Vec<(usize, Arc<Mutex<Partial>>)>> = const { RefCell::new(Vec::new()) };
}

/// Every statement adds to its own core's [`Partial`] under that core's own
/// lock, which only a reader ever contends for: no lock shared by the
/// cores, no allocation once a database has been seen in the hour. Every
/// reader drains the partials into `pending` first, so what is read, kept
/// and written is exactly what was added.
pub struct Ledger {
    pending: Mutex<HashMap<Key, Counts>>,
    id: usize,
    partials: Mutex<Vec<Arc<Mutex<Partial>>>>,
    max_entries: usize,
    /// One flush at a time: the scheduled one, an eviction's, shutdown's.
    flushing: tokio::sync::Mutex<()>,
    /// Raised when the map passes `max_entries`.
    evict: tokio::sync::Notify,
    /// Book the process-wide unmetered count (`meter::take_unmetered`)
    /// under `(gateway)` at each flush: off in tests, which share the
    /// process with others.
    take_unmetered: bool,
    /// The store, once open: another connection when it was closed and
    /// opened again (a handover that failed).
    store: RwLock<Option<Arc<rasterizeddb_client::Client>>>,
    pub flush_every: std::time::Duration,
}

impl Ledger {
    pub fn new(flush_every: std::time::Duration) -> Ledger {
        Ledger::with_bound(flush_every, MAX_ENTRIES, true)
    }

    fn with_bound(flush_every: std::time::Duration, max_entries: usize, take_unmetered: bool) -> Ledger {
        Ledger {
            pending: Mutex::new(HashMap::new()),
            id: NEXT_LEDGER.fetch_add(1, Ordering::Relaxed),
            partials: Mutex::new(Vec::new()),
            max_entries,
            flushing: tokio::sync::Mutex::new(()),
            evict: tokio::sync::Notify::new(),
            take_unmetered,
            store: RwLock::new(None),
            flush_every,
        }
    }

    /// Adds `c` to `database`'s row of the hour `at` is in.
    pub fn add(&self, at: i64, database: &str, c: &Counts) {
        if c.is_zero() {
            return;
        }
        let hour = hour_of(at);
        let part = self.partial();
        let mut p = part.lock().unwrap_or_else(|e| e.into_inner());
        let bound = self.max_entries * 10;
        let Partial { by_hour, entries } = &mut *p;
        let dbs = by_hour.entry(hour).or_default();
        match dbs.get_mut(database) {
            Some(cur) => cur.add(c),
            None => {
                let name = if *entries >= bound { OVERFLOW } else { database };
                match dbs.get_mut(name) {
                    Some(cur) => cur.add(c),
                    None => {
                        dbs.insert(name.to_string(), *c);
                        *entries += 1;
                    }
                }
            }
        }
        let over = *entries > self.max_entries;
        drop(p);
        if over {
            self.evict.notify_one();
        }
    }

    /// This thread's partial, registered with the ledger at first use.
    fn partial(&self) -> Arc<Mutex<Partial>> {
        PARTIALS.with(|ps| {
            if let Some((_, p)) = ps.borrow().iter().find(|(id, _)| *id == self.id) {
                return p.clone();
            }
            let p = Arc::new(Mutex::new(Partial::default()));
            self.partials.lock().unwrap_or_else(|e| e.into_inner()).push(p.clone());
            ps.borrow_mut().push((self.id, p.clone()));
            p
        })
    }

    /// Moves every thread's partial into `pending` (under its lock): the
    /// same bound applies as to an add, so no byte is dropped.
    fn drain(&self) -> std::sync::MutexGuard<'_, HashMap<Key, Counts>> {
        let parts: Vec<Arc<Mutex<Partial>>> = self.partials.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        for part in parts {
            let taken = std::mem::take(&mut *part.lock().unwrap_or_else(|e| e.into_inner()));
            for (hour, dbs) in taken.by_hour {
                // A database's own entries before the overflow row, as they
                // were added: the overflow row takes only what found no room.
                let (overflow, own): (Vec<_>, Vec<_>) = dbs.into_iter().partition(|(db, _)| db == OVERFLOW);
                for (db, c) in own.into_iter().chain(overflow) {
                    let key = (hour, db);
                    let key = if pending.len() >= self.max_entries * 10 && !pending.contains_key(&key) { (hour, OVERFLOW.to_string()) } else { key };
                    pending.entry(key).or_default().add(&c);
                }
            }
        }
        pending
    }

    /// What is in memory, not written yet.
    pub fn pending(&self) -> HashMap<Key, Counts> {
        self.drain().clone()
    }

    fn over_bound(&self) -> bool {
        self.drain().len() > self.max_entries
    }

    /// Writes what is in memory through `run` (one statement per chunk),
    /// taking out only what a statement that succeeded wrote. The first
    /// failure stops it and is returned; what was not written stays.
    pub async fn flush_with<F, Fut>(&self, mut run: F) -> Result<usize, String>
    where
        F: FnMut(String) -> Fut,
        Fut: Future<Output = Result<(), String>>,
    {
        let _turn = self.flushing.lock().await;
        if self.take_unmetered {
            let t = rasterizeddb_gateway::meter::take_unmetered();
            self.add(now_secs(), GATEWAY_TRAFFIC, &Counts::of(&t));
        }
        let mut rows: Vec<(Key, Counts)> = self.pending().into_iter().collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        let mut written = 0;
        for chunk in rows.chunks(CHUNK) {
            run(upsert_sql(chunk)).await?;
            let mut p = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            for (k, c) in chunk {
                if let Some(cur) = p.get_mut(k) {
                    cur.subtract(c);
                    if cur.is_zero() {
                        p.remove(k);
                    }
                }
            }
            written += chunk.len();
        }
        Ok(written)
    }

    /// The store is another process's: nothing is written to it any more, and
    /// what is counted waits for [`Ledger::export`].
    pub fn handed_over(&self) {
        *self.store.write().unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// Takes what is in memory, as bytes for the process that takes over from
    /// this one at a handover (`rasterizeddb_gateway::handover`): the store
    /// is that process's by then, so this one cannot write it. One line a
    /// row: the hour, the five counts, then the database (which may hold
    /// spaces, so it is last).
    pub fn export(&self) -> Vec<u8> {
        if self.take_unmetered {
            let t = rasterizeddb_gateway::meter::take_unmetered();
            self.add(now_secs(), GATEWAY_TRAFFIC, &Counts::of(&t));
        }
        let mut rows: Vec<(Key, Counts)> = std::mem::take(&mut *self.drain()).into_iter().collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        let mut out = String::new();
        for ((hour, database), c) in rows {
            if database.contains('\n') {
                continue;
            }
            out.push_str(&format!("T {hour} {} {} {} {} {} {database}\n", c.in_wire, c.in_plain, c.out_wire, c.out_plain, c.statements));
        }
        out.into_bytes()
    }

    /// Adds what [`Ledger::export`] of the process this one took over from
    /// wrote; the next flush stores it. A line that does not read is
    /// skipped. Returns the rows taken.
    pub fn import(&self, state: &[u8]) -> usize {
        let mut taken = 0;
        for line in String::from_utf8_lossy(state).lines() {
            let mut w = line.splitn(8, ' ');
            if w.next() != Some("T") {
                continue;
            }
            let hour = match w.next().and_then(|x| x.parse::<i64>().ok()) {
                Some(h) => h,
                None => continue,
            };
            let mut n = || w.next().and_then(|x| x.parse::<u64>().ok());
            let (Some(in_wire), Some(in_plain), Some(out_wire), Some(out_plain), Some(statements)) = (n(), n(), n(), n(), n()) else { continue };
            let Some(database) = w.next() else { continue };
            self.add(hour, database, &Counts { in_wire, in_plain, out_wire, out_plain, statements });
            taken += 1;
        }
        taken
    }

    /// [`Ledger::flush_with`] on the store, once it is open.
    pub async fn flush(&self) -> Result<usize, String> {
        let store = self.store.read().unwrap_or_else(|e| e.into_inner()).clone();
        let Some(store) = store else { return Ok(0) };
        self.flush_with(|sql| {
            let store = store.clone();
            async move { store.run(&sql).await.map(|_| ()).map_err(|e| e.to_string()) }
        })
        .await
    }

    /// The store is open: its table made, and the flush task started on
    /// `rt` (every `flush_every`, and at once past the bound).
    pub fn start(self: &Arc<Self>, store: Arc<rasterizeddb_client::Client>, rt: &tokio::runtime::Handle) {
        if self.store.write().unwrap_or_else(|e| e.into_inner()).replace(store.clone()).is_some() {
            // The flush task runs, and writes to this one from now on.
            return;
        }
        let me = self.clone();
        rt.spawn(async move {
            if let Err(e) = store.run(TRAFFIC_TABLE).await {
                log::error!("the traffic ledger's table could not be made ({e}): traffic is counted in memory only until it can");
            }
            let mut tick = tokio::time::interval(me.flush_every);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await;
            loop {
                tokio::select! {
                    _ = tick.tick() => {}
                    _ = me.evict.notified() => {}
                }
                if let Err(e) = me.flush().await {
                    log::warn!("the traffic ledger was not written (its counts are kept for the next flush): {e}");
                    // A store that fails at once is not asked again on
                    // every eviction notice: the next tick retries.
                    if me.over_bound() {
                        tick.tick().await;
                    }
                }
            }
        });
    }
}

/// One UPSERT adding `rows` to what the table holds.
fn upsert_sql(rows: &[(Key, Counts)]) -> String {
    let values: Vec<String> = rows
        .iter()
        .map(|((hour, db), c)| format!("({hour}, {}, {}, {}, {}, {}, {})", sql_text(db), c.in_wire, c.in_plain, c.out_wire, c.out_plain, c.statements))
        .collect();
    format!(
        "INSERT INTO traffic (hour, database, in_wire, in_plain, out_wire, out_plain, statements) VALUES {} \
         ON CONFLICT (hour, database) DO UPDATE SET in_wire = traffic.in_wire + EXCLUDED.in_wire, \
         in_plain = traffic.in_plain + EXCLUDED.in_plain, out_wire = traffic.out_wire + EXCLUDED.out_wire, \
         out_plain = traffic.out_plain + EXCLUDED.out_plain, statements = traffic.statements + EXCLUDED.statements",
        values.join(", ")
    )
}

impl Observer for Ledger {
    fn statement(&self, client: &ClientInfo, s: &StatementStats) {
        if s.shard_calls == 0 {
            return;
        }
        let c = Counts {
            in_wire: s.shard_bytes_in_wire,
            in_plain: s.shard_bytes_in_plain,
            out_wire: s.shard_bytes_out_wire,
            out_plain: s.shard_bytes_out_plain,
            statements: 1,
        };
        self.add(now_secs(), &client.database, &c);
    }

    fn shard_traffic(&self, database: &str, t: &Traffic) {
        if t.calls == 0 {
            return;
        }
        self.add(now_secs(), database, &Counts::of(t));
    }
}

/// Rows of the stored ledger: `(hour, database, counts)` with `from <=
/// hour < to`, of one database or all.
pub async fn read(store: &rasterizeddb_client::Client, from: i64, to: i64, database: Option<&str>) -> Result<Vec<(i64, String, Counts)>, String> {
    let mut sql = format!("SELECT hour, database, in_wire, in_plain, out_wire, out_plain, statements FROM traffic WHERE hour >= {from} AND hour < {to}");
    if let Some(d) = database {
        sql.push_str(&format!(" AND database = {}", sql_text(d)));
    }
    let rows = store.run(&sql).await.map_err(|e| e.to_string())?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows.iter() {
        let n = |i: usize| r.get::<i64>(i).map(|v| v.max(0) as u64).map_err(|e| e.to_string());
        out.push((
            r.get::<i64>(0).map_err(|e| e.to_string())?,
            r.get::<String>(1).map_err(|e| e.to_string())?,
            Counts { in_wire: n(2)?, in_plain: n(3)?, out_wire: n(4)?, out_plain: n(5)?, statements: n(6)? },
        ));
    }
    out.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    Ok(out)
}

/// Per-database totals of `rows`, by name.
pub fn totals(rows: &[(i64, String, Counts)]) -> BTreeMap<String, Counts> {
    let mut t: BTreeMap<String, Counts> = BTreeMap::new();
    for (_, db, c) in rows {
        t.entry(db.clone()).or_default().add(c);
    }
    t
}

/// Days since 1970-01-01 of a civil date (Howard Hinnant's algorithm).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The civil (year, month) of a day count since 1970-01-01.
fn civil_from_days(z: i64) -> (i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    (y, m)
}

/// The start of the UTC month `t` is in, and of the next.
pub fn month_of(t: i64) -> (i64, i64) {
    let (y, m) = civil_from_days(t.div_euclid(86_400));
    let start = days_from_civil(y, m, 1) * 86_400;
    let (ny, nm) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
    (start, days_from_civil(ny, nm, 1) * 86_400)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn c(in_wire: u64, in_plain: u64) -> Counts {
        Counts { in_wire, in_plain, out_wire: 10, out_plain: 20, statements: 1 }
    }

    fn ledger(max: usize) -> Ledger {
        Ledger::with_bound(Duration::from_secs(60), max, false)
    }

    fn info(db: &str) -> ClientInfo {
        ClientInfo { session: 1, database: db.into(), role: "app".into(), address: "10.0.0.1:5000".into(), application: String::new() }
    }

    #[test]
    fn ledger_adds_per_hour_and_database() {
        let l = ledger(100);
        let h = 1_764_000_000 - 1_764_000_000 % 3600;
        l.add(h + 5, "acme", &c(100, 400));
        l.add(h + 3599, "acme", &c(1, 2));
        l.add(h + 3600, "acme", &c(7, 8));
        l.add(h + 10, "globex", &c(3, 3));
        l.add(h + 10, "globex", &Counts::default());
        let p = l.pending();
        assert_eq!(p.len(), 3, "two hours of acme, one of globex; an empty add makes no entry");
        let a = p[&(h, "acme".to_string())];
        assert_eq!((a.in_wire, a.in_plain, a.out_wire, a.out_plain, a.statements), (101, 402, 20, 40, 2));
        assert_eq!(p[&(h + 3600, "acme".to_string())].in_wire, 7);
        assert_eq!(p[&(h, "globex".to_string())].in_plain, 3);
    }

    #[test]
    fn ledger_observer_counts_only_what_reached_a_shard() {
        let l = ledger(100);
        // Refused before a shard (or answered by the gateway): nothing.
        l.statement(&info("acme"), &StatementStats { latency_us: 5, ..Default::default() });
        assert!(l.pending().is_empty());
        let s = StatementStats {
            shard_calls: 2,
            shard_bytes_in_wire: 50,
            shard_bytes_in_plain: 500,
            shard_bytes_out_wire: 30,
            shard_bytes_out_plain: 60,
            ..Default::default()
        };
        l.statement(&info("acme"), &s);
        l.shard_traffic("acme", &Traffic { calls: 1, statements: 0, out_plain: 1, out_wire: 1, in_plain: 9, in_wire: 9 });
        l.shard_traffic("acme", &Traffic::default());
        let p = l.pending();
        let (_, a) = p.iter().next().unwrap();
        assert_eq!(p.len(), 1);
        assert_eq!((a.in_wire, a.in_plain, a.out_wire, a.out_plain, a.statements), (59, 509, 31, 61, 1), "COPY data and closes add bytes, not statements");
    }

    #[tokio::test]
    async fn ledger_counts_from_every_core_are_exact_through_flushes() {
        let l = Arc::new(ledger(1_000));
        let written = Arc::new(Mutex::new(Vec::<String>::new()));
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let l = l.clone();
                std::thread::spawn(move || {
                    for i in 0..5_000u64 {
                        l.add(3600 * (i % 2) as i64, ["acme", "globex", "initech"][(i % 3) as usize], &c(1 + t, 2));
                    }
                })
            })
            .collect();
        // Flushes while the cores add: nothing counted twice, nothing lost.
        let mut flushed = Counts::default();
        for _ in 0..20 {
            let w = written.clone();
            l.flush_with(move |sql| {
                w.lock().unwrap().push(sql);
                async { Ok(()) }
            })
            .await
            .unwrap();
            tokio::task::yield_now().await;
        }
        threads.into_iter().for_each(|t| t.join().unwrap());
        let rest: Counts = l.pending().values().fold(Counts::default(), |mut a, c| {
            a.add(c);
            a
        });
        for sql in written.lock().unwrap().iter() {
            for row in sql.split("VALUES ").nth(1).unwrap().split(" ON CONFLICT").next().unwrap().split("), (") {
                let n: Vec<u64> = row.trim_matches(['(', ')']).split(", ").skip(2).map(|v| v.parse().unwrap()).collect();
                flushed.add(&Counts { in_wire: n[0], in_plain: n[1], out_wire: n[2], out_plain: n[3], statements: n[4] });
            }
        }
        flushed.add(&rest);
        // 8 threads x 5 000 adds; in_wire is 1 + thread number.
        assert_eq!(flushed.statements, 40_000);
        assert_eq!(flushed.in_wire, (1..=8).map(|t| t * 5_000).sum::<u64>());
        assert_eq!((flushed.in_plain, flushed.out_wire, flushed.out_plain), (80_000, 400_000, 800_000));
    }

    #[test]
    fn ledger_upsert_adds_to_the_stored_row() {
        let sql = upsert_sql(&[((3600, "o'brien".to_string()), c(1, 2))]);
        assert!(sql.contains("(3600, 'o''brien', 1, 2, 10, 20, 1)"), "{sql}");
        assert!(sql.contains("ON CONFLICT (hour, database) DO UPDATE SET in_wire = traffic.in_wire + EXCLUDED.in_wire"), "{sql}");
        assert!(sql.contains("statements = traffic.statements + EXCLUDED.statements"), "{sql}");
    }

    #[test]
    fn ledger_counts_cross_a_handover() {
        let old = Ledger::with_bound(std::time::Duration::from_secs(60), 100, false);
        old.add(7200 + 5, "acme", &Counts { in_wire: 1, in_plain: 2, out_wire: 3, out_plain: 4, statements: 5 });
        old.add(3600, "two words", &Counts { in_wire: 9, ..Counts::default() });
        let state = old.export();
        assert!(old.export().is_empty(), "given once");
        let new = Ledger::with_bound(std::time::Duration::from_secs(60), 100, false);
        new.add(7200, "acme", &Counts { statements: 1, ..Counts::default() });
        assert_eq!(new.import(&state), 2);
        assert_eq!(new.import(b"T x\nnoise\n"), 0);
        let p = new.pending();
        assert_eq!(p[&(7200, "acme".to_string())], Counts { in_wire: 1, in_plain: 2, out_wire: 3, out_plain: 4, statements: 6 });
        assert_eq!(p[&(3600, "two words".to_string())].in_wire, 9);
    }

    #[tokio::test]
    async fn ledger_failed_flush_keeps_its_counts_and_subtracts_only_what_was_written() {
        let l = ledger(1_000);
        for i in 0..(CHUNK + 50) {
            l.add(3600, &format!("db{i:04}"), &c(1, 1));
        }
        // The first chunk is written, the second fails.
        let calls = std::cell::Cell::new(0);
        let r = l
            .flush_with(|_sql| {
                calls.set(calls.get() + 1);
                let n = calls.get();
                async move { if n == 1 { Ok(()) } else { Err("the store is gone".to_string()) } }
            })
            .await;
        assert_eq!(r, Err("the store is gone".to_string()));
        assert_eq!(l.pending().len(), 50, "only the written chunk left memory");
        // Traffic arriving between flushes is kept on top of what failed.
        l.add(3600, "db0249", &c(5, 5));
        l.add(3600, "db0000", &c(5, 5));
        let p = l.pending();
        assert_eq!(p[&(3600, "db0249".to_string())].in_wire, 6);
        assert_eq!(p[&(3600, "db0000".to_string())].in_wire, 5, "a written row's new traffic starts again from zero");
        let mut sqls = Vec::new();
        let r = l
            .flush_with(|sql| {
                sqls.push(sql);
                async { Ok(()) }
            })
            .await;
        assert_eq!(r, Ok(51));
        assert!(l.pending().is_empty());
        let all = sqls.join("\n");
        assert!(all.contains("(3600, 'db0249', 6, 6,") && all.contains("(3600, 'db0000', 5, 5,"), "{all}");
        assert!(!all.contains("'db0001'"), "a row written once is not written again");
    }

    #[tokio::test]
    async fn ledger_counts_added_during_a_flush_are_not_lost() {
        let l = Arc::new(ledger(100));
        l.add(3600, "acme", &c(10, 10));
        let l2 = l.clone();
        l.flush_with(move |_| {
            // Traffic of the row being written lands while the write runs.
            l2.add(3600, "acme", &c(3, 3));
            async { Ok(()) }
        })
        .await
        .unwrap();
        assert_eq!(l.pending()[&(3600, "acme".to_string())].in_wire, 3, "only the 10 written were taken out");
    }

    #[tokio::test]
    async fn ledger_evicts_into_a_flush_past_its_bound() {
        let l = ledger(3);
        for db in ["a", "b", "c"] {
            l.add(0, db, &c(1, 1));
        }
        let notified = l.evict.notified();
        tokio::pin!(notified);
        assert!(futures_poll(notified.as_mut()).is_none(), "at the bound: no flush yet");
        l.add(0, "d", &c(1, 1));
        assert!(futures_poll(notified.as_mut()).is_some(), "past the bound: a flush is asked for");
        // A store failing for long: past ten times the bound, new keys of
        // the hour are booked together, and no byte is dropped.
        for i in 0..40 {
            l.add(0, &format!("x{i}"), &c(1, 1));
        }
        let p = l.pending();
        assert_eq!(p.len(), 31, "30 own entries, then the overflow row");
        assert_eq!(p[&(0, OVERFLOW.to_string())].in_wire, 14);
        assert_eq!(p.values().map(|c| c.in_wire).sum::<u64>(), 44);
    }

    fn futures_poll<F: Future + Unpin>(f: F) -> Option<F::Output> {
        let mut f = f;
        let waker = std::task::Waker::noop();
        match std::pin::Pin::new(&mut f).poll(&mut std::task::Context::from_waker(waker)) {
            std::task::Poll::Ready(v) => Some(v),
            std::task::Poll::Pending => None,
        }
    }

    #[test]
    fn months_and_hours_are_utc() {
        // 2026-11-28T10:30:00Z.
        let t = 1_795_861_800;
        assert_eq!(hour_of(t), 1_795_860_000);
        let (start, end) = month_of(t);
        assert_eq!(start, 1_793_491_200, "2026-11-01T00:00:00Z");
        assert_eq!(end, 1_796_083_200, "2026-12-01T00:00:00Z");
        assert_eq!(month_of(1_796_083_199).1, 1_796_083_200);
        // December rolls into the next year; February of a leap year.
        assert_eq!(month_of(1_796_083_200), (1_796_083_200, 1_798_761_600));
        assert_eq!(month_of(1_709_164_800), (1_706_745_600, 1_709_251_200), "2024-02-29 is in February 2024");
    }
}
