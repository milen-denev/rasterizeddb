//! The SESSIONS page: who is connected and what each is doing, which locks
//! are held, and who waits for whom.
//!
//! RasterizedDB answers `SHOW SESSIONS`, PostgreSQL `pg_stat_activity`; both
//! are read into [`Client`]. Locks come from `pg_locks` on either. Who blocks
//! whom is worked out here from PostgreSQL's table of conflicting modes: one
//! rule for both servers, and `pg_blocking_pids` is not on RasterizedDB.

use iced::Task;

use crate::app::{Message, Refresh, Status, Studio};
use crate::model::{Flavor, Grid};

const PG_SESSIONS: &str = "\
SELECT pid::text AS pid, 'postgres' AS protocol, coalesce(datname, '') AS database, \
  coalesce(usename, '') AS role, coalesce(application_name, '') AS application, \
  coalesce(host(client_addr), 'local') AS client, coalesce(state, backend_type) AS state, \
  coalesce(round(extract(epoch FROM clock_timestamp() - backend_start)::numeric * 1000)::text, '') AS connected_ms, \
  coalesce(round(extract(epoch FROM clock_timestamp() - xact_start)::numeric * 1000)::text, '') AS transaction_ms, \
  CASE WHEN state = 'active' THEN round(extract(epoch FROM clock_timestamp() - query_start)::numeric * 1000)::text \
    ELSE '' END AS statement_ms, \
  CASE WHEN state <> 'active' THEN round(extract(epoch FROM clock_timestamp() - state_change)::numeric * 1000)::text \
    ELSE '' END AS idle_ms, \
  coalesce(query, '') AS statement, \
  CASE WHEN wait_event IS NULL THEN '' ELSE wait_event_type || ': ' || wait_event END AS waiting \
FROM pg_stat_activity WHERE pid <> pg_backend_pid() ORDER BY backend_start";

pub fn sessions_sql(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Rasterized => "SHOW SESSIONS",
        Flavor::Postgres => PG_SESSIONS,
    }
}

/// The columns both servers have, so one parser reads either.
pub const LOCKS_SQL: &str = "SELECT locktype, database, relation, page, tuple, transactionid, virtualxid, \
     classid, objid, objsubid, pid, mode, granted FROM pg_locks";

/// Names for the relation numbers in `pg_locks`; the console joins them
/// itself, as RasterizedDB has no `oid::regclass`.
pub const RELATION_NAMES_SQL: &str = "SELECT oid, relname FROM pg_class";

/// Whether the server can stop another session's statement. Process 0 is
/// nobody's: a server that has the function answers false, one that has not
/// refuses the call.
pub const CAN_STOP_SQL: &str = "SELECT pg_cancel_backend(0)";

pub fn cancel_sql(pid: &str) -> String {
    format!("SELECT pg_cancel_backend({})", digits(pid))
}

pub fn terminate_sql(pid: &str) -> String {
    format!("SELECT pg_terminate_backend({})", digits(pid))
}

/// What became of a statement that asks another session to stop. The call
/// succeeds either way: whether anyone was stopped is the boolean it returns.
pub fn answered(sql: &str, result: Result<String, String>) -> Result<String, String> {
    let ask = [("SELECT pg_cancel_backend(", "to stop its statement"), ("SELECT pg_terminate_backend(", "to end")]
        .into_iter()
        .find_map(|(call, what)| Some((sql.strip_prefix(call)?.trim_end_matches(')'), what)));
    let (Some((pid, what)), Ok(said)) = (ask, &result) else { return result };
    match said.trim().to_ascii_lowercase().as_str() {
        "t" | "true" => Ok(format!("asked session {pid} {what}")),
        "f" | "false" => Err(format!("session {pid} is gone, or was not stopped")),
        _ => result,
    }
}

fn digits(pid: &str) -> &str {
    if !pid.is_empty() && pid.bytes().all(|b| b.is_ascii_digit()) { pid } else { "0" }
}

/// A connection to the server.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Client {
    pub pid: String,
    pub protocol: String,
    pub database: String,
    pub role: String,
    pub application: String,
    pub client: String,
    pub state: String,
    pub connected_ms: Option<f64>,
    pub transaction_ms: Option<f64>,
    pub statement_ms: Option<f64>,
    pub idle_ms: Option<f64>,
    /// PostgreSQL's wait event.
    pub waiting: String,
    pub statement: String,
    /// One of the console's own connections, as far as can be told.
    pub own: bool,
}

/// Not a series: the age, in milliseconds, for the card of the open ones.
pub const OLDEST_TRANSACTION: &str = "studio_oldest_transaction_ms";

/// The dashboard's figures about sessions, without the one that asked.
pub fn session_figures(sessions: &[Client]) -> Vec<crate::model::Stat> {
    let others = || sessions.iter().filter(|c| !(c.statement_ms.is_some() && c.statement.starts_with("SHOW SESSIONS")));
    let stat = |metric: &str, value: f64| crate::model::Stat {
        metric: metric.to_string(),
        value: value.to_string(),
        detail: String::new(),
    };
    let oldest = others().filter_map(|c| c.transaction_ms).fold(None, |a: Option<f64>, ms| Some(a.map_or(ms, |a| a.max(ms))));
    let mut out = vec![
        stat(crate::model::SESSIONS_WORKING, others().filter(|c| c.statement_ms.is_some()).count() as f64),
        stat(crate::model::TRANSACTIONS_OPEN, others().filter(|c| c.transaction_ms.is_some()).count() as f64),
    ];
    out.extend(oldest.map(|ms| stat(OLDEST_TRANSACTION, ms)));
    out
}

/// A transaction open this long with nothing running in it holds back vacuum
/// and may hold locks.
pub const IDLE_IN_TRANSACTION_MS: f64 = 60_000.0;

impl Client {
    /// Idle inside an open transaction for longer than anyone should be.
    pub fn stale(&self) -> bool {
        self.statement_ms.is_none()
            && self.transaction_ms.is_some_and(|ms| ms >= IDLE_IN_TRANSACTION_MS)
    }
}

/// A statement as its client wrote it. The native protocol's simple-query
/// form carries its options in front, and the server lists it with them: noise
/// to a person, and the token that cancels the statement besides.
fn said(statement: &str) -> &str {
    statement
        .strip_prefix("\u{1}SIMPLE:")
        .and_then(|rest| rest.split_once(';'))
        .map_or(statement, |(_, sql)| sql)
}

pub fn parse_sessions(grid: &Grid) -> Vec<Client> {
    let text = |row, column| grid.value(row, column).unwrap_or_default().trim().to_string();
    (0..grid.rows.len())
        .map(|row| Client {
            pid: text(row, "pid"),
            protocol: text(row, "protocol"),
            database: text(row, "database"),
            role: text(row, "role"),
            application: text(row, "application"),
            client: text(row, "client"),
            state: text(row, "state"),
            connected_ms: grid.real(row, "connected_ms"),
            transaction_ms: grid.real(row, "transaction_ms"),
            statement_ms: grid.real(row, "statement_ms"),
            idle_ms: grid.real(row, "idle_ms"),
            waiting: text(row, "waiting"),
            statement: said(grid.value(row, "statement").unwrap_or_default()).to_string(),
            own: false,
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Lock {
    pub pid: String,
    pub kind: String,
    /// What is locked, for a person.
    pub target: String,
    /// What is locked, for telling two locks on one thing.
    key: String,
    pub mode: String,
    pub granted: bool,
    /// The sessions holding what this one waits for.
    pub blocked_by: Vec<String>,
}

/// The modes a mode conflicts with (PostgreSQL's table of lock conflicts).
fn conflicts(mode: &str) -> &'static [&'static str] {
    match mode {
        "AccessShareLock" => &["AccessExclusiveLock"],
        "RowShareLock" => &["ExclusiveLock", "AccessExclusiveLock"],
        "RowExclusiveLock" => &["ShareLock", "ShareRowExclusiveLock", "ExclusiveLock", "AccessExclusiveLock"],
        "ShareUpdateExclusiveLock" => &[
            "ShareUpdateExclusiveLock",
            "ShareLock",
            "ShareRowExclusiveLock",
            "ExclusiveLock",
            "AccessExclusiveLock",
        ],
        "ShareLock" => &[
            "RowExclusiveLock",
            "ShareUpdateExclusiveLock",
            "ShareRowExclusiveLock",
            "ExclusiveLock",
            "AccessExclusiveLock",
        ],
        "ShareRowExclusiveLock" => &[
            "RowExclusiveLock",
            "ShareUpdateExclusiveLock",
            "ShareLock",
            "ShareRowExclusiveLock",
            "ExclusiveLock",
            "AccessExclusiveLock",
        ],
        "ExclusiveLock" => &[
            "RowShareLock",
            "RowExclusiveLock",
            "ShareUpdateExclusiveLock",
            "ShareLock",
            "ShareRowExclusiveLock",
            "ExclusiveLock",
            "AccessExclusiveLock",
        ],
        "AccessExclusiveLock" => &[
            "AccessShareLock",
            "RowShareLock",
            "RowExclusiveLock",
            "ShareUpdateExclusiveLock",
            "ShareLock",
            "ShareRowExclusiveLock",
            "ExclusiveLock",
            "AccessExclusiveLock",
        ],
        _ => &[],
    }
}

/// The locks, those waiting first, each with who holds what it waits for.
pub fn parse_locks(grid: &Grid, names: &Grid) -> Vec<Lock> {
    let text = |row, column| grid.value(row, column).unwrap_or_default().trim().to_string();
    let name_of = |oid: &str| {
        (0..names.rows.len()).find(|row| names.value(*row, "oid") == Some(oid)).and_then(|row| names.value(row, "relname"))
    };
    let mut locks: Vec<Lock> = (0..grid.rows.len())
        .map(|row| {
            let kind = text(row, "locktype");
            let relation = text(row, "relation");
            let (page, tuple) = (text(row, "page"), text(row, "tuple"));
            let target = if !relation.is_empty() {
                let mut target = name_of(&relation).map_or_else(|| format!("relation {relation}"), str::to_string);
                if !tuple.is_empty() {
                    target.push_str(&format!(" · row ({page},{tuple})"));
                } else if !page.is_empty() {
                    target.push_str(&format!(" · page {page}"));
                }
                target
            } else if kind == "advisory" {
                format!("key {}/{}", text(row, "classid"), text(row, "objid"))
            } else {
                [text(row, "transactionid"), text(row, "virtualxid"), text(row, "objid")]
                    .into_iter()
                    .find(|v| !v.is_empty())
                    .unwrap_or_default()
            };
            let key = [
                "locktype", "database", "relation", "page", "tuple", "transactionid", "virtualxid", "classid",
                "objid", "objsubid",
            ]
            .map(|column| text(row, column))
            .join("\u{1}");
            Lock {
                pid: text(row, "pid"),
                kind,
                target,
                key,
                mode: text(row, "mode"),
                granted: grid.flag(row, "granted").unwrap_or(true),
                blocked_by: Vec::new(),
            }
        })
        .collect();
    let held: Vec<(String, String, String)> = locks
        .iter()
        .filter(|l| l.granted)
        .map(|l| (l.key.clone(), l.mode.clone(), l.pid.clone()))
        .collect();
    for lock in locks.iter_mut().filter(|l| !l.granted) {
        for (key, mode, pid) in &held {
            if *key == lock.key
                && *pid != lock.pid
                && conflicts(&lock.mode).contains(&mode.as_str())
                && !lock.blocked_by.contains(pid)
            {
                lock.blocked_by.push(pid.clone());
            }
        }
    }
    locks.sort_by_key(|l| l.granted);
    locks
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Snapshot {
    pub sessions: Vec<Client>,
    /// Why there is no list, when there is none.
    pub sessions_error: Option<String>,
    pub locks: Vec<Lock>,
    pub locks_error: Option<String>,
    /// The server has no `pg_locks` to read.
    pub locks_absent: bool,
    /// The server can cancel a statement or end a session.
    pub can_stop: bool,
}

#[derive(Debug, Default)]
pub struct Page {
    pub snapshot: Option<Snapshot>,
    /// Read again every few seconds while the page is on screen.
    pub follow: bool,
    pub filter: String,
    pub busy_only: bool,
    /// The session whose statement is shown in full.
    pub picked: Option<String>,
}

#[derive(Debug, Clone)]
pub enum Msg {
    Reload,
    Loaded(Box<Snapshot>),
    Follow(bool),
    Filter(String),
    BusyOnly(bool),
    Pick(String),
    Copy(String),
    /// Stop a session's statement.
    Cancel(String),
    /// End a session.
    Terminate(String, String),
}

impl Studio {
    pub(crate) fn load_sessions(&self) -> Task<Message> {
        let Some(session) = self.session.clone() else { return Task::none() };
        // Asked once per connection: the answer does not change.
        let known = self.monitor.snapshot.as_ref().map(|s| s.can_stop);
        Task::perform(
            async move {
                let mut snapshot = Snapshot::default();
                match session.query(sessions_sql(session.flavor)).await {
                    Ok(grid) if grid.column_index("pid").is_some() => {
                        snapshot.sessions = parse_sessions(&grid);
                        for client in &mut snapshot.sessions {
                            // The wire connection says its name. The native
                            // protocol carries none, so there it is a session
                            // whose last statement the console sent.
                            client.own = client.application == "rdb_studio"
                                || (client.protocol.eq_ignore_ascii_case("native") && session.sent_itself(&client.statement));
                        }
                    }
                    Ok(_) => snapshot.sessions_error = Some("this server does not list its sessions".into()),
                    Err(e) => snapshot.sessions_error = Some(e),
                }
                match session.query(LOCKS_SQL).await {
                    Ok(grid) => {
                        let names = session.query(RELATION_NAMES_SQL).await.unwrap_or_default();
                        snapshot.locks = parse_locks(&grid, &names);
                    }
                    // A server from before 1.2.10 has no such view.
                    Err(e) if e.contains("pg_locks") && e.contains("does not exist") => snapshot.locks_absent = true,
                    Err(e) => snapshot.locks_error = Some(e),
                }
                snapshot.can_stop = match known {
                    Some(known) => known,
                    None => session.query(CAN_STOP_SQL).await.is_ok(),
                };
                Box::new(snapshot)
            },
            |snapshot| Message::Monitor(Msg::Loaded(snapshot)),
        )
    }

    pub(crate) fn update_monitor(&mut self, msg: Msg) -> Task<Message> {
        match msg {
            Msg::Reload => return self.load_sessions(),
            Msg::Loaded(snapshot) => self.monitor.snapshot = Some(*snapshot),
            Msg::Follow(on) => self.monitor.follow = on,
            Msg::Filter(v) => self.monitor.filter = v,
            Msg::BusyOnly(v) => self.monitor.busy_only = v,
            Msg::Pick(pid) => {
                let page = &mut self.monitor;
                page.picked = if page.picked.as_ref() == Some(&pid) { None } else { Some(pid) };
            }
            Msg::Copy(statement) => {
                return Task::batch([
                    iced::clipboard::write(statement),
                    Task::done(Message::Copied("statement copied".to_string())),
                ]);
            }
            Msg::Cancel(pid) => {
                self.status = Status::Busy(format!("cancelling the statement of {pid}"));
                return self.statement(cancel_sql(&pid), Refresh::Sessions);
            }
            Msg::Terminate(pid, who) => {
                return self.step(Message::Confirm {
                    title: format!("End session {pid}"),
                    body: format!("{who} is disconnected at once, and a transaction it has open is rolled back."),
                    statement: terminate_sql(&pid),
                    refresh: Refresh::Sessions,
                });
            }
        }
        Task::none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_session_that_was_not_stopped_is_a_failure() {
        let ask = cancel_sql("21");
        assert_eq!(answered(&ask, Ok("t".into())), Ok("asked session 21 to stop its statement".into()));
        assert_eq!(answered(&ask, Ok("f".into())), Err("session 21 is gone, or was not stopped".into()));
        assert!(answered(&terminate_sql("7"), Ok("false".into())).is_err());
        assert_eq!(answered("VACUUM", Ok("f".into())), Ok("f".into()));
    }

    #[test]
    fn the_session_that_asks_is_not_counted() {
        let one = |statement: &str, running: Option<f64>, open: Option<f64>| Client {
            statement: statement.into(),
            statement_ms: running,
            transaction_ms: open,
            ..Client::default()
        };
        let figures = session_figures(&[
            one("SHOW SESSIONS", Some(1.0), Some(1.0)),
            one("UPDATE t SET a = 1", None, Some(90_000.0)),
            one("SELECT 1", Some(5.0), Some(5.0)),
        ]);
        let of = |metric: &str| figures.iter().find(|s| s.metric == metric).unwrap().value.clone();
        assert_eq!(of(crate::model::TRANSACTIONS_OPEN), "2");
        assert_eq!(of(crate::model::SESSIONS_WORKING), "1");
        assert_eq!(of(OLDEST_TRANSACTION), "90000");
    }

    fn grid(columns: &[&str], rows: &[&[&str]]) -> Grid {
        Grid {
            columns: columns.iter().map(|c| c.to_string()).collect(),
            rows: rows.iter().map(|r| r.iter().map(|v| (!v.is_empty()).then(|| v.to_string())).collect()).collect(),
            tag: String::new(),
            total: None,
        }
    }

    #[test]
    fn a_native_statement_is_shown_without_its_options() {
        assert_eq!(said("\u{1}SIMPLE:cancel=ab,rows=10;SELECT 1; SELECT 2"), "SELECT 1; SELECT 2");
        assert_eq!(said("SELECT 'SIMPLE:x;'"), "SELECT 'SIMPLE:x;'");
    }

    #[test]
    fn a_waiting_lock_names_who_holds_it() {
        let columns = ["locktype", "relation", "pid", "mode", "granted"];
        let locks = parse_locks(
            &grid(
                &columns,
                &[
                    &["relation", "7", "10", "RowExclusiveLock", "t"],
                    &["relation", "7", "11", "AccessShareLock", "t"],
                    &["relation", "8", "12", "AccessExclusiveLock", "t"],
                    &["relation", "7", "13", "ShareLock", "f"],
                ],
            ),
            &grid(&["oid", "relname"], &[&["7", "orders"]]),
        );
        // Waiting first. ACCESS SHARE does not stand in SHARE's way, and the
        // lock on another table is not this one's.
        assert_eq!((locks[0].pid.as_str(), locks[0].target.as_str()), ("13", "orders"));
        assert_eq!(locks[0].blocked_by, ["10"]);
        assert_eq!(locks[3].target, "relation 8", "a table with no name is still told apart");
    }

    #[test]
    fn the_conflict_table_is_symmetric() {
        const MODES: [&str; 8] = [
            "AccessShareLock", "RowShareLock", "RowExclusiveLock", "ShareUpdateExclusiveLock", "ShareLock",
            "ShareRowExclusiveLock", "ExclusiveLock", "AccessExclusiveLock",
        ];
        for a in MODES {
            for b in MODES {
                assert_eq!(conflicts(a).contains(&b), conflicts(b).contains(&a), "{a} and {b}");
            }
        }
    }

    #[test]
    fn a_transaction_left_open_is_pointed_at() {
        let sessions = parse_sessions(&grid(
            &["pid", "state", "transaction_ms", "statement_ms", "idle_ms"],
            &[
                &["1", "active", "90000", "90000", ""],
                &["2", "idle in transaction", "90000", "", "80000"],
                &["3", "idle", "", "", "900000"],
            ],
        ));
        assert_eq!(sessions.iter().map(Client::stale).collect::<Vec<_>>(), [false, true, false]);
    }

    #[test]
    fn only_a_number_reaches_the_statement() {
        assert_eq!(cancel_sql("42"), "SELECT pg_cancel_backend(42)");
        assert_eq!(terminate_sql("1); DROP TABLE t"), "SELECT pg_terminate_backend(0)");
    }
}
