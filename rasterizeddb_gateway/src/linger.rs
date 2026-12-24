//! Sessions that stay where they are when a gateway is updated.
//!
//! After a handover (`handover`) the old process can go on serving the
//! sessions it has for `handover_linger_secs`: it accepts nothing, has no
//! configuration store and no API, and ends with its last session. A client
//! then notices nothing of the update until its connection is closed at some
//! idle moment, hours later and not at the same moment as everyone else's.
//!
//! # One gateway in two processes
//!
//! The operator talks to the new process alone, so what is changed there must
//! hold for the old one's sessions too, and what is counted there must count
//! them. The two keep the handover's socket for that. The new one asks, the
//! old one answers, one at a time, each message a length and JSON:
//!
//! - **asked**: databases that were dropped; forwards that were closed; the routes, firewall rules,
//!   limits, compression and map, when they changed; the shards held; clients'
//!   cancel requests for sessions the new one does not have; transactions the
//!   operator ends; when to leave;
//! - **answered**, after all of that was done: the sessions of each database
//!   and route, what a hold of a shard waits for, and once a minute the
//!   traffic counted since.
//!
//! What was dropped is done first and by name: a database dropped and made
//! again between two messages looks the same, and may be another customer's.
//! Routes and rules are compared, and set as an edit of the API sets them:
//! a session watches the very entry it logged in under.
//!
//! # When there is no answer
//!
//! A change is answered to the operator once the old process has made it too
//! ([`confirm`]). A process that does not answer cannot be trusted to drain
//! either, so for a change that takes something away (a dropped database, a
//! moved or paused route, a firewall rule, a password) it is killed: a session
//! of it could otherwise write to a database after its log was shipped, or
//! reach the next owner's database of the name. Without such a change a
//! connection that breaks makes the old process drain at once, and the new one
//! says that it does not know the whole until that one is gone, which it sees
//! to `drain_secs` and a little later.

#![cfg_attr(not(unix), allow(dead_code))]

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::oneshot;

use crate::state::Shared;

/// How long an answer is waited for on behalf of a request of the API.
pub const ANSWER: Duration = Duration::from_secs(5);

/// What is asked for beyond the counts every answer has.
#[derive(Clone, Copy, Debug, Default)]
pub struct Ask {
    /// What a hold of this shard waits for.
    pub shard: Option<u32>,
    /// The client statistics.
    pub clients: bool,
}

/// What is known of the process this one took over from.
#[derive(Clone, Debug)]
pub enum Old {
    /// There is none, or it is gone.
    None,
    /// It lives (its id, where the system tells it) and may have sessions
    /// anywhere: it cannot be asked, or does not answer.
    Unknown(Option<u32>),
    /// Its answer, made after the question was asked.
    Known(Option<u32>, Arc<Value>),
}

fn number(v: &Value) -> usize {
    v.as_u64().map_or(0, |n| n as usize)
}

impl Old {
    /// `(sessions, in a transaction, pooled)` of its on exactly this route;
    /// `None`: not known.
    pub fn on_route(&self, database: &str, role: &str) -> Option<(usize, usize, usize)> {
        match self {
            Old::None => Some((0, 0, 0)),
            Old::Unknown(_) => None,
            Old::Known(_, said) => {
                let routes = said["routes"].as_array()?;
                let of = routes.iter().find(|r| r[0] == database && r[1] == role);
                Some(of.map_or((0, 0, 0), |r| (number(&r[2]), number(&r[3]), number(&r[4]))))
            }
        }
    }

    /// What a hold of `shard` waits for on it, when that was asked and it
    /// counts it.
    pub fn on_shard(&self, shard: u32) -> Option<&Value> {
        match self {
            Old::Known(_, said) => said["shards"].get(shard.to_string()).filter(|s| s["counted"] == true),
            _ => None,
        }
    }

    /// Its clients, when they were asked for.
    pub fn clients(&self) -> Vec<Value> {
        match self {
            Old::Known(_, said) => said["clients"].as_array().cloned().unwrap_or_default(),
            _ => Vec::new(),
        }
    }

    /// As a status shows it, `known` told by the caller; `None` when there is
    /// no such process.
    pub fn shown(&self, known: bool) -> Option<Value> {
        match self {
            Old::None => None,
            Old::Unknown(pid) => Some(json!({ "pid": pid, "known": false })),
            Old::Known(pid, said) => Some(json!({ "pid": pid, "known": known, "sessions": said["sessions"] })),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum State {
    /// There is no such process, or none that can be asked.
    #[default]
    Apart,
    /// It has not said yet whether it stays.
    Unsaid,
    /// It answers.
    Linked,
    /// Its link broke; it is followed to its end.
    Lost,
}

struct Waiting {
    ask: Ask,
    answer: oneshot::Sender<Arc<Value>>,
}

#[derive(Default)]
struct Inner {
    state: State,
    waiting: Vec<Waiting>,
    /// Dropped here and not yet answered for there, in order.
    ended: Vec<String>,
    /// Ports whose forwarded connections are to be closed, likewise.
    forwards: Vec<u16>,
    /// Its cached login keys are to be forgotten.
    forget: bool,
    cancels: Vec<(i32, i32)>,
    /// Transactions to end: a number, the shard, and how old they are (s).
    ends: Vec<(u64, u32, u64)>,
    next: u64,
    /// To leave from now on, over so many seconds.
    leave: Option<u64>,
    /// The configuration it is known to have.
    has: Value,
    version: String,
}

/// The most cancel requests that wait for the next message. Whoever sends
/// more than these in a millisecond has no session to cancel.
const CANCELS: usize = 1024;

/// The new process's side: what is to be said to the old one, by whoever has
/// it to say; [`follow`] says it.
#[derive(Default)]
pub struct Elsewhere {
    inner: Mutex<Inner>,
    wake: tokio::sync::Notify,
}

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Elsewhere {
    /// A process that may stay hands over: what is changed from here on is to
    /// reach it. It has the configuration this one read from its store.
    pub(crate) fn expect(&self, shared: &Shared) {
        let has = config(shared);
        let mut g = locked(&self.inner);
        g.state = State::Unsaid;
        g.has = has;
    }

    /// It does not stay (or is gone): nothing more is said to it.
    pub(crate) fn apart(&self) {
        *locked(&self.inner) = Inner::default();
    }

    /// `database` was dropped here ([`Shared::end_database`]).
    pub(crate) fn database_ended(&self, database: &str) {
        let mut g = locked(&self.inner);
        if g.state != State::Apart {
            g.ended.push(database.to_string());
            self.wake.notify_one();
        }
    }

    /// The forward on `port` was closed here, its connections with it.
    pub(crate) fn forward_closed(&self, port: u16) {
        let mut g = locked(&self.inner);
        if g.state != State::Apart {
            g.forwards.push(port);
            self.wake.notify_one();
        }
    }

    /// A client's cancel request whose key is no session's here.
    pub(crate) fn cancel(&self, key: (i32, i32)) {
        let mut g = locked(&self.inner);
        if g.state == State::Linked && g.cancels.len() < CANCELS {
            g.cancels.push(key);
            self.wake.notify_one();
        }
    }

    /// The old process ends its idle sessions, over `spread`, and then what is
    /// left as any drain does.
    pub(crate) fn leave(&self, spread: Duration) {
        let mut g = locked(&self.inner);
        if g.state != State::Apart {
            g.leave = Some(spread.as_secs());
            self.wake.notify_one();
        }
    }

    /// The old process stays with its sessions, and is told what to do.
    pub(crate) fn stays(&self) -> bool {
        locked(&self.inner).state == State::Linked
    }

    /// The version the old process said it is.
    fn version(&self) -> Option<String> {
        Some(locked(&self.inner).version.clone()).filter(|v| !v.is_empty())
    }

    /// The next answer, to a question that has everything done here so far;
    /// `None` when nobody can be asked.
    fn next_answer(&self, ask: Ask) -> Option<oneshot::Receiver<Arc<Value>>> {
        let mut g = locked(&self.inner);
        if !matches!(g.state, State::Unsaid | State::Linked) {
            return None;
        }
        let (answer, rx) = oneshot::channel();
        g.waiting.push(Waiting { ask, answer });
        self.wake.notify_one();
        Some(rx)
    }

    /// To end what has run on `shard` for `secs`, and the answer that says
    /// what became of it. Both under one lock: the question that takes the
    /// one takes the other ([`talk`]).
    fn end(&self, shard: u32, secs: u64) -> Option<(u64, oneshot::Receiver<Arc<Value>>)> {
        let mut g = locked(&self.inner);
        if g.state != State::Linked {
            return None;
        }
        g.next += 1;
        let id = g.next;
        g.ends.push((id, shard, secs));
        let (answer, rx) = oneshot::channel();
        g.waiting.push(Waiting { ask: Ask::default(), answer });
        self.wake.notify_one();
        Some((id, rx))
    }

    /// Whether something was taken away here that it has not answered for.
    fn owes(&self, shared: &Shared) -> bool {
        let now = config(shared);
        let g = locked(&self.inner);
        !g.ended.is_empty() || !g.forwards.is_empty() || takes_away(&g.has, &now)
    }
}

/// Asks the process this one took over from, if there is one.
pub async fn ask(shared: &Shared, ask: Ask, limit: Duration) -> Old {
    let Some(pid) = shared.drain.old_process() else { return Old::None };
    let Some(answer) = shared.drain.elsewhere.next_answer(ask) else { return Old::Unknown(pid) };
    said(shared, pid, answer, limit).await
}

/// The answer `answer` waits for, of the old process `pid`.
async fn said(shared: &Shared, pid: Option<u32>, answer: oneshot::Receiver<Arc<Value>>, limit: Duration) -> Old {
    if let Ok(Ok(said)) = tokio::time::timeout(limit, answer).await {
        return Old::Known(pid, said);
    }
    // Perhaps because it is gone.
    match shared.drain.old_process() {
        None => Old::None,
        Some(pid) => Old::Unknown(pid),
    }
}

/// Before a change made here is answered: the process this one took over from
/// has made it too, or it cannot matter, or that process is gone. `takes_away`:
/// the change ends or closes something in a way not seen from the
/// configuration (a password). `false`: it neither answers nor ends.
pub async fn confirm(shared: &Shared, takes_away: bool) -> bool {
    let elsewhere = &shared.drain.elsewhere;
    {
        let mut g = locked(&elsewhere.inner);
        if g.state == State::Apart {
            return true;
        }
        g.forget = true;
    }
    if !matches!(ask(shared, Ask::default(), ANSWER).await, Old::Unknown(_)) {
        return true;
    }
    // One that has not said whether it stays may yet drain; it is told
    // everything if it does not.
    let state = locked(&elsewhere.inner).state;
    if !matches!(state, State::Linked | State::Lost) || !(takes_away || elsewhere.owes(shared)) {
        return true;
    }
    kill(shared).await
}

/// Kills the old process. Whether it is gone.
async fn kill(shared: &Shared) -> bool {
    #[cfg(unix)]
    if let Some(old) = shared.drain.old_follow() {
        log::error!("handover: the process this one took over from does not answer for a change that takes something away; it is killed, and its sessions with it");
        old.signal(rustix::process::Signal::KILL);
        let until = std::time::Instant::now() + ANSWER;
        while !old.ended() {
            if std::time::Instant::now() >= until {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    let _ = shared;
    true
}

/// Ends the transactions the old process has had open on `shard` for `secs`
/// or longer: how many, and up to ten of them as a hold's status shows them.
pub(crate) async fn end_transactions(shared: &Shared, shard: u32, secs: u64) -> (usize, Vec<Value>) {
    let Some(pid) = shared.drain.old_process() else { return (0, Vec::new()) };
    let Some((id, answer)) = shared.drain.elsewhere.end(shard, secs) else { return (0, Vec::new()) };
    match said(shared, pid, answer, ANSWER).await {
        Old::Known(_, said) => {
            let of = &said["ends"][id.to_string()];
            (number(&of["ended"]), of["sessions"].as_array().cloned().unwrap_or_default())
        }
        _ => (0, Vec::new()),
    }
}

/// `GET /v1/handover`.
pub(crate) async fn status(shared: &Shared) -> Value {
    let old = ask(shared, Ask::default(), ANSWER).await;
    let shown = match &old {
        Old::None => Value::Null,
        Old::Unknown(pid) => json!({ "pid": pid, "known": false, "version": shared.drain.elsewhere.version() }),
        Old::Known(pid, said) => json!({
            "pid": pid,
            "known": true,
            "version": shared.drain.elsewhere.version(),
            "sessions": said["sessions"],
            "leaving": said["leaving"],
            "ms_left": said["ms_left"],
        }),
    };
    json!({ "pid": std::process::id(), "version": env!("CARGO_PKG_VERSION"), "old_process": shown })
}

// ---------------------------------------------------------------------------
// The configuration both have
// ---------------------------------------------------------------------------

/// A route's database and role in one name.
const BETWEEN: char = '\u{1f}';

/// What the operator can change while both run, as it is now.
fn config(shared: &Shared) -> Value {
    let hooks = &shared.hooks;
    let routes = hooks.api.as_ref().and_then(|x| x.routes()).map(|all| {
        Value::Object(all.into_iter().map(|((database, role), target)| (format!("{database}{BETWEEN}{role}"), Value::from(target))).collect())
    });
    let limits = Value::Object(hooks.limits.overrides().into_iter().map(|(db, o)| (db, json!([o.max_sessions, o.max_in_flight, o.wait_ms]))).collect());
    let compression = Value::Object(hooks.link_compression.levels().into_iter().map(|(shard, level)| (shard.to_string(), Value::from(level))).collect());
    json!({ "routes": routes, "limits": limits, "compression": compression, "firewall": firewall() })
}

/// The firewall's rules; null while this process has none to give (no store,
/// or one that cannot be read).
fn firewall() -> Value {
    #[cfg(feature = "firewall")]
    {
        let fw = crate::firewall::global();
        // The unit tests of other modules change the one of this process
        // meanwhile: a rule of theirs is no change to wait for here.
        if fw.state_name() == "loaded" && !cfg!(test) {
            return Value::Object(fw.rules().into_iter().map(|(db, r)| (db, json!([r.mode.as_str(), r.cidrs(), r.updated_at, r.broken]))).collect());
        }
    }
    Value::Null
}

/// Whether going from `was` to `now` ends or refuses anybody's session.
fn takes_away(was: &Value, now: &Value) -> bool {
    if was["firewall"] != now["firewall"] {
        return true;
    }
    let none = serde_json::Map::new();
    let routes = |v: &Value| v["routes"].as_object().cloned();
    let (was, now) = (routes(was).unwrap_or_else(|| none.clone()), routes(now).unwrap_or(none));
    if was.iter().any(|(route, target)| now.get(route) != Some(target)) {
        return true;
    }
    // A role's first route of its own ends its sessions under its database's.
    now.keys().filter(|r| !was.contains_key(*r)).any(|r| {
        let database = r.split(BETWEEN).next().unwrap_or("");
        !r.ends_with(&format!("{BETWEEN}*")) && was.contains_key(&format!("{database}{BETWEEN}*"))
    })
}

/// Makes `now` this process's configuration, as edits of the API would.
fn take_config(shared: &Shared, now: &Value) {
    use crate::limits::Override;
    let hooks = &shared.hooks;
    if let (Some(x), Some(routes)) = (&hooks.api, now["routes"].as_object()) {
        let all = routes
            .iter()
            .filter_map(|(route, target)| {
                let (database, role) = route.split_once(BETWEEN)?;
                Some(((database.to_string(), role.to_string()), target.as_str()?.to_string()))
            })
            .collect();
        x.follow_routes(&all);
    }
    if let Some(limits) = now["limits"].as_object() {
        let all: std::collections::HashMap<String, Override> = limits
            .iter()
            .map(|(db, o)| (db.clone(), Override { max_sessions: o[0].as_u64().map(|n| n as usize), max_in_flight: o[1].as_u64().map(|n| n as usize), wait_ms: o[2].as_u64() }))
            .collect();
        if all != hooks.limits.overrides() {
            hooks.limits.set_all(all);
        }
    }
    if let Some(levels) = now["compression"].as_object() {
        hooks.link_compression.set_all(levels.iter().filter_map(|(shard, l)| Some((shard.parse().ok()?, i32::try_from(l.as_i64()?).ok()?))).collect());
    }
    #[cfg(feature = "firewall")]
    if let Some(rules) = now["firewall"].as_object() {
        take_firewall(rules);
    }
}

#[cfg(feature = "firewall")]
fn take_firewall(rules: &serde_json::Map<String, Value>) {
    use crate::firewall::{Mode, Rule, global};
    let read = |r: &Value| {
        let cidrs: Vec<String> = r[1].as_array().into_iter().flatten().filter_map(|c| c.as_str().map(str::to_string)).collect();
        let at = r[2].as_i64().unwrap_or(0);
        let refuses = |why: String| Rule { mode: Mode::Allow, nets: Vec::new(), updated_at: at, broken: Some(why) };
        match r[3].as_str() {
            Some(why) => refuses(why.to_string()),
            // One that does not read refuses everyone, as at a start.
            None => Rule::parse(r[0].as_str().unwrap_or(""), &cidrs, at).unwrap_or_else(refuses),
        }
    };
    let fw = global();
    if fw.state_name() != "loaded" {
        return fw.replace_all(rules.iter().map(|(db, r)| (db.clone(), read(r))).collect());
    }
    let mine = firewall();
    for (db, r) in rules {
        if mine.get(db) != Some(r) {
            fw.set(db, read(r));
        }
    }
    for db in mine.as_object().into_iter().flatten().map(|(db, _)| db).filter(|db| !rules.contains_key(*db)) {
        fw.set(db, Rule { mode: Mode::Off, nets: Vec::new(), updated_at: 0, broken: None });
    }
}

#[cfg(unix)]
pub(crate) use link::{Lingering, follow, linger};

#[cfg(unix)]
mod link {
    use super::*;

    use std::collections::HashMap;
    use std::io::{Error, ErrorKind, Result};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
    use tokio::net::UnixStream;
    use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};

    use crate::handover::Follow;

    /// How old the counts are at most when nobody asks.
    const TICK: Duration = Duration::from_millis(250);
    /// How often the routes and rules are compared when nobody changed them
    /// through the API (in ticks).
    const COMPARE: u64 = 8;
    /// How often the traffic counted there is fetched.
    const TRAFFIC: Duration = Duration::from_secs(60);
    /// How long a side that lives may be silent.
    const SILENT: Duration = Duration::from_secs(30);
    /// What a process that drains takes at most after `drain_secs`, for its
    /// logins, its last messages, and what it counted and exports.
    const ITS_LAST: Duration = Duration::from_secs(20);
    /// The longest message, a guard against a bad length.
    const MOST: usize = 64 << 20;

    async fn send(w: &mut (impl AsyncWrite + Unpin), v: &Value) -> Result<()> {
        let body = v.to_string().into_bytes();
        let mut frame = Vec::with_capacity(body.len() + 4);
        frame.extend_from_slice(&u32::try_from(body.len()).map_err(|_| Error::from(ErrorKind::InvalidInput))?.to_le_bytes());
        frame.extend_from_slice(&body);
        w.write_all(&frame).await
    }

    async fn receive(r: &mut (impl AsyncRead + Unpin)) -> Result<Value> {
        let len = r.read_u32_le().await? as usize;
        if len > MOST {
            return Err(ErrorKind::InvalidData.into());
        }
        let mut body = vec![0u8; len];
        r.read_exact(&mut body).await?;
        serde_json::from_slice(&body).map_err(|e| Error::new(ErrorKind::InvalidData, e))
    }

    // -----------------------------------------------------------------------
    // The new process
    // -----------------------------------------------------------------------

    /// Talks to the old process until it ends, and sees that it does. `said`:
    /// `L <version> <drain_secs>`, its word that it stays.
    pub(crate) async fn follow(shared: Arc<Shared>, link: std::os::unix::net::UnixStream, said: String, old: Arc<Follow>) {
        let mut words = said.split_whitespace().skip(1);
        let version = words.next().unwrap_or_default().to_string();
        let drain = Duration::from_secs(words.next().and_then(|n| n.parse().ok()).unwrap_or(30));
        let elsewhere = &shared.drain.elsewhere;
        {
            let mut g = locked(&elsewhere.inner);
            g.state = State::Linked;
            g.version = version;
        }
        let over = match link.set_nonblocking(true).and_then(|_| UnixStream::from_std(link)) {
            Ok(mut link) => talk(&shared, &mut link).await,
            Err(e) => Err(e),
        };
        {
            let mut g = locked(&elsewhere.inner);
            g.state = State::Lost;
            g.waiting.clear();
        }
        let over_well = over.is_ok();
        if let Err(e) = over
            && !old.ended()
        {
            log::warn!("handover: the link to the process this one took over from broke ({e}); it drains");
        }
        if over_well {
            old.link_closed();
        }
        let until = Instant::now() + drain + ITS_LAST;
        while !old.ended() && Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if !old.ended() {
            log::error!("handover: the process this one took over from does not end; it is killed");
            old.signal(rustix::process::Signal::KILL);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        // Where nothing better tells its end.
        old.link_closed();
        while !old.ended() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        shared.hooks.limits.set_elsewhere(HashMap::new());
        elsewhere.apart();
        log::info!("handover: the process this one took over from is gone");
    }

    /// Asks until the old process said its last.
    async fn talk(shared: &Shared, link: &mut UnixStream) -> Result<()> {
        let elsewhere = &shared.drain.elsewhere;
        let mut holds = shared.holds.changes();
        let mut turn = 0u64;
        // The last traffic counts taken: said with the next question, and only
        // then dropped there.
        let mut taken = 0u64;
        let mut traffic = Instant::now();
        let mut epoch = 0u64;
        loop {
            if turn > 0 {
                tokio::select! {
                    _ = tokio::time::sleep(TICK) => {}
                    _ = elsewhere.wake.notified() => {}
                    _ = holds.changed() => {}
                }
            }
            // Whoever waits first, then what they did: an answer is to have
            // everything done before it was asked for.
            let (waiting, ends) = {
                let mut g = locked(&elsewhere.inner);
                (std::mem::take(&mut g.waiting), std::mem::take(&mut g.ends))
            };
            let now = (turn % COMPARE == 0 || !waiting.is_empty()).then(|| config(shared));
            let held: Vec<Value> = shared.holds.left().into_iter().map(|(s, d)| json!([s, d.as_millis() as u64])).collect();
            let map = shared.map.get();
            let mut shards: Vec<u32> = waiting.iter().filter_map(|w| w.ask.shard).collect();
            shards.sort_unstable();
            shards.dedup();
            let (question, ended, forwards) = {
                let mut g = locked(&elsewhere.inner);
                let now = now.as_ref().filter(|now| turn == 0 || **now != g.has);
                let ends: Vec<Value> = ends.into_iter().map(|(id, shard, secs)| json!([id, shard, secs])).collect();
                let question = json!({
                    "ended": g.ended,
                    "forwards": g.forwards,
                    "forget": std::mem::take(&mut g.forget),
                    "config": now,
                    "map": (map.epoch() != epoch).then(|| map.to_text()),
                    "holds": held,
                    "cancels": std::mem::take(&mut g.cancels),
                    "ends": ends,
                    "leave": g.leave.take(),
                    "shards": shards,
                    "clients": waiting.iter().any(|w| w.ask.clients),
                    "taken": taken,
                    "traffic": traffic.elapsed() >= TRAFFIC,
                });
                (question, g.ended.len(), g.forwards.len())
            };
            let exchange = async {
                // It may have said its last and closed: that is still here to
                // be read.
                let sent = send(link, &question).await;
                receive(link).await.map_err(|e| sent.err().unwrap_or(e))
            };
            let said = tokio::time::timeout(SILENT, exchange).await.map_err(|_| Error::from(ErrorKind::TimedOut))??;
            if question["traffic"] == true {
                traffic = Instant::now();
            }
            for part in said["traffic"].as_array().into_iter().flatten() {
                let (Some(id), Some(counts)) = (part[0].as_u64(), part[1].as_str()) else { continue };
                if id > taken {
                    taken = id;
                    if let Some(x) = &shared.hooks.api {
                        x.handover_import(counts.as_bytes().to_vec()).await;
                    }
                }
            }
            if said["last"] == true {
                return Ok(());
            }
            epoch = map.epoch();
            {
                let mut g = locked(&elsewhere.inner);
                g.ended.drain(..ended);
                g.forwards.drain(..forwards);
                if let Some(now) = now {
                    g.has = now;
                }
            }
            let sessions = said["databases"].as_object().into_iter().flatten().map(|(db, n)| (db.clone(), number(n))).collect();
            shared.hooks.limits.set_elsewhere(sessions);
            let said = Arc::new(said);
            for w in waiting {
                let _ = w.answer.send(said.clone());
            }
            turn += 1;
        }
    }

    // -----------------------------------------------------------------------
    // The old process
    // -----------------------------------------------------------------------

    /// This process, staying for the sessions it has.
    pub(crate) struct Lingering {
        shared: Arc<Shared>,
        /// When it begins to end them, and over how long.
        until: Instant,
        pub(crate) spread: Duration,
        out: tokio::sync::Mutex<Out>,
        /// Told to leave, over so long.
        leave: Mutex<Option<Duration>>,
        lost: AtomicBool,
        leaving: AtomicBool,
    }

    struct Out {
        w: OwnedWriteHalf,
        /// Traffic counts sent and not known to have arrived.
        sent: Option<(u64, String)>,
        next: u64,
        over: bool,
    }

    /// Says to the process that serves now that this one stays, and answers it
    /// from here on.
    pub(crate) fn linger(shared: &Arc<Shared>, mut link: std::os::unix::net::UnixStream, time: Duration, spread: Duration) -> std::result::Result<Arc<Lingering>, String> {
        rastcp::handover::send_line(&mut link, &format!("L {} {}", env!("CARGO_PKG_VERSION"), shared.cfg.drain.as_secs()))?;
        let link = link.set_nonblocking(true).and_then(|_| UnixStream::from_std(link)).map_err(|e| e.to_string())?;
        let (r, w) = link.into_split();
        shared.map.handed_over();
        if let Some(x) = &shared.hooks.api {
            x.handed_over();
        }
        let me = Arc::new(Lingering {
            shared: shared.clone(),
            until: Instant::now() + time,
            spread,
            out: tokio::sync::Mutex::new(Out { w, sent: None, next: 1, over: false }),
            leave: Mutex::default(),
            lost: AtomicBool::new(false),
            leaving: AtomicBool::new(false),
        });
        tokio::spawn(me.clone().answers(r));
        Ok(me)
    }

    impl Lingering {
        /// Nobody asks any more: this process drains at once.
        pub(crate) fn is_lost(&self) -> bool {
            self.lost.load(Ordering::Acquire)
        }

        /// Over how long its idle sessions are to end, once they are to.
        pub(crate) fn leaves(&self) -> Option<Duration> {
            let asked = *locked(&self.leave);
            asked.or_else(|| (Instant::now() >= self.until).then_some(self.spread))
        }

        /// Its idle sessions have begun to end.
        pub(crate) fn begun(&self) {
            self.leaving.store(true, Ordering::Release);
        }

        async fn answers(self: Arc<Self>, mut r: OwnedReadHalf) {
            loop {
                let Ok(asked) = receive(&mut r).await else { break };
                let mut out = self.out.lock().await;
                if out.over {
                    return;
                }
                let answer = self.answer(&mut out, &asked).await;
                if !matches!(tokio::time::timeout(SILENT, send(&mut out.w, &answer)).await, Ok(Ok(()))) {
                    break;
                }
            }
            self.lost.store(true, Ordering::Release);
        }

        /// Does what `asked` says, then counts.
        async fn answer(&self, out: &mut Out, asked: &Value) -> Value {
            let shared = &self.shared;
            let api = shared.hooks.api.as_ref();
            for db in asked["ended"].as_array().into_iter().flatten().filter_map(Value::as_str) {
                shared.end_database(db);
                shared.hooks.limits.forget(db);
                if let Some(x) = api {
                    x.database_ended(db);
                }
            }
            for port in asked["forwards"].as_array().into_iter().flatten().filter_map(|p| p.as_u64().and_then(|p| u16::try_from(p).ok())) {
                crate::forward::close_connections(port);
            }
            if asked["forget"] == true {
                shared.auth.clear();
            }
            if !asked["config"].is_null() {
                take_config(shared, &asked["config"]);
            }
            if let Some(text) = asked["map"].as_str()
                && let Err(e) = rasterizeddb_router::shard_map::ShardMap::from_text(text).and_then(|m| shared.map.install(m))
            {
                log::warn!("handover: the map of the process that serves: {e}");
            }
            let pair = |v: &Value| Some((v[0].as_i64()?, v[1].as_i64()?));
            // Before anything is counted: a count of zero under a hold is to
            // mean that nothing starts any more.
            let holds: Vec<(u32, Duration)> = asked["holds"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|h| Some((u32::try_from(h[0].as_u64()?).ok()?, Duration::from_millis(h[1].as_u64()?))))
                .collect();
            if shared.cfg.shard_hold {
                shared.holds.mirror(&holds);
            }
            for (pid, secret) in asked["cancels"].as_array().into_iter().flatten().filter_map(pair) {
                let targets = shared.cancels.targets((pid as i32, secret as i32));
                if !targets.is_empty() {
                    let shared = shared.clone();
                    tokio::spawn(async move { crate::api::cancel_on_shards(&shared, targets).await });
                }
            }
            let mut ends = serde_json::Map::new();
            for e in asked["ends"].as_array().into_iter().flatten() {
                let (Some(id), Some(shard), Some(secs)) = (e[0].as_u64(), e[1].as_u64().and_then(|s| u32::try_from(s).ok()), e[2].as_u64()) else { continue };
                let ended = shared.holds.end(shard, Duration::from_secs(secs));
                ends.insert(id.to_string(), json!({ "ended": ended.len(), "sessions": crate::api::running_json(ended.iter().take(10).map(|(r, _)| r)) }));
                let shared = shared.clone();
                tokio::spawn(async move { crate::api::stop_statements(&shared, &ended).await });
            }
            if let Some(secs) = asked["leave"].as_u64() {
                *locked(&self.leave) = Some(Duration::from_secs(secs));
            }
            let mut answer = self.counts(asked);
            answer["ends"] = Value::Object(ends);
            // What arrived is dropped; what did not is sent again, under its
            // old number.
            if out.sent.as_ref().is_some_and(|(id, _)| asked["taken"].as_u64().is_some_and(|t| t >= *id)) {
                out.sent = None;
            }
            if asked["traffic"] == true {
                if out.sent.is_none()
                    && let Some(x) = api
                {
                    let counts = x.handover_export().await;
                    if !counts.is_empty() {
                        out.sent = Some((out.next, String::from_utf8_lossy(&counts).into_owned()));
                        out.next += 1;
                    }
                }
                answer["traffic"] = out.sent.iter().map(|(id, counts)| json!([id, counts])).collect();
            }
            answer
        }

        fn counts(&self, asked: &Value) -> Value {
            let shared = &self.shared;
            let api = shared.hooks.api.as_ref();
            let routes: Vec<Value> = api.map(|x| x.route_counts()).unwrap_or_default().into_iter().map(|(d, r, s, t, p)| json!([d, r, s, t, p])).collect();
            let mut shards = serde_json::Map::new();
            for shard in asked["shards"].as_array().into_iter().flatten().filter_map(|s| s.as_u64().and_then(|s| u32::try_from(s).ok())) {
                let (_, busy, waiting) = shared.holds.status(shard);
                shards.insert(
                    shard.to_string(),
                    json!({
                        "counted": shared.cfg.shard_hold,
                        "busy": busy,
                        "waiting": waiting,
                        "forwarded": shared.drain.forwarded_to(shard),
                        "pinned": shared.cfg.end_lost_sessions.then(|| shared.drain.pinned_to(shard)),
                        "oldest": crate::api::running_json(shared.holds.oldest(shard, 10).iter()),
                    }),
                );
            }
            let clients = if asked["clients"] == true { api.map(|x| x.clients()).unwrap_or_default() } else { Vec::new() };
            json!({
                "sessions": crate::open_connections(shared, true),
                "databases": shared.hooks.limits.sessions(),
                "routes": routes,
                "shards": shards,
                "clients": clients,
                "leaving": self.leaving.load(Ordering::Acquire),
                "ms_left": self.until.saturating_duration_since(Instant::now()).as_millis() as u64,
            })
        }

        /// The last word: what was counted and has not been taken, `counts`
        /// (what the extension still had) with it.
        pub(crate) async fn finish(&self, counts: Vec<u8>) {
            let mut out = self.out.lock().await;
            out.over = true;
            let mut traffic: Vec<Value> = out.sent.take().iter().map(|(id, c)| json!([id, c])).collect();
            if !counts.is_empty() {
                traffic.push(json!([out.next, String::from_utf8_lossy(&counts)]));
            }
            let _ = send(&mut out.w, &json!({ "last": true, "traffic": traffic })).await;
            let _ = out.w.shutdown().await;
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn shared() -> Arc<Shared> {
            let mut cfg = crate::config::Config { drain: Duration::from_secs(1), ..Default::default() };
            cfg.set("shard_hold", "on").unwrap();
            Arc::new(crate::probe_shared(cfg))
        }

        /// The two sides in one process, the old one's end watched through
        /// `child`.
        fn both(old: &Arc<Shared>, new: &Arc<Shared>) -> (Arc<Lingering>, Arc<Follow>) {
            let (theirs, mut ours) = std::os::unix::net::UnixStream::pair().unwrap();
            let child = std::process::Command::new("sleep").arg("60").spawn().unwrap();
            let process = Arc::new(Follow::process(child.id(), Some(child)));
            new.drain.follows(process.clone());
            new.drain.elsewhere.expect(new);
            let lingering = linger(old, theirs, Duration::from_secs(3600), Duration::from_secs(300)).unwrap();
            let said = rastcp::handover::read_line(&mut ours).unwrap();
            assert!(said.starts_with("L "), "{said}");
            tokio::spawn(follow(new.clone(), ours, said, process.clone()));
            (lingering, process)
        }

        async fn until(what: &str, mut done: impl FnMut() -> bool) {
            let began = Instant::now();
            while !done() {
                assert!(began.elapsed() < Duration::from_secs(20), "{what}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn what_the_new_process_does_holds_in_the_old_one() {
            let (old, new) = (shared(), shared());
            let (lingering, process) = both(&old, &new);
            let _session = old.hooks.limits.of("store").session().unwrap();
            let work = old.holds.work("shop", "ana", Some(3), None);
            work.start();
            let busy = old.holds.enter(Some(3)).await;
            let since = old.ended.now();

            // A dropped database, a hold, a limit: done there when answered.
            new.end_database("shop");
            new.holds.hold(3, Duration::from_secs(60));
            new.hooks.limits.set("store", Some(crate::limits::Override { max_sessions: Some(1), ..Default::default() }));
            assert!(confirm(&new, false).await);
            assert!(old.ended.is_over("shop", since));
            assert!(old.holds.until(Some(3)).is_some());
            assert_eq!(old.hooks.limits.override_of("store").and_then(|o| o.max_sessions), Some(1));
            assert!(new.hooks.limits.of("store").session().is_err(), "its place is taken by the session there");

            let known = ask(&new, Ask { shard: Some(3), clients: false }, ANSWER).await;
            let on = known.on_shard(3).expect("asked for");
            assert_eq!((number(&on["busy"]), on["oldest"][0]["role"].as_str()), (1, Some("ana")), "{on}");
            assert!(known.on_shard(4).is_none(), "not asked for");
            assert_eq!(end_transactions(&new, 3, 0).await.0, 1);
            assert!(work.is_ended());

            // Released here, released there; and it leaves when told to.
            new.holds.release(3);
            until("the release", || old.holds.until(None).is_none()).await;
            assert_eq!(lingering.leaves(), None);
            new.drain.elsewhere.leave(Duration::ZERO);
            until("the word to leave", || lingering.leaves() == Some(Duration::ZERO)).await;
            drop(busy);

            // Its last word, then its end.
            lingering.finish(Vec::new()).await;
            process.signal(rustix::process::Signal::KILL);
            until("its end", || new.drain.old_process().is_none()).await;
            assert!(confirm(&new, true).await);
            until("its places", || new.hooks.limits.of("store").session().is_ok()).await;
        }

        /// A forward closed here closes the connections the old process still
        /// has through it.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_closed_forward_closes_the_connections_there() {
            let (old, new) = (shared(), shared());
            let (_lingering, process) = both(&old, &new);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let target = listener.local_addr().unwrap().to_string();
            // Apart from the ports of the tests in `forward`.
            let port = 20_000 + (std::process::id() % 9_000) as u16 + 600;
            crate::forward::start(&old, port, target, String::new(), crate::forward::TlsMode::Passthrough).await.unwrap();
            let mut client = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let (_shard, _) = listener.accept().await.unwrap();
            assert!(confirm(&new, false).await);
            assert!(tokio::time::timeout(Duration::from_millis(300), client.read_u8()).await.is_err(), "open");
            // What `forward::stop` says there; it would close them here itself.
            new.drain.elsewhere.forward_closed(port);
            assert!(confirm(&new, false).await);
            assert!(!new.drain.elsewhere.owes(&new));
            assert!(matches!(tokio::time::timeout(Duration::from_secs(10), client.read_u8()).await, Ok(Err(_))), "closed");
            crate::forward::stop(&old, port);
            process.signal(rustix::process::Signal::KILL);
        }

        /// What the old process ended is told to whoever asked for it, also
        /// while others ask at the same time.
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn what_was_ended_there_is_said_to_who_asked() {
            let (old, new) = (shared(), shared());
            let (_lingering, process) = both(&old, &new);
            until("the link", || new.drain.elsewhere.stays()).await;
            let others = tokio::spawn({
                let new = new.clone();
                async move {
                    loop {
                        ask(&new, Ask::default(), ANSWER).await;
                    }
                }
            });
            for _ in 0..300 {
                let work = old.holds.work("shop", "ana", Some(3), None);
                work.start();
                assert_eq!(end_transactions(&new, 3, 0).await.0, 1);
                assert!(work.is_ended());
            }
            others.abort();
            process.signal(rustix::process::Signal::KILL);
        }

        /// One that does not answer is left alone, but not for a change that
        /// takes something away.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_process_that_does_not_answer_is_killed_for_a_drop() {
            let new = shared();
            let (_silent, ours) = std::os::unix::net::UnixStream::pair().unwrap();
            let child = std::process::Command::new("sleep").arg("60").spawn().unwrap();
            let process = Arc::new(Follow::process(child.id(), Some(child)));
            new.drain.follows(process.clone());
            new.drain.elsewhere.expect(&new);
            tokio::spawn(follow(new.clone(), ours, "L 1.0.0 60".into(), process.clone()));
            until("the link", || locked(&new.drain.elsewhere.inner).state == State::Linked).await;
            new.hooks.limits.set("shop", Some(crate::limits::Override { max_sessions: Some(1), ..Default::default() }));
            assert!(confirm(&new, false).await);
            assert!(!process.ended() && matches!(ask(&new, Ask::default(), Duration::ZERO).await, Old::Unknown(_)));
            new.end_database("shop");
            assert!(confirm(&new, false).await);
            assert!(process.ended() && new.drain.old_process().is_none());
        }

        /// The old one is told by its broken link to drain.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_broken_link_is_seen() {
            let old = shared();
            let (theirs, ours) = std::os::unix::net::UnixStream::pair().unwrap();
            let lingering = linger(&old, theirs, Duration::from_secs(3600), Duration::ZERO).unwrap();
            assert!(!lingering.is_lost());
            drop(ours);
            until("the loss", || lingering.is_lost()).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_takes_something_away() {
        let with = |routes: Value, firewall: Value| json!({ "routes": routes, "firewall": firewall, "limits": {}, "compression": {} });
        let was = with(json!({ "acme\u{1f}*": "1", "globex\u{1f}*": "2" }), json!({}));
        assert!(!takes_away(&was, &was));
        assert!(!takes_away(&was, &with(json!({ "acme\u{1f}*": "1", "globex\u{1f}*": "2", "initech\u{1f}*": "1" }), json!({}))), "a new database's route");
        assert!(takes_away(&was, &with(json!({ "acme\u{1f}*": "paused:1", "globex\u{1f}*": "2" }), json!({}))));
        assert!(takes_away(&was, &with(json!({ "acme\u{1f}*": "1" }), json!({}))));
        assert!(takes_away(&was, &with(json!({ "acme\u{1f}*": "1", "globex\u{1f}*": "2", "acme\u{1f}app": "1" }), json!({}))), "acme's sessions of app move to it");
        assert!(takes_away(&was, &with(was["routes"].clone(), json!({ "acme": ["allow", ["10.0.0.0/8"], 1, null] }))));
        let mut limited = was.clone();
        limited["limits"]["acme"] = json!([1, null, null]);
        assert!(!takes_away(&was, &limited));
    }

    #[test]
    fn an_answer_is_read_by_route_and_shard() {
        let said = json!({ "sessions": 4, "routes": [["acme", "*", 3, 1, 2]], "shards": { "7": { "counted": true, "busy": 2 }, "8": { "counted": false } } });
        let old = Old::Known(Some(9), Arc::new(said));
        assert_eq!(old.on_route("acme", "*"), Some((3, 1, 2)));
        assert_eq!(old.on_route("acme", "app"), Some((0, 0, 0)));
        assert_eq!(old.on_shard(7).map(|s| number(&s["busy"])), Some(2));
        assert!(old.on_shard(8).is_none(), "it does not count");
        assert_eq!(Old::Unknown(None).on_route("acme", "*"), None);
        assert_eq!(Old::None.on_route("acme", "*"), Some((0, 0, 0)));
    }
}
