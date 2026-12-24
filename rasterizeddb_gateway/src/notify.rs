//! The gateway's LISTEN/NOTIFY hub (sharding-plan.md B4.3).
//!
//! A NOTIFY runs on whichever shard its transaction runs on, and is sent
//! there at commit. A client's LISTEN is answered here: the session joins
//! this process's hub, and a poller on the first core reads every shard's
//! outbox for each database someone listens in, then hands each note to
//! that database's listening sessions. A session receives them while idle,
//! as a NotificationResponse, as it would from one server.
//!
//! An idle listener has no session on any shard, so nothing there tells it
//! that its database was dropped and its name given to another customer. On
//! a gateway that checks identities (`Shared::checks_identity`) a note is
//! handed only to logins whose role still has the keys they were proven
//! against; a session whose role does not is ended.
//!
//! What waits for a session (it is in a transaction, or its client does not
//! read) is bounded (`listener_queue_memory`, and its database's part of what
//! sessions may keep). PostgreSQL then fails the NOTIFY; here it has committed
//! on its shard, so the listener is ended instead, once it is idle, and knows
//! by that that it missed some. The senders and other listeners go on.

use std::collections::{HashMap, HashSet, VecDeque};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use rasterizeddb_router::rshard::{Request, Response};

use crate::core::{Core, Link};
use crate::pg::{COUNTED, Held};

/// One notification: the sending backend's pid, channel and payload.
#[derive(Clone, Debug)]
pub struct Note {
    pub pid: i32,
    pub channel: String,
    pub payload: String,
}

/// Whose login a session is, where identities are checked: the role, the
/// shard whose keys it was proven against, and their `role_epoch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Who {
    pub role: String,
    pub shard: u32,
    pub epoch: u64,
}

/// The notes a session has not taken yet.
struct Queue {
    waiting: Mutex<Waiting>,
    more: tokio::sync::Notify,
    /// The session's login no longer stands.
    over: AtomicBool,
    /// More came than may wait: the session gets none any more.
    full: AtomicBool,
}

struct Waiting {
    /// One note is kept once, however many sessions wait for it.
    notes: VecDeque<Arc<Note>>,
    bytes: usize,
    most: usize,
    held: Option<Held>,
}

/// What a waiting note takes beside its text.
const NOTE_COST: usize = 64;

fn cost(note: &Note) -> usize {
    note.channel.len() + note.payload.len() + NOTE_COST
}

impl Queue {
    fn lock(&self) -> std::sync::MutexGuard<'_, Waiting> {
        self.waiting.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `false`: the session hears no more, for this note had no room.
    fn push(&self, note: &Arc<Note>) -> bool {
        if self.full.load(Ordering::Acquire) {
            return false;
        }
        let mut w = self.lock();
        let bytes = w.bytes + cost(note);
        let fits = bytes <= w.most && w.held.as_mut().is_none_or(|h| h.hold(bytes.next_multiple_of(COUNTED)));
        if fits {
            w.bytes = bytes;
            w.notes.push_back(note.clone());
        } else {
            w.notes = VecDeque::new();
            w.bytes = 0;
            if let Some(h) = &mut w.held {
                h.hold(0);
            }
            self.full.store(true, Ordering::Release);
        }
        drop(w);
        self.more.notify_one();
        fits
    }

    fn pop(&self) -> Option<Arc<Note>> {
        let mut w = self.lock();
        let note = w.notes.pop_front()?;
        w.bytes = w.bytes.saturating_sub(cost(&note));
        if w.notes.is_empty() {
            // A long queue's room is not kept.
            w.notes = VecDeque::new();
            if let Some(h) = &mut w.held {
                h.hold(0);
            }
        }
        Some(note)
    }
}

/// One session's place at a channel.
struct Seat {
    session: u64,
    queue: Arc<Queue>,
    who: Option<Who>,
}

type Listeners = HashMap<(String, String), Vec<Seat>>;

static HUB: Mutex<Option<Listeners>> = Mutex::new(None);

fn hub<R>(f: impl FnOnce(&mut Listeners) -> R) -> R {
    let mut g = HUB.lock().unwrap_or_else(|e| e.into_inner());
    f(g.get_or_insert_with(HashMap::new))
}

/// Where each shard's notes for a database stood when the first LISTEN there
/// was answered: what the poller asks from when it has not asked yet.
/// Locked only inside [`hub`], so that one is forgotten exactly when nobody
/// is left who counts on it.
static STARTS: Mutex<Option<HashMap<(String, u32), u64>>> = Mutex::new(None);

fn starts<R>(f: impl FnOnce(&mut HashMap<(String, u32), u64>) -> R) -> R {
    hub(|_| {
        let mut g = STARTS.lock().unwrap_or_else(|e| e.into_inner());
        f(g.get_or_insert_with(HashMap::new))
    })
}

fn listened_in(l: &Listeners) -> HashSet<String> {
    l.iter().filter(|(_, v)| !v.is_empty()).map(|((d, _), _)| d.clone()).collect()
}

/// The databases someone listens in.
pub fn databases() -> HashSet<String> {
    hub(|l| listened_in(l))
}

/// [`databases`], and the starts of any other forgotten.
fn databases_now() -> HashSet<String> {
    hub(|l| {
        let dbs = listened_in(l);
        let mut g = STARTS.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(starts) = g.as_mut() {
            starts.retain(|(d, _), _| dbs.contains(d));
        }
        dbs
    })
}

/// Whether what is sent in `database` on `shard` from now on is already sure
/// to be asked for.
fn started(database: &str, shard: u32) -> bool {
    starts(|s| s.contains_key(&(database.to_string(), shard)))
}

/// Notes from `at` on are asked for, unless earlier ones are already.
fn start_at(database: &str, shard: u32, at: u64) {
    starts(|s| {
        s.entry((database.to_string(), shard)).or_insert(at);
    });
}

/// Where the poller goes on after it first asked `shard`, which stood at
/// `next`: from the start a LISTEN was answered with, if one was.
fn first_cursor(database: &str, shard: u32, next: u64) -> u64 {
    starts(|s| s.get(&(database.to_string(), shard)).map_or(next, |at| next.min(*at)))
}

/// How long another shard than the login's own may take to say where its
/// notes stand.
const OTHER_SHARD_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Before a LISTEN in `database` is answered, its session at the hub by
/// then: every shard says where its notes stand, so one sent right after the
/// answer is after that place. `Err` when `own`, the login's shard, does not
/// say; another shard that is away is left to the poller. The login's shard
/// is always asked: it refuses where the database has no LISTEN/NOTIFY.
pub async fn in_force(core: &Core, database: &str, own: u32) -> Result<(), (String, String)> {
    let away = |e: String| ("08006".to_string(), format!("LISTEN could not be put in force: {e}"));
    let shards: Vec<u32> = core.shared.map.get().shards().iter().map(|s| s.id).collect();
    for s in shards {
        if s != own && started(database, s) {
            continue;
        }
        let link = match core.link(s) {
            Ok(l) => l,
            Err(e) if s == own => return Err(away(e)),
            Err(_) => continue,
        };
        let req = Request::Notifications { database: database.to_string(), since: u64::MAX }.encode();
        let said = if s == own {
            Some(link.call(core, &req).await)
        } else {
            tokio::time::timeout(OTHER_SHARD_WAIT, link.call(core, &req)).await.ok()
        };
        match said {
            Some(Ok(Response::Notifications { next, .. })) => start_at(database, s, next),
            Some(Ok(Response::Refused(r))) if s == own => {
                return Err(match r.sqlstate_str() {
                    // Not to be had there: the statement's own error.
                    code @ ("0A000" | "42501") => (code.to_string(), r.message.clone()),
                    code => away(format!("shard {s}: {code} {}", r.message)),
                });
            }
            Some(Err(e)) if s == own => return Err(away(format!("{e:?}"))),
            _ => log::warn!("LISTEN hub: shard {s} did not say where its notifications of {database} stand"),
        }
    }
    Ok(())
}

/// Hands `note`, sent in `database` on `shard`, to every session listening
/// on its channel there, but for one whose login is that shard's and not
/// among `proven`: it began to listen after the note was sent.
pub fn deliver(database: &str, note: &Note, shard: u32, proven: &[Who]) {
    let note = Arc::new(note.clone());
    hub(|l| {
        if let Some(sessions) = l.get_mut(&(database.to_string(), note.channel.clone())) {
            sessions.retain(|s| match &s.who {
                Some(who) if who.shard == shard && !proven.contains(who) => true,
                _ => s.queue.push(&note),
            });
        }
    });
}

/// The logins proven against `shard`'s keys that listen in `database`.
fn listening_as(database: &str, shard: u32) -> Vec<Who> {
    hub(|l| {
        let mut out: Vec<Who> = Vec::new();
        for who in l.iter().filter(|((d, _), _)| d == database).flat_map(|(_, seats)| seats).filter_map(|s| s.who.as_ref()) {
            if who.shard == shard && !out.contains(who) {
                out.push(who.clone());
            }
        }
        out
    })
}

/// `who` is no longer a login of `database`: its sessions here hear nothing
/// more, and end.
fn end(database: &str, who: &Who) {
    hub(|l| {
        for (_, seats) in l.iter_mut().filter(|((d, _), _)| d == database) {
            seats.retain(|s| {
                if s.who.as_ref() != Some(who) {
                    return true;
                }
                s.queue.over.store(true, Ordering::Release);
                // The session wakes, and finds it is over.
                s.queue.more.notify_one();
                false
            });
        }
    });
}

/// The logins listening in `database` whose role still has the keys they
/// were proven against on `shard`; the others are ended. `None` when the
/// shard did not say: the notes wait.
async fn proven(core: &Core, link: &Link, database: &str, shard: u32) -> Option<Vec<Who>> {
    let mut stand = Vec::new();
    for who in listening_as(database, shard) {
        let req = Request::AuthFetch { database: database.to_string(), role: who.role.clone() }.encode();
        match link.call(core, &req).await {
            Ok(Response::AuthKeys(k)) if k.found && k.can_login && k.role_epoch == who.epoch => stand.push(who),
            Ok(Response::AuthKeys(_)) => end(database, &who),
            _ => return None,
        }
    }
    Some(stand)
}

/// What may wait for one session, unless told otherwise.
pub const DEFAULT_QUEUE: usize = 8 << 20;

/// What listening on `channel` takes: its name here and at the hub, and the
/// place there.
pub fn channel_cost(channel: &str) -> usize {
    2 * channel.len() + 256
}

/// A session's channels and its queue.
pub struct Listener {
    id: u64,
    database: String,
    who: Option<Who>,
    queue: Arc<Queue>,
    channels: HashSet<String>,
    /// What the channels' names take here and at the hub.
    names: usize,
}

impl Listener {
    pub fn new(database: &str, who: Option<Who>) -> Listener {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Listener {
            id: NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            database: database.to_string(),
            who,
            queue: Arc::new(Queue {
                waiting: Mutex::new(Waiting { notes: VecDeque::new(), bytes: 0, most: DEFAULT_QUEUE, held: None }),
                more: Default::default(),
                over: Default::default(),
                full: Default::default(),
            }),
            channels: HashSet::new(),
            names: 0,
        }
    }

    /// At most `most` bytes of notes wait for this session, counted in `held`.
    pub fn bounded(self, most: usize, held: Held) -> Listener {
        {
            let mut w = self.queue.lock();
            w.most = most;
            w.held = Some(held);
        }
        self
    }

    /// The session's login no longer stands.
    pub fn over(&self) -> bool {
        self.queue.over.load(Ordering::Acquire)
    }

    /// More notes came than may wait: some are lost, and the session ends.
    pub fn full(&self) -> bool {
        self.queue.full.load(Ordering::Acquire)
    }

    /// What the names it listens on take.
    pub fn bytes(&self) -> usize {
        self.names
    }

    /// The next note; `None` when there will be none ([`Self::over`],
    /// [`Self::full`]). May be cancelled: a note is taken only when returned.
    pub async fn next(&self) -> Option<Arc<Note>> {
        loop {
            if self.over() || self.full() {
                return None;
            }
            if let Some(note) = self.queue.pop() {
                return Some(note);
            }
            self.queue.more.notified().await;
        }
    }

    /// Whether the session did not listen on it yet.
    pub fn listen(&mut self, channel: &str) -> bool {
        let new = self.channels.insert(channel.to_string());
        if new {
            self.names += channel_cost(channel);
            let entry = Seat { session: self.id, queue: self.queue.clone(), who: self.who.clone() };
            hub(|l| l.entry((self.database.clone(), channel.to_string())).or_default().push(entry));
        }
        new
    }

    pub fn unlisten(&mut self, channel: &str) {
        if self.channels.remove(channel) {
            self.names = self.names.saturating_sub(channel_cost(channel));
            let id = self.id;
            hub(|l| {
                let key = (self.database.clone(), channel.to_string());
                if let Some(v) = l.get_mut(&key) {
                    v.retain(|s| s.session != id);
                    // Nor is a name nobody listens on kept.
                    if v.is_empty() {
                        l.remove(&key);
                    }
                }
            });
        }
    }

    pub fn unlisten_all(&mut self) {
        for c in self.channels.clone() {
            self.unlisten(&c);
        }
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.unlisten_all();
    }
}

/// Reads every shard's new notes for every database listened in, and
/// delivers them. `cursors` keeps, per (database, shard), where to ask from
/// next; a shard no LISTEN asked ([`in_force`]) only says at first where its
/// sequence stands, so nothing sent before anyone listened is delivered.
pub async fn poll(core: &Rc<Core>, cursors: &mut HashMap<(String, u32), u64>) {
    let dbs = databases_now();
    cursors.retain(|(d, _), _| dbs.contains(d));
    if dbs.is_empty() {
        return;
    }
    let shards: Vec<u32> = core.shared.map.get().shards().iter().map(|s| s.id).collect();
    for db in &dbs {
        for &s in &shards {
            // A held shard is about to stop: nothing is asked of it, and its
            // notes are read once it is back.
            if core.shared.holds.until(Some(s)).is_some() {
                continue;
            }
            let since = match cursors.get(&(db.clone(), s)) {
                Some(at) => *at,
                None => first_cursor(db, s, u64::MAX),
            };
            let Ok(link) = core.link(s) else { continue };
            let req = Request::Notifications { database: db.clone(), since }.encode();
            if let Ok(Response::Notifications { next, lost, notes }) = link.call(core, &req).await {
                // Not advanced past notes nobody could be asked about.
                let stand = match notes.is_empty() {
                    true => Vec::new(),
                    false => match proven(core, &link, db, s).await {
                        Some(stand) => stand,
                        None => continue,
                    },
                };
                if lost {
                    log::warn!("LISTEN hub: shard {s} dropped notifications of {db} before they were read");
                }
                for (pid, channel, payload) in notes {
                    deliver(db, &Note { pid, channel, payload }, s, &stand);
                }
                // A LISTEN may have been answered while the shard was asked.
                let next = if since == u64::MAX { first_cursor(db, s, next) } else { next };
                cursors.insert((db.clone(), s), next);
            }
        }
    }
}

/// A NotificationResponse for `note`.
pub fn message(out: &mut Vec<u8>, note: &Note) {
    let mut body = note.pid.to_be_bytes().to_vec();
    body.extend_from_slice(note.channel.as_bytes());
    body.push(0);
    body.extend_from_slice(note.payload.as_bytes());
    body.push(0);
    crate::pg::put(out, b'A', &body);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn note(channel: &str, payload: &str) -> Note {
        Note { pid: 7, channel: channel.into(), payload: payload.into() }
    }

    #[test]
    fn hub_delivers_by_database_and_channel_and_forgets_a_gone_session() {
        let mut a = Listener::new("hub_db1", None);
        let mut b = Listener::new("hub_db2", None);
        a.listen("ch");
        b.listen("ch");
        deliver("hub_db1", &note("ch", "one"), 0, &[]);
        deliver("hub_db1", &note("other", "x"), 0, &[]);
        assert_eq!(a.queue.pop().unwrap().payload, "one");
        assert!(a.queue.pop().is_none(), "another channel is not heard");
        assert!(b.queue.pop().is_none(), "another database is not heard");
        a.unlisten("ch");
        deliver("hub_db1", &note("ch", "two"), 0, &[]);
        assert!(a.queue.pop().is_none());
        assert!(databases().contains("hub_db2"));
        drop(b);
        assert!(!databases().contains("hub_db2"), "a dropped session listens nowhere");
    }
    #[test]
    fn the_poller_asks_from_where_a_listen_was_answered() {
        let db = "hub_start";
        assert_eq!(first_cursor(db, 0, u64::MAX), u64::MAX, "nobody listened: only where it stands");
        let mut a = Listener::new(db, None);
        assert!(a.listen("ch") && !a.listen("ch"));
        assert!(!started(db, 0));
        start_at(db, 0, 5);
        start_at(db, 0, 9);
        assert!(started(db, 0) && !started(db, 1));
        // The first question is from there, though notes were sent since.
        assert_eq!(first_cursor(db, 0, u64::MAX), 5);
        assert_eq!(first_cursor(db, 0, 8), 5);
        assert_eq!(first_cursor(db, 0, 3), 3, "asked before the LISTEN was answered");
        assert!(databases_now().contains(db) && started(db, 0));
        drop(a);
        assert!(!databases_now().contains(db));
        assert!(!started(db, 0), "forgotten with the last listener");
    }

    #[test]
    fn a_dropped_databases_listener_hears_nothing_of_the_next_ones() {
        let who = |epoch| Who { role: "owner".into(), shard: 3, epoch };
        let mut old = Listener::new("hub_again", Some(who(1)));
        let mut new = Listener::new("hub_again", Some(who(2)));
        old.listen("ch");
        new.listen("ch");
        assert_eq!(listening_as("hub_again", 3).len(), 2);
        // The old login is not among the proven: no note, even before it ends.
        deliver("hub_again", &note("ch", "the new owner's"), 3, &[who(2)]);
        assert!(old.queue.pop().is_none() && !old.over());
        assert_eq!(new.queue.pop().unwrap().payload, "the new owner's");
        end("hub_again", &who(1));
        assert!(old.over());
        assert!(!new.over());
        assert_eq!(listening_as("hub_again", 3), [who(2)]);
    }

    #[tokio::test]
    async fn a_listener_that_does_not_take_its_notes_is_ended_and_the_others_go_on() {
        let memory = crate::pg::LargeMemory::new(64 << 20, std::time::Duration::ZERO);
        let share = Arc::new(crate::pg::Share::new(32 << 20));
        let held = || Held::new(&memory).sharing(&share).lasting();
        let mut slow = Listener::new("hub_full", None).bounded(1 << 20, held());
        let mut quick = Listener::new("hub_full", None).bounded(1 << 20, held());
        slow.listen("ch");
        quick.listen("ch");
        let payload = "x".repeat(1000);
        let mut most = 0;
        for i in 0..5_000 {
            deliver("hub_full", &note("ch", &payload), 0, &[]);
            assert_eq!(quick.next().await.expect("it takes each").payload.len(), 1000, "{i}");
            most = most.max(share.used());
        }
        assert!(most > 512 << 10 && most <= (1 << 20) + COUNTED, "what waits is counted: {most}");
        assert!(slow.full() && slow.next().await.is_none(), "ended");
        assert!(!quick.full());
        assert_eq!((share.used(), memory.used()), (0, 0), "nothing of it is kept");
        // Its database's part is taken: it ends there too.
        let mut late = Listener::new("hub_full", None).bounded(1 << 20, held());
        late.listen("late");
        let mut other = held();
        assert!(other.hold(32 << 20));
        for _ in 0..200 {
            deliver("hub_full", &note("late", &payload), 0, &[]);
        }
        assert!(late.full());
    }

    #[tokio::test]
    async fn a_waiting_listener_is_woken_by_a_note_and_by_its_end() {
        let who = Who { role: "r".into(), shard: 1, epoch: 1 };
        let mut l = Listener::new("hub_wake", Some(who.clone()));
        l.listen("ch");
        let soon = std::time::Duration::from_millis(50);
        assert!(tokio::time::timeout(soon, l.next()).await.is_err(), "nothing yet");
        let send = async {
            tokio::time::sleep(soon).await;
            deliver("hub_wake", &note("ch", "a"), 1, std::slice::from_ref(&who));
        };
        assert_eq!(tokio::join!(l.next(), send).0.expect("a note").payload, "a");
        let stop = async {
            tokio::time::sleep(soon).await;
            end("hub_wake", &who);
        };
        assert!(tokio::join!(l.next(), stop).0.is_none() && l.over());
    }
}
