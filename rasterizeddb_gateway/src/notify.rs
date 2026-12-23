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

use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use rasterizeddb_router::rshard::{Request, Response};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use crate::core::{Core, Link};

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

/// One session's place at a channel.
struct Seat {
    session: u64,
    tx: UnboundedSender<Note>,
    who: Option<Who>,
    over: Arc<AtomicBool>,
}

type Listeners = HashMap<(String, String), Vec<Seat>>;

static HUB: Mutex<Option<Listeners>> = Mutex::new(None);

fn hub<R>(f: impl FnOnce(&mut Listeners) -> R) -> R {
    let mut g = HUB.lock().unwrap_or_else(|e| e.into_inner());
    f(g.get_or_insert_with(HashMap::new))
}

/// The databases someone listens in.
pub fn databases() -> HashSet<String> {
    hub(|l| l.iter().filter(|(_, v)| !v.is_empty()).map(|((d, _), _)| d.clone()).collect())
}

/// Hands `note`, sent in `database` on `shard`, to every session listening
/// on its channel there, but for one whose login is that shard's and not
/// among `proven`: it began to listen after the note was sent.
pub fn deliver(database: &str, note: &Note, shard: u32, proven: &[Who]) {
    hub(|l| {
        if let Some(sessions) = l.get_mut(&(database.to_string(), note.channel.clone())) {
            sessions.retain(|s| match &s.who {
                Some(who) if who.shard == shard && !proven.contains(who) => true,
                _ => s.tx.send(note.clone()).is_ok(),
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
                s.over.store(true, Ordering::Release);
                // Any note wakes the session, which then finds it is over.
                let _ = s.tx.send(Note { pid: 0, channel: String::new(), payload: String::new() });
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

/// A session's channels and its queue.
pub struct Listener {
    id: u64,
    database: String,
    who: Option<Who>,
    over: Arc<AtomicBool>,
    tx: UnboundedSender<Note>,
    pub rx: UnboundedReceiver<Note>,
    channels: HashSet<String>,
}

impl Listener {
    pub fn new(database: &str, who: Option<Who>) -> Listener {
        let (tx, rx) = unbounded_channel();
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Listener {
            id: NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            database: database.to_string(),
            who,
            over: Arc::default(),
            tx,
            rx,
            channels: HashSet::new(),
        }
    }

    /// The session's login no longer stands: what it receives is not a note.
    pub fn over(&self) -> bool {
        self.over.load(Ordering::Acquire)
    }

    pub fn listen(&mut self, channel: &str) {
        if self.channels.insert(channel.to_string()) {
            let entry = Seat { session: self.id, tx: self.tx.clone(), who: self.who.clone(), over: self.over.clone() };
            hub(|l| l.entry((self.database.clone(), channel.to_string())).or_default().push(entry));
        }
    }

    pub fn unlisten(&mut self, channel: &str) {
        if self.channels.remove(channel) {
            let id = self.id;
            hub(|l| {
                if let Some(v) = l.get_mut(&(self.database.clone(), channel.to_string())) {
                    v.retain(|s| s.session != id);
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
/// next; a shard first asked only says where its sequence stands, so
/// nothing sent before anyone listened is delivered.
pub async fn poll(core: &Rc<Core>, cursors: &mut HashMap<(String, u32), u64>) {
    let dbs = databases();
    cursors.retain(|(d, _), _| dbs.contains(d));
    if dbs.is_empty() {
        return;
    }
    let shards: Vec<u32> = core.shared.map.get().shards().iter().map(|s| s.id).collect();
    for db in &dbs {
        for &s in &shards {
            let since = cursors.get(&(db.clone(), s)).copied().unwrap_or(u64::MAX);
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
        assert_eq!(a.rx.try_recv().unwrap().payload, "one");
        assert!(a.rx.try_recv().is_err(), "another channel is not heard");
        assert!(b.rx.try_recv().is_err(), "another database is not heard");
        a.unlisten("ch");
        deliver("hub_db1", &note("ch", "two"), 0, &[]);
        assert!(a.rx.try_recv().is_err());
        assert!(databases().contains("hub_db2"));
        drop(b);
        assert!(!databases().contains("hub_db2"), "a dropped session listens nowhere");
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
        assert!(old.rx.try_recv().is_err() && !old.over());
        assert_eq!(new.rx.try_recv().unwrap().payload, "the new owner's");
        end("hub_again", &who(1));
        assert!(old.rx.try_recv().is_ok() && old.over(), "woken to end");
        assert!(!new.over());
        assert_eq!(listening_as("hub_again", 3), [who(2)]);
    }
}
