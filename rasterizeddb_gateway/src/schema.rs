//! Statements routed by the shards' schemas as they are now.
//!
//! A route template says where a statement's key is, or that it has none, by
//! the tables as they were when a shard classified it. DDL changes them: a
//! sharded table dropped and created again as a reference table is counted
//! once per shard by a stale fan-out, and a write by a stale key lands on one
//! copy. The shards refuse what reaches rows of a range they do not own
//! (`RDB02`), but none of that is about ranges.
//!
//! So a template is good only under the schema it was classified under, and
//! the shard that runs the statement is the one to say so:
//!
//! - A session pins each shard session it uses to the schema there
//!   ([`Request::PinSchema`]), once per session and schema, and learns its
//!   version. The versions of a database's shards are kept here
//!   ([`DbSchema`]), with a generation raised each time one moved; a template
//!   is used only in the generation it was looked up in.
//! - A statement routed by a template is sent as a checked request. The shard
//!   compares two numbers and, when its schema has moved since the pin,
//!   refuses it before it did anything ([`rshard::SCHEMA_MOVED`]). The gateway
//!   pins again, which moves the generation, classifies the statement again
//!   and sends it to where it belongs now. Nothing is asked per statement.
//! - Templates come from the home shard. Before one sends anything to another
//!   shard for the first time in a generation, that shard classifies the
//!   text too: DDL sent to the shards one after another leaves them different
//!   for a while, and the statement waits for them to agree, or is refused
//!   (`40001`), rather than run by one shard's idea of a table on another's.
//!
//! A shard that predates [`Request::PinSchema`] is sent unchecked requests and
//! is as it was. `schema_check = off` turns all of this off.
//!
//! [`rshard::SCHEMA_MOVED`]: rasterizeddb_router::rshard::SCHEMA_MOVED

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use rasterizeddb_router::rshard::{self, Request, Response, RouteTemplate, Source};

use crate::route::Route;
use crate::session::{Outcome, Session};

/// How often one statement is routed again because a schema moved, before
/// the client is told. With shards that disagree each time waits
/// [`DISAGREE_WAIT`], so this is also how long they have to agree.
const ROUNDS: u32 = 40;
const DISAGREE_WAIT: Duration = Duration::from_millis(50);

/// What the shards last said of one database's schemas.
#[derive(Default)]
pub struct DbSchema {
    generation: AtomicU64,
    versions: Mutex<HashMap<u32, u64>>,
    /// Until when it is taken that more than one shard has the database
    /// (`alone`), in milliseconds of this process.
    elsewhere_until: AtomicU64,
}

/// How long that is: the shards of most clusters all have it, and are not
/// asked at every function call.
const ELSEWHERE_FOR: Duration = Duration::from_secs(10);

fn process_ms() -> u64 {
    static BEGAN: OnceLock<Instant> = OnceLock::new();
    BEGAN.get_or_init(Instant::now).elapsed().as_millis() as u64
}

impl DbSchema {
    /// Whether a shard other than the home shard had the database, or could
    /// not say, a moment ago.
    pub(crate) fn is_elsewhere(&self) -> bool {
        let until = self.elsewhere_until.load(Ordering::Acquire);
        until > 0 && process_ms() < until
    }

    pub(crate) fn seen_elsewhere(&self) {
        self.elsewhere_until.store(process_ms() + ELSEWHERE_FOR.as_millis() as u64, Ordering::Release);
    }

    /// Raised whenever a shard's schema was found to have moved.
    #[inline]
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Records that `shard`'s schema is at `version`: the generation from
    /// then on.
    fn note(&self, shard: u32, version: u64) -> u64 {
        let mut versions = self.versions.lock().unwrap_or_else(|e| e.into_inner());
        if versions.insert(shard, version) != Some(version) {
            self.generation.fetch_add(1, Ordering::AcqRel);
        }
        self.generation()
    }

    /// The generation now, when `shard` is still at `version` in it.
    fn still(&self, shard: u32, version: u64) -> Option<u64> {
        let versions = self.versions.lock().unwrap_or_else(|e| e.into_inner());
        (versions.get(&shard) == Some(&version)).then(|| self.generation())
    }
}

/// Every database's [`DbSchema`]; a session takes its own at login.
#[derive(Default)]
pub struct Schemas(Mutex<HashMap<String, Arc<DbSchema>>>);

impl Schemas {
    pub fn of(&self, database: &str) -> Arc<DbSchema> {
        let mut all = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(s) = all.get(database) {
            return s.clone();
        }
        all.entry(database.to_string()).or_default().clone()
    }
}

/// What a shard session is pinned to.
#[derive(Clone, Copy)]
pub struct Pin {
    version: u64,
    /// The generation it was last known current in.
    generation: u64,
}

/// A template the statement being run was routed by.
#[derive(Clone)]
pub(crate) struct Decision {
    pub source: Source,
    pub text: Rc<str>,
    pub route: Rc<Route>,
}

/// Whether a statement the home shard gave `theirs` may run on a shard that
/// itself gives it `here`. A shard that would refuse it for want of a key, or
/// gather it, still refuses rows it does not own; one that sees no sharded
/// table in it, or another key, would answer.
fn agrees(theirs: &RouteTemplate, here: &RouteTemplate) -> bool {
    theirs == here
        || match here {
            RouteTemplate::NeedsKey | RouteTemplate::Gather { .. } | RouteTemplate::Broadcast { .. } => true,
            RouteTemplate::Home => false,
            _ => matches!(theirs, RouteTemplate::Gather { .. } | RouteTemplate::Broadcast { .. }),
        }
}

impl Session {
    /// The template of a statement about to be routed, remembered for
    /// [`Self::schema_ready`].
    pub(crate) fn decided_by(&mut self, source: Source, text: Rc<str>, route: Rc<Route>) {
        if self.core.shared.cfg.schema_check && !self.decisions.last().is_some_and(|d| Rc::ptr_eq(&d.route, &route)) {
            self.decisions.push(Decision { source, text, route });
        }
    }

    /// Whether the statement may go to `shards` by the templates it was
    /// decided by: each shard's session is pinned to its schema, none has
    /// moved since the templates were looked up, and each shard reads the
    /// statement as the home shard did. `false`: it is to be routed again
    /// ([`Self::schema_round`]). Without a decision (a session locked to a
    /// shard, an explicit route key) there is nothing to be stale.
    pub(crate) async fn schema_ready(&mut self, shards: &[u32]) -> bool {
        if self.decisions.is_empty() {
            return true;
        }
        let generation = self.schema.generation();
        let known = |me: &Session, s: u32| {
            me.vs.get(&s).and_then(|v| v.pin).is_some_and(|p| p.generation == generation)
                && me.decisions.iter().all(|d| d.route.generation == generation && d.route.seen(s))
        };
        if shards.iter().all(|&s| known(self, s)) {
            return true;
        }
        Box::pin(self.schema_look(shards)).await
    }

    /// [`Self::schema_ready`] where something is not known yet.
    async fn schema_look(&mut self, shards: &[u32]) -> bool {
        // Pinned first, asked after: what a shard says of the statement then
        // holds for as long as the pin does.
        let mut pinned = Vec::with_capacity(shards.len());
        for &s in shards {
            if self.pin(s).await {
                pinned.push(s);
            }
        }
        let generation = self.schema.generation();
        if self.decisions.iter().any(|d| d.route.generation != generation) {
            self.schema_moved = true;
            return false;
        }
        let mut asked = Vec::new();
        for d in &self.decisions {
            for &s in &pinned {
                if d.route.seen(s) {
                    continue;
                }
                let Ok(link) = self.core.link(s) else { continue };
                let req = Request::Classify { database: self.login.database.clone(), schema_epoch: 0, source: d.source, text: d.text.to_string() }.encode();
                let core = self.core.clone();
                asked.push((d.route.clone(), d.source, d.text.clone(), s, tokio::task::spawn_local(async move { link.call(&core, &req).await })));
            }
        }
        for (route, source, text, s, answer) in asked {
            // A shard that cannot be asked cannot be sent the statement
            // either: that error is the statement's to report.
            let Ok(Ok(Response::Template { template, .. })) = answer.await else { continue };
            if agrees(&route.template, &template) {
                route.saw(s);
                continue;
            }
            self.schema_moved = true;
            self.schema_differs = Some(s);
            // The home shard is asked again too: it may be the one ahead.
            crate::route::forget(&self.core, &self.login.database, source, &text);
        }
        !self.schema_moved
    }

    /// Pins `shard`'s session to the schema there, unless it is known to be
    /// already. `false` when the shard cannot be (one that predates pins,
    /// or that cannot be reached).
    async fn pin(&mut self, shard: u32) -> bool {
        let Ok(id) = self.ensure_vs(shard).await else { return false };
        let schema = self.schema.clone();
        if let Some(vs) = self.vs.get_mut(&shard)
            && let Some(pin) = vs.pin.as_mut()
        {
            if pin.generation == schema.generation() {
                return true;
            }
            if let Some(generation) = schema.still(shard, pin.version) {
                pin.generation = generation;
                return true;
            }
        }
        let Ok(link) = self.core.link(shard) else { return false };
        if !link.pins.get() {
            return false;
        }
        match link.call(&self.core, &Request::PinSchema { session: id }.encode()).await {
            Ok(Response::Schema { version }) => {
                let generation = schema.note(shard, version);
                if let Some(vs) = self.vs.get_mut(&shard) {
                    vs.pin = Some(Pin { version, generation });
                }
                true
            }
            Ok(Response::Refused(r)) if r.sqlstate == rshard::PROTOCOL => {
                link.pins.set(false);
                false
            }
            _ => false,
        }
    }

    /// Whether requests by a template to `shard` are to be checked there.
    pub(crate) fn checked(&self, shard: u32) -> bool {
        !self.decisions.is_empty() && self.vs.get(&shard).is_some_and(|v| v.pin.is_some())
    }

    /// Takes the mark that the statement just tried was not run because a
    /// schema had moved: whether it is to be routed again. `None` when that
    /// is not what happened; `Some(Done)` once it has been tried enough, the
    /// client answered.
    pub(crate) async fn schema_round(&mut self) -> Option<Option<Outcome>> {
        if !std::mem::take(&mut self.schema_moved) {
            return None;
        }
        self.core.counters.borrow_mut().schema_moves += 1;
        self.schema_rounds += 1;
        // What the sessions were pinned to is no longer trusted: each is
        // pinned again before it is next sent a statement.
        for vs in self.vs.values_mut() {
            vs.pin = None;
        }
        let differs = self.schema_differs.take();
        if self.schema_rounds > ROUNDS {
            let why = match differs {
                Some(s) => format!("shard {s}'s tables differ from the home shard's in what this statement names: finish the DDL on every shard, then try again"),
                None => "the schema kept changing while the statement was routed; try again".to_string(),
            };
            self.error_ready("40001", &why);
            return Some(Some(Outcome::Done { error: true }));
        }
        if differs.is_some() {
            tokio::time::sleep(DISAGREE_WAIT).await;
        }
        Some(None)
    }
}

/// The shards that read a template's text as the home shard did, this
/// core's own list over the one every core shares.
#[derive(Default)]
pub struct Seen {
    mine: RefCell<Vec<u32>>,
    all: Arc<Mutex<Vec<u32>>>,
}

impl Seen {
    pub fn over(all: Arc<Mutex<Vec<u32>>>) -> Seen {
        Seen { mine: RefCell::new(Vec::new()), all }
    }

    pub fn has(&self, shard: u32) -> bool {
        if self.mine.borrow().contains(&shard) {
            return true;
        }
        let there = self.all.lock().unwrap_or_else(|e| e.into_inner()).contains(&shard);
        if there {
            self.mine.borrow_mut().push(shard);
        }
        there
    }

    pub fn add(&self, shard: u32) {
        let mut all = self.all.lock().unwrap_or_else(|e| e.into_inner());
        if !all.contains(&shard) {
            all.push(shard);
        }
        drop(all);
        if !self.mine.borrow().contains(&shard) {
            self.mine.borrow_mut().push(shard);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rasterizeddb_router::KeyFamily;
    use rasterizeddb_router::rshard::Merge;

    #[test]
    fn a_generation_moves_when_a_shard_did_and_only_then() {
        let s = DbSchema::default();
        let g = s.note(0, 10);
        assert_eq!(s.note(0, 10), g, "the same version is no change");
        assert_eq!(s.still(0, 10), Some(g));
        // A shard first heard of: templates looked up before are not.
        let g2 = s.note(1, 77);
        assert!(g2 > g);
        assert_eq!(s.still(0, 10), Some(g2), "shard 0 did not move with it");
        assert!(s.note(0, 11) > g2);
        assert_eq!(s.still(0, 10), None);
    }

    #[test]
    fn a_database_seen_elsewhere_is_not_asked_about_for_a_while() {
        let s = DbSchema::default();
        assert!(!s.is_elsewhere());
        s.seen_elsewhere();
        assert!(s.is_elsewhere());
        s.elsewhere_until.store(process_ms(), Ordering::Release);
        assert!(!s.is_elsewhere(), "asked again");
    }

    #[test]
    fn a_shard_that_sees_no_sharded_table_does_not_agree() {
        let key = RouteTemplate::Param { index: 0, family: KeyFamily::Integer };
        let other = RouteTemplate::Param { index: 1, family: KeyFamily::Integer };
        let fan = RouteTemplate::FanOut { merge: Merge::CountSum, writes: false };
        let gather = RouteTemplate::Gather { tables: vec!["t".into()] };
        assert!(agrees(&key, &key) && agrees(&fan, &fan) && agrees(&key, &RouteTemplate::NeedsKey) && agrees(&gather, &fan));
        for (theirs, here) in [(&key, &other), (&key, &fan), (&fan, &key), (&key, &RouteTemplate::Home), (&fan, &RouteTemplate::Home), (&gather, &RouteTemplate::Home), (&RouteTemplate::Home, &fan)] {
            assert!(!agrees(theirs, here), "{theirs:?} on a shard that says {here:?}");
        }
    }

    #[test]
    fn what_one_core_saw_every_core_knows() {
        let all = Arc::new(Mutex::new(vec![0]));
        let (a, b) = (Seen::over(all.clone()), Seen::over(all));
        assert!(a.has(0) && !a.has(3));
        b.add(3);
        assert!(a.has(3) && b.has(3));
    }
}
