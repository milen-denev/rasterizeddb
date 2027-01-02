//! `CREATE TEMP VIEW`: the temporary views of a database's sessions.
//!
//! One is held in memory alone and never in `views::VIEW_TABLE`: what is
//! written there is kept, sent to replicas and Raft groups, and read by every
//! session. It has a name like a temporary table's (`__cte_tmp_<session>_v`),
//! which the statements of its session are given in place of `v`
//! (`pgwire::temp_tables::rewrite`) and nobody else is. `rql::views` asks here
//! for a view of such a name, so it is read, written through and depended on
//! as any other; `rql::privileges` and `rql::comments` do for its rights and
//! its comments.
//!
//! What a transaction changes is its own until it ends ([`Slot`]). Another
//! session's changes one too: a column renamed under it, a table dropped with
//! `CASCADE`.

use std::collections::BTreeMap;
use std::sync::Arc as StdArc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::mvcc::transaction::FROZEN_TX;
use crate::core::rql::cte::SESSION_TABLE_PREFIX;
use crate::core::rql::privileges::AclRow;
use crate::core::rql::views::ViewDef;

/// The digits of a session's number in a real name.
const DIGITS: usize = 16;

/// The real name of what session `session` calls `name`.
pub(crate) fn real_name(session: u64, name: &str) -> String {
    format!("{SESSION_TABLE_PREFIX}{session:016x}_{name}")
}

/// The session and the name that `real` is made of; `None` for any other name.
fn parts(real: &str) -> Option<(u64, &str)> {
    let rest = real.strip_prefix(SESSION_TABLE_PREFIX)?;
    let (digits, name) = (rest.get(..DIGITS)?, rest.get(DIGITS..)?.strip_prefix('_')?);
    let hex = digits.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    (hex && !name.is_empty()).then(|| u64::from_str_radix(digits, 16).ok().map(|session| (session, name)))?
}

/// The session whose own `real` is.
pub(crate) fn session_of(real: &str) -> Option<u64> {
    parts(real).map(|(session, _)| session)
}

/// The name its session writes for `real`.
pub(crate) fn shown_name(real: &str) -> Option<&str> {
    parts(real).map(|(_, name)| name)
}

/// The real name of the relation `name` of the session `real` is of.
pub(crate) fn beside(real: &str, name: &str) -> Option<String> {
    parts(real).map(|(session, _)| real_name(session, name))
}

/// Adds each session's temporary relation that `sql` names to `named`, by its
/// real name, once.
#[cfg(feature = "sharding_2pc")]
pub(crate) fn real_names(sql: &str, named: &mut Vec<String>) {
    let mut from = 0;
    while let Some(at) = sql[from..].find(SESSION_TABLE_PREFIX).map(|at| from + at) {
        let bytes = sql.as_bytes();
        let (name, end) = if at > 0 && bytes[at - 1] == b'"' {
            let end = crate::core::sql_scan::quoted_end(bytes, at - 1, b'"');
            let inner = sql[at..end].strip_suffix('"').unwrap_or(&sql[at..end]);
            (inner.replace("\"\"", "\""), end)
        } else {
            let word = |b: &u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$') || !b.is_ascii();
            let end = at + bytes[at..].iter().take_while(|b| word(b)).count();
            (sql[at..end].to_string(), end)
        };
        if parts(&name).is_some() && !named.contains(&name) {
            named.push(name);
        }
        from = end.max(at + SESSION_TABLE_PREFIX.len());
    }
}

/// `message` with each real name in it as its session writes it; `None` when
/// it has none.
pub(crate) fn as_shown(message: &str) -> Option<String> {
    let mut out = String::new();
    let mut rest = message;
    while let Some(at) = rest.find(SESSION_TABLE_PREFIX) {
        match parts(&rest[at..]) {
            Some((_, name)) => {
                out.push_str(&rest[..at]);
                rest = name;
            }
            None => {
                out.push_str(&rest[..at + SESSION_TABLE_PREFIX.len()]);
                rest = &rest[at + SESSION_TABLE_PREFIX.len()..];
            }
        }
    }
    out.push_str(rest);
    (out.len() < message.len()).then_some(out)
}

/// A temporary view with what is kept in tables for any other.
#[derive(Debug, Clone)]
struct Held {
    def: ViewDef,
    /// Its owner and the grants on it.
    rights: Vec<AclRow>,
    /// The comments on it (`None`) and on its columns.
    comments: Vec<(Option<String>, String)>,
}

/// One name: the view there is, and what the open transaction that changes it
/// makes of it.
#[derive(Default)]
struct Slot {
    kept: Option<StdArc<Held>>,
    /// The transaction's own id. Nobody else changes the view meanwhile.
    root: Option<TxId>,
    /// What it made of the view, each with the savepoint it was made under;
    /// the last is what it sees.
    changes: Vec<(TxId, Option<StdArc<Held>>)>,
}

impl Slot {
    fn seen(&self, root: Option<TxId>) -> Option<&StdArc<Held>> {
        match self.changes.last() {
            Some((_, now)) if self.root.is_some() && self.root == root => now.as_ref(),
            _ => self.kept.as_ref(),
        }
    }

    fn is_empty(&self) -> bool {
        self.kept.is_none() && self.changes.is_empty()
    }
}

#[derive(Default)]
struct Session {
    views: BTreeMap<String, Slot>,
    /// The comments on its temporary tables, each as if on a view of the
    /// table's name: kept no longer than the table is.
    tables: BTreeMap<String, Slot>,
    /// Moved by each change of `views` ([`Hold::changed`]).
    changed: StdArc<AtomicU64>,
    /// How many [`Hold`]s keep it: requests that share a connection may each
    /// make its first view.
    holders: usize,
}

impl Session {
    fn is_empty(&self) -> bool {
        self.views.is_empty() && self.tables.is_empty()
    }
}

/// The permission rows with those of the temporary views, for one reader.
struct Merged {
    of: StdArc<Vec<AclRow>>,
    at: u64,
    root: Option<TxId>,
    rows: StdArc<Vec<AclRow>>,
}

/// How many [`Merged`] are kept: one for everybody, and one for each block
/// that has changed a view.
const MERGED: usize = 8;

/// The temporary views of a database's sessions (`ViewRegistry::temporary`).
#[derive(Default)]
pub(crate) struct TemporaryViews {
    sessions: parking_lot::RwLock<BTreeMap<u64, Session>>,
    /// How many names are held: all that a statement pays while there is none.
    count: AtomicUsize,
    /// Moved by each change.
    generation: AtomicU64,
    merged: parking_lot::Mutex<Vec<Merged>>,
}

/// Keeps the views of a session until it is dropped, with the session.
pub(crate) struct Hold {
    of: StdArc<TemporaryViews>,
    session: u64,
    changed: StdArc<AtomicU64>,
}

impl Hold {
    /// Whether it is of the database whose views are `views`.
    pub(crate) fn is_of(&self, views: &StdArc<TemporaryViews>) -> bool {
        StdArc::ptr_eq(&self.of, views)
    }

    /// Moved by each change of the session's views, by whomever.
    pub(crate) fn changed(&self) -> u64 {
        self.changed.load(Ordering::Acquire)
    }

    /// The real names of the session's views, as `tx` sees them.
    pub(crate) fn listed(&self, database: &Database, tx: Option<TxId>) -> Vec<String> {
        let root = root_of(database, tx);
        let sessions = self.of.sessions.read();
        let Some(session) = sessions.get(&self.session) else { return Vec::new() };
        session.views.iter().filter(|(_, slot)| slot.seen(root).is_some()).map(|(name, _)| name.clone()).collect()
    }

    /// Drops them all at once, for `DISCARD TEMP`: no rollback brings back
    /// the temporary tables under them either.
    pub(crate) fn clear(&self) {
        let mut sessions = self.of.sessions.write();
        if let Some(session) = sessions.get_mut(&self.session)
            && !session.is_empty()
        {
            session.views.clear();
            session.tables.clear();
            session.changed.fetch_add(1, Ordering::AcqRel);
            self.of.counted(&sessions);
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let mut sessions = self.of.sessions.write();
        let Some(held) = sessions.get_mut(&self.session) else { return };
        held.holders = held.holders.saturating_sub(1);
        if held.holders > 0 {
            return;
        }
        if sessions.remove(&self.session).is_some_and(|session| !session.is_empty()) {
            self.of.counted(&sessions);
        }
    }
}

/// The transaction whose changes `tx` sees besides what is committed.
fn root_of(database: &Database, tx: Option<TxId>) -> Option<TxId> {
    tx.filter(|tx| *tx > FROZEN_TX).map(|tx| database.transactions.top_level(tx))
}

impl TemporaryViews {
    /// Whether any session has one.
    pub(crate) fn any(&self) -> bool {
        self.count.load(Ordering::Acquire) != 0
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Makes room for the views of `session`.
    pub(crate) fn open(self: &StdArc<Self>, session: u64) -> StdArc<Hold> {
        let mut sessions = self.sessions.write();
        let held = sessions.entry(session).or_default();
        held.holders += 1;
        let changed = held.changed.clone();
        drop(sessions);
        StdArc::new(Hold { of: self.clone(), session, changed })
    }

    /// Whether one is called `name`, seen or not.
    pub(crate) fn holds(&self, name: &str) -> bool {
        self.any()
            && parts(name).is_some_and(|(session, _)| self.sessions.read().get(&session).is_some_and(|s| s.views.contains_key(name)))
    }

    /// Whether a session calls one `name`.
    pub(crate) fn any_called(&self, name: &str) -> bool {
        self.any() && self.sessions.read().values().flat_map(|s| s.views.keys()).any(|real| shown_name(real) == Some(name))
    }

    /// Where the column `column` of the view `name` is, from 1, as its
    /// session sees the view.
    pub(crate) fn column_at(&self, name: &str, column: &str) -> Option<i64> {
        let (session, _) = parts(name)?;
        let sessions = self.sessions.read();
        let slot = sessions.get(&session)?.views.get(name)?;
        let held = slot.changes.last().map_or(slot.kept.as_ref(), |(_, now)| now.as_ref())?;
        held.def.columns.iter().position(|c| c == column).map(|at| at as i64 + 1)
    }

    /// Whether `sql` may name one.
    pub(crate) fn mentioned_in(&self, sql: &str) -> bool {
        self.any() && sql.contains(SESSION_TABLE_PREFIX)
    }

    fn seen(&self, database: &Database, name: &str, tx: Option<TxId>) -> Option<StdArc<Held>> {
        let (session, _) = parts(name)?;
        let root = root_of(database, tx);
        self.sessions.read().get(&session)?.views.get(name)?.seen(root).cloned()
    }

    /// Those of `names` that `tx` sees.
    pub(crate) fn among(&self, database: &Database, names: &[String], tx: Option<TxId>) -> Vec<ViewDef> {
        if !self.any() {
            return Vec::new();
        }
        names.iter().filter_map(|name| self.seen(database, name, tx)).map(|held| held.def.clone()).collect()
    }

    /// Every session's, as `tx` sees them.
    pub(crate) fn all(&self, database: &Database, tx: Option<TxId>) -> Vec<ViewDef> {
        self.every(database, tx, |held| Some(held.def.clone()))
    }

    fn every<T>(&self, database: &Database, tx: Option<TxId>, of: impl Fn(&Held) -> Option<T>) -> Vec<T> {
        if !self.any() {
            return Vec::new();
        }
        let root = root_of(database, tx);
        let sessions = self.sessions.read();
        sessions.values().flat_map(|s| s.views.values()).filter_map(|slot| slot.seen(root)).filter_map(|held| of(held)).collect()
    }

    /// Called with what was just changed still locked.
    fn counted(&self, sessions: &BTreeMap<u64, Session>) {
        self.count.store(sessions.values().map(|s| s.views.len() + s.tables.len()).sum(), Ordering::Release);
        self.generation.fetch_add(1, Ordering::AcqRel);
        self.merged.lock().clear();
    }

    /// Makes `to` of the view `name`, in `tx` or at once.
    fn change(&self, database: &Database, name: &str, tx: Option<TxId>, to: Option<Held>) -> Result<(), String> {
        let gone = || "the session of this temporary view has ended".to_string();
        let (number, _) = parts(name).ok_or_else(gone)?;
        let root = root_of(database, tx);
        let mut sessions = self.sessions.write();
        let Some(session) = sessions.get_mut(&number) else { return if to.is_none() { Ok(()) } else { Err(gone()) } };
        let slot = session.views.entry(name.to_string()).or_default();
        // (Whoever changes one holds its name's lock to the end of its block:
        // this is for what is changed without, by a table's column.)
        if slot.root.is_some() && slot.root != root {
            return Err(format!("could not serialize access: the temporary view \"{name}\" is changed by another transaction"));
        }
        let to = to.map(StdArc::new);
        match (root, tx) {
            (Some(root), Some(tx)) => {
                slot.root = Some(root);
                slot.changes.push((tx, to));
            }
            _ => slot.kept = to,
        }
        if slot.is_empty() {
            session.views.remove(name);
        }
        session.changed.fetch_add(1, Ordering::AcqRel);
        self.counted(&sessions);
        Ok(())
    }

    /// Changes the view `name` as `with` does; nothing where there is none.
    fn update(&self, database: &Database, name: &str, tx: Option<TxId>, with: impl FnOnce(&mut Held)) -> Result<(), String> {
        let Some(held) = self.seen(database, name, tx) else { return Ok(()) };
        let mut held = Held::clone(&held);
        with(&mut held);
        self.change(database, name, tx, Some(held))
    }

    /// `views::store`: a new view, or another text of the one there is.
    pub(crate) fn store(&self, database: &Database, view: &ViewDef, tx: Option<TxId>) -> Result<(), String> {
        let was = self.seen(database, &view.name, tx);
        let (rights, comments) = was.map_or_else(Default::default, |held| (held.rights.clone(), held.comments.clone()));
        self.change(database, &view.name, tx, Some(Held { def: view.clone(), rights, comments }))
    }

    /// `views::remove`: its rights and comments go with it.
    pub(crate) fn remove(&self, database: &Database, name: &str, tx: Option<TxId>) -> Result<(), String> {
        match self.seen(database, name, tx) {
            Some(_) => self.change(database, name, tx, None),
            None => Ok(()),
        }
    }

    /// `views::rename`, its rights and comments too.
    pub(crate) fn rename(&self, database: &Database, from: &str, to: &str, tx: Option<TxId>) -> Result<(), String> {
        let Some(held) = self.seen(database, from, tx) else { return Ok(()) };
        let mut held = Held::clone(&held);
        held.def.name = to.to_string();
        held.rights.iter_mut().for_each(|row| row.relation = to.to_string());
        self.change(database, to, tx, Some(held))?;
        self.change(database, from, tx, None)
    }

    /// The end of the transaction `root`: what it changed is there for
    /// everyone, or as it was.
    pub(crate) fn ended(&self, root: TxId, committed: bool) {
        self.settle(root, |slot| {
            let last = std::mem::take(&mut slot.changes).pop();
            slot.root = None;
            if let Some((_, now)) = last.filter(|_| committed) {
                slot.kept = now;
            }
        });
    }

    /// `ROLLBACK TO` the savepoint `target` of the transaction `root`. (A
    /// change made after it was made under it or one opened later, whose
    /// number is higher.)
    pub(crate) fn rolled_back_to(&self, root: TxId, target: TxId) {
        self.settle(root, |slot| {
            slot.changes.retain(|(made_under, _)| *made_under < target);
            if slot.changes.is_empty() {
                slot.root = None;
            }
        });
    }

    /// Whether the open transaction `root` has changed one.
    pub(crate) fn changed_by(&self, root: TxId) -> bool {
        self.any() && self.sessions.read().values().any(|s| s.views.values().any(|slot| slot.root == Some(root)))
    }

    fn settle(&self, root: TxId, each: impl Fn(&mut Slot)) {
        if !self.any() {
            return;
        }
        let mut sessions = self.sessions.write();
        let mut touched = false;
        for session in sessions.values_mut() {
            let mut own = false;
            for slot in session.views.values_mut().chain(session.tables.values_mut()).filter(|slot| slot.root == Some(root)) {
                each(slot);
                own = true;
            }
            if own {
                session.views.retain(|_, slot| !slot.is_empty());
                session.tables.retain(|_, slot| !slot.is_empty());
                session.changed.fetch_add(1, Ordering::AcqRel);
                touched = true;
            }
        }
        if touched {
            self.counted(&sessions);
        }
    }

    /// Drops what reads one of `gone`, temporary tables dropped with no
    /// transaction (`ON COMMIT DROP`), and what reads that.
    pub(crate) fn drop_readers(&self, gone: &[String]) {
        if !self.any() {
            return;
        }
        let mut gone: Vec<String> = gone.iter().map(|name| name.to_ascii_lowercase()).collect();
        let mut sessions = self.sessions.write();
        let mut touched = false;
        loop {
            let before = gone.len();
            for session in sessions.values_mut() {
                let reads = |slot: &Slot| slot.kept.as_ref().is_some_and(|held| held.def.deps.iter().any(|dep| gone.contains(dep)));
                let names: Vec<String> = session.views.iter().filter(|(_, slot)| reads(slot)).map(|(name, _)| name.clone()).collect();
                for name in names {
                    session.views.remove(&name);
                    session.changed.fetch_add(1, Ordering::AcqRel);
                    gone.push(name.to_ascii_lowercase());
                }
            }
            if gone.len() == before {
                break;
            }
            touched = true;
        }
        if touched {
            self.counted(&sessions);
        }
    }

    // --- Rights ------------------------------------------------------------

    /// `rows`, the permission rows `tx` sees, with those of the views.
    pub(crate) fn with_rights(&self, database: &Database, rows: StdArc<Vec<AclRow>>, tx: Option<TxId>) -> StdArc<Vec<AclRow>> {
        if !self.any() {
            return rows;
        }
        let at = self.generation();
        let root = root_of(database, tx);
        let root = root.filter(|_| self.sessions.read().values().any(|s| s.views.values().any(|slot| slot.root == root)));
        let kept = self.merged.lock().iter().find(|m| m.at == at && m.root == root && StdArc::ptr_eq(&m.of, &rows)).map(|m| m.rows.clone());
        if let Some(kept) = kept {
            return kept;
        }
        let own = self.every(database, root, |held| Some(held.rights.clone()));
        let merged: StdArc<Vec<AclRow>> = StdArc::new(rows.iter().cloned().chain(own.into_iter().flatten()).collect());
        let mut all = self.merged.lock();
        if self.generation() == at {
            if all.len() >= MERGED {
                all.remove(0);
            }
            all.push(Merged { of: rows, at, root, rows: merged.clone() });
        }
        merged
    }

    /// `privileges::put` of a right to one.
    pub(crate) fn put_right(&self, database: &Database, row: &AclRow, tx: Option<TxId>) -> Result<(), String> {
        self.update(database, &row.relation, tx, |held| {
            held.rights.retain(|r| (&r.grantee, &r.privilege) != (&row.grantee, &row.privilege));
            held.rights.push(row.clone());
        })
    }

    /// `privileges::delete_where`: the rights that `filter` picks.
    pub(crate) fn delete_rights(&self, database: &Database, filter: &str, tx: Option<TxId>) -> Result<(), String> {
        let picked = |held: &Held| held.rights.iter().any(|row| picks(filter, row) == Some(true));
        for name in self.every(database, tx, |held| picked(held).then(|| held.def.name.clone())) {
            self.update(database, &name, tx, |held| held.rights.retain(|row| picks(filter, row) != Some(true)))?;
        }
        Ok(())
    }

    // --- Comments ----------------------------------------------------------

    /// Puts `body` on the view `name` or its column; `None` takes it off.
    pub(crate) fn comment(&self, database: &Database, name: &str, column: Option<&str>, body: Option<&str>, tx: Option<TxId>) -> Result<(), String> {
        self.update(database, name, tx, |held| {
            held.comments.retain(|(on, _)| on.as_deref() != column);
            held.comments.extend(body.map(|body| (column.map(str::to_string), body.to_string())));
        })
    }

    /// The comments on `name`, a view or a table, and its columns.
    pub(crate) fn comments(&self, database: &Database, name: &str, tx: Option<TxId>) -> Vec<(Option<String>, String)> {
        let held = self.seen(database, name, tx).or_else(|| self.of_table(database, name, tx));
        held.map(|held| held.comments.clone()).unwrap_or_default()
    }

    fn of_table(&self, database: &Database, name: &str, tx: Option<TxId>) -> Option<StdArc<Held>> {
        let (session, _) = parts(name)?;
        let root = root_of(database, tx);
        self.sessions.read().get(&session)?.tables.get(name)?.seen(root).cloned()
    }

    /// [`Self::comment`], on the temporary table `name`: its session holds
    /// room for it ([`Self::open`]).
    pub(crate) fn comment_table(&self, database: &Database, name: &str, column: Option<&str>, body: Option<&str>, tx: Option<TxId>) -> Result<(), String> {
        let mut comments = self.of_table(database, name, tx).map(|held| held.comments.clone()).unwrap_or_default();
        comments.retain(|(on, _)| on.as_deref() != column);
        comments.extend(body.map(|body| (column.map(str::to_string), body.to_string())));
        self.keep_table(database, name, comments, tx)
    }

    fn keep_table(&self, database: &Database, name: &str, comments: Vec<(Option<String>, String)>, tx: Option<TxId>) -> Result<(), String> {
        let gone = || "the session of this temporary table has ended".to_string();
        let (number, _) = parts(name).ok_or_else(gone)?;
        let root = root_of(database, tx);
        let mut sessions = self.sessions.write();
        let Some(session) = sessions.get_mut(&number) else { return if comments.is_empty() { Ok(()) } else { Err(gone()) } };
        let held = (!comments.is_empty()).then(|| {
            let def = ViewDef {
                name: name.to_string(),
                kind: crate::core::rql::views::ViewKind::View,
                definition: String::new(),
                columns: Vec::new(),
                deps: Vec::new(),
                rollup: None,
                invoker: false,
                settings: Default::default(),
            };
            StdArc::new(Held { def, rights: Vec::new(), comments })
        });
        let slot = session.tables.entry(name.to_string()).or_default();
        match (root, tx) {
            (Some(root), Some(tx)) => {
                slot.root = Some(root);
                slot.changes.push((tx, held));
            }
            _ => slot.kept = held,
        }
        if slot.is_empty() {
            session.tables.remove(name);
        }
        self.counted(&sessions);
        Ok(())
    }

    /// Nothing is said of the temporary table `name` from now on.
    pub(crate) fn forget_table(&self, database: &Database, name: &str, tx: Option<TxId>) {
        if self.of_table(database, name, tx).is_some() {
            let _ = self.keep_table(database, name, Vec::new(), tx);
        }
    }

    /// The temporary table `from` is called `to`.
    pub(crate) fn rename_table(&self, database: &Database, from: &str, to: &str, tx: Option<TxId>) {
        if let Some(held) = self.of_table(database, from, tx) {
            let _ = self.keep_table(database, to, held.comments.clone(), tx);
            let _ = self.keep_table(database, from, Vec::new(), tx);
        }
    }

    /// The comment on column `from` of `name`, once that is called `to`.
    pub(crate) fn rename_commented(&self, database: &Database, name: &str, from: &str, to: &str, tx: Option<TxId>) -> Result<(), String> {
        if let Some(held) = self.of_table(database, name, tx) {
            let named = |on: &Option<String>| if on.as_deref() == Some(from) { Some(to.to_string()) } else { on.clone() };
            let comments = held.comments.iter().map(|(on, body)| (named(on), body.clone())).collect();
            return self.keep_table(database, name, comments, tx);
        }
        self.update(database, name, tx, |held| {
            for (on, _) in held.comments.iter_mut().filter(|(on, _)| on.as_deref() == Some(from)) {
                *on = Some(to.to_string());
            }
        })
    }
}

/// Whether `filter`, a condition `privileges::delete_where` is given, picks
/// `row`: comparisons of its columns with a text, under `AND`, `OR` and
/// parentheses. `None` for anything else.
fn picks(filter: &str, row: &AclRow) -> Option<bool> {
    let words = words_of(filter)?;
    let mut at = 0;
    let picked = any_of(&words, &mut at, row)?;
    (at == words.len()).then_some(picked)
}

#[derive(Debug, PartialEq)]
enum Word<'a> {
    Bare(&'a str),
    Text(String),
}

fn words_of(filter: &str) -> Option<Vec<Word<'_>>> {
    let mut out = Vec::new();
    let mut rest = filter.trim_start();
    while let Some(first) = rest.chars().next() {
        let end = match first {
            '\'' => {
                let end = crate::core::sql_scan::string_literal_end(rest.as_bytes(), 0, false);
                out.push(Word::Text(rest.get(1..end.checked_sub(1)?)?.replace("''", "'")));
                rest = rest[end..].trim_start();
                continue;
            }
            '(' | ')' | '=' => 1,
            '<' if rest.starts_with("<>") => 2,
            c if c.is_ascii_alphabetic() => rest.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(rest.len()),
            _ => return None,
        };
        out.push(Word::Bare(&rest[..end]));
        rest = rest[end..].trim_start();
    }
    Some(out)
}

fn any_of(words: &[Word<'_>], at: &mut usize, row: &AclRow) -> Option<bool> {
    let mut picked = all_of(words, at, row)?;
    while matches!(words.get(*at), Some(Word::Bare(w)) if w.eq_ignore_ascii_case("OR")) {
        *at += 1;
        picked |= all_of(words, at, row)?;
    }
    Some(picked)
}

fn all_of(words: &[Word<'_>], at: &mut usize, row: &AclRow) -> Option<bool> {
    let mut picked = one_of(words, at, row)?;
    while matches!(words.get(*at), Some(Word::Bare(w)) if w.eq_ignore_ascii_case("AND")) {
        *at += 1;
        picked &= one_of(words, at, row)?;
    }
    Some(picked)
}

fn one_of(words: &[Word<'_>], at: &mut usize, row: &AclRow) -> Option<bool> {
    let Some(Word::Bare(first)) = words.get(*at) else { return None };
    *at += 1;
    if *first == "(" {
        let picked = any_of(words, at, row)?;
        let closed = words.get(*at) == Some(&Word::Bare(")"));
        *at += 1;
        return closed.then_some(picked);
    }
    let value = match *first {
        "relation" => &row.relation,
        "grantee" => &row.grantee,
        "privilege" => &row.privilege,
        "grantor" => &row.grantor,
        _ => return None,
    };
    let (Some(Word::Bare(how)), Some(Word::Text(text))) = (words.get(*at), words.get(*at + 1)) else { return None };
    *at += 2;
    match *how {
        "=" => Some(value == text),
        "<>" => Some(value != text),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(relation: &str, grantee: &str, privilege: &str) -> AclRow {
        AclRow { relation: relation.into(), grantee: grantee.into(), privilege: privilege.into(), grantor: "o".into(), grantable: false }
    }

    #[test]
    fn a_real_name_is_told_from_another_and_shown_as_it_was_written() {
        let real = real_name(0xab, "v_1");
        assert_eq!(real, "__cte_tmp_00000000000000ab_v_1");
        assert_eq!(shown_name(&real), Some("v_1"));
        for other in ["v", "__cte_12_x", "__cte_tmp_", "__cte_tmp_00000000000000ab_", "__cte_tmp_00000000000000zz_v", "__cte_tmp_0ab_v", "__cte_tmp_0000000000000é_v"] {
            assert_eq!(shown_name(other), None, "{other}");
        }
        assert_eq!(as_shown(&format!("view {real} depends on table \"{real}\"")).as_deref(), Some("view v_1 depends on table \"v_1\""));
        assert_eq!(as_shown("relation \"v\" does not exist"), None);
        assert_eq!(as_shown("a name __cte_tmp_ like it"), None);
    }

    #[cfg(feature = "sharding_2pc")]
    #[test]
    fn the_temporaries_a_statement_names_are_found() {
        let (a, b) = (real_name(1, "t"), real_name(1, "it \"s é"));
        let sql = format!("INSERT INTO {a}(id) SELECT id FROM \"{}\" AS x, \"{a}\", __cte_tmp_9, \"__cte_tmp_", b.replace('"', "\"\""));
        let mut named = Vec::new();
        real_names(&sql, &mut named);
        assert_eq!(named, [a, b]);
    }

    #[test]
    fn a_filter_picks_the_rows_the_statement_would_delete() {
        let owner = row("v", "it's", "OWNER");
        for (filter, picked) in [
            ("relation = 'v'", Some(true)),
            ("relation = 'w'", Some(false)),
            ("relation = 'v' AND grantee = 'it''s' AND privilege = 'OWNER'", Some(true)),
            ("grantee = 'it''s' AND privilege <> 'OWNER' AND relation <> '@role'", Some(false)),
            ("relation = 'w' OR relation = 'x' OR (grantor = 'o' AND relation <> 'y')", Some(true)),
            ("relation = 'v' AND (privilege = 'MEMBER' OR privilege = 'OWNER')", Some(true)),
            ("privilege LIKE 'O%'", None),
            ("relation = 'v' AND", None),
            ("(relation = 'v'", None),
        ] {
            assert_eq!(picks(filter, &owner), picked, "{filter}");
        }
    }

    fn def(text: &str) -> Held {
        Held {
            def: ViewDef {
                name: "v".into(),
                kind: crate::core::rql::views::ViewKind::View,
                definition: text.into(),
                columns: vec!["a".into()],
                deps: Vec::new(),
                rollup: None,
                invoker: false,
                settings: Default::default(),
            },
            rights: Vec::new(),
            comments: Vec::new(),
        }
    }

    #[test]
    fn a_sessions_views_go_with_the_last_that_keeps_them() {
        let views = StdArc::new(TemporaryViews::default());
        let (first, second) = (views.open(7), views.open(7));
        let real = real_name(7, "v");
        let slot = Slot { kept: Some(StdArc::new(def("1"))), ..Slot::default() };
        views.sessions.write().get_mut(&7).unwrap().views.insert(real.clone(), slot);
        views.counted(&views.sessions.read());
        drop(first);
        assert!(views.holds(&real));
        drop(second);
        assert!(!views.holds(&real) && !views.any() && views.sessions.read().is_empty());
    }

    #[test]
    fn a_change_is_its_transactions_until_that_ends() {
        let read = |slot: &Slot, root: Option<TxId>| slot.seen(root).map(|held| held.def.definition.clone());
        let mut slot = Slot { kept: Some(StdArc::new(def("1"))), ..Slot::default() };
        slot.root = Some(10);
        slot.changes.push((10, Some(StdArc::new(def("2")))));
        slot.changes.push((12, None));
        assert_eq!((read(&slot, Some(10)), read(&slot, None), read(&slot, Some(11))), (None, Some("1".into()), Some("1".into())));
        slot.changes.retain(|(under, _)| *under < 12);
        assert_eq!(read(&slot, Some(10)).as_deref(), Some("2"));
        assert!(!slot.is_empty());
    }
}
