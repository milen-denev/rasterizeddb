//! Ledger tables (docs/ledger-and-vault-plan.md §3): the guard the GPL core
//! asks through `ledger_hooks`, the policy each table records, trusted time,
//! the hash chain every committed ledger row joins, and the ledger
//! statements.
//!
//! The guard is an allowlist. It admits what a ledger table takes (new
//! rows, row copies that keep their hidden columns, maintenance that keeps
//! every visible row, a nullable `ADD COLUMN`) and refuses the rest,
//! including write kinds the core adds later. No role is exempt.

pub mod anchor;
pub mod clauses;
pub mod clock;
pub mod policy;
#[cfg(feature = "pqc")]
pub mod sign;
pub mod store;

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};
use rasterizeddb_core::core::ledger_hooks::{LedgerHooks, LedgerReply, LedgerRequest, WriteKind};
use rasterizeddb_core::core::mvcc::TxId;
use rasterizeddb_core::core::row::schema::{SpecialTable, TableSchema};

use policy::LedgerPolicy;
use store::{Item, OP_DELETE, OP_INSERT, OP_UPDATE};

/// The installed guard and its state.
pub struct LedgerGuard {
    /// Items written by running transactions, by writer id.
    /// Each with the order it was written in (`WRITES`): a family's members
    /// are taken in id order at its commit, and a versioned row's versions
    /// written around a savepoint were chained out of order (VERIFY then
    /// called the newest "differs from what was committed").
    pending: Mutex<HashMap<TxId, Vec<(u64, Item)>>>,
    /// Folded policies, by (incarnation, sidecar length, overlay length).
    policies: RwLock<HashMap<(u128, usize, usize), Arc<LedgerPolicy>>>,
    /// Policy records an `ALTER LEDGER TABLE` appended in this process,
    /// by ledger id: the open table's schema still holds the bytes it was
    /// opened with, and these follow them.
    overlay: RwLock<HashMap<u128, Vec<u8>>>,
    /// The anchors each ledger id's policy names, learned as its rows are
    /// written: a commit adds them to its store's sinks.
    anchors_of: RwLock<HashMap<u128, Vec<String>>>,
    /// A vault's changes by running transactions, to be audited at their
    /// commit (`(store, vault id, line)`): audited as they ran, a SET or
    /// DELETE a ROLLBACK undid stayed in the audit as done.
    audits: Mutex<HashMap<TxId, Vec<(String, u128, String)>>>,
    /// Policy records an `ALTER LEDGER TABLE` returned, by their bytes: the
    /// chain items for each and its ledger id, chained and put in force
    /// once core has written the record (`records_written`).
    policy_pending: Mutex<HashMap<Vec<u8>, (String, u128, Vec<Item>)>>,
}

fn what(table: &TableSchema) -> &'static str {
    match table.special {
        SpecialTable::Vault => "a secret vault",
        _ => "a ledger table",
    }
}

/// The write order of pending items, across every transaction.
static WRITES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn next_write() -> u64 {
    WRITES.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

impl LedgerGuard {
    pub fn new() -> LedgerGuard {
        LedgerGuard {
            pending: Mutex::new(HashMap::new()),
            policies: RwLock::new(HashMap::new()),
            overlay: RwLock::new(HashMap::new()),
            anchors_of: RwLock::new(HashMap::new()),
            audits: Mutex::new(HashMap::new()),
            policy_pending: Mutex::new(HashMap::new()),
        }
    }

    /// Holds `record`'s chain items until core has written it.
    pub(crate) fn stash_policy_record(&self, store_key: &str, ledger: u128, record: Vec<u8>, items: Vec<Item>) {
        self.policy_pending.lock().insert(record, (store_key.to_string(), ledger, items));
    }

    /// The anchors `policy` names now, for the commits of its rows: on every
    /// kind of write, and replaced when they changed. Learned once and on
    /// inserts only, an `ADD ANCHOR` after the first insert never reached
    /// its sink, and a commit that only deleted reached none.
    fn note_anchors(&self, policy: &LedgerPolicy) {
        if policy.anchors.is_empty() {
            return;
        }
        // Under a tenancy policy only what the operator named: a sink a
        // customer named in an earlier build is not written any more.
        let sinks = crate::server_names::sinks(policy);
        if self.anchors_of.read().get(&policy.id).map(Vec::as_slice) != Some(&*sinks) {
            if sinks.len() < policy.anchors.len() {
                log::warn!(
                    "ledger {:032x} names {} anchor(s) the operator has not approved: they are not written",
                    policy.id,
                    policy.anchors.len() - sinks.len()
                );
            }
            self.anchors_of.write().insert(policy.id, sinks.into_owned());
        }
    }

    /// Audits `line` (a change to vault `vault`) when `tx` commits, and
    /// never if it aborts. Outside a transaction (`tx` 0) at once.
    #[cfg(feature = "vault")]
    pub(crate) fn audit_at_commit(&self, store_key: &str, vault: u128, tx: TxId, line: String) -> Result<(), String> {
        if tx == 0 {
            return crate::vault::audit_now(store_key, vault, &line);
        }
        self.audits.lock().entry(tx).or_default().push((store_key.to_string(), vault, line));
        Ok(())
    }

    /// The policy in force for `table`: its sidecar's records, then any this
    /// process appended since it opened.
    pub fn policy(&self, table: &TableSchema) -> Result<Arc<LedgerPolicy>, String> {
        let base_key = (table.incarnation, table.ledger_policy.len(), 0);
        let cached = self.policies.read().get(&base_key).cloned();
        let base = match cached {
            Some(p) => p,
            None => {
                let p = Arc::new(
                    policy::fold(&table.ledger_policy, table.special)
                        .map_err(|e| format!("XX001: \"{}\" is {}, and {e}", table.name, what(table)))?,
                );
                self.policies.write().insert(base_key, p.clone());
                p
            }
        };
        let extra = match self.overlay.read().get(&base.id) {
            Some(extra) if !extra.is_empty() => extra.clone(),
            _ => return Ok(base),
        };
        let key = (table.incarnation, table.ledger_policy.len(), extra.len());
        if let Some(p) = self.policies.read().get(&key).cloned() {
            return Ok(p);
        }
        let mut bytes = table.ledger_policy.clone();
        bytes.extend_from_slice(&extra);
        let p = Arc::new(
            policy::fold(&bytes, table.special)
                .map_err(|e| format!("XX001: \"{}\" is {}, and {e}", table.name, what(table)))?,
        );
        self.policies.write().insert(key, p.clone());
        Ok(p)
    }

    /// Whether `store_key`'s chain takes `items` now: refused when the
    /// unanchored window is used up and the policy is to stop (plan §3.4, Q2).
    fn admit_items(&self, store_key: &str, items: &[Item]) -> Result<(), String> {
        {
            let anchors_of = self.anchors_of.read();
            let mut seen = std::collections::HashSet::new();
            for i in items {
                if seen.insert(i.ledger) {
                    if let Some(sinks) = anchors_of.get(&i.ledger) {
                        anchor::add_sinks(store_key, sinks);
                    }
                }
            }
        }
        anchor::admit_writes(store_key)
    }

    fn admit_drop(&self, table: &TableSchema, policy: &LedgerPolicy) -> Result<(), String> {
        let now = clock::now_micros();
        // The newest row any open chain has seen; unknown (no chain read since
        // start) counts as now, so a drop waits rather than slips through.
        let known = store::last_insert(policy.id);
        let last = known.unwrap_or(now);
        // A drop deletes every row: none may be under a hold, nor inside its
        // retention (the newest row's passing means every row's has). Only
        // the drop-idle time was asked, and a table with no NO DROP clause,
        // or under a hold, dropped at once with all its rows.
        if let Some((hold, _)) = policy.holds.iter().next() {
            return Err(format!(
                "55000: \"{}\" is under legal hold \"{hold}\"; it is not dropped until the hold is released",
                table.name
            ));
        }
        if policy.kind != SpecialTable::Vault && known.is_some() && !clock::retention_passed(last, policy.retention_us) {
            return Err(format!(
                "55000: \"{}\" holds rows inside their retention ({} s after insert; the newest was inserted {} s ago): \
                 it is not dropped until they pass",
                table.name,
                policy.retention_us / 1_000_000,
                (now - last).max(0) / 1_000_000
            ));
        }
        // No row chained (the chain is read when the database opens,
        // `database_opened`): nothing to keep.
        if policy.drop_idle_us == 0 || now >= last.saturating_add(policy.drop_idle_us) {
            return Ok(());
        }
        Err(format!(
            "55000: \"{}\" is {} and is not dropped until {} s pass with no row inserted (last insert {} s ago{})",
            table.name,
            what(table),
            policy.drop_idle_us / 1_000_000,
            (now - last).max(0) / 1_000_000,
            if known.is_none() { "; run SHOW LEDGER to read its chain" } else { "" }
        ))
    }
}

impl Default for LedgerGuard {
    fn default() -> Self {
        Self::new()
    }
}

impl LedgerHooks for LedgerGuard {
    fn check_open(&self, table: &TableSchema) -> Result<(), String> {
        self.policy(table).map(drop)
    }

    fn admit(&self, table: &TableSchema, write: WriteKind<'_>) -> Result<(), String> {
        let policy = self.policy(table)?;
        let vault = policy.kind == SpecialTable::Vault;
        match write {
            // A vault takes rows only from its own statements (`VAULT … SET`),
            // never a client's INSERT: a forged version would be served.
            WriteKind::Insert if vault && !rasterizeddb_core::core::ledger_hooks::vault_write_active() => Err(format!(
                "0A000: \"{}\" is a secret vault: write it with VAULT {} SET SECRET …",
                table.name, table.name
            )),
            // A versioned table's history is its retired versions: nothing
            // that reclaims them runs on it.
            WriteKind::Maintenance if policy.versioned => Err(format!(
                "0A000: \"{}\" is a versioned ledger table: its row versions are its history and are never reclaimed",
                table.name
            )),
            WriteKind::Update if policy.versioned => Ok(()),
            WriteKind::Insert | WriteKind::RawVersion | WriteKind::Maintenance | WriteKind::Move => Ok(()),
            // Row by row, against retention and holds (`admit_row_delete`). A
            // vault's versions are never deleted: a purge shreds their key.
            WriteKind::Delete if !vault => Ok(()),
            WriteKind::Alter("ADD COLUMN NULL") if !vault => Ok(()),
            WriteKind::Drop => self.admit_drop(table, &policy),
            other => Err(format!(
                "0A000: \"{}\" is {}: {other} is not allowed on it{}",
                table.name,
                what(table),
                if vault { "; use the vault_* functions" } else { "; it is append-only" }
            )),
        }
    }

    fn admit_row_delete(&self, table: &TableSchema, inserted_at_micros: i64) -> Result<(), String> {
        let policy = self.policy(table)?;
        if let Some((hold, _)) = policy.holds.iter().next() {
            return Err(format!(
                "55000: \"{}\" is under legal hold \"{hold}\"; no row is deleted until it is released",
                table.name
            ));
        }
        if !clock::retention_passed(inserted_at_micros, policy.retention_us) {
            return Err(format!(
                "55000: a row of \"{}\" is still within its retention ({} s after insert)",
                table.name,
                policy.retention_us / 1_000_000
            ));
        }
        Ok(())
    }

    fn create_policy(&self, kind: SpecialTable, clauses: &str) -> Result<Vec<u8>, String> {
        let mut policy = clauses::parse(kind, clauses).map_err(|e| format!("42601: {e}"))?;
        // Under a tenancy policy a sink or a provider is the operator's to
        // name (`crate::server_names`): refused before anything named is
        // looked at. Applied from another server, it is recorded unmarked
        // and nothing is done with it here. Without one it is a superuser's.
        let mut opens = true;
        let named: Vec<String> = policy.anchors.iter().chain(policy.key_provider.iter()).cloned().collect();
        if !named.is_empty() && !crate::server_names::tenancy() {
            crate::server_names::may_name()?;
        } else if !named.is_empty() {
            match crate::server_names::asker() {
                crate::server_names::Asker::Operator => policy.vouched = named,
                crate::server_names::Asker::Customer => return Err(crate::server_names::REFUSED.to_string()),
                crate::server_names::Asker::Unknown => opens = false,
            }
        }
        #[cfg(not(feature = "vault"))]
        let _ = opens;
        // A vault's key provider is opened now, before the vault exists: a
        // missing PIN, key file directory or token otherwise surfaced only
        // at its first use, past a CREATE VAULT that had succeeded and
        // left a vault no key could ever be made in.
        // Not on a replica applying the origin's CREATE VAULT: it stores the
        // vault's ciphertext and needs no key to, and a key it lacks would
        // halt its whole stream.
        #[cfg(feature = "vault")]
        if let Some(uri) = policy.key_provider.as_deref()
            && opens
            && !rasterizeddb_core::core::mvcc::owner::current()
                .is_some_and(|o| o.kind == rasterizeddb_core::core::mvcc::owner::OwnerKind::Replication)
        {
            crate::vault::check_provider(uri)?;
        }
        Ok(policy::record(&policy.creation_payload()))
    }

    fn now_micros(&self) -> i64 {
        clock::now_micros()
    }

    fn on_insert(&self, table: &TableSchema, tx: TxId, ts: i64, cells: &[(u32, &[u8])]) {
        let Ok(policy) = self.policy(table) else { return };
        let (width, leaf) = store::leaf(policy.id, ts, cells);
        self.note_anchors(&policy);
        self.pending
            .lock()
            .entry(tx)
            .or_default()
            .push((next_write(), Item { op: OP_INSERT, ledger: policy.id, row_ts: ts, width, leaf }));
    }

    fn on_delete(&self, table: &TableSchema, tx: TxId, ts: i64) {
        let Ok(policy) = self.policy(table) else { return };
        self.note_anchors(&policy);
        self.pending
            .lock()
            .entry(tx)
            .or_default()
            .push((next_write(), Item { op: OP_DELETE, ledger: policy.id, row_ts: ts, width: 0, leaf: [0; 32] }));
    }

    fn admit_row_update(&self, table: &TableSchema, _ts: i64) -> Result<(), String> {
        let policy = self.policy(table)?;
        if !policy.versioned {
            return Err(format!("0A000: \"{}\" is {}: UPDATE is not allowed on it; it is append-only", table.name, what(table)));
        }
        Ok(())
    }

    fn on_update(&self, table: &TableSchema, tx: TxId, ts: i64, cells: &[(u32, &[u8])]) {
        let Ok(policy) = self.policy(table) else { return };
        let (width, leaf) = store::leaf(policy.id, ts, cells);
        self.note_anchors(&policy);
        self.pending.lock().entry(tx).or_default().push((next_write(), Item { op: OP_UPDATE, ledger: policy.id, row_ts: ts, width, leaf }));
    }

    fn keeps_versions(&self, table: &TableSchema) -> bool {
        self.policy(table).is_ok_and(|p| p.versioned)
    }

    fn has_pending(&self, ids: &[TxId]) -> bool {
        let pending = self.pending.lock();
        let audits = self.audits.lock();
        ids.iter().any(|id| pending.contains_key(id) || audits.contains_key(id))
    }

    fn records_written(&self, store_key: &str, records: &[Vec<u8>]) -> Result<(), String> {
        for record in records {
            let Some((store, ledger, items)) = self.policy_pending.lock().remove(record) else { continue };
            if store != store_key {
                continue;
            }
            // In force in this process from now (the open table's schema
            // holds the bytes it was opened with).
            self.overlay.write().entry(ledger).or_default().extend_from_slice(record);
            let chain = store::chain(store_key).map_err(|e| crate::server_names::without_paths(store_key, e))?;
            let hash = chain.lock().append(0, &items).map_err(|e| format!("55000: the policy change is recorded but could not be chained ({e})"))?;
            anchor::note_append(store_key, &chain, hash);
        }
        Ok(())
    }

    fn pending_mark(&self, tx: TxId) -> usize {
        self.pending.lock().get(&tx).map_or(0, Vec::len)
    }

    fn rewind_pending(&self, tx: TxId, mark: usize) {
        if let Some(mine) = self.pending.lock().get_mut(&tx) {
            mine.truncate(mark);
        }
    }

    fn discard(&self, tx: TxId) {
        self.pending.lock().remove(&tx);
        self.audits.lock().remove(&tx);
    }

    fn prepare_commit(&self, store_key: &str, members: &[(TxId, bool)]) -> Result<(), String> {
        let mut ordered: Vec<(u64, Item)> = Vec::new();
        {
            let mut pending = self.pending.lock();
            for (id, survives) in members {
                if let Some(mut mine) = pending.remove(id) {
                    if *survives {
                        ordered.append(&mut mine);
                    }
                }
            }
        }
        // In the order they were written, whichever member wrote them.
        ordered.sort_by_key(|(at, _)| *at);
        #[cfg_attr(not(feature = "vault"), allow(unused_mut))]
        let mut items: Vec<Item> = ordered.into_iter().map(|(_, item)| item).collect();
        // The vault changes of the members that survive: audited now, in
        // the same chain entry as their rows. A rolled-back savepoint's are
        // dropped with it.
        let mut audits = Vec::new();
        {
            let mut staged = self.audits.lock();
            for (id, survives) in members {
                if let Some(mine) = staged.remove(id) {
                    if *survives {
                        audits.extend(mine.into_iter().filter(|(s, _, _)| s == store_key));
                    }
                }
            }
        }
        if items.is_empty() && audits.is_empty() {
            return Ok(());
        }
        // Refused before anything is appended.
        self.admit_items(store_key, &items)?;
        // Written before the chain entry that covers them, as `audit` does:
        // a line that cannot be written fails the commit.
        #[cfg(feature = "vault")]
        for (_, vault, line) in &audits {
            items.push(crate::vault::audit_line(store_key, *vault, line)?);
        }
        let top = members.iter().map(|(id, _)| *id).min().unwrap_or(0);
        let chain = store::chain(store_key).map_err(|e| crate::server_names::without_paths(store_key, e))?;
        let hash = chain.lock().append(top, &items)?;
        anchor::note_append(store_key, &chain, hash);
        Ok(())
    }

    fn copy_pending(&self, store_key: &str, members: &[(TxId, bool)]) -> Result<Option<Vec<u8>>, String> {
        let live = || members.iter().filter(|(_, survives)| *survives).map(|(id, _)| id);
        let mut ordered: Vec<(u64, Item)> = {
            let pending = self.pending.lock();
            live().filter_map(|id| pending.get(id)).flatten().cloned().collect()
        };
        ordered.sort_by_key(|(at, _)| *at);
        let items: Vec<Item> = ordered.into_iter().map(|(_, item)| item).collect();
        let audits: Vec<(u128, String)> = {
            let staged = self.audits.lock();
            let mine = live().filter_map(|id| staged.get(id)).flatten();
            mine.filter(|(store, _, _)| store == store_key).map(|(_, vault, line)| (*vault, line.clone())).collect()
        };
        if items.is_empty() && audits.is_empty() {
            return Ok(None);
        }
        self.admit_items(store_key, &items)?;
        let mut anchors: Vec<(u128, String)> = Vec::new();
        {
            let anchors_of = self.anchors_of.read();
            let mut seen = std::collections::HashSet::new();
            for i in items.iter().filter(|i| seen.insert(i.ledger)) {
                anchors.extend(anchors_of.get(&i.ledger).into_iter().flatten().map(|sink| (i.ledger, sink.clone())));
            }
        }
        Ok(Some(KeptPending { items, audits, anchors }.encode()))
    }

    fn put_pending_back(&self, store_key: &str, members: &[(TxId, bool)], kept: &[u8]) -> Result<(), String> {
        let ids: Vec<TxId> = members.iter().map(|(id, _)| *id).collect();
        // The id its entry has (`prepare_commit`).
        let Some(tx) = ids.iter().copied().min() else { return Ok(()) };
        if self.has_pending(&ids) {
            return Ok(());
        }
        let kept = KeptPending::decode(kept)
            .ok_or_else(|| format!("XX001: what transaction {tx} adds to the ledger chain was kept in a form this server does not read"))?;
        {
            let chain = store::chain(store_key).map_err(|e| crate::server_names::without_paths(store_key, e))?;
            let chain = chain.lock();
            // The attempt before this one chained it.
            if chain.max_txid >= tx {
                let read = chain.reread().map_err(|e| crate::server_names::without_paths(store_key, e))?;
                if read.entries.iter().any(|e| e.txid == tx) {
                    return Ok(());
                }
            }
        }
        // Known in this process already where a row was written since.
        let mut anchors: HashMap<u128, Vec<String>> = HashMap::new();
        for (ledger, sink) in kept.anchors {
            anchors.entry(ledger).or_default().push(sink);
        }
        {
            let mut known = self.anchors_of.write();
            for (ledger, sinks) in anchors {
                known.entry(ledger).or_insert(sinks);
            }
        }
        for item in &kept.items {
            clock::raise_high_water(item.row_ts);
        }
        if !kept.items.is_empty() {
            self.pending.lock().insert(tx, kept.items.into_iter().map(|item| (next_write(), item)).collect());
        }
        if !kept.audits.is_empty() {
            let audits = kept.audits.into_iter().map(|(vault, line)| (store_key.to_string(), vault, line)).collect();
            self.audits.lock().insert(tx, audits);
        }
        Ok(())
    }

    fn database_opened(&self, store_key: &str) {
        // Reading the chain raises the trusted clock past every stamp in it.
        if let Err(e) = store::reopen(store_key) {
            log::error!("ledger chain of {store_key}: {e}");
        }
        if let Ok(chain) = store::chain(store_key) {
            anchor::note_open(store_key, &chain);
        }
    }

    fn statement(&self, store_key: &str, request: LedgerRequest<'_>) -> Result<LedgerReply, String> {
        statements::run(self, store_key, request).map_err(|e| crate::server_names::without_paths(store_key, e))
    }

    fn highest_chained_tx(&self, store_key: &str) -> Option<u64> {
        // Read at open, so only what the chain held then: every id this run
        // hands out is past that bound once the core has skipped it.
        let id = store::chain(store_key).ok()?.lock().max_txid;
        (id > 0).then_some(id)
    }

    /// Where the chain, the vault keyrings and audit log and the signing key
    /// are: `RDB_LEDGER_DIR`'s directory for the store when one is set, so
    /// a backup ships them from there.
    fn sidecar_dir(&self, store_key: &str) -> std::path::PathBuf {
        store::chain_dir(store_key)
    }
}

mod statements;

/// What a transaction prepared in two phases keeps on disk of what it has
/// pending (`LedgerHooks::copy_pending`).
struct KeptPending {
    /// In the order they were written.
    items: Vec<Item>,
    /// A vault's changes: its id and the audit line.
    audits: Vec<(u128, String)>,
    /// The anchors its tables name: a ledger id and a sink.
    anchors: Vec<(u128, String)>,
}

impl KeptPending {
    /// Parts, each behind its length: the items as an entry's payload, then
    /// of either list how many it has, and an id and a text of each.
    fn encode(&self) -> Vec<u8> {
        fn put(out: &mut Vec<u8>, part: &[u8]) {
            out.extend_from_slice(&(part.len() as u64).to_le_bytes());
            out.extend_from_slice(part);
        }
        let mut out = Vec::new();
        put(&mut out, &store::encode(0, 0, 0, &self.items));
        for list in [&self.audits, &self.anchors] {
            put(&mut out, &(list.len() as u64).to_le_bytes());
            for (id, text) in list {
                put(&mut out, &id.to_le_bytes());
                put(&mut out, text.as_bytes());
            }
        }
        out
    }

    fn decode(bytes: &[u8]) -> Option<KeptPending> {
        fn take<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
            let (len, tail) = rest.split_at_checked(8)?;
            let len = usize::try_from(u64::from_le_bytes(len.try_into().ok()?)).ok()?;
            let (part, tail) = tail.split_at_checked(len)?;
            *rest = tail;
            Some(part)
        }
        fn list(rest: &mut &[u8]) -> Option<Vec<(u128, String)>> {
            let n = u64::from_le_bytes(take(rest)?.try_into().ok()?);
            let mut out = Vec::new();
            for _ in 0..n {
                let id = u128::from_le_bytes(take(rest)?.try_into().ok()?);
                out.push((id, String::from_utf8(take(rest)?.to_vec()).ok()?));
            }
            Some(out)
        }
        let mut rest = bytes;
        let (_, _, _, items) = store::decode(take(&mut rest)?)?;
        let audits = list(&mut rest)?;
        let anchors = list(&mut rest)?;
        rest.is_empty().then_some(KeptPending { items, audits, anchors })
    }
}

/// Installs the ledger guard and makes the ledger and vault directory flags
/// known. Called by the enterprise server and embedded builds before the
/// first catalogue opens, whether or not an enterprise configuration file
/// is given: a ledger table must never be opened unguarded.
pub fn install() -> Result<(), String> {
    use rasterizeddb_core::core::database::incompat::LEDGER_V1;
    // A vault directory is known only to a build that can serve vaults.
    #[cfg(feature = "vault")]
    let flags = [LEDGER_V1, rasterizeddb_core::core::database::incompat::VAULT_V1];
    #[cfg(not(feature = "vault"))]
    let flags = [LEDGER_V1];
    let guard: &'static LedgerGuard = GUARD.get_or_init(|| Box::leak(Box::new(LedgerGuard::new())));
    rasterizeddb_core::core::ledger_hooks::install(Box::new(guard), &flags)
}

/// The guard [`install`] put in place: the vault and the column cipher read
/// policies through it, so they see what an `ALTER` changed in this process.
static GUARD: std::sync::OnceLock<&'static LedgerGuard> = std::sync::OnceLock::new();

/// Forgets what the guard learned in this process (folded policies, the
/// records `ALTER LEDGER TABLE` added, statements in flight), as a new
/// process would not have it: for tests that reopen a database in the same
/// process, where the overlay otherwise stood in for the sidecar.
#[doc(hidden)]
pub fn forget_process_state() {
    if let Some(g) = GUARD.get() {
        g.overlay.write().clear();
        g.policies.write().clear();
        g.policy_pending.lock().clear();
    }
}

pub(crate) fn guard() -> Option<&'static LedgerGuard> {
    GUARD.get().copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ledger(retention_us: i64) -> TableSchema {
        let mut s = TableSchema::new("payments".into(), false);
        s.special = SpecialTable::Ledger;
        s.ledger_policy = policy::record(&LedgerPolicy::new(SpecialTable::Ledger, retention_us, 0).creation_payload());
        s
    }

    #[test]
    fn the_allowlist_admits_appends_and_refuses_changes() {
        let t = ledger(1_000_000);
        let g = LedgerGuard::new();
        for ok in [
            WriteKind::Insert,
            WriteKind::Maintenance,
            WriteKind::Move,
            WriteKind::Delete,
            WriteKind::Alter("ADD COLUMN NULL"),
            WriteKind::Drop,
        ] {
            assert!(g.admit(&t, ok).is_ok(), "{ok}");
        }
        for refused in [
            WriteKind::Update,
            WriteKind::InsertOnConflict,
            WriteKind::Truncate,
            WriteKind::Alter("DROP COLUMN"),
            WriteKind::Alter("ADD COLUMN"),
            WriteKind::Rewind,
            WriteKind::Other("anything new"),
        ] {
            assert!(g.admit(&t, refused).is_err(), "{refused}");
        }
    }

    #[test]
    fn a_customer_names_no_anchor_under_a_tenancy_policy() {
        use crate::server_names::{Asker, REFUSED, run_as};
        let g = LedgerGuard::new();
        let create = |clauses: &str| g.create_policy(SpecialTable::Ledger, clauses);
        let plain = "NO DELETE UNTIL 0 SECONDS AFTER INSERT";
        let anchored = "NO DELETE UNTIL 0 SECONDS AFTER INSERT ANCHOR TO 'dir:/tmp/planted'";
        assert!(run_as(Asker::Customer, || create(plain)).is_ok());
        assert_eq!(run_as(Asker::Customer, || create(anchored)).unwrap_err(), REFUSED);
        // The operator's is written; one a replica applies is only recorded.
        for (asker, written) in [(Asker::Operator, 1), (Asker::Unknown, 0)] {
            let record = run_as(asker, || create(anchored)).unwrap();
            let policy = policy::fold(&record, SpecialTable::Ledger).unwrap();
            assert_eq!((policy.anchors.len(), policy.vouched.len()), (1, written), "{asker:?}");
            run_as(Asker::Customer, || g.note_anchors(&policy));
            assert_eq!(g.anchors_of.read().get(&policy.id).unwrap().len(), written, "{asker:?}");
        }
        // Without a tenancy policy nothing is marked or held back.
        let policy = policy::fold(&create(anchored).unwrap(), SpecialTable::Ledger).unwrap();
        assert!(policy.vouched.is_empty());
        g.note_anchors(&policy);
        assert_eq!(g.anchors_of.read().get(&policy.id).unwrap().len(), 1);
    }

    #[cfg(feature = "vault")]
    #[test]
    fn a_customers_key_provider_is_refused_before_it_is_looked_at() {
        use crate::server_names::{Asker, REFUSED, run_as};
        let g = LedgerGuard::new();
        // One that is there, one that is not, a host: the same answer.
        for uri in ["mlkem:/etc/passwd", "mlkem:/nonexistent", "kms+http://127.0.0.1:1/v1/keys?key=k&token-file=/etc/passwd"] {
            let clauses = format!("KEY PROVIDER '{uri}'");
            assert_eq!(run_as(Asker::Customer, || g.create_policy(SpecialTable::Vault, &clauses)).unwrap_err(), REFUSED, "{uri}");
        }
    }

    #[test]
    fn a_row_inside_its_retention_or_a_hold_is_not_deleted() {
        let g = LedgerGuard::new();
        let now = clock::now_micros();
        let t = ledger(3_600_000_000);
        assert!(g.admit_row_delete(&t, now).unwrap_err().starts_with("55000"));
        assert!(g.admit_row_delete(&t, now - 7_200_000_000).is_ok());
        let mut held = t.clone();
        held.ledger_policy.extend(policy::record("v1\nhold audit set 1\n"));
        assert!(g.admit_row_delete(&held, now - 7_200_000_000).unwrap_err().contains("legal hold"));
    }

    #[test]
    fn a_table_with_no_policy_does_not_open() {
        let mut t = ledger(1);
        t.ledger_policy.clear();
        assert!(LedgerGuard::new().check_open(&t).unwrap_err().starts_with("XX001"));
    }

    #[test]
    fn committed_rows_chain_and_aborted_ones_do_not() {
        let g = LedgerGuard::new();
        let t = ledger(1);
        g.on_insert(&t, 10, 100, &[(0, b"a")]);
        g.on_insert(&t, 11, 101, &[(0, b"b")]);
        assert!(g.has_pending(&[10]));
        g.discard(11);
        g.prepare_commit("memory:unit", &[(10, true)]).unwrap();
        let chain = store::chain("memory:unit").unwrap();
        let read = chain.lock().reread().unwrap();
        assert_eq!(read.entries.len(), 1);
        assert_eq!(read.entries[0].items.len(), 1);
        assert!(!g.has_pending(&[10, 11]));
    }

    /// A transaction prepared in two phases is chained as it commits, once,
    /// also by a process that did not write its rows; rolled back it leaves
    /// nothing, and its table is dropped as an empty one is.
    #[test]
    fn a_prepared_transaction_is_chained_by_its_commit_alone() {
        // The first is never written: its anchor is nowhere.
        let (anchored, store) = ("memory:unit-prepared-anchored", "memory:unit-prepared");
        let at = clock::now_micros();
        let t = ledger(3_600_000_000);
        let id = LedgerGuard::new().policy(&t).unwrap().id;
        let members = [(20, true), (21, true), (22, false)];
        let g = LedgerGuard::new();
        g.anchors_of.write().insert(id, vec!["memory-sink".to_string()]);
        for (tx, ts) in [(21, at), (20, at + 1), (22, at + 2), (21, at + 3)] {
            g.on_insert(&t, tx, ts, &[(0, b"a")]);
        }
        g.audits.lock().insert(21, vec![(anchored.to_string(), 5, "SET a".to_string()), ("other".to_string(), 5, "SET b".to_string())]);
        let kept = KeptPending::decode(&copied(&g, anchored, &members)).unwrap();
        let order = [at, at + 1, at + 3];
        assert_eq!(kept.items.iter().map(|i| i.row_ts).collect::<Vec<_>>(), order);
        assert_eq!(kept.audits, [(5, "SET a".to_string())]);
        assert_eq!(kept.anchors, [(id, "memory-sink".to_string())]);
        assert!(KeptPending::decode(&kept.encode()[1..]).is_none());
        assert!(g.has_pending(&[20]) && g.has_pending(&[21]), "a copy");
        // The ledger rows alone from here on.
        g.anchors_of.write().clear();
        g.audits.lock().clear();
        let kept = copied(&g, store, &members);

        // Rolled back.
        for (tx, _) in members {
            g.discard(tx);
        }
        assert_eq!(g.copy_pending(store, &members), Ok(None));
        assert_eq!(store::last_insert(id), None);
        assert!(g.admit(&t, WriteKind::Drop).is_ok());

        // Committed by the next process, and again after an answer was lost.
        let next = LedgerGuard::new();
        for _ in 0..2 {
            next.put_pending_back(store, &members, &kept).unwrap();
            next.put_pending_back(store, &members, &kept).unwrap();
            if next.has_pending(&[20]) {
                next.prepare_commit(store, &members).unwrap();
            }
            let read = store::chain(store).unwrap().lock().reread().unwrap();
            assert_eq!((read.entries.len(), read.entries[0].txid), (1, 20));
            assert_eq!(read.entries[0].items.iter().map(|i| i.row_ts).collect::<Vec<_>>(), order);
        }
        assert!(next.admit(&t, WriteKind::Drop).unwrap_err().starts_with("55000"));
    }

    fn copied(g: &LedgerGuard, store: &str, members: &[(TxId, bool)]) -> Vec<u8> {
        g.copy_pending(store, members).unwrap().unwrap()
    }

    /// A receipt is of a committed row.
    #[test]
    fn a_receipt_passes_over_what_did_not_commit() {
        let g = LedgerGuard::new();
        let t = ledger(1);
        let store = "memory:unit-receipt";
        for (tx, ts) in [(10, 100), (11, 101)] {
            g.on_insert(&t, tx, ts, &[(0, b"a")]);
            g.prepare_commit(store, &[(tx, true)]).unwrap();
        }
        let receipt = |ts: i64, aborted: &(dyn Fn(TxId) -> Result<bool, String> + Sync)| {
            let request = LedgerRequest {
                sql: &format!("SHOW LEDGER RECEIPT payments {ts}"),
                tables: vec![(&t, Vec::new())],
                versions: Vec::new(),
                role: "auditor",
                superuser: true,
                tx: 0,
                aborted: Some(aborted),
            };
            g.statement(store, request).map(|reply| reply.lines)
        };
        let ends = |tx| if tx == 11 { Ok(true) } else { Ok(false) };
        assert_eq!(receipt(100, &ends).unwrap()[0], "receipt rdb-v1");
        assert!(receipt(101, &ends).unwrap_err().starts_with("42704"));
        assert_eq!(receipt(101, &|_| Ok(false)).unwrap()[0], "receipt rdb-v1");
        let unread = |_| Err("no file has it".to_string());
        assert!(receipt(101, &unread).unwrap_err().starts_with("58030"));
    }

    /// An entry whose transaction aborted has no rows to look for; one whose
    /// end cannot be read is neither good nor bad, and what is wrong with the
    /// other rows is still found.
    #[test]
    fn verify_passes_over_what_aborted_and_says_what_it_cannot_tell() {
        let g = LedgerGuard::new();
        let t = ledger(1);
        let store = "memory:unit-verify";
        for (tx, ts, cell) in [(10, 100, b"a"), (11, 101, b"b"), (12, 102, b"c")] {
            g.on_insert(&t, tx, ts, &[(0, cell)]);
            g.prepare_commit(store, &[(tx, true)]).unwrap();
        }
        let row = |ts: i64, cell: &[u8]| (ts, vec![(0u32, cell.to_vec())]);
        let verify = |rows: &[(i64, Vec<(u32, Vec<u8>)>)], aborted: &(dyn Fn(TxId) -> Result<bool, String> + Sync)| {
            let request = LedgerRequest {
                sql: "VERIFY LEDGER payments",
                tables: vec![(&t, rows.to_vec())],
                versions: Vec::new(),
                role: "auditor",
                superuser: true,
                tx: 0,
                aborted: Some(aborted),
            };
            let lines = g.statement(store, request).unwrap().lines;
            lines.into_iter().filter(|l| l.contains("payments") || l.starts_with(' ')).collect::<Vec<_>>()
        };
        // 11's rows never committed.
        let rows = [row(100, b"a"), row(102, b"c")];
        assert_eq!(verify(&rows, &|tx| Ok(tx == 11)), ["OK        payments: 2 row(s) match the chain"]);
        let lines = verify(&rows, &|_| Ok(false));
        assert!(lines[0].starts_with("TAMPERED  payments: 1 problem(s)") && lines[1].contains("101 is missing"), "{lines:?}");
        // How 11 ended cannot be read, whether its row is there or not.
        let unread = |tx| if tx == 11 { Err("no file has it".to_string()) } else { Ok(false) };
        for with_it in [false, true] {
            let mut rows = rows.to_vec();
            if with_it {
                rows.push(row(101, b"b"));
            }
            let lines = verify(&rows, &unread);
            assert!(lines[0].starts_with("UNKNOWN   payments: 1 row(s)") && lines[0].contains("transaction 11"), "{lines:?}");
            assert_eq!(lines[1..], ["OK        payments: 2 row(s) match the chain"]);
        }
        let lines = verify(&[row(100, b"x"), row(102, b"c")], &unread);
        assert!(lines[1].starts_with("TAMPERED") && lines[2].contains("100 differs"), "{lines:?}");
    }
}
