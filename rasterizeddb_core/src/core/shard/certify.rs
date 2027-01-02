//! Certification for multi-primary replication over Raft
//! (docs/certified-replication.md).
//!
//! Every node proposes its transactions' row images to one Raft log. Every
//! node certifies each entry in log order against the same window of earlier
//! entries, so every node reaches the same verdict: an entry that overlaps
//! one placed after its snapshot fails (`40001` on its origin, skipped
//! everywhere else); any other entry passes and is applied.
//!
//! Pure and deterministic: the verdict depends on the log alone, never on a
//! clock or on what this node holds.

use std::collections::{HashMap, VecDeque};

use super::capture::{Image, Op};

/// How many entries back the window reaches. An entry whose snapshot is
/// older than this cannot be certified, and fails.
pub const WINDOW: u64 = 100_000;

/// What a key stands for, which decides what it conflicts with
/// ([`conflicts_with`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Kind {
    /// A row's identity or one of its unique values: two writers of the same
    /// row, or of the same unique value, conflict.
    Excl = 0,
    /// A dependency on something staying as it is: a parent table a child
    /// row references, the schema a row was written under.
    Ref = 1,
    /// Rows going away (a delete, or an update of a key) from a table that
    /// rows elsewhere may reference.
    Guard = 2,
    /// A schema change.
    Ddl = 3,
}

impl Kind {
    fn from_u8(b: u8) -> Option<Kind> {
        Some(match b {
            0 => Kind::Excl,
            1 => Kind::Ref,
            2 => Kind::Guard,
            3 => Kind::Ddl,
            _ => return None,
        })
    }
}

/// Which kinds placed after an entry's snapshot make a key of `kind` fail:
/// - a row against a row (`Excl`);
/// - a dependency against a removal or a schema change (`Ref`);
/// - a removal against a dependency (`Guard`);
/// - a schema change against a schema change (`Ddl`). A schema change does
///   not fail for row writes before it: it applies after them everywhere.
pub fn conflicts_with(kind: Kind) -> &'static [Kind] {
    match kind {
        Kind::Excl => &[Kind::Excl],
        Kind::Ref => &[Kind::Guard, Kind::Ddl],
        Kind::Guard => &[Kind::Ref],
        Kind::Ddl => &[Kind::Ddl],
    }
}

/// One key of a write set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key {
    pub kind: Kind,
    pub hash: u64,
}

/// What an entry carries for certification.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Cert {
    /// The index this node had applied when the transaction captured its
    /// first op: what its writes were based on.
    pub snapshot: u64,
    /// Sorted, without duplicates.
    pub keys: Vec<Key>,
}

impl Cert {
    pub fn encode(&self, b: &mut Vec<u8>) {
        b.extend_from_slice(&self.snapshot.to_le_bytes());
        b.extend_from_slice(&(self.keys.len() as u32).to_le_bytes());
        for k in &self.keys {
            b.push(k.kind as u8);
            b.extend_from_slice(&k.hash.to_le_bytes());
        }
    }

    pub fn decode(b: &[u8], at: &mut usize) -> Result<Cert, String> {
        fn take<'a>(b: &'a [u8], at: &mut usize, n: usize) -> Result<&'a [u8], String> {
            let end = at.checked_add(n).filter(|&e| e <= b.len()).ok_or("a truncated certification")?;
            let s = &b[*at..end];
            *at = end;
            Ok(s)
        }
        let snapshot = u64::from_le_bytes(take(b, at, 8)?.try_into().unwrap());
        let n = u32::from_le_bytes(take(b, at, 4)?.try_into().unwrap()) as usize;
        let mut keys = Vec::with_capacity(n.min(1 << 16));
        for _ in 0..n {
            let kind = Kind::from_u8(take(b, at, 1)?[0]).ok_or("a certification key of an unknown kind")?;
            let hash = u64::from_le_bytes(take(b, at, 8)?.try_into().unwrap());
            keys.push(Key { kind, hash });
        }
        Ok(Cert { snapshot, keys })
    }
}

/// The verdict on one entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    Pass,
    /// It overlaps entry `with`, placed after its snapshot; or its snapshot
    /// is older than the window (`with` 0).
    Fail { with: u64 },
}

/// The window, as every node keeps it.
#[derive(Default)]
pub struct Certifier {
    /// The newest passed index that held each key, by kind.
    last: HashMap<Key, u64>,
    /// Passed entries in order, with their keys, for pruning.
    order: VecDeque<(u64, Vec<Key>)>,
    /// The highest index certified.
    pub through: u64,
}

impl Certifier {
    pub fn new() -> Certifier {
        Certifier::default()
    }

    /// Certifies entry `index` (log order; one at a time, never twice) and,
    /// when it passes, adds its keys to the window.
    pub fn certify(&mut self, index: u64, cert: &Cert) -> Verdict {
        debug_assert!(index > self.through, "certified out of order: {index} after {}", self.through);
        self.through = index;
        self.prune(index);
        let verdict = self.verdict(index, cert);
        if verdict == Verdict::Pass && !cert.keys.is_empty() {
            for k in &cert.keys {
                self.last.insert(*k, index);
            }
            self.order.push_back((index, cert.keys.clone()));
        }
        verdict
    }

    fn verdict(&self, index: u64, cert: &Cert) -> Verdict {
        if cert.snapshot >= index {
            // A snapshot cannot include its own entry; a forged or broken
            // one is refused rather than trusted.
            return Verdict::Fail { with: 0 };
        }
        if index - cert.snapshot > WINDOW {
            return Verdict::Fail { with: 0 };
        }
        for k in &cert.keys {
            for other in conflicts_with(k.kind) {
                if let Some(&at) = self.last.get(&Key { kind: *other, hash: k.hash })
                    && at > cert.snapshot
                {
                    return Verdict::Fail { with: at };
                }
            }
        }
        Verdict::Pass
    }

    /// Forgets entries the window no longer reaches.
    fn prune(&mut self, index: u64) {
        let floor = index.saturating_sub(WINDOW);
        while let Some((at, _)) = self.order.front() {
            if *at > floor {
                break;
            }
            let (at, keys) = self.order.pop_front().unwrap();
            for k in keys {
                if self.last.get(&k) == Some(&at) {
                    self.last.remove(&k);
                }
            }
        }
    }

    /// Keys held in the window (for metrics).
    pub fn keys_held(&self) -> usize {
        self.last.len()
    }

    /// The window as a snapshot carries it: every passed entry it holds,
    /// in order, with its keys (the per-key index is rebuilt from them).
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&self.through.to_le_bytes());
        b.extend_from_slice(&(self.order.len() as u64).to_le_bytes());
        for (at, keys) in &self.order {
            b.extend_from_slice(&at.to_le_bytes());
            Cert { snapshot: 0, keys: keys.clone() }.encode(&mut b);
        }
        b
    }

    pub fn decode(b: &[u8]) -> Result<Certifier, String> {
        let mut at = 0usize;
        let u64_at = |at: &mut usize| -> Result<u64, String> {
            let s = b.get(*at..*at + 8).ok_or("a truncated certification window")?;
            *at += 8;
            Ok(u64::from_le_bytes(s.try_into().unwrap()))
        };
        let through = u64_at(&mut at)?;
        let n = u64_at(&mut at)?;
        let mut c = Certifier { through, ..Certifier::default() };
        for _ in 0..n {
            let index = u64_at(&mut at)?;
            let keys = Cert::decode(b, &mut at)?.keys;
            for k in &keys {
                c.last.insert(*k, index);
            }
            c.order.push_back((index, keys));
        }
        if at != b.len() {
            return Err("trailing bytes after a certification window".into());
        }
        Ok(c)
    }
}

// ------------------------------------------------------------- write sets

/// FNV-1a over framed parts: stable across nodes, builds and runs.
fn hash(parts: &[&[u8]]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for p in parts {
        for b in (p.len() as u64).to_le_bytes().iter().chain(p.iter()) {
            h ^= *b as u64;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    h
}

/// What the write set needs of a table's schema.
#[derive(Default)]
pub struct TableKeys {
    /// Each unique constraint (the identifying key first): its label and its
    /// columns' write orders, in declared order.
    pub uniques: Vec<(String, Vec<u64>)>,
    /// The parent tables its foreign keys reference.
    pub parents: Vec<String>,
    /// The columns of `uniques`.
    pub columns: Vec<KeyColumn>,
    /// The labels of those among `uniques` in which a NULL equals a NULL.
    pub nulls_equal: Vec<String>,
    /// Whether the first of `uniques` is what a row is named by on another
    /// node.
    pub identified: bool,
}

/// A column of a unique constraint: how its values are compared, and the
/// write order of the flag that says one is NULL.
pub struct KeyColumn {
    pub field: crate::core::row::schema::SchemaField,
    pub null: Option<u64>,
}

impl TableKeys {
    /// From a schema; `Err` when the table has no key a row can be named by
    /// on another node. (A column-only table's rows are named by what they
    /// hold.)
    pub fn of(schema: &crate::core::row::schema::TableSchema) -> Result<TableKeys, String> {
        let id = crate::core::row::identifying_key::identifying_key(schema);
        if id.is_none() && !schema.special.is_column_only() {
            return Err(format!(
                "0A000: table \"{}\" has no primary key or unique column, so its rows cannot be named on \
                 another node; certified replication writes only tables with one",
                schema.name
            ));
        }
        let order_of = |name: &str| schema.fields.iter().find(|f| !f.is_deleted && f.name == name).map(|f| f.write_order);
        let mut uniques: Vec<(String, Vec<u64>)> = Vec::new();
        let mut nulls_equal: Vec<String> = Vec::new();
        if let Some(id) = &id {
            uniques.push((
                id.fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>().join(","),
                id.fields.iter().map(|f| f.write_order).collect::<Vec<_>>(),
            ));
        }
        // (A constraint of one column is noted on the column.)
        for f in schema.fields.iter().filter(|f| f.is_unique && !f.is_deleted) {
            if !uniques.iter().any(|(l, _)| *l == f.name) {
                uniques.push((f.name.clone(), vec![f.write_order]));
            }
        }
        for u in schema.unique_keys.iter().filter(|u| !u.is_deleted) {
            // Two rows one node would compare meet on the values of the `=`
            // columns, on the constraint itself where it has none.
            if let Some(exclusion) = &u.exclusion {
                if let Some(orders) = exclusion.equal_columns(&u.columns).map(|c| order_of(c)).collect::<Option<Vec<_>>>() {
                    uniques.push((format!("{},excluding", u.name), orders));
                }
                continue;
            }
            let Some(orders) = u.columns.iter().map(|c| order_of(c)).collect::<Option<Vec<_>>>() else { continue };
            // (Beside a plain one of the same columns, which skips NULLs.)
            let label = u.columns.join(",") + if u.nulls_equal { ",nulls" } else { "" };
            if u.nulls_equal {
                nulls_equal.push(label.clone());
            }
            if !uniques.iter().any(|(l, _)| *l == label) {
                uniques.push((label, orders));
            }
        }
        let mut parents: Vec<String> = schema.foreign_keys.iter().map(|f| f.parent_table.clone()).collect();
        parents.sort();
        parents.dedup();
        let mut columns: Vec<KeyColumn> = Vec::new();
        for wo in uniques.iter().flat_map(|(_, orders)| orders) {
            if columns.iter().any(|c| c.field.write_order == *wo) {
                continue;
            }
            if let Some(field) = schema.fields.iter().find(|f| f.write_order == *wo) {
                let null = crate::core::rql::nullable::flag_field(&field.name, &schema.fields).map(|f| f.write_order);
                columns.push(KeyColumn { field: field.clone(), null });
            }
        }
        Ok(TableKeys { uniques, parents, columns, nulls_equal, identified: id.is_some() })
    }

    /// Whether `img` holds a NULL in the key its table's rows are named by, so
    /// that nothing among its keys says it is this one that went.
    fn is_nameless(&self, img: &Image) -> bool {
        let Some((_, orders)) = self.uniques.first().filter(|_| self.identified) else { return false };
        orders.iter().any(|wo| {
            let column = self.columns.iter().find(|c| c.field.write_order == *wo);
            cell(img, *wo).is_none_or(|bytes| is_null(column, img, bytes))
        })
    }
}

/// What a unique check compares `value` by (`OwnKeys::key`, without the
/// length before it).
fn compared_by(field: &crate::core::row::schema::SchemaField, value: &[u8]) -> Vec<u8> {
    crate::core::row::table::OwnKeys::key(std::iter::once((field, value))).split_off(4)
}

fn cell<'a>(img: &'a Image, wo: u64) -> Option<&'a [u8]> {
    img.iter().find(|(o, _, _)| *o as u64 == wo).map(|(_, _, b)| b.as_slice())
}

/// Whether the value `img` has in the column `wo` is NULL, as the check of a
/// written key decides it (`Table::written_value_is_null`): `''` is a value.
fn is_null(column: Option<&KeyColumn>, img: &Image, value: &[u8]) -> bool {
    match column {
        Some(KeyColumn { null: None, .. }) => false,
        Some(KeyColumn { null: Some(flag), .. }) => {
            cell(img, *flag).map_or(value.is_empty(), crate::core::rql::nullable::flag_is_set)
        }
        None => value.is_empty(),
    }
}

/// The `Excl` keys of one image: its identity and its unique values. A
/// constraint with a NULL is skipped, as NULLs do not collide, but for one
/// whose NULLs are equal: which of its columns hold one is then named too.
///
/// A value is named by its bytes and, where that is not the same, by what it
/// is compared by: 1.5 and 1.50 are one key.
fn row_keys(database: &str, table: &str, keys: &TableKeys, img: &Image, out: &mut Vec<Key>) {
    for (label, orders) in &keys.uniques {
        let mut compared: Vec<Vec<u8>> = Vec::with_capacity(orders.len());
        let mut nulls: Vec<u8> = Vec::new();
        let mut parts: Vec<&[u8]> = vec![database.as_bytes(), table.as_bytes(), label.as_bytes()];
        let mut null = false;
        let equal = keys.nulls_equal.contains(label);
        for wo in orders {
            let column = keys.columns.iter().find(|c| c.field.write_order == *wo);
            if equal {
                let is = cell(img, *wo).is_none_or(|b| is_null(column, img, b));
                nulls.push(u8::from(is));
                if is {
                    parts.push(&[]);
                    compared.push(Vec::new());
                    continue;
                }
            }
            match cell(img, *wo) {
                Some(b) if !is_null(column, img, b) => {
                    parts.push(b);
                    if let Some(c) = column {
                        compared.push(compared_by(&c.field, b));
                    }
                }
                _ => {
                    null = true;
                    break;
                }
            }
        }
        if null {
            continue;
        }
        // (Before the values, so that these keep their places.)
        if equal {
            parts[2] = &nulls;
            parts.insert(2, label.as_bytes());
        }
        let first = if equal { 4 } else { 3 };
        out.push(Key { kind: Kind::Excl, hash: hash(&parts) });
        if compared.len() == orders.len() && compared.iter().zip(&parts[first..]).any(|(c, b)| c != b) {
            parts.truncate(first);
            parts.extend(compared.iter().map(Vec::as_slice));
            out.push(Key { kind: Kind::Excl, hash: hash(&parts) });
        }
    }
}

fn table_key(kind: Kind, database: &str, table: &str) -> Key {
    Key { kind, hash: hash(&[database.as_bytes(), table.as_bytes(), b"#rows-gone"]) }
}

pub(super) fn database_key(kind: Kind, database: &str) -> Key {
    Key { kind, hash: hash(&[database.as_bytes(), b"#schema"]) }
}

/// The layout of `table` (its name folded, as a lock's): `Ref` for a
/// transaction that wrote rows into it, `Guard` for one that changed it. A
/// schema change passes over rows written before it, but not over rows its
/// own node could not write beside it: those of the tables it holds alone.
/// Every other node has them in the old layout and changes that; the node
/// the change ran on would have to put them into the new one.
pub fn layout_key(kind: Kind, database: &str, table: &str) -> Key {
    Key { kind, hash: hash(&[database.as_bytes(), crate::core::mvcc::fold_lock_name(table).as_bytes(), b"#layout"]) }
}

/// The most rows of one table a transaction names in its write set one by
/// one. Past them it clashes with every other that took a row from it.
const NAMED_APART: usize = 4096;

/// The rows of a column-only table that went: each by what it held, so two
/// transactions that took different rows pass, and two that took one of the
/// same do not (nor two that took one each of several equal rows: which one
/// went is not known).
fn gone_keys(database: &str, table: &str, rows: &[super::capture::RowDigest], out: &mut Vec<Key>) {
    let of = |kind, what: &[u8]| Key { kind, hash: hash(&[database.as_bytes(), table.as_bytes(), what]) };
    if rows.len() > NAMED_APART {
        out.push(of(Kind::Excl, b"#many-gone"));
        out.push(of(Kind::Guard, b"#some-gone"));
    } else {
        out.push(of(Kind::Ref, b"#some-gone"));
        out.extend(rows.iter().map(|digest| {
            Key { kind: Kind::Excl, hash: hash(&[database.as_bytes(), table.as_bytes(), b"#gone", digest]) }
        }));
    }
}

/// Whether a transaction with the write set `theirs`, whose snapshot is older
/// than an entry that passed with the keys `entry`, fails because of it: what
/// [`Certifier::certify`] will say of it, so that a node gives up nothing
/// that every other node will apply.
pub fn fails_after(theirs: &[Key], entry: &[Key]) -> bool {
    theirs.iter().any(|k| entry.iter().any(|f| f.hash == k.hash && conflicts_with(k.kind).contains(&f.kind)))
}

/// The write set of `ops`, a transaction of `database`. `keys_of` gives each
/// table's [`TableKeys`] (an `Err` refuses the whole transaction).
pub fn write_set(
    database: &str,
    ops: &[Op],
    mut keys_of: impl FnMut(&str) -> Result<TableKeys, String>,
) -> Result<Vec<Key>, String> {
    let mut out = Vec::new();
    let mut cache: HashMap<String, TableKeys> = HashMap::new();
    let mut rows = false;
    for op in ops {
        let (table, old, new) = match op {
            Op::Insert { table, row } => (table, None, Some(row)),
            Op::Delete { table, old } => (table, Some(old), None),
            Op::Update { table, old, new } => (table, Some(old), Some(new)),
            Op::Ddl { .. } => {
                out.push(database_key(Kind::Ddl, database));
                continue;
            }
            Op::DeleteRows { table, rows: gone, .. } => {
                rows = true;
                gone_keys(database, table, gone, &mut out);
                out.push(table_key(Kind::Guard, database, table));
                out.push(layout_key(Kind::Ref, database, table));
                continue;
            }
        };
        rows = true;
        if !cache.contains_key(table) {
            cache.insert(table.clone(), keys_of(table)?);
            out.push(layout_key(Kind::Ref, database, table));
        }
        let tk = &cache[table];
        if let Some(img) = old {
            if tk.is_nameless(img) {
                // As a column-only table's are: by what it holds.
                let mut parts = vec![database.as_bytes(), table.as_bytes(), &b"#row"[..]];
                parts.extend(img.iter().map(|(_, _, bytes)| bytes.as_slice()));
                out.push(Key { kind: Kind::Excl, hash: hash(&parts) });
            }
            row_keys(database, table, tk, img, &mut out);
        }
        if let Some(img) = new {
            row_keys(database, table, tk, img, &mut out);
            // A child row depends on its parents' rows staying.
            for p in &tk.parents {
                out.push(table_key(Kind::Ref, database, p));
            }
        }
        // Rows leaving: a delete, or an update that changes a key.
        let leaving = match (old, new) {
            (Some(_), None) => true,
            (Some(o), Some(n)) => tk.uniques.iter().any(|(_, orders)| orders.iter().any(|wo| cell(o, *wo) != cell(n, *wo))),
            _ => false,
        };
        if leaving {
            out.push(table_key(Kind::Guard, database, table));
        }
    }
    // Every row was written under the schema as it was.
    if rows {
        out.push(database_key(Kind::Ref, database));
    }
    out.sort();
    out.dedup();
    Ok(out)
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_window_round_trips_with_the_same_verdicts() {
        let mut c = Certifier::new();
        let k = |h| Key { kind: Kind::Excl, hash: h };
        assert_eq!(c.certify(1, &Cert { snapshot: 0, keys: vec![k(1), k(2)] }), Verdict::Pass);
        assert_eq!(c.certify(2, &Cert { snapshot: 1, keys: vec![k(3)] }), Verdict::Pass);
        let mut d = Certifier::decode(&c.encode()).unwrap();
        assert_eq!(d.through, 2);
        for (i, keys, snap) in [(3, vec![k(1)], 0), (4, vec![k(3)], 2), (5, vec![k(9)], 0)] {
            let cert = Cert { snapshot: snap, keys };
            assert_eq!(c.certify(i, &cert), d.certify(i, &cert), "entry {i}");
        }
        assert!(Certifier::decode(&[1, 2, 3]).is_err());
    }

    use super::*;

    fn keys(kind: Kind, hs: &[u64]) -> Vec<Key> {
        hs.iter().map(|h| Key { kind, hash: *h }).collect()
    }

    #[test]
    fn an_overlap_after_the_snapshot_fails_and_one_before_it_passes() {
        let mut c = Certifier::new();
        assert_eq!(c.certify(1, &Cert { snapshot: 0, keys: keys(Kind::Excl, &[7]) }), Verdict::Pass);
        // Concurrent with 1 (snapshot 0): the same row.
        assert_eq!(c.certify(2, &Cert { snapshot: 0, keys: keys(Kind::Excl, &[7]) }), Verdict::Fail { with: 1 });
        // Saw 1 (snapshot 1): passes.
        assert_eq!(c.certify(3, &Cert { snapshot: 1, keys: keys(Kind::Excl, &[7]) }), Verdict::Pass);
        // Another row: passes.
        assert_eq!(c.certify(4, &Cert { snapshot: 0, keys: keys(Kind::Excl, &[8]) }), Verdict::Pass);
        // A failed entry leaves nothing behind: 2 never held 7.
        assert_eq!(c.certify(5, &Cert { snapshot: 3, keys: keys(Kind::Excl, &[7]) }), Verdict::Pass);
    }

    #[test]
    fn kinds_conflict_as_the_table_says() {
        let mut c = Certifier::new();
        // A child insert (Ref on the parent table) and a concurrent parent
        // delete (Guard): whichever is later fails.
        assert_eq!(c.certify(1, &Cert { snapshot: 0, keys: keys(Kind::Ref, &[1]) }), Verdict::Pass);
        assert_eq!(c.certify(2, &Cert { snapshot: 0, keys: keys(Kind::Guard, &[1]) }), Verdict::Fail { with: 1 });
        // Two dependencies never conflict, nor two removals.
        assert_eq!(c.certify(3, &Cert { snapshot: 0, keys: keys(Kind::Ref, &[1]) }), Verdict::Pass);
        assert_eq!(c.certify(4, &Cert { snapshot: 0, keys: keys(Kind::Guard, &[2]) }), Verdict::Pass);
        assert_eq!(c.certify(5, &Cert { snapshot: 0, keys: keys(Kind::Guard, &[2]) }), Verdict::Pass);
        // A schema change passes over concurrent rows; rows after it fail.
        assert_eq!(c.certify(6, &Cert { snapshot: 0, keys: keys(Kind::Ref, &[9]) }), Verdict::Pass);
        assert_eq!(c.certify(7, &Cert { snapshot: 0, keys: keys(Kind::Ddl, &[9]) }), Verdict::Pass);
        assert_eq!(c.certify(8, &Cert { snapshot: 6, keys: keys(Kind::Ref, &[9]) }), Verdict::Fail { with: 7 });
        assert_eq!(c.certify(9, &Cert { snapshot: 6, keys: keys(Kind::Ddl, &[9]) }), Verdict::Fail { with: 7 });
        assert_eq!(c.certify(10, &Cert { snapshot: 7, keys: keys(Kind::Ref, &[9]) }), Verdict::Pass);
    }

    #[test]
    fn the_window_bounds_memory_and_an_ancient_snapshot_fails() {
        let mut c = Certifier::new();
        for i in 1..=WINDOW + 10 {
            assert_eq!(c.certify(i, &Cert { snapshot: i - 1, keys: keys(Kind::Excl, &[i]) }), Verdict::Pass);
        }
        assert!(c.keys_held() <= WINDOW as usize, "{}", c.keys_held());
        let i = WINDOW + 11;
        assert_eq!(c.certify(i, &Cert { snapshot: 5, keys: keys(Kind::Excl, &[123_456_789]) }), Verdict::Fail { with: 0 });
        assert_eq!(c.certify(i + 1, &Cert { snapshot: i + 1, keys: vec![] }), Verdict::Fail { with: 0 }, "a snapshot at or past its own entry");
    }

    #[test]
    fn two_nodes_reach_the_same_verdicts() {
        // Every node certifies the same log: the verdicts are a function of
        // it, so two certifiers fed the same entries agree entry by entry.
        let log: Vec<Cert> = (0..2000u64)
            .map(|i| Cert { snapshot: i.saturating_sub(i % 7), keys: keys(if i % 5 == 0 { Kind::Guard } else { Kind::Excl }, &[i % 13, i % 3]) })
            .collect();
        let (mut a, mut b) = (Certifier::new(), Certifier::new());
        for (n, cert) in log.iter().enumerate() {
            let i = n as u64 + 1;
            let mut cert = cert.clone();
            cert.snapshot = cert.snapshot.min(i - 1);
            assert_eq!(a.certify(i, &cert), b.certify(i, &cert));
        }
    }

    #[test]
    fn a_cert_round_trips() {
        let c = Cert { snapshot: 42, keys: vec![Key { kind: Kind::Guard, hash: 9 }, Key { kind: Kind::Ddl, hash: u64::MAX }] };
        let mut b = Vec::new();
        c.encode(&mut b);
        let mut at = 0;
        assert_eq!(Cert::decode(&b, &mut at).unwrap(), c);
        assert_eq!(at, b.len());
    }

    #[test]
    fn a_write_set_names_rows_uniques_parents_and_removals() {
        let tk = || TableKeys { uniques: vec![("id".into(), vec![0]), ("email".into(), vec![1])], parents: vec!["parent".into()], ..TableKeys::default() };
        let row = |id: u8, email: &[u8]| -> Image { vec![(0, 1, vec![id]), (1, 2, email.to_vec())] };
        let ins = write_set("d", &[Op::Insert { table: "t".into(), row: row(1, b"a@x") }], |_| Ok(tk())).unwrap();
        // id, email (Excl), the parent (Ref), the table's layout (Ref), the
        // schema (Ref).
        assert_eq!(ins.iter().filter(|k| k.kind == Kind::Excl).count(), 2);
        assert_eq!(ins.iter().filter(|k| k.kind == Kind::Ref).count(), 3);
        assert!(!ins.iter().any(|k| k.kind == Kind::Guard));
        // The same email in another row collides on the email key.
        let other = write_set("d", &[Op::Insert { table: "t".into(), row: row(2, b"a@x") }], |_| Ok(tk())).unwrap();
        assert!(ins.iter().filter(|k| k.kind == Kind::Excl).any(|k| other.contains(k)));
        // An email that is not there is no key.
        let null = write_set("d", &[Op::Insert { table: "t".into(), row: row(3, b"") }], |_| Ok(tk())).unwrap();
        assert_eq!(null.iter().filter(|k| k.kind == Kind::Excl).count(), 1);
        // A delete guards the table; an update of a non-key column does not.
        let del = write_set("d", &[Op::Delete { table: "t".into(), old: row(1, b"a@x") }], |_| Ok(tk())).unwrap();
        assert!(del.iter().any(|k| k.kind == Kind::Guard));
        let mut new = row(1, b"a@x");
        new.push((2, 3, vec![9]));
        let upd = write_set("d", &[Op::Update { table: "t".into(), old: row(1, b"a@x"), new }], |_| Ok(tk())).unwrap();
        assert!(!upd.iter().any(|k| k.kind == Kind::Guard));
        let key_change = write_set("d", &[Op::Update { table: "t".into(), old: row(1, b"a@x"), new: row(1, b"b@x") }], |_| Ok(tk())).unwrap();
        assert!(key_change.iter().any(|k| k.kind == Kind::Guard));
        // A table with no key refuses.
        assert!(write_set("d", &[Op::Insert { table: "t".into(), row: row(1, b"a") }], |_| Err("0A000: no key".into())).is_err());
        // Rows of a column-only table: two transactions that took the same
        // row clash, two that took different ones do not, and one that took
        // many clashes with every other.
        let gone = |rows: Vec<[u8; 16]>| {
            write_set("d", &[Op::DeleteRows { table: "t".into(), rows, bounds: vec![] }], |_| Err("not asked".into())).unwrap()
        };
        let many: Vec<[u8; 16]> = (0..=NAMED_APART as u128).map(|n| n.to_le_bytes()).collect();
        let (one, same, other, many) = (gone(vec![[1; 16]]), gone(vec![[1; 16], [2; 16]]), gone(vec![[3; 16]]), gone(many));
        assert!(fails_after(&one, &same) && fails_after(&same, &one));
        assert!(!fails_after(&one, &other) && !fails_after(&other, &one));
        assert!(fails_after(&one, &many) && fails_after(&many, &one) && fails_after(&many, &many));
        assert!(!fails_after(&one, &ins) && !fails_after(&ins, &many), "a row written beside them");
        // DDL holds the schema.
        let ddl = write_set("d", &[Op::Ddl { sql: "CREATE TABLE z (id INT)".into() }], |_| Ok(tk())).unwrap();
        assert_eq!(ddl, vec![database_key(Kind::Ddl, "d")]);
    }

    /// Breaks when a constraint noted on its column is not among a write
    /// set's keys, when `''` is taken for a NULL or a NULL for a value, or
    /// when two spellings of one key do not clash.
    #[test]
    fn a_key_is_named_as_it_is_checked() {
        use crate::core::db_type::DbType;
        use crate::core::row::schema::{SchemaField, SpecialTable, TableSchema};
        let field = |name: &str, ty: DbType, size: u32, at: u64, unique: bool| SchemaField::new(name.to_string(), ty, size, 0, at, unique);
        for special in [SpecialTable::None, SpecialTable::ColumnOnly] {
            let mut schema = TableSchema::new("t".to_string(), false);
            schema.special = special;
            let mut gone = field("mail", DbType::STRING, 0, 9, false);
            gone.is_deleted = true;
            schema.fields.push(gone);
            schema.fields.push(field("id", DbType::I32, 4, 0, true));
            schema.fields.push(field("mail", DbType::STRING, 0, 1, true));
            schema.fields.push(field("__null_mail", DbType::BOOL, 1, 2, false));
            schema.fields.push(field("rate", DbType::F64, 8, 3, true));
            let row = |id: i32, mail: &[u8], null: u8, rate: f64| -> Op {
                let row = vec![(0, 3, id.to_le_bytes().to_vec()), (1, 2, mail.to_vec()), (2, 1, vec![null]), (3, 7, rate.to_le_bytes().to_vec())];
                Op::Insert { table: "t".into(), row }
            };
            let excl = |op: Op| -> Vec<Key> {
                let set = write_set("d", &[op], |_| TableKeys::of(&schema)).unwrap();
                set.into_iter().filter(|k| k.kind == Kind::Excl).collect()
            };
            let clash = |a: Op, b: Op| fails_after(&excl(a), &excl(b));
            assert!(!clash(row(1, b"a", 0, 1.0), row(2, b"b", 0, 2.0)), "{special:?}");
            assert!(clash(row(1, b"a", 0, 1.0), row(1, b"b", 0, 2.0)), "{special:?}");
            assert!(clash(row(1, b"a", 0, 1.0), row(2, b"a", 0, 2.0)), "{special:?}: the second constraint");
            assert!(clash(row(1, b"", 0, 1.0), row(2, b"", 0, 2.0)), "{special:?}: '' is a value");
            assert!(!clash(row(1, b"", 1, 1.0), row(2, b"", 1, 2.0)), "{special:?}: NULL is none");
            assert!(!clash(row(1, b"", 1, 1.0), row(2, b"", 0, 2.0)), "{special:?}");
            assert!(clash(row(1, b"a", 0, 0.0), row(2, b"b", 0, -0.0)), "{special:?}: -0 is 0");
            // A NULL meets a NULL, and '' still does not, once a key says so.
            let mut key = crate::core::rql::unique_key::UniqueKey::new("t_mail_key".to_string(), vec!["mail".to_string()]);
            key.nulls_equal = true;
            let mut schema = schema.clone();
            schema.unique_keys.push(key);
            let excl = |op: Op| -> Vec<Key> {
                let set = write_set("d", &[op], |_| TableKeys::of(&schema)).unwrap();
                set.into_iter().filter(|k| k.kind == Kind::Excl).collect()
            };
            let clash = |a: Op, b: Op| fails_after(&excl(a), &excl(b));
            assert!(clash(row(1, b"", 1, 1.0), row(2, b"", 1, 2.0)), "{special:?}: NULL is NULL");
            assert!(!clash(row(1, b"", 1, 1.0), row(2, b"", 0, 2.0)), "{special:?}: '' is no NULL");
            assert!(clash(row(1, b"a", 0, 1.0), row(2, b"a", 0, 2.0)), "{special:?}");
        }
    }

    /// Breaks when two transactions that took one row pass both because the
    /// key it would be named by holds a NULL.
    #[test]
    fn a_row_with_no_value_in_its_key_is_named_whole() {
        use crate::core::db_type::DbType;
        use crate::core::row::schema::{SchemaField, TableSchema};
        let mut schema = TableSchema::new("t".to_string(), false);
        schema.fields.push(SchemaField::new("id".into(), DbType::I32, 4, 0, 0, true));
        schema.fields.push(SchemaField::new("__null_id".into(), DbType::BOOL, 1, 0, 1, false));
        schema.fields.push(SchemaField::new("v".into(), DbType::I32, 4, 0, 2, false));
        let gone = |null: u8, v: i32| -> Vec<Key> {
            let old = vec![(0, 3, vec![0; 4]), (1, 1, vec![null]), (2, 3, v.to_le_bytes().to_vec())];
            let set = write_set("d", &[Op::Delete { table: "t".into(), old }], |_| TableKeys::of(&schema)).unwrap();
            set.into_iter().filter(|k| k.kind == Kind::Excl).collect()
        };
        assert!(fails_after(&gone(1, 7), &gone(1, 7)));
        assert!(!fails_after(&gone(1, 7), &gone(1, 8)));
        assert!(!fails_after(&gone(1, 7), &gone(0, 7)));
    }
}
