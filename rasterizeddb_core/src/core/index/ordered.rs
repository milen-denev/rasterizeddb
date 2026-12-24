//! Reading a B-tree in key order, for `ORDER BY … LIMIT`.
//!
//! `SELECT … WHERE store = 's' ORDER BY created_at DESC LIMIT 20` wants twenty
//! rows, and the ordinary plan finds them by reading every row the `WHERE`
//! admits and keeping the best twenty. An index over `(store, created_at)`
//! already holds those rows in the order asked for, so the first twenty are
//! at one end of a key range.
//!
//! What this gives the scan is still only *candidates*: a **window**, the
//! slots under the first keys of the range in the statement's order. The scan
//! reads them as it reads any candidates (visibility, the whole `WHERE`, the
//! sort, the limit), so nothing about a row's answer comes from here. What a
//! window adds is one claim the caller relies on:
//!
//! > every slot the index lists under a key of the range that is not in the
//! > window lies under a key *past* the window's last key, in the walk's
//! > direction.
//!
//! So when the scan finds `LIMIT` rows among the window's slots, no row
//! outside it can sort before any of them, and the answer is the same the full
//! plan gives. When it finds fewer, the caller asks for a larger window, or
//! reads the table the ordinary way. A window always ends where the ordered
//! column's value changes, never inside a run of one value: rows that tie on
//! it are ordered by the statement's later keys, which the index says nothing
//! about, so they are all inside or all outside. (An index's key may go on
//! past the ordered column, `ORDER BY grp` read from `(grp, ts)`: its keys
//! then differ within one `grp`, and a window cut at any key left rows of
//! the same `grp` outside that sorted ahead of rows inside.)
//!
//! The claim needs the index to list every row version a reader can see under
//! the key the row holds, which is the module's standing rule (a superset,
//! never a subset), and it needs that no version is listed *without* a key: a
//! window is refused while the index holds an unkeyed slot.

use std::ops::Bound;
use std::sync::Arc;

use super::{Data, KeyBuf, LeadingRange, LiveIndex, Method, Slots, TableIndexes, key};
use crate::core::db_type::DbType;
use crate::core::filter::SargOp;
use crate::core::filter::sarg::{MaskExpr, SargPredicate};
use crate::core::row::schema::SchemaField;

/// A first window holds at least this many slots, however small the limit:
/// a point's worth of rows costs the same to read as a handful.
pub const FIRST_WINDOW: usize = 32;

/// Each window that came up short is followed by one this many times larger,
/// so the windows read before the one that answers cost a seventh of it.
pub const WINDOW_GROWTH: usize = 8;

/// When the range is not the whole index-readable clause, the ordinary plan
/// keeps the statement if its candidates are no more than this: another
/// index already names about as few rows as a window would read.
pub const NARROW_ENOUGH: u64 = 4096;

/// A list of at most this many values on a column in front of the ordered
/// one (`kind IN (1, 4) ORDER BY ts`) is walked as that many ranges at once,
/// merged in the ordered column's order.
pub const LISTED_RANGES: usize = 16;

/// Walks of more than one range, for tests and diagnostics.
pub static MERGED_WALKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

static ENABLED: std::sync::OnceLock<std::sync::atomic::AtomicBool> = std::sync::OnceLock::new();

fn switch() -> &'static std::sync::atomic::AtomicBool {
    ENABLED.get_or_init(|| {
        std::sync::atomic::AtomicBool::new(std::env::var("RDB_ORDERED_WINDOWS").map_or(true, |v| v != "0"))
    })
}

/// Whether `ORDER BY … LIMIT` may be read from an index in order. On unless
/// `RDB_ORDERED_WINDOWS=0` at start (for A/B) or a test turns it off, as the
/// tests whose oracle is the ordinary plan do.
pub fn enabled() -> bool {
    switch().load(std::sync::atomic::Ordering::Relaxed)
}

/// Turns ordered windows on or off for the whole process.
pub fn set_enabled(on: bool) {
    switch().store(on, std::sync::atomic::Ordering::Relaxed);
}

/// Statements answered from a window, and windows read for them. For tests
/// and diagnostics: a plan that never runs is invisible in query results.
pub static ANSWERED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static WINDOWS_READ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Whether an index over a column of this type holds its keys in the order
/// `ORDER BY` sorts the column by. Only the fixed-width integers and the
/// timestamp stored as one: their key is the value big-endian with the sign
/// flipped (`key::encode_ordered`), and the sort compares them as numbers
/// (`PreparedSort::integer_keys` lists the same types). Every other type
/// keeps the ordinary plan: text sorts under a collation, a float has NaN
/// and two zeroes, and a NUMERIC's order depends on where its scale is kept.
pub fn orders_as_sorted(ty: &DbType) -> bool {
    matches!(
        ty,
        DbType::I8
            | DbType::I16
            | DbType::I32
            | DbType::I64
            | DbType::DATETIME
            | DbType::U8
            | DbType::U16
            | DbType::U32
            | DbType::U64
    )
}

/// Whether an index over a column of this type, at this place in its key,
/// can be walked in the column's sort order: the numbers of
/// [`orders_as_sorted`] anywhere, and text where it ends the key. Text sorts
/// by its bytes (`compare_bytes_as_type`), which is how a key's last column
/// holds it; ahead of other columns it is escaped and terminated, the same
/// order, but then one value's keys are not found by a fixed width, so it is
/// left to the ordinary plan there.
fn walkable(ty: &DbType, ends_the_key: bool) -> bool {
    orders_as_sorted(ty) || (*ty == DbType::STRING && ends_the_key)
}

/// The bytes a column of one of [`orders_as_sorted`]'s types takes in a key.
fn ordered_width(ty: &DbType) -> usize {
    match ty {
        DbType::I8 | DbType::U8 => 1,
        DbType::I16 | DbType::U16 => 2,
        DbType::I32 | DbType::U32 => 4,
        _ => 8,
    }
}

/// One key range of a plan: the keys under one value of each column fixed
/// in front of the ordered one.
struct Range {
    lo: Option<(Vec<u8>, bool)>,
    hi: Option<(Vec<u8>, bool)>,
    /// How many leading bytes of its keys hold the columns fixed in front:
    /// the ordered column's value starts there.
    at: usize,
}

/// Key ranges of one in-memory B-tree, read together in the ordered
/// column's order: one range, or one for each value of a list on a column
/// in front of the ordered one.
pub struct OrderedPlan {
    index: Arc<LiveIndex>,
    ranges: Vec<Range>,
    /// How many bytes of a key, after the columns fixed in front, hold the
    /// ordered column: two keys that agree on them hold the same value of
    /// it. `None` when the ordered column ends the key and has no fixed
    /// width (text): the rest of the key is then its value.
    ordered_width: Option<usize>,
    /// Whether the range is all the index-readable part of the `WHERE`:
    /// every predicate the clause yielded fixed a column in front of the
    /// ordered one or bounded the ordered one. When false, another index may
    /// name far fewer rows than a walk of this range reads.
    pub whole_clause: bool,
    /// Whether the clause narrows the walk at all: a column fixed in front
    /// of the ordered one, or a bound on the ordered one. A walk of a whole
    /// index under a clause that names other columns reads rows the clause
    /// says nothing about.
    pub narrowed: bool,
    /// The columns whose predicates the range was made of: those fixed in
    /// front of the ordered one, and the ordered one.
    consumed: Vec<u32>,
}

/// Walks chosen, and declined, by comparing estimates (`estimate`) where a
/// fixed threshold used to decide. For tests and diagnostics.
pub static ESTIMATE_WALKED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static ESTIMATE_DECLINED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The slots under the first keys of a plan's range.
pub struct Window {
    pub slots: Vec<u64>,
    /// The walk reached the end of the range: the window holds every slot
    /// the index lists in it.
    pub exhausted: bool,
}

/// The slots under the highest values of a plan's range
/// ([`OrderedPlan::highest`]).
pub struct Highest {
    pub slots: Vec<u64>,
    /// The lowest value they are listed under, as a key holds it: every slot
    /// of the range that is not among them lies under a lower one. `None`
    /// when there are none.
    pub lowest: Option<Vec<u8>>,
    /// They are all the index lists in the range.
    pub exhausted: bool,
}

impl TableIndexes {
    /// The index to read `ORDER BY order_column` from, under a `WHERE` whose
    /// index-readable part is `expr` (`None` for no such part): an in-memory
    /// B-tree keyed by columns the clause fixes by equality and then by the
    /// ordered column. Of several, the one with the most columns fixed.
    ///
    /// Only the top-level conjunction's own predicates are read: each is
    /// something every matching row satisfies, so the range they make holds
    /// every match. Anything else in the clause (an `OR`, a predicate on a
    /// column the index does not lead with) is left to the scan, which tests
    /// the whole clause on every row anyway.
    pub fn ordered_plan(
        &self,
        expr: Option<&MaskExpr>,
        fields: &[SchemaField],
        order_column: u32,
    ) -> Option<OrderedPlan> {
        let mut preds: Vec<&SargPredicate> = Vec::new();
        let mut ors: Vec<&[MaskExpr]> = Vec::new();
        // Every predicate of the conjunction, through any nesting of it: a
        // comparison of a nullable column arrives as a group of its own
        // (`(__null_c = 0 AND c = 5)`), a conjunction inside the
        // conjunction. Read one level deep, such a group counted as a term
        // the range does not hold, and a page filtered on a nullable column
        // was left to the ordinary plan.
        fn conjuncts<'e>(expr: &'e MaskExpr, preds: &mut Vec<&'e SargPredicate>, ors: &mut Vec<&'e [MaskExpr]>) {
            match expr {
                MaskExpr::All => {}
                MaskExpr::Pred(p) => preds.push(p),
                MaskExpr::And(children) => {
                    for c in children {
                        conjuncts(c, preds, ors);
                    }
                }
                // A disjunction fixes nothing every row shares. What it
                // bounds is read below (`bounds_of_disjunctions`), and one
                // that lists a column's values gives a range for each.
                MaskExpr::Or(branches) => ors.push(branches),
            }
        }
        if let Some(expr) = expr {
            conjuncts(expr, &mut preds, &mut ors);
        }
        // Bounds every branch of a disjunction puts on the ordered column,
        // as one bound: a keyset written as a row comparison, `(ts, id) >
        // (7, 3)`, is `ts > 7 OR (ts = 7 AND id > 3)`, and every row it
        // admits has `ts >= 7`. Kept apart from `preds`, which borrow.
        let implied: Vec<SargPredicate> = match (expr, self.type_of(fields, order_column)) {
            (Some(expr), Some(ty)) => bounds_of_disjunctions(expr, order_column, &ty),
            _ => Vec::new(),
        };
        preds.extend(implied.iter());
        let order_type = self.type_of(fields, order_column)?;
        let eq_of = |wo: u32| preds.iter().find(|p| p.write_order == wo && p.op == SargOp::Eq);
        // The disjunction that is a short list of one column's values: every
        // row the clause admits holds one of them.
        let list_of = |wo: u32| {
            ors.iter().position(|branches| {
                branches.len() <= LISTED_RANGES
                    && branches.iter().all(|b| matches!(b, MaskExpr::Pred(p) if p.write_order == wo && p.op == SargOp::Eq))
            })
        };

        let mut best: Option<(usize, OrderedPlan)> = None;
        'index: for index in self.list.iter() {
            if index.method() != Method::BTree
                || !matches!(index.data, Data::BTree(_))
                || index.path.is_some()
                || index.decl.is_deleted
            {
                continue;
            }
            let n = index.columns.len();
            let Some(k) = index.columns.iter().position(|(wo, _)| *wo == order_column) else { continue };
            if index.columns[k].1 != order_type || !walkable(&order_type, k + 1 == n) {
                continue;
            }
            // What is fixed in front of the ordered column: one prefix, or
            // one for each value of the one column a list fixes.
            let mut prefixes: Vec<Vec<u8>> = vec![Vec::new()];
            let mut listed: Option<usize> = None;
            for (wo, _) in &index.columns[..k] {
                let Some(ty) = self.type_of(fields, *wo) else { continue 'index };
                if let Some(p) = eq_of(*wo) {
                    for prefix in &mut prefixes {
                        if key::encode_ordered(&ty, &p.value, false, prefix).is_none() {
                            continue 'index;
                        }
                    }
                } else if let (None, Some(at)) = (listed, list_of(*wo)) {
                    let mut each = Vec::with_capacity(prefixes.len() * ors[at].len());
                    for prefix in &prefixes {
                        for branch in ors[at] {
                            let MaskExpr::Pred(p) = branch else { continue 'index };
                            let mut one = prefix.clone();
                            if key::encode_ordered(&ty, &p.value, false, &mut one).is_none() {
                                continue 'index;
                            }
                            each.push(one);
                        }
                    }
                    // A value listed twice is one range.
                    each.sort();
                    each.dedup();
                    prefixes = each;
                    listed = Some(at);
                } else {
                    continue 'index;
                }
            }
            if best.as_ref().is_some_and(|(fixed, _)| *fixed >= k) {
                continue;
            }
            let whole_key = k + 1 == n;
            // Any disjunction but the list the ranges were made of.
            let mut unread = ors.len() > usize::from(listed.is_some());
            for p in &preds {
                if p.write_order != order_column
                    && !(p.op == SargOp::Eq && index.columns[..k].iter().any(|(wo, _)| *wo == p.write_order))
                {
                    unread = true;
                }
            }
            let mut ranges = Vec::with_capacity(prefixes.len());
            for prefix in prefixes {
                let at = prefix.len();
                let mut range = LeadingRange::within(prefix);
                for p in preds.iter().filter(|p| p.write_order == order_column) {
                    // A bound the encoding cannot express narrows nothing,
                    // which is a wider range and still holds every match.
                    if range.narrow(&order_type, p, whole_key).is_none() {
                        unread = true;
                    }
                }
                ranges.push(Range { lo: range.lo, hi: range.hi, at });
            }
            best = Some((
                k,
                OrderedPlan {
                    narrowed: k > 0 || ranges.iter().any(|r| r.lo.is_some() || r.hi.is_some()),
                    index: index.clone(),
                    ranges,
                    ordered_width: orders_as_sorted(&order_type).then(|| ordered_width(&order_type)),
                    whole_clause: !unread,
                    consumed: index.columns[..=k].iter().map(|(wo, _)| *wo).collect(),
                },
            ));
        }
        best.map(|(_, plan)| plan)
    }

    /// About how many rows the rest of the clause admits over the whole
    /// table: the predicates of its conjunction that `plan`'s range was not
    /// made of, as the indexes over their columns estimate them
    /// ([`TableIndexes::estimate_conjunction`]). `None` when no index is
    /// over any of them, or none can say.
    ///
    /// With the size of the walk's range, this is what says whether the
    /// first `n` matches are better found by walking in order (they are
    /// about `n` times the table over this many rows into the walk, were
    /// they spread evenly) or by fetching these rows and sorting them.
    pub fn estimate_residual(&self, expr: Option<&MaskExpr>, fields: &[SchemaField], plan: &OrderedPlan) -> Option<u64> {
        fn conjuncts<'e>(expr: &'e MaskExpr, preds: &mut Vec<&'e SargPredicate>) {
            match expr {
                MaskExpr::Pred(p) => preds.push(p),
                MaskExpr::And(children) => children.iter().for_each(|c| conjuncts(c, preds)),
                MaskExpr::All | MaskExpr::Or(_) => {}
            }
        }
        let mut preds = Vec::new();
        conjuncts(expr?, &mut preds);
        preds.retain(|p| !plan.consumed.contains(&p.write_order));
        self.estimate_conjunction(&preds, fields)
    }
}

/// For each disjunction among `expr`'s conjuncts, the bounds all of its
/// branches put on `column`: `>=` the least of the branches' lower bounds
/// when every branch has one, `<=` the greatest of their upper bounds
/// likewise. A row the disjunction admits satisfies one branch, so it
/// satisfies that branch's bound, and so the weakest of them. Always the
/// inclusive form, which a strict bound implies.
fn bounds_of_disjunctions(expr: &MaskExpr, column: u32, ty: &DbType) -> Vec<SargPredicate> {
    fn disjunctions<'e>(expr: &'e MaskExpr, out: &mut Vec<&'e [MaskExpr]>) {
        match expr {
            MaskExpr::Or(branches) => out.push(branches),
            MaskExpr::And(children) => children.iter().for_each(|c| disjunctions(c, out)),
            _ => {}
        }
    }
    // A branch's own predicates on the column: itself, or its conjuncts.
    fn own<'e>(branch: &'e MaskExpr, column: u32, out: &mut Vec<&'e SargPredicate>) {
        crate::core::stack_limit::must();
        match branch {
            MaskExpr::Pred(p) if p.write_order == column => out.push(p),
            MaskExpr::And(children) => children.iter().for_each(|c| own(c, column, out)),
            _ => {}
        }
    }
    let encoded = |value: &[u8]| {
        let mut out = Vec::new();
        key::encode_ordered(ty, value, true, &mut out).map(|()| out)
    };
    let mut found = Vec::new();
    let mut all = Vec::new();
    disjunctions(expr, &mut all);
    for branches in all {
        // Per branch, its tightest lower and upper bound as (key, value).
        let mut lows: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut highs: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for branch in branches {
            let mut preds = Vec::new();
            own(branch, column, &mut preds);
            let bound = |ops: &[SargOp], greatest: bool| {
                let keyed = preds.iter().filter(|p| ops.contains(&p.op)).filter_map(|p| Some((encoded(&p.value)?, p.value.clone())));
                if greatest { keyed.max() } else { keyed.min() }
            };
            // The tightest lower bound is the greatest; the tightest upper, the least.
            if let Some(low) = bound(&[SargOp::Gt, SargOp::Ge, SargOp::Eq], true) {
                lows.push(low);
            }
            if let Some(high) = bound(&[SargOp::Lt, SargOp::Le, SargOp::Eq], false) {
                highs.push(high);
            }
        }
        if lows.len() == branches.len()
            && let Some((_, value)) = lows.into_iter().min()
        {
            found.push(SargPredicate { write_order: column, op: SargOp::Ge, value });
        }
        if highs.len() == branches.len()
            && let Some((_, value)) = highs.into_iter().max()
        {
            found.push(SargPredicate { write_order: column, op: SargOp::Le, value });
        }
    }
    found
}

fn bound(b: &Option<(Vec<u8>, bool)>) -> Bound<&[u8]> {
    match b {
        None => Bound::Unbounded,
        Some((v, true)) => Bound::Included(v.as_slice()),
        Some((v, false)) => Bound::Excluded(v.as_slice()),
    }
}

/// Several walks of one index read as one, in the ordered column's order:
/// each step takes the key whose value of that column comes first among the
/// walks' next keys, one value of it at a time until at least `want` slots
/// are held or every walk has ended. `walks` pairs each range's entries, in
/// the direction asked for, with where the ordered column starts in its keys.
///
/// The window's claim holds across the ranges: the walk stops only at a
/// value that differs from the last one taken, and every key left in any
/// range holds that value or one past it.
fn merged<'a, I>(mut walks: Vec<(std::iter::Peekable<I>, usize)>, width: Option<usize>, descending: bool, want: usize) -> Window
where
    I: Iterator<Item = (&'a KeyBuf, &'a Slots)>,
{
    // A key shorter than its ordered column (never built for these types)
    // has no value, and ends nothing.
    let value = |key: &'a KeyBuf, at: usize| -> Option<&'a [u8]> {
        match width {
            Some(width) => key.get(at..at + width),
            None => key.get(at..),
        }
    };
    let mut slots = Vec::with_capacity(want.min(1 << 16) + 8);
    let mut last: Option<&[u8]> = None;
    loop {
        let mut next: Option<(usize, Option<&'a [u8]>)> = None;
        for (i, (walk, at)) in walks.iter_mut().enumerate() {
            let Some((key, _)) = walk.peek() else { continue };
            let v = value(key, *at);
            let first = match &next {
                None => true,
                Some((_, held)) => {
                    if descending {
                        v > *held
                    } else {
                        v < *held
                    }
                }
            };
            if first {
                next = Some((i, v));
            }
        }
        let Some((i, v)) = next else {
            return Window { slots, exhausted: true };
        };
        if slots.len() >= want && v.is_some() && v != last {
            return Window { slots, exhausted: false };
        }
        if let Some((_, listed)) = walks[i].0.next() {
            slots.extend_from_slice(listed);
        }
        last = v;
    }
}

impl OrderedPlan {
    /// About how many slots the ranges list in all, or `None` when the index
    /// cannot say ([`LiveIndex::estimate_range`]).
    pub fn estimate(&self) -> Option<u64> {
        self.ranges
            .iter()
            .map(|r| self.index.estimate_range(bound(&r.lo), bound(&r.hi)))
            .try_fold(0u64, |sum, e| Some(sum.saturating_add(e?)))
    }

    /// The slots under the first keys of the ranges, ascending or
    /// descending, one value of the ordered column at a time until at least
    /// `want` slots are held or the ranges end. `None` when the index cannot
    /// vouch for the window: it lists a slot under no key, which may hold
    /// any value.
    pub fn window(&self, descending: bool, want: usize) -> Option<Window> {
        let Data::BTree(map) = &self.index.data else { return None };
        // Held across the walk, so no key is added to a range midway
        // through it; and the unkeyed list is read under it, so a version
        // that could not be keyed is seen here or was appended after.
        let map = map.read();
        if !self.index.unkeyed.read().is_empty() {
            return None;
        }
        // An inverted or empty range holds nothing; `BTreeMap::range` panics
        // on one.
        let live = self.ranges.iter().filter(|r| {
            let (lo, hi) = (bound(&r.lo), bound(&r.hi));
            !matches!(
                (lo, hi),
                (Bound::Included(l) | Bound::Excluded(l), Bound::Included(h) | Bound::Excluded(h))
                    if l > h || (l == h && (matches!(lo, Bound::Excluded(_)) || matches!(hi, Bound::Excluded(_))))
            )
        });
        if self.ranges.len() > 1 {
            MERGED_WALKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        // Two calls, as the two walks are two iterator types.
        Some(if descending {
            merged(live.map(|r| (map.range_rev(bound(&r.lo), bound(&r.hi)).peekable(), r.at)).collect(), self.ordered_width, true, want)
        } else {
            merged(live.map(|r| (map.range(bound(&r.lo), bound(&r.hi)).peekable(), r.at)).collect(), self.ordered_width, false, want)
        })
    }

    /// The slots under the highest values of the range, as many whole values
    /// as `most` slots hold: for a reader of the column's largest value, who
    /// has no use for a window without a bound. A value with more slots than
    /// that ends the walk before it, with nothing when it is the first.
    /// `None` when the index cannot vouch for the answer ([`Self::window`]),
    /// for more ranges than one, and for a column of no fixed width.
    pub fn highest(&self, most: usize) -> Option<Highest> {
        let Data::BTree(map) = &self.index.data else { return None };
        let (Some(width), [range]) = (self.ordered_width, self.ranges.as_slice()) else { return None };
        // The map first, as in `window`.
        let map = map.read();
        if !self.index.unkeyed.read().is_empty() {
            return None;
        }
        let mut slots: Vec<u64> = Vec::new();
        // The value being walked, the one before it, and where its slots
        // begin.
        let mut value: Option<&[u8]> = None;
        let mut before: Option<&[u8]> = None;
        let mut begins = 0;
        for (key, listed) in map.range_rev(bound(&range.lo), bound(&range.hi)) {
            let this = key.get(range.at..range.at + width)?;
            if value != Some(this) {
                (before, value, begins) = (value, Some(this), slots.len());
            }
            if slots.len() + listed.len() > most {
                slots.truncate(begins);
                return Some(Highest { slots, lowest: before.map(<[u8]>::to_vec), exhausted: false });
            }
            slots.extend_from_slice(listed);
        }
        Some(Highest { slots, lowest: value.map(<[u8]>::to_vec), exhausted: true })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::index::{IndexDecl, KeyBuf};
    use crate::core::index_store::gate::{Proof, test_mint};

    fn field(name: &str, write_order: u64, db_type: DbType) -> SchemaField {
        SchemaField::new(name.to_string(), db_type, 8, 0, write_order, false)
    }

    fn i64_key(parts: &[i64]) -> KeyBuf {
        let mut out = Vec::new();
        for (i, p) in parts.iter().enumerate() {
            key::encode_ordered(&DbType::I64, &p.to_le_bytes(), i + 1 == parts.len(), &mut out).unwrap();
        }
        KeyBuf::from_vec(out)
    }

    /// An index over `(a, b)` holding `(a, b) -> slot` for each triple.
    fn two_column_index(rows: &[(i64, i64, u64)]) -> (TableIndexes, Vec<SchemaField>) {
        let fields = vec![field("a", 0, DbType::I64), field("b", 1, DbType::I64)];
        let decl =
            IndexDecl { name: "ab".into(), method: Method::BTree, unique: false, columns: vec![0, 1], is_deleted: false };
        let index = LiveIndex::new(decl, vec![(0, DbType::I64), (1, DbType::I64)], false);
        let ticket = test_mint();
        for (a, b, slot) in rows {
            index.insert(Proof::from(&ticket), *slot, Some(i64_key(&[*a, *b])));
        }
        (TableIndexes::new(vec![Arc::new(index)]), fields)
    }

    fn eq(write_order: u32, v: i64) -> MaskExpr {
        MaskExpr::Pred(SargPredicate { write_order, op: SargOp::Eq, value: v.to_le_bytes().to_vec() })
    }

    fn cmp(write_order: u32, op: SargOp, v: i64) -> MaskExpr {
        MaskExpr::Pred(SargPredicate { write_order, op, value: v.to_le_bytes().to_vec() })
    }

    /// `a IN (1, 3) ORDER BY b`: one range for each value, read together in
    /// `b`'s order. Against a model, in both directions and at every size:
    /// the window is the first rows by `b` among those with `a` listed, cut
    /// only where `b` changes.
    #[test]
    fn a_list_in_front_is_walked_as_one_order() {
        let rows: Vec<(i64, i64, u64)> = (0..400u64).map(|s| ((s % 4) as i64, ((s * 7) % 50) as i64, s)).collect();
        let (indexes, fields) = two_column_index(&rows);
        // A value twice is one range; one that is in no row is an empty one.
        let list = MaskExpr::Or(vec![eq(0, 1), eq(0, 3), eq(0, 1), eq(0, 77)]);
        let bounded = MaskExpr::And(vec![list.clone(), cmp(1, SargOp::Ge, 10), cmp(1, SargOp::Lt, 41)]);
        for (clause, lo, hi) in [(&list, i64::MIN, i64::MAX), (&bounded, 10, 41)] {
            let plan = indexes.ordered_plan(Some(clause), &fields, 1).expect("a plan");
            assert!(plan.whole_clause && plan.narrowed);
            for descending in [false, true] {
                let mut matching: Vec<(i64, u64)> =
                    rows.iter().filter(|(a, b, _)| (*a == 1 || *a == 3) && *b >= lo && *b < hi).map(|(_, b, s)| (*b, *s)).collect();
                matching.sort_unstable();
                if descending {
                    matching.reverse();
                }
                for want in [1usize, 2, 5, 9, 40, 150, 10_000] {
                    let mut expected: Vec<u64> = Vec::new();
                    let mut last = None;
                    let mut whole = true;
                    for (b, slot) in &matching {
                        if expected.len() >= want && Some(*b) != last {
                            whole = false;
                            break;
                        }
                        expected.push(*slot);
                        last = Some(*b);
                    }
                    expected.sort_unstable();
                    let mut window = plan.window(descending, want).unwrap();
                    window.slots.sort_unstable();
                    assert_eq!(window.slots, expected, "want {want}, descending {descending}");
                    assert_eq!(window.exhausted, whole, "want {want}, descending {descending}");
                }
            }
        }
        // A second disjunction is a term the ranges do not hold; a list
        // longer than the limit, or one not of plain values, gives no plan.
        let other = MaskExpr::And(vec![list.clone(), MaskExpr::Or(vec![cmp(1, SargOp::Lt, 5), cmp(1, SargOp::Gt, 40)])]);
        assert!(!indexes.ordered_plan(Some(&other), &fields, 1).expect("a plan").whole_clause);
        let long = MaskExpr::Or((0..=LISTED_RANGES as i64).map(|v| eq(0, v)).collect());
        assert!(indexes.ordered_plan(Some(&long), &fields, 1).is_none());
        let ranged = MaskExpr::Or(vec![eq(0, 1), cmp(0, SargOp::Gt, 2)]);
        assert!(indexes.ordered_plan(Some(&ranged), &fields, 1).is_none());
    }

    #[test]
    fn a_window_is_the_first_keys_of_the_prefix_in_either_direction() {
        // a = 1 holds b = 10, 20, 30 (b = 20 twice); a = 2 holds b = 5.
        let (indexes, fields) =
            two_column_index(&[(1, 30, 7), (1, 10, 3), (1, 20, 9), (1, 20, 4), (2, 5, 1), (0, 99, 2)]);
        let plan = indexes.ordered_plan(Some(&eq(0, 1)), &fields, 1).expect("a plan");
        assert!(plan.whole_clause);

        let first = plan.window(false, 1).unwrap();
        assert_eq!(first.slots, vec![3]);
        assert!(!first.exhausted);
        // A key's slots are never split: asking for two takes both of b = 20.
        let mut two = plan.window(false, 2).unwrap();
        two.slots.sort_unstable();
        assert_eq!(two.slots, vec![3, 4, 9]);
        assert!(!two.exhausted);
        let all = plan.window(false, 100).unwrap();
        assert_eq!(all.slots.len(), 4);
        assert!(all.exhausted);

        let last = plan.window(true, 1).unwrap();
        assert_eq!(last.slots, vec![7]);
        assert!(!last.exhausted);
    }

    /// Ordered by the index's leading column, whose keys go on past it: a
    /// window ends where that column's value changes, not at any key.
    #[test]
    fn a_window_never_ends_inside_one_value_of_the_ordered_column() {
        let (indexes, fields) =
            two_column_index(&[(1, 10, 3), (1, 20, 4), (1, 30, 7), (2, 5, 1), (2, 6, 8), (3, 1, 9)]);
        let plan = indexes.ordered_plan(None, &fields, 0).expect("a plan");
        let mut w = plan.window(false, 1).unwrap();
        w.slots.sort_unstable();
        assert_eq!(w.slots, vec![3, 4, 7]);
        assert!(!w.exhausted);
        let mut w = plan.window(false, 4).unwrap();
        w.slots.sort_unstable();
        assert_eq!(w.slots, vec![1, 3, 4, 7, 8]);
        assert!(!w.exhausted);
        let mut w = plan.window(true, 2).unwrap();
        w.slots.sort_unstable();
        assert_eq!(w.slots, vec![1, 8, 9]);
        assert!(!w.exhausted);
        let w = plan.window(true, 6).unwrap();
        assert!(w.exhausted && w.slots.len() == 6);
    }

    /// The highest values come whole, as many as fit, with the lowest of them
    /// named: what is left out lies under lower ones.
    ///
    /// Mutations: the walk cut inside a value (`(3, …)` in part); `lowest`
    /// the value that did not fit.
    #[test]
    fn the_highest_values_come_whole_and_no_more_than_asked() {
        let (indexes, fields) =
            two_column_index(&[(1, 10, 3), (2, 5, 1), (2, 6, 8), (3, 1, 9), (3, 2, 4), (3, 3, 6), (7, 0, 2)]);
        let plan = indexes.ordered_plan(None, &fields, 0).expect("a plan");
        let of = |most: usize| {
            let mut found = plan.highest(most).expect("an answer");
            found.slots.sort_unstable();
            (found.slots, found.lowest, found.exhausted)
        };
        let value = |a: i64| Some(i64_key(&[a]).to_vec());
        assert_eq!(of(0), (vec![], None, false));
        for most in 1..4 {
            assert_eq!(of(most), (vec![2], value(7), false), "{most}");
        }
        assert_eq!(of(4), (vec![2, 4, 6, 9], value(3), false));
        assert_eq!(of(6), (vec![1, 2, 4, 6, 8, 9], value(2), false));
        assert_eq!(of(7), (vec![1, 2, 3, 4, 6, 8, 9], value(1), true));
        // A shard reads its own values alone.
        let own = MaskExpr::And(vec![cmp(0, SargOp::Ge, 2), cmp(0, SargOp::Le, 3)]);
        let plan = indexes.ordered_plan(Some(&own), &fields, 0).expect("a plan");
        let mut found = plan.highest(100).unwrap();
        found.slots.sort_unstable();
        assert_eq!((found.slots, found.exhausted), (vec![1, 4, 6, 8, 9], true));
        let none = MaskExpr::And(vec![cmp(0, SargOp::Ge, 4), cmp(0, SargOp::Le, 6)]);
        let plan = indexes.ordered_plan(Some(&none), &fields, 0).expect("a plan");
        let found = plan.highest(100).unwrap();
        assert!(found.slots.is_empty() && found.lowest.is_none() && found.exhausted);
    }

    /// Text that ends a key is walked a key at a time; text ahead of another
    /// column is not walked.
    #[test]
    fn text_is_walked_only_where_it_ends_the_key() {
        let fields = vec![field("a", 0, DbType::I64), field("s", 1, DbType::STRING)];
        let decl = |name: &str, columns: Vec<u32>| IndexDecl { name: name.into(), method: Method::BTree, unique: false, columns, is_deleted: false };
        let last = LiveIndex::new(decl("as", vec![0, 1]), vec![(0, DbType::I64), (1, DbType::STRING)], false);
        let first = LiveIndex::new(decl("sa", vec![1, 0]), vec![(1, DbType::STRING), (0, DbType::I64)], false);
        let ticket = test_mint();
        for (a, text, slot) in [(1i64, "b", 3u64), (1, "a", 4), (1, "ab", 5), (1, "", 6), (2, "a", 7), (1, "a", 8)] {
            let mut key = Vec::new();
            key::encode_ordered(&DbType::I64, &a.to_le_bytes(), false, &mut key).unwrap();
            key::encode_ordered(&DbType::STRING, text.as_bytes(), true, &mut key).unwrap();
            last.insert(Proof::from(&ticket), slot, Some(KeyBuf::from_vec(key)));
        }
        let indexes = TableIndexes::new(vec![Arc::new(last), Arc::new(first)]);
        // Ordered by `s` with nothing fixed: only `sa` leads with it, and there it does not end the key.
        assert!(indexes.ordered_plan(None, &fields, 1).is_none());
        let plan = indexes.ordered_plan(Some(&eq(0, 1)), &fields, 1).expect("a plan");
        // "" < "a" (two rows) < "ab" < "b".
        assert_eq!(plan.window(false, 1).unwrap().slots, vec![6]);
        let mut w = plan.window(false, 2).unwrap();
        w.slots.sort_unstable();
        assert_eq!(w.slots, vec![4, 6, 8]);
        assert_eq!(plan.window(true, 1).unwrap().slots, vec![3]);
        let w = plan.window(true, 2).unwrap();
        assert_eq!(w.slots, vec![3, 5]);
        assert!(!w.exhausted);
    }

    #[test]
    fn bounds_on_the_ordered_column_start_the_walk_there() {
        let (indexes, fields) = two_column_index(&[(1, 10, 3), (1, 20, 4), (1, 30, 7), (1, 40, 8)]);
        let expr = MaskExpr::And(vec![eq(0, 1), cmp(1, SargOp::Gt, 10), cmp(1, SargOp::Le, 30)]);
        let plan = indexes.ordered_plan(Some(&expr), &fields, 1).expect("a plan");
        assert!(plan.whole_clause);
        let w = plan.window(false, 100).unwrap();
        assert_eq!(w.slots, vec![4, 7]);
        assert!(w.exhausted);
        let w = plan.window(true, 1).unwrap();
        assert_eq!(w.slots, vec![7]);
    }

    #[test]
    fn a_leading_column_left_open_gives_no_plan_for_the_second() {
        let (indexes, fields) = two_column_index(&[(1, 10, 3)]);
        assert!(indexes.ordered_plan(None, &fields, 1).is_none());
        // The leading column itself is read in order with nothing fixed.
        let plan = indexes.ordered_plan(None, &fields, 0).expect("a plan");
        assert!(plan.whole_clause);
    }

    #[test]
    fn a_predicate_the_range_does_not_hold_is_reported() {
        let (indexes, fields) = two_column_index(&[(1, 10, 3)]);
        // `b = 10` while ordering by `a`: the walk of `a` does not narrow by it.
        let plan = indexes.ordered_plan(Some(&eq(1, 10)), &fields, 0).expect("a plan");
        assert!(!plan.whole_clause);
        let either = MaskExpr::Or(vec![eq(0, 1), eq(0, 2)]);
        let plan = indexes.ordered_plan(Some(&either), &fields, 0).expect("a plan");
        assert!(!plan.whole_clause);
    }

    #[test]
    fn a_conjunction_inside_the_conjunction_is_read_through() {
        let (indexes, fields) = two_column_index(&[(1, 10, 3), (1, 20, 4), (2, 5, 1)]);
        let nested = MaskExpr::And(vec![MaskExpr::And(vec![eq(0, 1), MaskExpr::All]), MaskExpr::And(vec![cmp(1, SargOp::Ge, 20)])]);
        let plan = indexes.ordered_plan(Some(&nested), &fields, 1).expect("a plan");
        assert!(plan.whole_clause);
        let w = plan.window(false, 10).unwrap();
        assert_eq!(w.slots, vec![4]);
        assert!(w.exhausted);
    }

    /// A keyset as the text path writes a row comparison: every branch
    /// bounds the ordered column, and the walk starts at the weakest bound.
    #[test]
    fn a_disjunction_bounds_the_walk_by_its_weakest_branch() {
        let (indexes, fields) = two_column_index(&[(1, 10, 3), (1, 20, 4), (1, 30, 7), (1, 40, 8), (2, 5, 1)]);
        // a = 1 AND (b > 20 OR (b = 20 AND <something else>))
        let keyset = MaskExpr::And(vec![eq(0, 1), MaskExpr::Or(vec![cmp(1, SargOp::Gt, 20), MaskExpr::And(vec![eq(1, 20)])])]);
        let plan = indexes.ordered_plan(Some(&keyset), &fields, 1).expect("a plan");
        assert!(!plan.whole_clause && plan.narrowed);
        let w = plan.window(false, 10).unwrap();
        assert_eq!(w.slots, vec![4, 7, 8]);
        // Downwards: b < 30 OR b = 30.
        let before = MaskExpr::And(vec![eq(0, 1), MaskExpr::Or(vec![cmp(1, SargOp::Lt, 30), eq(1, 30)])]);
        let plan = indexes.ordered_plan(Some(&before), &fields, 1).expect("a plan");
        assert_eq!(plan.window(true, 10).unwrap().slots, vec![7, 4, 3]);
        // A branch that does not bound the column bounds nothing.
        let open = MaskExpr::And(vec![eq(0, 1), MaskExpr::Or(vec![cmp(1, SargOp::Gt, 20), eq(0, 1)])]);
        let plan = indexes.ordered_plan(Some(&open), &fields, 1).expect("a plan");
        assert_eq!(plan.window(false, 10).unwrap().slots.len(), 4);
    }

    #[test]
    fn an_unkeyed_slot_refuses_the_window() {
        let (indexes, fields) = two_column_index(&[(1, 10, 3)]);
        let plan = indexes.ordered_plan(Some(&eq(0, 1)), &fields, 1).expect("a plan");
        assert!(plan.window(false, 10).is_some());
        let ticket = test_mint();
        indexes.list[0].insert(Proof::from(&ticket), 5, None);
        assert!(plan.window(false, 10).is_none());
    }

    #[test]
    fn an_empty_range_is_an_exhausted_window() {
        let (indexes, fields) = two_column_index(&[(1, 10, 3)]);
        let expr = MaskExpr::And(vec![eq(0, 1), cmp(1, SargOp::Gt, 50), cmp(1, SargOp::Lt, 20)]);
        let plan = indexes.ordered_plan(Some(&expr), &fields, 1).expect("a plan");
        let w = plan.window(false, 10).unwrap();
        assert!(w.slots.is_empty() && w.exhausted);
    }
}
