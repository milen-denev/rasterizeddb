//! The planner never returns less than the true matches.
//!
//! Random rows go into B-tree, hash and composite indexes. Random predicate
//! trees (equalities, ranges, `AND`, `OR`) are planned, and every slot that
//! truly matches by the engine's own comparison must be among the
//! candidates. Extra candidates are allowed; a missing one is the bug this
//! module exists to prevent.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::*;
use crate::core::filter::SargOp;
use crate::core::filter::sarg::{MaskExpr, SargPredicate};
use crate::core::index_store::gate::{Proof, test_mint};
use crate::core::processor::transformer::ComparerOperation;
use crate::core::row::logical::perform_comparison_operation;
use crate::core::row::schema::SchemaField;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Columns: 0 = I64 (small range, many duplicates), 1 = STRING (short, with
/// prefixes and NUL bytes), 2 = F64 (with NaN and -0).
fn fields() -> Vec<SchemaField> {
    vec![
        SchemaField::new("n".into(), DbType::I64, 8, 0, 0, false),
        SchemaField::new("s".into(), DbType::STRING, 12, 8, 1, false),
        SchemaField::new("f".into(), DbType::F64, 8, 20, 2, false),
    ]
}

fn value(r: &mut Rng, col: u32) -> Vec<u8> {
    match col {
        0 => ((r.below(41) as i64) - 20).to_le_bytes().to_vec(),
        1 => {
            let n = r.below(4) as usize;
            (0..n).map(|_| [b'a', b'b', 0u8, 0xFF][r.below(4) as usize]).collect()
        }
        _ => {
            let specials = [0.0f64, -0.0, f64::NAN, 1.5, -1.5, 2.0, f64::INFINITY];
            specials[r.below(specials.len() as u64) as usize].to_le_bytes().to_vec()
        }
    }
}

fn ty(col: u32) -> DbType {
    match col {
        0 => DbType::I64,
        1 => DbType::STRING,
        _ => DbType::F64,
    }
}

fn matches(row: &[Vec<u8>], p: &SargPredicate) -> bool {
    let op = match p.op {
        SargOp::Eq => ComparerOperation::Equals,
        SargOp::Gt => ComparerOperation::Greater,
        SargOp::Ge => ComparerOperation::GreaterOrEquals,
        SargOp::Lt => ComparerOperation::Less,
        SargOp::Le => ComparerOperation::LessOrEquals,
    };
    perform_comparison_operation(&row[p.write_order as usize], &p.value, &ty(p.write_order), &op).unwrap()
}

fn eval(row: &[Vec<u8>], e: &MaskExpr) -> bool {
    match e {
        MaskExpr::All => true,
        MaskExpr::Pred(p) => matches(row, p),
        MaskExpr::And(v) => v.iter().all(|c| eval(row, c)),
        MaskExpr::Or(v) => v.iter().any(|c| eval(row, c)),
    }
}

fn pred(r: &mut Rng) -> MaskExpr {
    let col = r.below(3) as u32;
    let op = [SargOp::Eq, SargOp::Eq, SargOp::Gt, SargOp::Ge, SargOp::Lt, SargOp::Le][r.below(6) as usize];
    MaskExpr::Pred(SargPredicate {
        write_order: col,
        op,
        value: value(r, col),
    })
}

fn expr(r: &mut Rng, depth: u32) -> MaskExpr {
    if depth == 0 || r.below(3) == 0 {
        return pred(r);
    }
    let n = 2 + r.below(2) as usize;
    let kids = (0..n).map(|_| expr(r, depth - 1)).collect();
    if r.below(2) == 0 { MaskExpr::And(kids) } else { MaskExpr::Or(kids) }
}

fn index(name: &str, method: Method, columns: &[u32]) -> Arc<LiveIndex> {
    Arc::new(LiveIndex::new(
        IndexDecl {
            name: name.into(),
            method,
            unique: false,
            columns: columns.to_vec(),
            is_deleted: false,
        },
        columns.iter().map(|c| (*c, ty(*c))).collect(),
        false,
    ))
}

#[test]
fn candidates_are_always_a_superset_of_the_matches() {
    superset_with(&|name, method, columns| index(name, method, columns), false);
}

/// The same, paged with budgets so small that every layout spills, writes
/// and merges runs while it is being read, under key changes and vacuum's
/// forgets (docs/disk-indexes.md): a paged index may list too much, never
/// too little.
#[test]
fn paged_candidates_are_always_a_superset_of_the_matches() {
    let dir = tempfile::tempdir().unwrap();
    let placement = paged::Placement::for_table(dir.path(), "t");
    let budgets = paged::Budgets { delta_bytes: 512, block_bytes: 128, runs_max: 3 };
    let make = |name: &str, method: Method, columns: &[u32]| {
        Arc::new(LiveIndex::new_paged(
            IndexDecl { name: name.into(), method, unique: false, columns: columns.to_vec(), is_deleted: false },
            columns.iter().map(|c| (*c, ty(*c))).collect(),
            &placement,
            budgets,
        ))
    };
    superset_with(&make, true);
}

fn superset_with(make: &dyn Fn(&str, Method, &[u32]) -> Arc<LiveIndex>, churn: bool) {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let schema: Vec<SchemaField> = fields();
    let mut r = Rng(0xDEAD_BEEF);
    // Several index layouts, so every planner branch is reached: whole-key
    // hash, single-column B-trees, composite B-trees led by each type.
    let layouts: Vec<Vec<Arc<LiveIndex>>> = vec![
        vec![make("n_bt", Method::BTree, &[0])],
        vec![make("s_bt", Method::BTree, &[1]), make("f_h", Method::Hash, &[2])],
        vec![make("ns_bt", Method::BTree, &[0, 1])],
        vec![make("sn_bt", Method::BTree, &[1, 0]), make("n_h", Method::Hash, &[0])],
        vec![make("fs_bt", Method::BTree, &[2, 1]), make("nsf_h", Method::Hash, &[0, 1, 2])],
        // Whole keys on every column, so a conjunction's answer from one is
        // filtered by the others (step 3).
        vec![
            make("n_h", Method::Hash, &[0]),
            make("s_bt", Method::BTree, &[1]),
            make("f_h", Method::Hash, &[2]),
            make("n_bt", Method::BTree, &[0]),
        ],
    ];
    for layout in layouts {
        let indexes = TableIndexes::new(layout);
        let mut rows: Vec<Option<Vec<Vec<u8>>>> =
            (0..400).map(|_| Some((0..3).map(|c| value(&mut r, c)).collect())).collect();
        // Slots in a shuffled order, as concurrent writers deliver them, and
        // one in twenty unkeyed in each index: a slot whose key could not be
        // built must come back from every lookup of that index.
        let mut order: Vec<usize> = (0..rows.len()).collect();
        for i in (1..order.len()).rev() {
            order.swap(i, r.below(i as u64 + 1) as usize);
        }
        for &slot in &order {
            let row = rows[slot].as_ref().unwrap();
            for ix in &indexes.list {
                let key = if r.below(20) == 0 { None } else { ix.key_of(|wo| Some(row[wo as usize].as_slice())) };
                ix.insert(proof, slot as u64, key);
            }
        }
        let mut used = 0;
        for round in 0..3_000 {
            if churn && round % 10 == 0 {
                let slot = r.below(rows.len() as u64) as usize;
                if let Some(old) = rows[slot].clone() {
                    if r.below(4) == 0 {
                        // Vacuum retires the version for everyone.
                        for ix in &indexes.list {
                            let key = ix.key_of(|wo| Some(old[wo as usize].as_slice()));
                            ix.forget(proof, slot as u64, key.as_deref());
                        }
                        rows[slot] = None;
                    } else {
                        // An in-place update: the new key in, the old one out.
                        let new: Vec<Vec<u8>> = (0..3).map(|c| value(&mut r, c)).collect();
                        for ix in &indexes.list {
                            let old_key = ix.key_of(|wo| Some(old[wo as usize].as_slice()));
                            let new_key = ix.key_of(|wo| Some(new[wo as usize].as_slice()));
                            if old_key != new_key {
                                ix.insert(proof, slot as u64, new_key);
                                if let Some(k) = old_key {
                                    ix.remove(proof, slot as u64, &k);
                                }
                            }
                        }
                        rows[slot] = Some(new);
                    }
                }
            }
            let e = expr(&mut r, 3);
            // A small cap as well: a broad key declined in step 1 is still a
            // filter in step 3.
            let cap = if r.below(3) == 0 { 60 } else { usize::MAX };
            let Some(candidates) = indexes.plan(&e, &schema, cap) else {
                continue;
            };
            used += 1;
            for (slot, row) in rows.iter().enumerate() {
                let Some(row) = row else { continue };
                if eval(row, &e) {
                    assert!(
                        candidates.binary_search(&(slot as u64)).is_ok(),
                        "slot {slot} matches {e:?} but the index missed it (row {row:?})"
                    );
                }
            }
        }
        assert!(used > 100, "the planner answered too few queries to test ({used})");
        if churn {
            // The background writer really ran: runs exist on disk.
            assert!(
                indexes.list.iter().any(|ix| ix.paged_disk().is_some_and(|(bytes, _)| bytes > 0)),
                "no run was written; the paged path was not exercised"
            );
        }
    }
}

#[test]
fn removal_and_replacement_keep_the_superset() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let ix = index("n", Method::BTree, &[0]);
    let indexes = TableIndexes::new(vec![ix.clone()]);
    let key = |v: i64| {
        let bytes = v.to_le_bytes();
        ix.key_of(|_| Some(&bytes[..])).unwrap()
    };
    let eq = |v: i64| {
        MaskExpr::Pred(SargPredicate {
            write_order: 0,
            op: SargOp::Eq,
            value: v.to_le_bytes().to_vec(),
        })
    };
    let schema = fields();
    ix.insert(proof, 1, Some(key(5)));
    ix.insert(proof, 2, Some(key(5)));
    assert_eq!(indexes.plan(&eq(5), &schema, 100), Some(vec![1, 2]));
    // In place, 5 -> 7: slot 1 moves.
    ix.insert(proof, 1, Some(key(7)));
    ix.remove(proof, 1, &key(5));
    assert_eq!(indexes.plan(&eq(5), &schema, 100), Some(vec![2]));
    assert_eq!(indexes.plan(&eq(7), &schema, 100), Some(vec![1]));
    // Removing a pair that is not there is a no-op (a late, repeated forget).
    ix.remove(proof, 2, &key(7));
    assert_eq!(indexes.plan(&eq(5), &schema, 100), Some(vec![2]));
    // Vacuum forgets a reclaimed slot entirely.
    assert!(ix.holds(2));
    ix.forget(proof, 2, Some(&key(5)));
    assert!(!ix.holds(2));
    assert_eq!(indexes.plan(&eq(5), &schema, 100), Some(vec![]));
    // A version with no key is a candidate for every lookup.
    ix.insert(proof, 9, None);
    assert_eq!(indexes.plan(&eq(5), &schema, 100), Some(vec![9]));
    assert_eq!(indexes.plan(&eq(7), &schema, 100), Some(vec![1, 9]));
}

#[test]
fn a_broad_answer_is_declined() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let ix = index("n", Method::BTree, &[0]);
    let indexes = TableIndexes::new(vec![ix.clone()]);
    for slot in 0..1000u64 {
        let bytes = (slot as i64).to_le_bytes();
        ix.insert(proof, slot, ix.key_of(|_| Some(&bytes[..])));
    }
    let gt = MaskExpr::Pred(SargPredicate {
        write_order: 0,
        op: SargOp::Gt,
        value: 10i64.to_le_bytes().to_vec(),
    });
    assert!(indexes.plan(&gt, &fields(), 100).is_none(), "990 candidates over a cap of 100");
    assert_eq!(indexes.plan(&gt, &fields(), 10_000).map(|v| v.len()), Some(989));
}

#[test]
fn hash_answers_only_equality_on_its_whole_key() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let ix = index("ns", Method::Hash, &[0, 1]);
    let indexes = TableIndexes::new(vec![ix.clone()]);
    ix.insert(proof, 3, ix.key_of(|wo| Some(if wo == 0 { &[1, 0, 0, 0, 0, 0, 0, 0][..] } else { b"x" })));
    let p = |wo: u32, op: SargOp, v: &[u8]| {
        MaskExpr::Pred(SargPredicate {
            write_order: wo,
            op,
            value: v.to_vec(),
        })
    };
    let one = 1i64.to_le_bytes();
    // Only one column constrained: a hash cannot help.
    assert!(indexes.plan(&p(0, SargOp::Eq, &one), &fields(), 100).is_none());
    // A range: a hash cannot help.
    let both_range = MaskExpr::And(vec![p(0, SargOp::Gt, &one), p(1, SargOp::Eq, b"x")]);
    assert!(indexes.plan(&both_range, &fields(), 100).is_none());
    // The whole key by equality: one probe.
    let both = MaskExpr::And(vec![p(0, SargOp::Eq, &one), p(1, SargOp::Eq, b"x")]);
    assert_eq!(indexes.plan(&both, &fields(), 100), Some(vec![3]));
}

#[test]
fn method_choice() {
    assert_eq!(choose_method(None, &[DbType::I64]), Ok(Method::BTree));
    assert_eq!(choose_method(None, &[DbType::STRING, DbType::I32]), Ok(Method::BTree));
    assert_eq!(choose_method(None, &[DbType::UUID]), Ok(Method::Hash));
    assert_eq!(choose_method(None, &[DbType::JSONB]), Ok(Method::Hash));
    // A UUID next to an orderable column: a B-tree, since a range on the other
    // column may be asked.
    assert_eq!(choose_method(None, &[DbType::UUID, DbType::DATE]), Ok(Method::BTree));
    assert!(choose_method(Some(Method::BTree), &[DbType::JSONB]).is_err());
    assert!(choose_method(Some(Method::Hash), &[DbType::INTERVAL]).is_err());
    assert!(choose_method(None, &[DbType::INTERVAL]).is_err());
}

#[test]
fn a_composite_btree_ranges_inside_its_equality_prefix() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let strings = ["a", "b", "b\0", "c", "d"];
    let slot_of = |n: i64, j: usize| (n as u64) * strings.len() as u64 + j as u64;
    for (name, cols) in [("ns", [0u32, 1]), ("sn", [1, 0])] {
        let ix = index(name, Method::BTree, &cols);
        let indexes = TableIndexes::new(vec![ix.clone()]);
        for n in 0..10i64 {
            for (j, s) in strings.iter().enumerate() {
                let nb = n.to_le_bytes();
                let key = ix.key_of(|wo| Some(if wo == 0 { &nb[..] } else { s.as_bytes() }));
                ix.insert(proof, slot_of(n, j), key);
            }
        }
        let p = |wo: u32, op: SargOp, v: &[u8]| {
            MaskExpr::Pred(SargPredicate {
                write_order: wo,
                op,
                value: v.to_vec(),
            })
        };
        let three = 3i64.to_le_bytes();
        let five = 5i64.to_le_bytes();
        // Leading column fixed, a range on the next: only that slice.
        let (expr, want): (MaskExpr, Vec<u64>) = if cols[0] == 0 {
            (
                MaskExpr::And(vec![p(0, SargOp::Eq, &three), p(1, SargOp::Gt, b"b")]),
                vec![slot_of(3, 2), slot_of(3, 3), slot_of(3, 4)],
            )
        } else {
            (
                MaskExpr::And(vec![p(1, SargOp::Eq, b"b"), p(0, SargOp::Lt, &five)]),
                (0..5).map(|n| slot_of(n, 1)).collect(),
            )
        };
        assert_eq!(indexes.plan(&expr, &fields(), usize::MAX), Some(want), "{name}");
        // The prefix alone still narrows to it.
        let only_prefix = if cols[0] == 0 { p(0, SargOp::Eq, &three) } else { p(1, SargOp::Eq, b"b") };
        let got = indexes.plan(&only_prefix, &fields(), usize::MAX).unwrap();
        assert_eq!(got.len(), if cols[0] == 0 { strings.len() } else { 10 }, "{name}");
    }
}

/// `doc->>'status' = 'paid' AND id < 5`: the equality is a whole key, but a
/// fifth of the table, and the range on another index is five rows. The
/// smaller answer wins, whether or not the broad one fits under the cap.
#[test]
fn a_broad_whole_key_loses_to_a_narrow_range() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let by_n = index("n", Method::BTree, &[0]);
    let by_s = index("s", Method::BTree, &[1]);
    let indexes = TableIndexes::new(vec![by_n.clone(), by_s.clone()]);
    for slot in 0..1000u64 {
        let nb = (slot as i64).to_le_bytes();
        by_n.insert(proof, slot, by_n.key_of(|_| Some(&nb[..])));
        let s: &[u8] = if slot % 5 == 0 { b"paid" } else { b"new" };
        by_s.insert(proof, slot, by_s.key_of(|_| Some(s)));
    }
    let p = |wo: u32, op: SargOp, v: &[u8]| {
        MaskExpr::Pred(SargPredicate {
            write_order: wo,
            op,
            value: v.to_vec(),
        })
    };
    let fifty = 50i64.to_le_bytes();
    let both = MaskExpr::And(vec![p(1, SargOp::Eq, b"paid"), p(0, SargOp::Lt, &fifty)]);
    // The range, filtered by the broad key without reading its list: slots
    // under fifty that are 'paid'.
    let want: Vec<u64> = (0..50).filter(|s| s % 5 == 0).collect();
    // The broad key fits: still the range.
    assert_eq!(indexes.plan(&both, &fields(), usize::MAX), Some(want.clone()));
    // The broad key is over the cap: the range.
    assert_eq!(indexes.plan(&both, &fields(), 100), Some(want.clone()));
    // A slot whose key could not be built may hold anything: the filter
    // keeps it.
    by_s.insert(proof, 7, None);
    let mut with_unkeyed = want.clone();
    with_unkeyed.push(7);
    with_unkeyed.sort_unstable();
    assert_eq!(indexes.plan(&both, &fields(), 100), Some(with_unkeyed));
    // A selective key beats a broad range.
    let wide = 900i64.to_le_bytes();
    let rare = MaskExpr::And(vec![p(1, SargOp::Eq, b"paid"), p(0, SargOp::Lt, &wide)]);
    // 200 'paid' slots, and slot 7, unkeyed above.
    assert_eq!(indexes.plan(&rare, &fields(), usize::MAX).map(|v| v.len()), Some(201));
    // The key alone, over the cap: declined, not copied and then refused.
    let mut out = Vec::new();
    let key = by_s.key_of(|_| Some(&b"paid"[..])).unwrap();
    assert!(!by_s.lookup_eq(&key, &mut out, 100));
    assert!(out.is_empty(), "{} slots copied before the cap was checked", out.len());
}

/// Two integer columns, each with its own B-tree, over `rows` slots:
/// column 0 is `slot % groups`, column 3 is the slot (see `two_fields`).
fn two_ranged(rows: u64, groups: u64) -> (TableIndexes, Vec<SchemaField>, Arc<LiveIndex>, Arc<LiveIndex>) {
    let two_fields = vec![
        SchemaField::new("g".into(), DbType::I64, 8, 0, 0, false),
        SchemaField::new("t".into(), DbType::I64, 8, 8, 3, false),
    ];
    let make = |name: &str, column: u32| {
        Arc::new(LiveIndex::new(
            IndexDecl { name: name.into(), method: Method::BTree, unique: false, columns: vec![column], is_deleted: false },
            vec![(column, DbType::I64)],
            false,
        ))
    };
    let (by_g, by_t) = (make("g", 0), make("t", 3));
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    for slot in 0..rows {
        let g = ((slot % groups) as i64).to_le_bytes();
        let t = (slot as i64).to_le_bytes();
        by_g.insert(proof, slot, by_g.key_of(|_| Some(&g[..])));
        by_t.insert(proof, slot, by_t.key_of(|_| Some(&t[..])));
    }
    (TableIndexes::new(vec![by_g.clone(), by_t.clone()]), two_fields, by_g, by_t)
}

fn int_pred(wo: u32, op: SargOp, v: i64) -> MaskExpr {
    MaskExpr::Pred(SargPredicate { write_order: wo, op, value: v.to_le_bytes().to_vec() })
}

/// `g < 50 AND t < 2000` over 40,000 rows of 1,000 groups: the `g` range
/// lists 2,000 slots and the `t` range 2,000, and a hundred are in both.
/// Each range leaves most of its index out, so the one not read as the
/// answer narrows it: the candidates are the hundred, not two thousand.
#[test]
fn a_second_range_narrows_the_first() {
    let _switch = estimate::SWITCH_IN_TEST.lock();
    let (indexes, fields, ..) = two_ranged(40_000, 1_000);
    let clause = MaskExpr::And(vec![int_pred(0, SargOp::Lt, 50), int_pred(3, SargOp::Lt, 2_000)]);
    let want: Vec<u64> = (0..2_000u64).filter(|s| s % 1_000 < 50).collect();
    let before = estimate::INTERSECTED.load(Ordering::Relaxed);
    assert_eq!(indexes.plan(&clause, &fields, 5_000), Some(want.clone()));
    assert!(estimate::INTERSECTED.load(Ordering::Relaxed) > before, "the second range was not used");
    // A slot one index could not key may hold anything under it: kept, when
    // the other index lists it.
    let ticket = test_mint();
    indexes.list[0].insert(Proof::from(&ticket), 1_999, None);
    let mut with_unkeyed = want.clone();
    with_unkeyed.push(1_999);
    with_unkeyed.sort_unstable();
    assert_eq!(indexes.plan(&clause, &fields, 5_000), Some(with_unkeyed));
    // A range over most of its index is not read to narrow anything: the
    // answer is the short range as it is.
    let broad = MaskExpr::And(vec![int_pred(0, SargOp::Lt, 50), int_pred(3, SargOp::Lt, 30_000)]);
    let got = indexes.plan(&broad, &fields, 5_000).unwrap();
    assert_eq!(got.len(), 2_001, "the 2,000 under g < 50 and the unkeyed slot");
}

/// The same choice with estimates off and on: the lists differ only by
/// what the second range took out, and both hold every match.
#[test]
fn estimates_change_the_cost_not_the_matches() {
    let _switch = estimate::SWITCH_IN_TEST.lock();
    let (indexes, fields, ..) = two_ranged(30_000, 300);
    let mut r = Rng(0x5eed_1234);
    for round in 0..400 {
        let (g_lo, t_lo) = (r.below(300) as i64, r.below(30_000) as i64);
        let (g_len, t_len) = (1 + r.below(if round % 2 == 0 { 20 } else { 300 }) as i64, 1 + r.below(if round % 3 == 0 { 500 } else { 30_000 }) as i64);
        let clause = MaskExpr::And(vec![
            int_pred(0, SargOp::Ge, g_lo),
            int_pred(0, SargOp::Lt, g_lo + g_len),
            int_pred(3, SargOp::Ge, t_lo),
            int_pred(3, SargOp::Lt, t_lo + t_len),
        ]);
        let matches: Vec<u64> = (0..30_000u64)
            .filter(|s| {
                let (g, t) = ((s % 300) as i64, *s as i64);
                g >= g_lo && g < g_lo + g_len && t >= t_lo && t < t_lo + t_len
            })
            .collect();
        for on in [true, false] {
            estimate::set_enabled(on);
            let got = indexes.plan(&clause, &fields, 30_000 / 8);
            estimate::set_enabled(true);
            if let Some(got) = got {
                assert!(matches.iter().all(|m| got.binary_search(m).is_ok()), "round {round}, estimates {on}: a match is missing");
            }
        }
    }
}

/// Of two ranges, the one estimated shorter is read, and the other is not
/// read at all when it is far longer: the index order no longer decides
/// what the first read costs.
#[test]
fn the_longer_range_is_not_read() {
    let _switch = estimate::SWITCH_IN_TEST.lock();
    let (indexes, fields, ..) = two_ranged(40_000, 1_000);
    // `g` listed first: 36,000 slots under g < 900; three under t < 3.
    let clause = MaskExpr::And(vec![int_pred(0, SargOp::Lt, 900), int_pred(3, SargOp::Lt, 3)]);
    let before = estimate::SKIPPED.load(Ordering::Relaxed);
    assert_eq!(indexes.plan(&clause, &fields, 5_000), Some(vec![0, 1, 2]));
    assert!(estimate::SKIPPED.load(Ordering::Relaxed) > before, "the long range was read");
    // What the indexes would give, without reading them.
    let preds: Vec<SargPredicate> = [(0u32, SargOp::Lt, 900i64), (3, SargOp::Lt, 3)]
        .iter()
        .map(|(wo, op, v)| SargPredicate { write_order: *wo, op: *op, value: v.to_le_bytes().to_vec() })
        .collect();
    let refs: Vec<&SargPredicate> = preds.iter().collect();
    assert_eq!(indexes.estimate_conjunction(&refs, &fields), Some(3));
    let only_g: Vec<&SargPredicate> = preds.iter().take(1).collect();
    let estimate = indexes.estimate_conjunction(&only_g, &fields).unwrap();
    // Within two buckets, of eight keys of forty slots each.
    assert!(estimate.abs_diff(36_000) <= 640, "{estimate}");
    // A whole key is counted, not estimated.
    let key = SargPredicate { write_order: 0, op: SargOp::Eq, value: 7i64.to_le_bytes().to_vec() };
    assert_eq!(indexes.estimate_conjunction(&[&key], &fields), Some(40));
}

/// A posting list stays sorted and distinct whatever order slots arrive in,
/// and a removal finds its slot by search.
#[test]
fn posting_lists_stay_sorted_and_distinct() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let ix = index("n", Method::BTree, &[0]);
    let hx = index("h", Method::Hash, &[0]);
    let indexes = TableIndexes::new(vec![ix.clone()]);
    let hashes = TableIndexes::new(vec![hx.clone()]);
    let seven = 7i64.to_le_bytes();
    let mut r = Rng(0x5107);
    let mut model = std::collections::BTreeSet::new();
    for _ in 0..2000 {
        let slot = r.below(500);
        if r.below(4) == 0 {
            ix.remove(proof, slot, &ix.key_of(|_| Some(&seven[..])).unwrap());
            hx.remove(proof, slot, &hx.key_of(|_| Some(&seven[..])).unwrap());
            model.remove(&slot);
        } else {
            ix.insert(proof, slot, ix.key_of(|_| Some(&seven[..])));
            hx.insert(proof, slot, hx.key_of(|_| Some(&seven[..])));
            model.insert(slot);
        }
    }
    let eq = MaskExpr::Pred(SargPredicate {
        write_order: 0,
        op: SargOp::Eq,
        value: seven.to_vec(),
    });
    let want: Vec<u64> = model.into_iter().collect();
    for (name, ix, set) in [("btree", &ix, &indexes), ("hash", &hx, &hashes)] {
        let mut raw = Vec::new();
        assert!(ix.lookup_eq(&ix.key_of(|_| Some(&seven[..])).unwrap(), &mut raw, usize::MAX));
        assert_eq!(raw, want, "{name}: the list itself, unsorted by the planner");
        assert_eq!(set.plan(&eq, &fields(), usize::MAX), Some(want.clone()), "{name}");
    }
}

/// `gallop_to` is `partition_point` from a starting position, for every
/// start at or before the answer.
#[test]
fn galloping_finds_what_a_binary_search_finds() {
    let mut r = Rng(0x6a11);
    for _ in 0..2_000 {
        let n = r.below(80) as usize;
        let mut v: Vec<u64> = (0..n).map(|_| r.below(200)).collect();
        v.sort_unstable();
        v.dedup();
        let target = r.below(210);
        let want = v.partition_point(|x| *x < target);
        for from in 0..=want {
            assert_eq!(gallop_to(&v, from, target), want, "{v:?} from {from} to {target}");
        }
    }
}

fn gin_pair() -> (Arc<gin::GinIndex>, Arc<gin::GinIndex>, TableIndexes) {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let decl = |name: &str, method| IndexDecl {
        name: name.into(),
        method,
        unique: false,
        columns: vec![0],
        is_deleted: false,
    };
    let ops = Arc::new(gin::GinIndex::new(decl("ops", Method::GinOps), 0, crate::core::jsonb::GinOpclass::Ops));
    let path = Arc::new(gin::GinIndex::new(decl("path", Method::GinPathOps), 0, crate::core::jsonb::GinOpclass::PathOps));
    // `jsonb_ops` declared first, so a stable sort on the estimate alone
    // would ask it first on a tie.
    let indexes = TableIndexes::with_gin(Vec::new(), vec![ops.clone(), path.clone()]);
    indexes.set_ready(proof, true);
    (ops, path, indexes)
}

fn contains_leaf(q: &str) -> gin::JsonExpr {
    gin::JsonExpr::Leaf {
        column: 0,
        op: gin::JsonOp::Contains(crate::core::jsonb::encode_text(q).unwrap()),
    }
}

/// `{"status":"paid"}` bounds both answers at the `paid` list, but under
/// `jsonb_ops` the walk also has the `status` key list every document is
/// on. Between equal bounds the index with less to read is asked first.
#[test]
fn ties_go_to_the_index_with_less_to_read() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let (_, _, indexes) = gin_pair();
    for slot in 0..500u64 {
        let d = format!(r#"{{"status":"{}","n":{}}}"#, ["paid", "new", "shipped"][(slot % 3) as usize], slot);
        let bytes = crate::core::jsonb::encode_text(&d).unwrap();
        indexes.index_row(proof, slot, &|_| Some(&bytes[..]));
    }
    let gin::JsonExpr::Leaf { op, .. } = contains_leaf(r#"{"status":"paid"}"#) else { unreachable!() };
    let order = indexes.ask_order(0, &op);
    assert_eq!(order[0].0.0, order[1].0.0, "the bounds tie");
    assert_eq!(order[0].1.decl.name, "path", "{:?}", order.iter().map(|o| (o.0, &o.1.decl.name)).collect::<Vec<_>>());
}

/// An answer too broad for a slot list comes back as a bitmap holding the
/// same slots, for one operator and for operators `AND`ed together, and is
/// declined when it would name more than its limit, or when the clause's
/// shape is one the bitmap path does not take.
#[test]
fn broad_gin_answers_come_back_as_bitmaps() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let (_, _, indexes) = gin_pair();
    let n = 2_000u64;
    let mut docs = Vec::new();
    for slot in 0..n {
        let d = match slot % 50 {
            0 => None,
            _ => Some(format!(
                r#"{{"status":"s{}","tags":["t{}"],"n":{}}}"#,
                slot % 5,
                slot % 3,
                slot
            )),
        };
        match &d {
            Some(d) => {
                let bytes = crate::core::jsonb::encode_text(d).unwrap();
                indexes.index_row(proof, slot, &|_| Some(&bytes[..]));
            }
            None => indexes.index_unreadable(proof, slot),
        }
        docs.push(d);
    }
    let bits = |words: &[u64]| -> Vec<u64> {
        let mut out = Vec::new();
        for (w, word) in words.iter().enumerate() {
            let mut b = *word;
            while b != 0 {
                out.push(w as u64 * 64 + b.trailing_zeros() as u64);
                b &= b - 1;
            }
        }
        out
    };
    let contains = |slot: u64, q: &str| -> bool {
        match &docs[slot as usize] {
            None => true, // unreadable: always a candidate
            Some(d) => crate::core::jsonb::contains(
                &crate::core::jsonb::encode_text(d).unwrap(),
                &crate::core::jsonb::encode_text(q).unwrap(),
            )
            .unwrap(),
        }
    };
    let paid = contains_leaf(r#"{"status":"s1"}"#);
    let tagged = contains_leaf(r#"{"tags":["t2"]}"#);
    let cap = 100;
    let cases: Vec<(gin::JsonExpr, Box<dyn Fn(u64) -> bool + '_>)> = vec![
        (paid.clone(), Box::new(|s| contains(s, r#"{"status":"s1"}"#))),
        (
            gin::JsonExpr::And(vec![paid.clone(), tagged.clone()]),
            Box::new(|s| contains(s, r#"{"status":"s1"}"#) && contains(s, r#"{"tags":["t2"]}"#)),
        ),
        (
            gin::JsonExpr::And(vec![gin::JsonExpr::Opaque, tagged.clone()]),
            Box::new(|s| contains(s, r#"{"tags":["t2"]}"#)),
        ),
        // As the rewriter's `NULL` guards leave it.
        (
            gin::JsonExpr::And(vec![
                gin::JsonExpr::And(vec![gin::JsonExpr::Opaque, paid.clone()]),
                gin::JsonExpr::And(vec![gin::JsonExpr::Opaque, tagged.clone()]),
            ]),
            Box::new(|s| contains(s, r#"{"status":"s1"}"#) && contains(s, r#"{"tags":["t2"]}"#)),
        ),
    ];
    for (expr, matches) in cases {
        assert_eq!(indexes.plan_json(&expr, cap), None, "{expr:?} is past the slot-list cap");
        let words = indexes.plan_json_dense(&expr, n, dense_cap(n)).expect("answered as a bitmap");
        let got = bits(&words);
        let all = indexes.plan_json(&expr, usize::MAX).unwrap();
        assert_eq!(got, all, "{expr:?}: the bitmap holds what the slot list holds");
        for slot in 0..n {
            if matches(slot) {
                assert!(got.contains(&slot), "{expr:?} dropped slot {slot}");
            }
        }
    }
    // Most of the table: declined, the scan reads it about as cheaply.
    let most = contains_leaf(r#"{"tags":[]}"#);
    assert!(indexes.plan_json(&most, usize::MAX).is_none_or(|a| a.len() as u64 > n / 2));
    assert_eq!(indexes.plan_json_dense(&most, n, dense_cap(n)), None);
    // A union is a bitmap when every branch answers and it still leaves
    // most of the table out: what the slot list holds, or declined.
    let either = gin::JsonExpr::Or(vec![paid.clone(), tagged.clone()]);
    let listed = indexes.plan_json(&either, usize::MAX).unwrap();
    let as_bits = indexes.plan_json_dense(&either, n, dense_cap(n));
    if listed.len() <= dense_cap(n) {
        assert_eq!(bits(&as_bits.expect("a union under the cap")), listed);
    } else {
        assert_eq!(as_bits, None);
    }
    let blind = gin::JsonExpr::Or(vec![paid.clone(), gin::JsonExpr::Opaque]);
    assert_eq!(indexes.plan_json_dense(&blind, n, dense_cap(n)), None);
}

/// An index over a `#>` path that can name either a key or a position is
/// built. Its declaration used to be stored under a key that did not read back
/// as a path, so it was accepted and never built; a record still in that form
/// is upgraded when loaded.
#[test]
fn a_path_index_over_an_either_step_is_built() {
    use crate::core::rql::path_index::PathIndex;
    let built = |stored: &str| {
        let mut schema = crate::core::row::schema::TableSchema::new("t".into(), false);
        schema.fields.push(SchemaField::new("doc".into(), DbType::JSONB, 8, 0, 0, false));
        let record = PathIndex { name: "ix".into(), path: stored.into(), is_deleted: false };
        schema.path_indexes.push(PathIndex::from_vec(&record.into_vec()).unwrap());
        for_schema(&schema).list.len()
    };
    let key = crate::core::jsonb::parse_path_expression("doc#>>'{a,2}'").unwrap().index_key();
    assert_eq!(built(&key), 1, "declared as {}", key);
    assert_eq!(built("doc->'a'#>'2'"), 1, "a record in the old form");
}

/// A table with one index of every kind the shape covers: an implicit
/// primary key, an implicit unique column, a NUMERIC(10,2) column under a
/// composite B-tree, a hash index, both gin operator classes, and paths with
/// `Key` and `Index` steps. A second document column has no index, for a gin
/// index to move onto. No `#>>` path: since `for_schema` builds one (see
/// [`a_path_index_over_an_either_step_is_built`]) it could be declared here,
/// but the pinned value predates that, and `Either` is covered by
/// [`the_shape_hash_sees_an_either_steps_text`] and
/// [`a_built_either_path_has_the_shape_of_its_steps`] instead.
fn shape_schema() -> crate::core::row::schema::TableSchema {
    use crate::core::row::schema::TableSchema;
    let mut s = TableSchema::new("orders".into(), false);
    let mut price = SchemaField::new("price".into(), DbType::DECIMAL, 16, 8, 1, false);
    price.scale = Some(2);
    s.fields.push(SchemaField::new("id".into(), DbType::I64, 8, 0, 0, false));
    s.fields.push(price);
    s.fields.push(SchemaField::new("email".into(), DbType::STRING, 12, 24, 2, true));
    s.fields.push(SchemaField::new("token".into(), DbType::UUID, 16, 36, 3, false));
    s.fields.push(SchemaField::new("doc".into(), DbType::JSONB, 12, 52, 4, false));
    s.fields.push(SchemaField::new("doc2".into(), DbType::JSONB, 12, 64, 5, false));
    s.primary_key = Some("id".into());
    let decl = |name: &str, method: Method, columns: &[u32]| IndexDecl {
        name: name.into(),
        method,
        unique: false,
        columns: columns.to_vec(),
        is_deleted: false,
    };
    s.secondary_indexes = vec![
        decl("by_price_email", Method::BTree, &[1, 2]),
        decl("by_token", Method::Hash, &[3]),
        decl("doc_ops", Method::GinOps, &[4]),
        decl("doc_path_ops", Method::GinPathOps, &[4]),
    ];
    let path = |name: &str, expr: &str| crate::core::rql::path_index::PathIndex {
        name: name.into(),
        path: crate::core::jsonb::parse_path_expression(expr).unwrap().index_key(),
        is_deleted: false,
    };
    s.path_indexes = vec![
        path("by_k", "doc->'a'->>'k'"),
        path("by_i", "doc->'a'->>1"),
    ];
    s
}

fn shape(s: &crate::core::row::schema::TableSchema) -> u64 {
    shape_of(s)
}

fn path_steps(expr: &str) -> String {
    crate::core::jsonb::parse_path_expression(expr).unwrap().index_key()
}

/// The shape is persisted beside a snapshot, so its value is frozen: a
/// change here is a format change.
#[test]
fn the_shape_hash_is_pinned() {
    let s = shape_schema();
    let built = for_schema(&s);
    assert_eq!((built.list.len(), built.gin.len()), (6, 2), "every kind is in the shape");
    let steps: Vec<_> = built.list.iter().filter_map(|i| i.path.as_ref()).flat_map(|p| p.1.clone()).collect();
    use crate::core::jsonb::Step;
    assert!(steps.iter().any(|s| matches!(s, Step::Key(_))), "{steps:?}");
    assert!(steps.iter().any(|s| matches!(s, Step::Index(_))), "{steps:?}");
    assert_eq!(shape(&s), 0x7dd7_75ac_cf81_1956, "shape_hash moved");
    assert_eq!(either_shape(Step::Either("2".into())), 0x09d8_3f82_d852_b42f, "shape_hash moved");
}

/// The shape of one path index over `doc->'a'` then `last`, built directly so
/// the step's kind can be chosen freely; a declared `#>>` path builds the same
/// index (see [`a_built_either_path_has_the_shape_of_its_steps`]).
fn either_shape(last: crate::core::jsonb::Step) -> u64 {
    let decl = IndexDecl {
        name: "p".into(),
        method: Method::BTree,
        unique: false,
        columns: vec![FIRST_PATH_COLUMN],
        is_deleted: false,
    };
    let steps = vec![crate::core::jsonb::Step::Key("a".into()), last];
    let index = LiveIndex::over_path(decl, FIRST_PATH_COLUMN, 4, steps);
    TableIndexes::new(vec![Arc::new(index)]).shape_hash(&shape_schema().fields)
}

/// A declared `#>>` path is built, and with the shape of the same steps built
/// directly: an `Either` step reaches the shape through `for_schema` too.
#[test]
fn a_built_either_path_has_the_shape_of_its_steps() {
    use crate::core::jsonb::Step;
    let mut s = shape_schema();
    s.primary_key = None;
    s.fields[2].is_unique = false;
    s.secondary_indexes.clear();
    s.path_indexes = vec![crate::core::rql::path_index::PathIndex {
        name: "p".into(),
        path: path_steps("doc#>>'{a,2}'"),
        is_deleted: false,
    }];
    let built = for_schema(&s);
    assert_eq!((built.list.len(), built.gin.len()), (1, 0), "only the path index is built");
    assert_eq!(shape(&s), either_shape(Step::Either("2".into())));
}

/// An `Either` step's text decides which value is keyed, and so does its
/// kind: `#>>'{a,2}'` is neither `->'a'->>'2'` nor `->'a'->>2`.
#[test]
fn the_shape_hash_sees_an_either_steps_text() {
    use crate::core::jsonb::Step;
    let base = either_shape(Step::Either("2".into()));
    for (what, other) in [
        ("either text", Step::Either("3".into())),
        ("key of the same text", Step::Key("2".into())),
        ("index of the same value", Step::Index(2)),
    ] {
        assert_ne!(either_shape(other), base, "{what} did not move the shape");
    }
}

/// Everything that decides an index's entries moves the shape; a name, which
/// decides none, does not.
#[test]
fn the_shape_hash_sees_what_keys_rows_and_no_name() {
    let base = shape(&shape_schema());
    let changed = |what: &str, edit: &dyn Fn(&mut crate::core::row::schema::TableSchema)| {
        let mut s = shape_schema();
        edit(&mut s);
        (what.to_string(), shape(&s))
    };
    let same = [
        changed("table renamed", &|s| s.name = "renamed".into()),
        changed("index renamed", &|s| s.secondary_indexes[1].name = "other".into()),
        changed("path index renamed", &|s| s.path_indexes[0].name = "other".into()),
        changed("column renamed with its key", &|s| {
            s.fields[0].name = "ident".into();
            s.primary_key = Some("ident".into());
        }),
        changed("unindexed column added", &|s| {
            s.fields.push(SchemaField::new("note".into(), DbType::STRING, 12, 76, 6, false))
        }),
    ];
    for (what, h) in same {
        assert_eq!(h, base, "{what} moved the shape");
    }
    let differ = [
        changed("scale", &|s| s.fields[1].scale = Some(3)),
        changed("scale to default", &|s| s.fields[1].scale = None),
        changed("type", &|s| s.fields[0].db_type = DbType::I32),
        changed("method", &|s| s.secondary_indexes[0].method = Method::Hash),
        changed("unique", &|s| s.secondary_indexes[0].unique = true),
        changed("column", &|s| s.secondary_indexes[0].columns = vec![1, 0]),
        changed("order", &|s| s.secondary_indexes.swap(0, 1)),
        changed("opclass", &|s| s.secondary_indexes[3].method = Method::GinOps),
        changed("path step", &|s| s.path_indexes[0].path = path_steps("doc->'a'->>'j'")),
        changed("path step kind", &|s| s.path_indexes[0].path = path_steps("doc->'a'->>0")),
        // `doc->'a'->>1` against `->>0` above: an index's value, not only
        // its kind.
        changed("path index value", &|s| s.path_indexes[1].path = path_steps("doc->'a'->>2")),
        changed("path document column", &|s| s.path_indexes[0].path = path_steps("doc2->'a'->>'k'")),
        changed("gin column", &|s| s.secondary_indexes[2].columns = vec![5]),
        changed("implicit unique column", &|s| s.fields[2].is_unique = false),
        // A declared index over the key column survives the dedup and the
        // implicit one does not: same columns and method, not implicit, not
        // unique.
        changed("dedup survivor", &|s| {
            s.secondary_indexes.insert(
                0,
                IndexDecl {
                    name: "by_id".into(),
                    method: Method::BTree,
                    unique: false,
                    columns: vec![0],
                    is_deleted: false,
                },
            )
        }),
        changed("dropped index", &|s| {
            s.secondary_indexes.remove(1);
        }),
    ];
    let mut seen = vec![base];
    for (what, h) in differ {
        assert!(!seen.contains(&h), "{what} did not move the shape");
        seen.push(h);
    }
}

/// `KEY_LOOKUPS` counts a lookup a column index answered, beside the path
/// and gin counters, so a test can tell an index was consulted.
#[test]
fn a_column_index_answer_is_counted() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let indexes = TableIndexes::new(vec![index("n_bt", Method::BTree, &[0]), index("s_hash", Method::Hash, &[1])]);
    for slot in 0..64u64 {
        let row = [(slot as i64).to_le_bytes().to_vec(), vec![b'a' + (slot % 7) as u8]];
        indexes.index_row(proof, slot, &|wo| row.get(wo as usize).map(|v| v.as_slice()));
    }
    indexes.set_ready(proof, true);
    let pred = |write_order: u32, op: SargOp, value: Vec<u8>| MaskExpr::Pred(SargPredicate { write_order, op, value });
    let cases = [
        (pred(0, SargOp::Eq, 5i64.to_le_bytes().to_vec()), vec![5]),
        (pred(1, SargOp::Eq, vec![b'a']), (0..64).step_by(7).collect()),
        (pred(0, SargOp::Lt, 3i64.to_le_bytes().to_vec()), vec![0, 1, 2]),
    ];
    for (expr, want) in cases {
        let before = KEY_LOOKUPS.load(Ordering::Relaxed);
        let here = KEY_LOOKUPS_HERE.with(|n| n.get());
        assert_eq!(indexes.plan(&expr, &fields(), 4096), Some(want), "{expr:?}");
        // The process-wide count is shared with every other test; this
        // thread's shadow of it sees only this lookup.
        assert_eq!(KEY_LOOKUPS_HERE.with(|n| n.get()), here + 1, "{expr:?} was not counted once");
        assert!(KEY_LOOKUPS.load(Ordering::Relaxed) > before, "{expr:?} missed the process-wide count");
    }
}

// ---------------------------------------------------------------------------
// The sorted stream: what a snapshot captures (hook C3) and loads (hook C9)
// ---------------------------------------------------------------------------

/// What `for_each_sorted` gave, with the stream's order checked on the way:
/// every entry, then the unkeyed slots once, then the presence words once.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Captured {
    entries: Vec<(Vec<u8>, Vec<u64>)>,
    unkeyed: Vec<u64>,
    present: Vec<u64>,
}

fn capture(ix: &LiveIndex) -> Captured {
    let mut c = Captured { entries: Vec::new(), unkeyed: Vec::new(), present: Vec::new() };
    let mut parts = 0; // closing parts seen
    ix.for_each_sorted(|part| -> Result<(), ()> {
        match part {
            Sorted::Entry(key, slots) => {
                assert_eq!(parts, 0, "an entry after the unkeyed slots");
                c.entries.push((key.to_vec(), slots.to_vec()));
            }
            Sorted::Unkeyed(slots) => {
                assert_eq!(parts, 0, "unkeyed slots twice, or after the presence bits");
                c.unkeyed = slots.to_vec();
                parts = 1;
            }
            Sorted::Present(words) => {
                assert_eq!(parts, 1, "presence bits before the unkeyed slots, or twice");
                c.present = words.to_vec();
                parts = 2;
            }
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(parts, 2, "the stream did not end with the presence bits");
    c
}

/// Presence words for a set of slots, without trailing zero words.
fn words_of(slots: impl IntoIterator<Item = u64>) -> Vec<u64> {
    let mut words = Vec::new();
    for s in slots {
        let w = (s / 64) as usize;
        if words.len() <= w {
            words.resize(w + 1, 0);
        }
        words[w] |= 1 << (s % 64);
    }
    words
}

/// What an index should list, kept beside it through every mutator.
#[derive(Default, Clone)]
struct Model {
    entries: std::collections::BTreeMap<Vec<u8>, std::collections::BTreeSet<u64>>,
    unkeyed: std::collections::BTreeSet<u64>,
    present: std::collections::BTreeSet<u64>,
}

impl Model {
    fn captured(&self) -> Captured {
        Captured {
            entries: self.entries.iter().map(|(k, s)| (k.clone(), s.iter().copied().collect())).collect(),
            unkeyed: self.unkeyed.iter().copied().collect(),
            present: words_of(self.present.iter().copied()),
        }
    }
}

/// Rows of an `I64` (0), a short `STRING` (1) and a document (3), with
/// enough distinct values that a stream spans several of `for_each_sorted`'s
/// blocks, and duplicates; a document's `k` is missing or JSON null now and
/// then, which a path index keeps under the empty key.
fn stream_rows(r: &mut Rng, n: usize) -> Vec<Vec<Vec<u8>>> {
    (0..n)
        .map(|_| {
            let doc = match r.below(10) {
                0 => r#"{"other":1}"#.to_string(),
                1 => r#"{"k":null}"#.to_string(),
                _ => format!(r#"{{"k":"v{}"}}"#, r.below(2000)),
            };
            vec![
                ((r.below(2500) as i64) - 1000).to_le_bytes().to_vec(),
                value(r, 1),
                Vec::new(),
                crate::core::jsonb::encode_text(&doc).unwrap(),
            ]
        })
        .collect()
}

/// One index of each kind a snapshot's INDEX section holds: B-tree, hash,
/// composite, and a path into a document.
fn stream_indexes() -> Vec<Arc<LiveIndex>> {
    let path = crate::core::jsonb::parse_path_expression("doc->>'k'").unwrap();
    let decl = IndexDecl {
        name: "k_path".into(),
        method: Method::BTree,
        unique: false,
        columns: vec![FIRST_PATH_COLUMN],
        is_deleted: false,
    };
    vec![
        index("n_bt", Method::BTree, &[0]),
        index("n_h", Method::Hash, &[0]),
        index("ns_bt", Method::BTree, &[0, 1]),
        index("s_h", Method::Hash, &[1]),
        Arc::new(LiveIndex::over_path(decl, FIRST_PATH_COLUMN, 3, path.steps)),
    ]
}

/// Fills `ix` from `rows` through every mutator a table calls, in a
/// shuffled order, keeping `model` beside it: inserts (one in twenty
/// unkeyed), in-place moves to a new key, and forgets with and without the
/// key read back. A forget without its key leaves the entry listed with its
/// presence bit clear, which the stream must still carry.
fn churn(ix: &LiveIndex, rows: &[Vec<Vec<u8>>], r: &mut Rng, proof: Proof<'_>) -> Model {
    let key = |row: &Vec<Vec<u8>>| ix.key_of(|wo| row.get(wo as usize).map(|v| v.as_slice()));
    let mut model = Model::default();
    let mut keys: Vec<Option<KeyBuf>> = vec![None; rows.len()];
    let mut order: Vec<usize> = (0..rows.len()).collect();
    for i in (1..order.len()).rev() {
        order.swap(i, r.below(i as u64 + 1) as usize);
    }
    for &slot in &order {
        let k = if r.below(20) == 0 { None } else { key(&rows[slot]) };
        ix.insert(proof, slot as u64, k.clone());
        match &k {
            Some(k) => model.entries.entry(k.to_vec()).or_default().insert(slot as u64),
            None => model.unkeyed.insert(slot as u64),
        };
        model.present.insert(slot as u64);
        keys[slot] = k;
    }
    for _ in 0..rows.len() / 10 {
        let slot = r.below(rows.len() as u64);
        let s = slot as usize;
        if !model.present.contains(&slot) {
            continue;
        }
        match r.below(3) {
            // In place: the new key first, then the old one goes, as
            // `on_replace` orders it.
            0 => {
                let Some(old) = keys[s].clone() else { continue };
                let new = key(&rows[r.below(rows.len() as u64) as usize]);
                let Some(new) = new.filter(|n| *n != old) else { continue };
                ix.insert(proof, slot, Some(new.clone()));
                ix.remove(proof, slot, &old);
                model.entries.entry(new.to_vec()).or_default().insert(slot);
                let emptied = model.entries.get_mut(old.as_slice()).is_some_and(|set| {
                    set.remove(&slot);
                    set.is_empty()
                });
                if emptied {
                    model.entries.remove(old.as_slice());
                }
                keys[s] = Some(new);
            }
            // Vacuum, with the key read back.
            1 => {
                ix.forget(proof, slot, keys[s].as_deref());
                if let Some(k) = &keys[s] {
                    let emptied = model.entries.get_mut(k.as_slice()).is_some_and(|set| {
                        set.remove(&slot);
                        set.is_empty()
                    });
                    if emptied {
                        model.entries.remove(k.as_slice());
                    }
                }
                model.unkeyed.remove(&slot);
                model.present.remove(&slot);
            }
            // Vacuum, the row unreadable: the entry stays.
            _ => {
                ix.forget(proof, slot, None);
                model.unkeyed.remove(&slot);
                model.present.remove(&slot);
            }
        }
    }
    model
}

/// Slots forgotten together leave what the same slots forgotten one by one
/// leave, with and without their keys, a whole key's list or part of it.
#[test]
fn slots_forgotten_together_are_forgotten_as_one_by_one() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let mut r = Rng(0x5eed_f0f0);
    let rows = stream_rows(&mut r, 3000);
    for (one, many) in stream_indexes().into_iter().zip(stream_indexes()) {
        let few = r.0;
        churn(&one, &rows, &mut Rng(few), proof);
        churn(&many, &rows, &mut Rng(few), proof);
        let mut gone = Vec::new();
        for (slot, row) in rows.iter().enumerate() {
            // The first half whole, of the rest every other one.
            if slot >= rows.len() / 2 && slot % 2 == 0 {
                continue;
            }
            let key = if r.below(10) == 0 { None } else { one.key_of(|wo| row.get(wo as usize).map(|v| v.as_slice())) };
            one.forget(proof, slot as u64, key.as_deref());
            gone.push((key, slot as u64));
        }
        gone.reverse();
        many.forget_many(proof, gone);
        assert_eq!(capture(&one), capture(&many), "{}", one.decl.name);
        for (slot, row) in rows.iter().enumerate() {
            let Some(key) = one.key_of(|wo| row.get(wo as usize).map(|v| v.as_slice())) else { continue };
            assert_eq!(one.slots_for_key(&key), many.slots_for_key(&key), "{} slot {slot}", one.decl.name);
        }
    }
}

/// C3 emits every entry the index lists, in key order and slot order, then
/// the unkeyed slots and the presence bits, over B-tree, hash, composite
/// and path indexes, across many blocks; and filters nothing by presence.
#[test]
fn the_sorted_stream_is_every_entry_in_order() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let mut r = Rng(0x5eed_c3c3);
    let rows = stream_rows(&mut r, 3000);
    for ix in stream_indexes() {
        let model = churn(&ix, &rows, &mut r, proof);
        let got = capture(&ix);
        let name = &ix.decl.name;
        assert!(got.entries.windows(2).all(|w| w[0].0 < w[1].0), "{name}: keys not strictly ascending");
        assert!(
            got.entries.iter().all(|(_, s)| !s.is_empty() && s.windows(2).all(|w| w[0] < w[1])),
            "{name}: a posting list empty, unsorted or repeated"
        );
        assert_eq!(got, model.captured(), "{name}");
        for slot in 0..rows.len() as u64 + 70 {
            let bit = got.present.get((slot / 64) as usize).is_some_and(|w| w & (1 << (slot % 64)) != 0);
            assert_eq!(bit, ix.holds(slot), "{name}: presence of slot {slot}");
        }
        // A forget without its key keeps the entry, and it goes out.
        let unread = got
            .entries
            .iter()
            .flat_map(|(_, s)| s.iter())
            .filter(|s| !ix.holds(**s))
            .count();
        assert!(unread > 0, "{name}: no entry of a slot forgotten without its key was streamed");
        if ix.columns[0].0 == 0 {
            assert!(got.entries.len() > sorted::SORTED_BLOCK, "{name}: too few keys to span blocks");
        }
    }
}

/// Equal contents give equal streams, whatever order they arrived in and
/// whatever hasher a hash index drew: a hash index comes out by key bytes.
/// And a small stream, pinned.
#[test]
fn the_sorted_stream_depends_only_on_the_contents() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let mut r = Rng(0xde7e_c3c3);
    let rows = stream_rows(&mut r, 2500);
    for (ix, again) in stream_indexes().into_iter().zip(stream_indexes()) {
        let model = churn(&ix, &rows, &mut r, proof);
        // The same contents, entries in reverse key and slot order.
        for (key, slots) in model.entries.iter().rev() {
            for slot in slots.iter().rev() {
                again.insert(proof, *slot, Some(KeyBuf::from_slice(key)));
            }
        }
        for slot in model.unkeyed.iter().rev() {
            again.insert(proof, *slot, None);
        }
        for (_, slots) in &model.entries {
            for slot in slots.iter().filter(|s| !model.present.contains(s)) {
                again.forget(proof, *slot, None);
            }
        }
        assert_eq!(capture(&again), capture(&ix), "{}", ix.decl.name);
    }

    for method in [Method::BTree, Method::Hash] {
        let ix = index("pinned", method, &[0]);
        let key = |v: i64| {
            let bytes = v.to_le_bytes();
            ix.key_of(|_| Some(&bytes[..]))
        };
        ix.insert(proof, 3, key(5));
        ix.insert(proof, 1, key(5));
        ix.insert(proof, 2, key(-1));
        ix.insert(proof, 70, None);
        ix.insert(proof, 4, key(9));
        ix.forget(proof, 4, None); // unreadable: listed, not held
        ix.insert(proof, 300, key(9));
        ix.forget(proof, 300, key(9).as_deref()); // gone everywhere
        let hex = |h: &str| (0..h.len()).step_by(2).map(|i| u8::from_str_radix(&h[i..i + 2], 16).unwrap()).collect();
        let want = Captured {
            entries: match method {
                // Ordered: sign-flipped big-endian.
                Method::BTree => vec![
                    (hex("7fffffffffffffff"), vec![2]),
                    (hex("8000000000000005"), vec![1, 3]),
                    (hex("8000000000000009"), vec![4]),
                ],
                // Canonical: the length, then the value's own bytes, so by
                // those bytes -1 sorts last.
                _ => vec![
                    (hex("080000000500000000000000"), vec![1, 3]),
                    (hex("080000000900000000000000"), vec![4]),
                    (hex("08000000ffffffffffffffff"), vec![2]),
                ],
            },
            unkeyed: vec![70],
            // Slots 1, 2, 3 and 70; nothing of 300's word survives.
            present: vec![0b1110, 1 << 6],
        };
        assert_eq!(capture(&ix), want, "{method:?}");
    }
}

/// The stream stops at the first error and hands it back.
#[test]
fn the_sorted_stream_stops_at_an_error() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    for method in [Method::BTree, Method::Hash] {
        let ix = index("e", method, &[0]);
        for slot in 0..3000u64 {
            let bytes = (slot as i64).to_le_bytes();
            ix.insert(proof, slot, ix.key_of(|_| Some(&bytes[..])));
        }
        let mut seen = 0;
        let got = ix.for_each_sorted(|_| {
            seen += 1;
            if seen == 1500 { Err("stop") } else { Ok(()) }
        });
        assert_eq!((got, seen), (Err("stop"), 1500), "{method:?}");
    }
}

/// Inserts land in the middle of a capture, with no seal gate to keep them
/// out: one under a key the sweep has passed, one under a key still ahead,
/// one unkeyed, in every block. The stream must stay a superset in the
/// sense a load relies on: every slot it marks present is findable after
/// the load (listed under a key or unkeyed), so a loaded index never holds
/// a slot no lookup returns. Killed by reading the presence bits after the
/// sweep, as C3 did before B17.
#[test]
fn a_capture_overlapping_inserts_never_holds_a_slot_it_cannot_find() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    for method in [Method::BTree, Method::Hash] {
        let ix = index("mid", method, &[0]);
        let key = |v: i64| {
            let bytes = v.to_le_bytes();
            ix.key_of(|_| Some(&bytes[..]))
        };
        // Keys 0, 2, 4, ...: a mid-stream insert can land between them.
        let n = 3 * sorted::SORTED_BLOCK as u64;
        for slot in 0..n {
            ix.insert(proof, slot, key(2 * slot as i64));
        }
        let mut next = n;
        let mut load = SortedLoad::<KeyBuf>::new(n + 64 * sorted::SORTED_BLOCK as u64);
        let mut seen = 0usize;
        let mut behind = Vec::new();
        ix.for_each_sorted(|part| {
            if let Sorted::Entry(k, _) = part {
                seen += 1;
                if seen % 97 == 0 {
                    // Behind the sweep: the key just streamed, plus one.
                    let passed = i64::from_le_bytes(decode_i64_key(method, k));
                    ix.insert(proof, next, key(passed + 1));
                    behind.push(next);
                    // Ahead of it, and unkeyed.
                    ix.insert(proof, next + 1, key(2 * n as i64 + seen as i64));
                    ix.insert(proof, next + 2, None);
                    next += 3;
                }
            }
            load.push(part)
        })
        .unwrap();
        assert!(behind.len() > 10, "{method:?}: too few inserts landed mid-stream");
        let loaded = index("mid", method, &[0]);
        loaded.load_sorted(proof, load).unwrap();
        let got = capture(&loaded);
        let findable: std::collections::BTreeSet<u64> =
            got.entries.iter().flat_map(|(_, s)| s.iter().copied()).chain(got.unkeyed.iter().copied()).collect();
        let held_not_found: Vec<u64> = (0..next).filter(|s| loaded.holds(*s) && !findable.contains(s)).collect();
        assert!(
            held_not_found.is_empty(),
            "{method:?}: the loaded index holds {} slot(s) no lookup finds, e.g. {:?}",
            held_not_found.len(),
            &held_not_found[..held_not_found.len().min(8)]
        );
        // Everything present before the capture began is held and found.
        for slot in 0..n {
            assert!(loaded.holds(slot), "{method:?}: slot {slot} was present before the capture");
            assert!(loaded.slots_for_key(&key(2 * slot as i64).unwrap()).contains(&slot), "{method:?}: slot {slot}");
        }
    }
}

/// The `i64` an index key over one `I64` column holds, back as its
/// little-endian bytes: B-tree keys are sign-flipped big-endian, hash keys
/// a length and then the value's own bytes.
fn decode_i64_key(method: Method, key: &[u8]) -> [u8; 8] {
    match method {
        Method::BTree => {
            let mut be: [u8; 8] = key.try_into().expect("an ordered i64 key");
            be[0] ^= 0x80;
            i64::from_be_bytes(be).to_le_bytes()
        }
        _ => key[4..12].try_into().expect("a canonical i64 key"),
    }
}

/// Loads `from`'s stream into `into` (hook C9), as a snapshot load does.
fn reload(from: &LiveIndex, into: &LiveIndex, n_slots: u64, proof: Proof<'_>) -> Result<(), SortedReject> {
    let mut load = SortedLoad::<KeyBuf>::new(n_slots);
    from.for_each_sorted(|part| load.push(part))?;
    into.load_sorted(proof, load)
}

/// The layouts of [`candidates_are_always_a_superset_of_the_matches`], built
/// fresh each call.
fn planner_layouts() -> Vec<Vec<Arc<LiveIndex>>> {
    vec![
        vec![index("n_bt", Method::BTree, &[0])],
        vec![index("s_bt", Method::BTree, &[1]), index("f_h", Method::Hash, &[2])],
        vec![index("ns_bt", Method::BTree, &[0, 1])],
        vec![index("sn_bt", Method::BTree, &[1, 0]), index("n_h", Method::Hash, &[0])],
        vec![index("fs_bt", Method::BTree, &[2, 1]), index("nsf_h", Method::Hash, &[0, 1, 2])],
        vec![
            index("n_h", Method::Hash, &[0]),
            index("s_bt", Method::BTree, &[1]),
            index("f_h", Method::Hash, &[2]),
            index("n_bt", Method::BTree, &[0]),
        ],
    ]
}

/// The superset property through a snapshot: indexes filled by inserts,
/// in-place moves and vacuum's forgets are captured (C3) and loaded into
/// fresh ones (C9). Every query is answered by the loaded indexes exactly as
/// by the captured ones, and every live row that matches is among the
/// candidates. A load that dropped an entry, an unkeyed slot or a presence
/// bit fails here.
#[test]
fn a_loaded_index_answers_as_the_one_captured() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let schema: Vec<SchemaField> = fields();
    let mut r = Rng(0xC9C9_0001);
    for (layout, fresh) in planner_layouts().into_iter().zip(planner_layouts()) {
        let indexes = TableIndexes::new(layout);
        let mut rows: Vec<Vec<Vec<u8>>> = (0..400).map(|_| (0..3).map(|c| value(&mut r, c)).collect()).collect();
        let mut order: Vec<usize> = (0..rows.len()).collect();
        for i in (1..order.len()).rev() {
            order.swap(i, r.below(i as u64 + 1) as usize);
        }
        for &slot in &order {
            let row = &rows[slot];
            for ix in &indexes.list {
                let key = if r.below(20) == 0 { None } else { ix.key_of(|wo| Some(row[wo as usize].as_slice())) };
                ix.insert(proof, slot as u64, key);
            }
        }
        // Updated in place: each index moves the slot to its new key.
        for _ in 0..40 {
            let slot = r.below(rows.len() as u64);
            let new: Vec<Vec<u8>> = (0..3).map(|c| value(&mut r, c)).collect();
            for ix in &indexes.list {
                let old = ix.key_of(|wo| Some(rows[slot as usize][wo as usize].as_slice()));
                let key = ix.key_of(|wo| Some(new[wo as usize].as_slice()));
                if old != key {
                    ix.insert(proof, slot, key);
                    if let Some(old) = old {
                        ix.remove(proof, slot, &old);
                    }
                }
            }
            rows[slot as usize] = new;
        }
        // Reclaimed by vacuum, most with their keys read back, some not.
        let mut live = vec![true; rows.len()];
        for _ in 0..60 {
            let slot = r.below(rows.len() as u64);
            let row = rows[slot as usize].clone();
            let get = |wo: u32| row.get(wo as usize).map(|v| v.as_slice());
            indexes.forget(proof, slot, if r.below(4) == 0 { None } else { Some(&get) });
            live[slot as usize] = false;
        }
        let loaded = TableIndexes::new(fresh);
        for (from, into) in indexes.list.iter().zip(&loaded.list) {
            reload(from, into, rows.len() as u64, proof).unwrap();
        }
        // Every query for the superset first, then each answer against the
        // captured indexes' own.
        let queries: Vec<(MaskExpr, usize)> =
            (0..3_000).map(|_| (expr(&mut r, 3), if r.below(3) == 0 { 60 } else { usize::MAX })).collect();
        let mut used = 0;
        for (e, cap) in &queries {
            let Some(candidates) = loaded.plan(e, &schema, *cap) else {
                continue;
            };
            used += 1;
            for (slot, row) in rows.iter().enumerate() {
                if live[slot] && eval(row, e) {
                    assert!(
                        candidates.binary_search(&(slot as u64)).is_ok(),
                        "slot {slot} matches {e:?} but the loaded index missed it (row {row:?})"
                    );
                }
            }
        }
        // With estimates off: a loaded index's histogram is built from what
        // it holds now, the captured one's from what it held when built, so
        // with them on the two may read different lists (both supersets,
        // checked above for the loaded one).
        {
            let _switch = estimate::SWITCH_IN_TEST.lock();
            estimate::set_enabled(false);
            let same = queries.iter().find(|(e, cap)| loaded.plan(e, &schema, *cap) != indexes.plan(e, &schema, *cap));
            estimate::set_enabled(true);
            assert!(same.is_none(), "{:?}: answered differently after a load", same.map(|q| &q.0));
        }
        assert!(used > 100, "the planner answered too few queries to test ({used})");
        for slot in 0..rows.len() as u64 + 64 {
            assert_eq!(loaded.holds(slot), indexes.holds(slot), "slot {slot}: presence after a load");
        }
        for (from, into) in indexes.list.iter().zip(&loaded.list) {
            assert_eq!(capture(into), capture(from), "{}: restored", from.decl.name);
        }
    }
}

/// The same over the stream tests' indexes, a path index among them, with
/// a key per document and many duplicates: every key's slots, every range,
/// and every presence bit come back as captured.
#[test]
fn every_lookup_of_a_loaded_index_is_the_captured_ones() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let mut r = Rng(0xC9C9_0002);
    let rows = stream_rows(&mut r, 3000);
    for (ix, into) in stream_indexes().into_iter().zip(stream_indexes()) {
        let name = ix.decl.name.clone();
        churn(&ix, &rows, &mut r, proof);
        reload(&ix, &into, rows.len() as u64, proof).unwrap();
        let captured = capture(&ix);
        assert_eq!(capture(&into), captured, "{name}");
        assert_eq!(into.sizes(), ix.sizes(), "{name}");
        // Equality on every key held, and on keys held nowhere.
        for (key, _) in &captured.entries {
            assert_eq!(into.slots_for_key(key), ix.slots_for_key(key), "{name}: {key:?}");
        }
        assert_eq!(into.slots_for_key(b"\x01absent"), ix.slots_for_key(b"\x01absent"), "{name}");
        // Ranges between keys held, open and closed, both ends.
        if ix.method() == Method::BTree {
            for _ in 0..500 {
                let pick = |r: &mut Rng| captured.entries[r.below(captured.entries.len() as u64) as usize].0.clone();
                let (a, b) = (pick(&mut r), pick(&mut r));
                let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
                let bound = |v: &[u8], r: &mut Rng| match r.below(3) {
                    0 => Bound::Included(v.to_vec()),
                    1 => Bound::Excluded(v.to_vec()),
                    _ => Bound::Unbounded,
                };
                let (lo, hi) = (bound(&lo, &mut r), bound(&hi, &mut r));
                let range = |i: &LiveIndex| {
                    let mut out = Vec::new();
                    assert!(i.lookup_range(lo.as_ref().map(|v| v.as_slice()), hi.as_ref().map(|v| v.as_slice()), &mut out, usize::MAX));
                    out.sort_unstable();
                    out
                };
                assert_eq!(range(&into), range(&ix), "{name}: {lo:?}..{hi:?}");
            }
        }
        for slot in 0..rows.len() as u64 + 64 {
            assert_eq!(into.holds(slot), ix.holds(slot), "{name}: slot {slot}");
        }
    }
}

/// The parts of a stream, owned, so a test can break one.
#[derive(Debug, Clone)]
enum Part {
    Entry(Vec<u8>, Vec<u64>),
    Unkeyed(Vec<u64>),
    Present(Vec<u64>),
}

impl Part {
    fn sorted(&self) -> Sorted<'_, &[u8]> {
        match self {
            Part::Entry(k, s) => Sorted::Entry(k, s),
            Part::Unkeyed(s) => Sorted::Unkeyed(s),
            Part::Present(w) => Sorted::Present(w),
        }
    }
}

fn parts_of(c: &Captured) -> Vec<Part> {
    let mut parts: Vec<Part> = c.entries.iter().map(|(k, s)| Part::Entry(k.clone(), s.clone())).collect();
    parts.push(Part::Unkeyed(c.unkeyed.clone()));
    parts.push(Part::Present(c.present.clone()));
    parts
}

/// The stream's rules, written out apart from `SortedLoad`, for the fuzz
/// test to judge it by.
fn well_formed(parts: &[Part], n_slots: u64) -> bool {
    let ascending = |s: &[u64]| s.windows(2).all(|w| w[0] < w[1]) && s.last().is_none_or(|l| *l < n_slots);
    let mut last_key: Option<&Vec<u8>> = None;
    let mut stage = 0;
    for p in parts {
        match p {
            Part::Entry(k, s) => {
                if stage != 0 || s.is_empty() || !ascending(s) || last_key.is_some_and(|l| l >= k) {
                    return false;
                }
                last_key = Some(k);
            }
            Part::Unkeyed(s) => {
                if stage != 0 || !ascending(s) {
                    return false;
                }
                stage = 1;
            }
            Part::Present(w) => {
                let past = (0..w.len() * 64).any(|b| w[b / 64] & (1 << (b % 64)) != 0 && b as u64 >= n_slots);
                if stage != 1 || past {
                    return false;
                }
                stage = 2;
            }
        }
    }
    stage == 2
}

/// Breaks a stream the ways rot and a bad writer would.
fn break_stream(parts: &mut Vec<Part>, r: &mut Rng, n_slots: u64) {
    let n = parts.len();
    let at = r.below(n as u64) as usize;
    match r.below(12) {
        0 if n > 1 => {
            let b = r.below(n as u64) as usize;
            parts.swap(at, b);
        }
        1 => {
            let p = parts[at].clone();
            parts.insert(at, p);
        }
        2 => {
            parts.remove(at);
        }
        3 => parts.truncate(at),
        4 => match &mut parts[at] {
            Part::Entry(k, _) if !k.is_empty() => {
                let i = r.below(k.len() as u64) as usize;
                k[i] ^= 1 << r.below(8);
            }
            Part::Entry(k, _) => k.push(r.below(256) as u8),
            Part::Unkeyed(s) | Part::Present(s) => s.push(r.below(n_slots + 8)),
        },
        5 => match &mut parts[at] {
            Part::Entry(_, s) | Part::Unkeyed(s) | Part::Present(s) if !s.is_empty() => {
                let i = r.below(s.len() as u64) as usize;
                s[i] = s[i].wrapping_add(r.below(5)).wrapping_sub(2);
            }
            _ => {}
        },
        6 => match &mut parts[at] {
            Part::Entry(_, s) | Part::Unkeyed(s) => s.clear(),
            Part::Present(w) => w.push(1),
        },
        7 => match &mut parts[at] {
            Part::Entry(_, s) | Part::Unkeyed(s) if !s.is_empty() => {
                let i = r.below(s.len() as u64) as usize;
                s.insert(i, s[i]);
            }
            _ => {}
        },
        8 => match &mut parts[at] {
            Part::Entry(_, s) | Part::Unkeyed(s) => s.push(n_slots + r.below(3)),
            Part::Present(w) => {
                let bit = n_slots + r.below(130);
                let word = (bit / 64) as usize;
                if w.len() <= word {
                    w.resize(word + 1, 0);
                }
                w[word] |= 1 << (bit % 64);
            }
        },
        9 => parts.push(Part::Entry(vec![0xFF; 3], vec![0])),
        10 => {
            let p = parts.remove(at);
            let to = r.below(parts.len() as u64 + 1) as usize;
            parts.insert(to, p);
        }
        // A harmless change the rules allow: a trailing zero word.
        _ => {
            if let Some(Part::Present(w)) = parts.last_mut() {
                w.push(0);
            }
        }
    }
}

/// A stream broken any way is refused, never panics, and never leaves part
/// of itself behind: the index is what it was, entry for entry. A stream
/// the rules accept loads whole, added to what was there. Judged against
/// [`well_formed`], written apart from `SortedLoad`.
#[test]
fn a_broken_stream_is_refused_and_loads_nothing() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let mut r = Rng(0xC9C9_0003);
    let n_slots = 700u64;
    let rows: Vec<Vec<Vec<u8>>> = (0..n_slots as usize)
        .map(|_| vec![(r.below(300) as i64).to_le_bytes().to_vec(), value(&mut r, 1)])
        .collect();
    let (mut refused, mut taken) = (0, 0);
    for method in [Method::BTree, Method::Hash] {
        let source = index("src", method, &[0]);
        churn(&source, &rows, &mut r, proof);
        let captured = capture(&source);
        for case in 0..1500 {
            let mut parts = parts_of(&captured);
            for _ in 0..1 + r.below(3) {
                if parts.is_empty() {
                    break;
                }
                break_stream(&mut parts, &mut r, n_slots);
            }
            // Half into a fresh index, half into one already holding some
            // entries, which the load must add to.
            let target = index("dst", method, &[0]);
            if case % 2 == 1 {
                for slot in (0..n_slots).step_by(37) {
                    let bytes = (slot as i64 % 50).to_le_bytes();
                    target.insert(proof, slot, target.key_of(|_| Some(&bytes[..])));
                }
                target.insert(proof, 5, None);
                target.forget(proof, 74, None);
            }
            let before = capture(&target);
            let mut load = SortedLoad::<KeyBuf>::new(n_slots);
            let result = parts
                .iter()
                .try_for_each(|p| load.push(p.sorted()))
                .and_then(|()| target.load_sorted(proof, load));
            assert_eq!(result.is_ok(), well_formed(&parts, n_slots), "{method:?} case {case}: {result:?}");
            let after = capture(&target);
            if result.is_err() {
                refused += 1;
                assert_eq!(after, before, "{method:?} case {case}: a refused stream changed the index");
                continue;
            }
            taken += 1;
            // Accepted: the union of what was there and what was loaded.
            let mut want = std::collections::BTreeMap::<Vec<u8>, std::collections::BTreeSet<u64>>::new();
            let mut unkeyed: std::collections::BTreeSet<u64> = before.unkeyed.iter().copied().collect();
            let mut present = before.present.clone();
            for (k, s) in &before.entries {
                want.entry(k.clone()).or_default().extend(s);
            }
            for p in &parts {
                match p {
                    Part::Entry(k, s) => want.entry(k.clone()).or_default().extend(s),
                    Part::Unkeyed(s) => unkeyed.extend(s),
                    Part::Present(w) => {
                        if present.len() < w.len() {
                            present.resize(w.len(), 0);
                        }
                        for (h, l) in present.iter_mut().zip(w) {
                            *h |= *l;
                        }
                    }
                }
            }
            let want = Captured {
                entries: want.into_iter().map(|(k, s)| (k, s.into_iter().collect())).collect(),
                unkeyed: unkeyed.into_iter().collect(),
                present: sorted::trimmed(&present).to_vec(),
            };
            assert_eq!(after, want, "{method:?} case {case}: not the union");
        }
    }
    assert!(refused > 1000 && taken > 100, "the fuzz missed one side: {refused} refused, {taken} taken");
}

/// A load is a mutation the census (V3) records at the structure it fills,
/// under the proof it was given, refused or not; a capture changes nothing
/// and records nothing.
#[test]
fn a_load_is_a_mutation_the_census_sees_and_a_capture_is_not() {
    use crate::core::index_store::census::{Census, Event};
    use crate::core::jsonb::GinOpclass;
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let gin_decl = IndexDecl {
        name: "g".into(),
        method: Method::GinOps,
        unique: false,
        columns: vec![3],
        is_deleted: false,
    };
    let (ix, into, refused) = (index("c", Method::BTree, &[0]), index("c", Method::BTree, &[0]), index("c", Method::Hash, &[0]));
    let (g, ginto) = (gin::GinIndex::new(gin_decl.clone(), 3, GinOpclass::Ops), gin::GinIndex::new(gin_decl, 3, GinOpclass::Ops));
    for slot in 0..10u64 {
        let bytes = (slot as i64).to_le_bytes();
        ix.insert(proof, slot, ix.key_of(|_| Some(&bytes[..])));
        g.insert(proof, slot, Some(&crate::core::jsonb::encode_text(&format!(r#"{{"n":{slot}}}"#)).unwrap()));
    }
    let census = Census::start();
    reload(&ix, &into, 10, proof).unwrap();
    let mut load = SortedLoad::<u64>::new(10);
    g.for_each_sorted(|part| load.push(part)).unwrap();
    ginto.load_sorted(proof, load).unwrap();
    assert!(refused.load_sorted(proof, SortedLoad::new(10)).is_err());
    let events = census.finish();
    let addr = |p: *const ()| p as usize;
    let recorded = |at: usize, name: &str| {
        events.iter().any(|e| matches!(e, Event::Mutation { at: a, what, .. } if *a == at && *what == name))
    };
    assert!(recorded(addr(&*into as *const LiveIndex as *const ()), "LiveIndex::load_sorted"));
    assert!(recorded(addr(&*refused as *const LiveIndex as *const ()), "LiveIndex::load_sorted"));
    assert!(recorded(addr(&ginto as *const gin::GinIndex as *const ()), "GinIndex::load_sorted"));
    let read = [addr(&*ix as *const LiveIndex as *const ()), addr(&g as *const gin::GinIndex as *const ())];
    assert!(
        !events.iter().any(|e| matches!(e, Event::Mutation { at, .. } if read.contains(at))),
        "a capture recorded a mutation"
    );
}

/// A B-tree map built from several runs (a load from a chunked section)
/// answers every read as one `BTreeMap` with the same entries does, before
/// and after writes land in each shard: point reads, ranges that start,
/// end or sit exactly on a shard's bound, ranges over every shard, inserts
/// below the first bound and above the last, removals that empty a key,
/// and `clear`. Keys are drawn from a small alphabet so they hit the bounds.
#[test]
fn a_map_built_from_runs_reads_as_one_map() {
    let mut rng = Rng(0x5a4d_ed01);
    let key = |r: &mut Rng| -> KeyBuf { KeyBuf::from_vec((0..1 + r.below(3)).map(|_| b'a' + r.below(6) as u8).collect()) };
    for round in 0..60 {
        let mut model: BTreeMap<KeyBuf, Slots> = BTreeMap::new();
        for _ in 0..r_below(&mut rng, 150) {
            model.entry(key(&mut rng)).or_default().push(rng.next() % 1000);
        }
        for slots in model.values_mut() {
            slots.sort_unstable();
            slots.dedup();
        }
        // Cut the sorted entries into runs of random lengths, some empty.
        let all: Vec<(KeyBuf, Slots)> = model.iter().map(|(k, s)| (k.clone(), s.clone())).collect();
        let mut runs = Vec::new();
        let mut at = 0;
        while at < all.len() {
            let n = (rng.below(12) as usize).min(all.len() - at);
            runs.push(all[at..at + n].to_vec());
            at += n;
        }
        let mut ranged = Ranged::from_runs(runs, 1 + (round % 4) as usize);
        let probe = |ranged: &Ranged, model: &BTreeMap<KeyBuf, Slots>, rng: &mut Rng, what: &str| {
            assert_eq!(ranged.len(), model.len(), "{what}: len");
            assert_eq!(ranged.is_empty(), model.is_empty(), "{what}: is_empty");
            let got: Vec<_> = ranged.range(Bound::Unbounded, Bound::Unbounded).collect();
            assert_eq!(got, model.iter().collect::<Vec<_>>(), "{what}: everything");
            for _ in 0..40 {
                let k = key(rng);
                assert_eq!(ranged.get(&k), model.get(&k), "{what}: get {k:?}");
                let (a, b) = (key(rng), key(rng));
                let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
                fn bound<'k>(k: &'k KeyBuf, r: &mut Rng) -> Bound<&'k [u8]> {
                    match r.below(3) {
                        0 => Bound::Included(k.as_slice()),
                        1 => Bound::Excluded(k.as_slice()),
                        _ => Bound::Unbounded,
                    }
                }
                let (lb, hb) = (bound(&lo, rng), bound(&hi, rng));
                if lo == hi && (matches!(lb, Bound::Excluded(_)) || matches!(hb, Bound::Excluded(_))) {
                    continue;
                }
                let got: Vec<_> = ranged.range(lb, hb).collect();
                let want: Vec<_> = model.range::<[u8], _>((lb, hb)).collect();
                assert_eq!(got, want, "{what}: range {lb:?}..{hb:?} over bounds {:?}", ranged.bounds);
            }
        };
        probe(&ranged, &model, &mut rng, &format!("round {round} loaded"));
        // Writes after the load, to whichever shard each key falls in.
        for _ in 0..60 {
            let k = key(&mut rng);
            let slot = rng.next() % 1000;
            if rng.below(3) == 0 {
                if let Some(s) = model.get_mut(&k) {
                    let gone = s[0];
                    s.remove(0);
                    if s.is_empty() {
                        model.remove(&k);
                    }
                    let held = ranged.slots_mut(&k).expect("held");
                    held.remove(0);
                    if held.is_empty() {
                        ranged.drop_key(&k);
                    }
                    assert!(!ranged.get(&k).is_some_and(|s| s.contains(&gone)) || model.get(&k).is_some_and(|s| s.contains(&gone)));
                }
            } else {
                add_sorted(model.entry(k.clone()).or_default(), slot);
                add_sorted(ranged.entry(k), slot);
            }
        }
        probe(&ranged, &model, &mut rng, &format!("round {round} written"));
        ranged.clear();
        assert!(ranged.is_empty() && ranged.bounds.is_empty() && ranged.maps.len() == 1);
    }
}

fn r_below(r: &mut Rng, n: u64) -> u64 {
    r.below(n)
}

/// A stream assembled from several runs (a chunked section's load) installs
/// the index a stream pushed in one piece installs, for a B-tree (built as
/// one shard per run) and a hash index (dealt by worker groups): the same
/// capture, the same answer to every key, and after more writes landing
/// across the shards, still the same as the source given the same writes.
#[test]
fn a_load_from_many_runs_installs_what_one_run_installs() {
    let ticket = test_mint();
    let proof = Proof::from(&ticket);
    let mut rng = Rng(0x7e57_c4a1);
    for method in [Method::BTree, Method::Hash] {
        let source = index("src", method, &[0]);
        let key = |ix: &LiveIndex, v: i64| {
            let bytes = v.to_le_bytes();
            ix.key_of(|_| Some(&bytes[..]))
        };
        let n = 20_000u64;
        for slot in 0..n {
            // About three slots a key, and some unkeyed.
            let k = if slot % 41 == 0 { None } else { key(&source, (rng.below(7000) as i64) - 3500) };
            source.insert(proof, slot, k);
        }
        let c = capture(&source);
        let mut counts = Vec::new();
        let mut left = c.entries.len();
        while left > 0 {
            let n = (1 + rng.below(900) as usize).min(left);
            counts.push(n);
            left -= n;
        }
        assert!(counts.len() > 5, "{method:?}: too few runs");
        let bases: Vec<usize> = counts.iter().scan(0, |at, &n| { let b = *at; *at += n; Some(b) }).collect();
        let mut load = SortedLoad::<KeyBuf>::assemble(n, &counts, 4, |i, stretch| -> Result<(), SortedReject> {
            for (k, s) in &c.entries[bases[i]..bases[i] + counts[i]] {
                stretch.push(k, s)?;
            }
            Ok(())
        })
        .unwrap();
        load.push(Sorted::Unkeyed(&c.unkeyed)).unwrap();
        load.push(Sorted::Present(&c.present)).unwrap();
        let loaded = index("ld", method, &[0]);
        loaded.load_sorted(proof, load).unwrap();
        let got = capture(&loaded);
        assert_eq!(got.entries, c.entries, "{method:?}: entries");
        assert_eq!((got.unkeyed.clone(), got.present.clone()), (c.unkeyed.clone(), c.present.clone()), "{method:?}");
        for v in -3600..3600i64 {
            let k = key(&source, v).unwrap();
            assert_eq!(loaded.slots_for_key(&k), source.slots_for_key(&k), "{method:?}: key {v}");
        }
        // The same writes to both, then the same answers.
        for _ in 0..3000 {
            let slot = rng.below(n + 500);
            let v = (rng.below(7400) as i64) - 3700;
            if rng.below(3) == 0 {
                if let Some(k) = key(&source, v) {
                    source.remove(proof, slot, &k);
                    loaded.remove(proof, slot, &k);
                }
            } else {
                source.insert(proof, slot, key(&source, v));
                loaded.insert(proof, slot, key(&loaded, v));
            }
        }
        let (a, b) = (capture(&source), capture(&loaded));
        assert_eq!(b.entries, a.entries, "{method:?}: entries after writes");
        for v in -3700..3700i64 {
            let k = key(&source, v).unwrap();
            assert_eq!(loaded.slots_for_key(&k), source.slots_for_key(&k), "{method:?}: key {v} after writes");
        }
    }
}

/// `g = 3 AND (t = 13 OR t = 2003 OR t = 7)` over 40,000 rows of ten
/// groups: the `g` key lists 4,000 slots, each `t` one. The `OR` is
/// distributed over `g = 3`, so the candidates are the `t` keys, not the
/// four thousand.
#[test]
fn an_or_beside_a_long_predicate_is_distributed() {
    let _switch = estimate::SWITCH_IN_TEST.lock();
    let (indexes, fields, ..) = two_ranged(40_000, 10);
    let either = MaskExpr::Or(vec![int_pred(3, SargOp::Eq, 13), int_pred(3, SargOp::Eq, 2_003), int_pred(3, SargOp::Eq, 7)]);
    let clause = MaskExpr::And(vec![int_pred(0, SargOp::Eq, 3), either.clone()]);
    let before = estimate::DISTRIBUTED.load(Ordering::Relaxed);
    let got = indexes.plan(&clause, &fields, 5_000).unwrap();
    assert!(estimate::DISTRIBUTED.load(Ordering::Relaxed) > before, "the OR was not distributed");
    assert!(got.len() <= 3 && got.contains(&13) && got.contains(&2_003), "{got:?}");
    // Estimates off: the old answer, the `g` key, which holds them too.
    estimate::set_enabled(false);
    let plain = indexes.plan(&clause, &fields, 5_000);
    estimate::set_enabled(true);
    let plain = plain.unwrap();
    assert!(plain.len() >= 2 && plain.contains(&13) && plain.contains(&2_003));
    // Beside a predicate that is already a handful of rows, nothing is
    // distributed: `t < 5` is five slots.
    let short = MaskExpr::And(vec![int_pred(3, SargOp::Lt, 5), MaskExpr::Or(vec![int_pred(0, SargOp::Eq, 1), int_pred(0, SargOp::Eq, 2)])]);
    assert_eq!(indexes.plan(&short, &fields, 5_000), Some(vec![0, 1, 2, 3, 4]));
    // (Not asked of the counter, which other tests' statements raise too.)
    let MaskExpr::And(children) = &short else { unreachable!() };
    let beside: Vec<&SargPredicate> = children.iter().filter_map(|c| if let MaskExpr::Pred(p) = c { Some(p) } else { None }).collect();
    assert_eq!(indexes.eval_nested(children, &beside, &fields, 5_000), None);
}

/// Conjunctions with an `OR` among them, at random, with estimates on and
/// off: whatever list comes back holds every match.
#[test]
fn an_or_beside_predicates_loses_no_match() {
    let _switch = estimate::SWITCH_IN_TEST.lock();
    const ROWS: u64 = 30_000;
    const GROUPS: u64 = 60;
    let (indexes, fields, ..) = two_ranged(ROWS, GROUPS);
    let mut r = Rng(0x0dd5_0f02);
    // A term and the test it stands for.
    type Test = Box<dyn Fn(i64, i64) -> bool>;
    fn leaf(r: &mut Rng) -> (MaskExpr, Test) {
        match r.below(4) {
            0 => {
                let v = r.below(GROUPS) as i64;
                (int_pred(0, SargOp::Eq, v), Box::new(move |g, _| g == v))
            }
            1 => {
                let v = r.below(ROWS) as i64;
                (int_pred(3, SargOp::Eq, v), Box::new(move |_, t| t == v))
            }
            2 => {
                let lo = r.below(ROWS) as i64;
                let span = if r.below(2) == 0 { 200 } else { 20_000 };
                let hi = lo + 1 + r.below(span) as i64;
                (
                    MaskExpr::And(vec![int_pred(3, SargOp::Ge, lo), int_pred(3, SargOp::Lt, hi)]),
                    Box::new(move |_, t| t >= lo && t < hi),
                )
            }
            _ => {
                let lo = r.below(GROUPS) as i64;
                let hi = lo + 1 + r.below(8) as i64;
                (
                    MaskExpr::And(vec![int_pred(0, SargOp::Ge, lo), int_pred(0, SargOp::Lt, hi)]),
                    Box::new(move |g, _| g >= lo && g < hi),
                )
            }
        }
    }
    for round in 0..300 {
        let mut children: Vec<MaskExpr> = Vec::new();
        let mut tests: Vec<Test> = Vec::new();
        // Plain predicates beside the `OR`s: none, one or two terms.
        for _ in 0..r.below(3) {
            let (expr, test) = leaf(&mut r);
            match expr {
                MaskExpr::And(inner) => children.extend(inner),
                other => children.push(other),
            }
            tests.push(test);
        }
        for _ in 0..1 + r.below(2) {
            let n = if r.below(4) == 0 { 17 + r.below(8) } else { 2 + r.below(4) };
            let (branches, any): (Vec<MaskExpr>, Vec<Test>) = (0..n).map(|_| leaf(&mut r)).unzip();
            children.push(MaskExpr::Or(branches));
            tests.push(Box::new(move |g, t| any.iter().any(|f| f(g, t))));
        }
        let clause = MaskExpr::And(children);
        let matches: Vec<u64> = (0..ROWS).filter(|s| tests.iter().all(|f| f((s % GROUPS) as i64, *s as i64))).collect();
        for on in [true, false] {
            estimate::set_enabled(on);
            let got = indexes.plan(&clause, &fields, (ROWS / 8) as usize);
            estimate::set_enabled(true);
            if let Some(got) = got {
                assert!(matches.iter().all(|m| got.binary_search(m).is_ok()), "round {round}, estimates {on}: a match is missing");
            }
        }
    }
}
