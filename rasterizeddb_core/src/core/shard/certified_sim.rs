//! Certified replication with schema changes, simulated: what a node gives up
//! while its own transactions wait must be what the certifier fails
//! ([`certify::fails_after`]), and no node may write a row into a table whose
//! layout one of its own waiting transactions has changed.
//!
//! The certifier, the write sets and the rule are the ones that run; the
//! nodes, the log and the sessions are a model of them, driven by a seed.

use std::collections::{BTreeMap, VecDeque};

use super::capture::Op;
use super::certify::{self, Cert, Certifier, Key, Kind, TableKeys, Verdict, layout_key};

/// xorshift: the same run for the same seed.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

#[derive(Clone, Debug)]
struct Entry {
    from: usize,
    /// The table whose schema it changes, or the one it writes rows to.
    alters: Option<usize>,
    writes: Option<usize>,
    cert: Cert,
}

/// A transaction of a node that is proposed and not decided.
struct Waiting {
    number: usize,
    alters: Option<usize>,
    keys: Vec<Key>,
}

#[derive(Default)]
struct Node {
    certifier: Certifier,
    applied: u64,
    waiting: Vec<Waiting>,
    /// What is here in the end: entries, by their place in the log.
    has: Vec<usize>,
}

type Rule = fn(&[Key], &[Key]) -> bool;

/// The rule there was: a clash either way.
fn either_way(theirs: &[Key], entry: &[Key]) -> bool {
    certify::fails_after(theirs, entry) || certify::fails_after(entry, theirs)
}

fn name(table: usize) -> String {
    format!("t{table}")
}

fn write_set(rng: &mut Rng, alters: Option<usize>, writes: Option<usize>, layouts: bool) -> Vec<Key> {
    let mut ops = Vec::new();
    if let Some(t) = alters {
        ops.push(Op::Ddl { sql: format!("ALTER TABLE {} ADD COLUMN c INT", name(t)) });
    }
    if let Some(t) = writes {
        ops.push(match rng.below(2) {
            0 => Op::Insert { table: name(t), row: vec![(0, 1, vec![rng.below(256) as u8])] },
            _ => Op::DeleteRows { table: name(t), rows: vec![[rng.below(20) as u8; 16]], bounds: Vec::new() },
        });
    }
    let mut keys = certify::write_set("d", &ops, |_| Ok(TableKeys { uniques: Vec::new(), parents: Vec::new() })).unwrap();
    // As `certified::keys_of` adds them for the tables it holds alone.
    keys.extend(alters.map(|t| layout_key(Kind::Guard, "d", &name(t))));
    if !layouts {
        let of: Vec<u64> = (0..3).map(|t| layout_key(Kind::Ref, "d", &name(t)).hash).collect();
        keys.retain(|k| !of.contains(&k.hash));
    }
    keys.sort();
    keys
}

/// What went wrong in a run.
#[derive(Default, Debug, PartialEq)]
struct Faults {
    /// Given up at its origin, and passed everywhere.
    lost: usize,
    /// A row written into a layout that was not decided.
    misplaced: usize,
}

/// `lenient`: a lost entry is left lost, as it was; otherwise the origin
/// takes it for a foreign one ([`super::certified::claim`]).
fn run(seed: u64, rule: Rule, layouts: bool, lenient: bool) -> (Faults, Vec<Vec<usize>>) {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut nodes: Vec<Node> = (0..3).map(|_| Node::default()).collect();
    let mut log: Vec<Entry> = Vec::new();
    // Sent and not in the log yet, each node's in its order.
    let mut sent: Vec<VecDeque<Entry>> = vec![VecDeque::new(); 3];
    let mut numbers: BTreeMap<usize, VecDeque<usize>> = BTreeMap::new();
    let mut faults = Faults::default();
    let mut proposed = 0;
    while proposed < 60 || sent.iter().any(|s| !s.is_empty()) || nodes.iter().any(|n| (n.applied as usize) < log.len()) {
        let at = rng.below(3);
        match rng.below(3) {
            // A session writes and asks for its commit.
            0 if proposed < 60 => {
                let table = rng.below(3);
                let alters = (rng.below(4) == 0).then_some(table);
                // (A table held alone here has no other writer here, and one
                // written here is not held alone.)
                let busy = nodes[at].waiting.iter().any(|w| w.alters == Some(table)) || alters.is_some() && !nodes[at].waiting.is_empty();
                if busy {
                    continue;
                }
                let writes = (alters.is_none() || rng.below(2) == 0).then_some(table);
                let keys = write_set(&mut rng, alters, writes, layouts);
                proposed += 1;
                nodes[at].waiting.push(Waiting { number: proposed, alters, keys: keys.clone() });
                numbers.entry(at).or_default().push_back(proposed);
                sent[at].push_back(Entry { from: at, alters, writes, cert: Cert { snapshot: nodes[at].applied, keys } });
            }
            // One of them reaches the log.
            1 => {
                if let Some(e) = sent[at].pop_front() {
                    log.push(e);
                }
            }
            // A node applies its next entry.
            _ => {
                let index = nodes[at].applied as usize;
                let Some(e) = log.get(index).cloned() else { continue };
                let node = &mut nodes[at];
                node.applied += 1;
                let verdict = node.certifier.certify(node.applied, &e.cert);
                let mut foreign = true;
                if e.from == at {
                    let number = numbers.get_mut(&at).unwrap().pop_front().unwrap();
                    if let Some(i) = node.waiting.iter().position(|w| w.number == number) {
                        node.waiting.remove(i);
                        foreign = false;
                    }
                }
                if verdict != Verdict::Pass {
                    continue;
                }
                if !foreign {
                    node.has.push(index);
                    continue;
                }
                if e.from == at {
                    faults.lost += 1;
                    if lenient {
                        continue;
                    }
                }
                node.waiting.retain(|w| !rule(&w.keys, &e.cert.keys));
                if let Some(t) = e.writes
                    && node.waiting.iter().any(|w| w.alters == Some(t))
                {
                    faults.misplaced += 1;
                }
                // (A schema change waits for those who hold the table.)
                assert!(e.alters.is_none() || node.waiting.is_empty(), "a transaction is left beside a schema change that passed");
                node.has.push(index);
            }
        }
    }
    (faults, nodes.into_iter().map(|n| n.has).collect())
}

/// A schema change that waited was given up on its own node for a row any
/// other node had written first, and passed on all of them: the node was
/// without a change the others had. Breaks when what a node gives up is not
/// what the certifier fails.
#[test]
fn a_schema_change_that_waits_is_given_up_only_when_it_fails() {
    let mut reproduced = 0;
    for seed in 1..400 {
        let (faults, has) = run(seed, either_way, false, true);
        reproduced += (faults.lost > 0 && has.iter().any(|h| *h != has[0])) as usize;
        let (faults, has) = run(seed, certify::fails_after, true, false);
        assert_eq!(faults, Faults::default(), "seed {seed}");
        assert!(has.iter().all(|h| *h == has[0]), "seed {seed}: {has:?}");
    }
    assert!(reproduced > 50, "the fault this is about is not met any more: {reproduced}");
}

/// Without the layout among a write set's keys, a node writes rows into a
/// table whose schema one of its own sessions has changed and not committed.
/// Breaks when the simulation cannot tell.
#[test]
fn a_row_is_not_written_into_a_layout_that_is_not_decided() {
    let misplaced: usize = (1..400).map(|seed| run(seed, certify::fails_after, false, false).0.misplaced).sum();
    assert!(misplaced > 50, "{misplaced}");
}

/// A node without the rule (1.2.9) gives a waiting change up all the same.
/// What it gave up and the group passed, the origin takes as any other entry.
#[test]
fn what_was_given_up_and_passes_is_written_as_a_foreign_entry() {
    for seed in 1..400 {
        let (_, has) = run(seed, either_way, false, false);
        assert!(has.iter().all(|h| *h == has[0]), "seed {seed}: {has:?}");
    }
}
