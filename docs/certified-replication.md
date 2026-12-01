# Certified multi-primary replication

Status (2026-12-01): built behind the Cargo feature `replication_certified`
(in the default list, dormant until `--raft-mode certified`). Tested by
`tools/certified/cluster_test.py`: seven scenarios on three real nodes.

## 1. Why

Statement replication (docs/replication.md) is multi-primary and
asynchronous. Each node commits on its own and ships the statement
afterwards. Two nodes that write the same rows at the same time both commit,
and when each replays the other's statement the result can differ by node.
§9.4 there says so, and `REPLICATION CHECK` finds the difference. It does
nothing to prevent it.

Certified mode prevents it. Every node still accepts writes. A transaction
that overlaps a concurrent transaction committed on another node fails with
`40001` (`could not serialize access`) before its client hears "committed",
and every node holds the same rows.

The model is Galera's: total-order broadcast plus deterministic
certification. Here the total order comes from our own Raft
(`rasterizeddb_raft`) and the row images from the sharding capture
(`core/shard/capture.rs`). The apply is the shard follower apply
(`core/shard/raft_apply.rs`).

## 2. Shape

```
session on node A                      every node, in log order
-----------------                      ------------------------------------
writes rows (captured as images,       entry i: certify(keys, snapshot)
  keys and snapshot point noted)          pass: origin commits its waiting tx;
COMMIT                                          others write the images
  → propose {origin, tx, snapshot,        fail: origin aborts with 40001;
     keys, images}                              others skip it
  (a follower forwards to the leader)    both: the verdict enters the window
  ← index i applied here
  → pass: visible, "COMMIT"
  → fail: rolled back, 40001
```

## 3. The write set

From each captured op, at commit, as 64-bit hashes of
`(database, table, constraint, value bytes)`:

| Op | Exclusive keys | Shared keys |
|---|---|---|
| insert | the identifying key and every unique key, of the new image | the table; each referenced parent key (foreign keys) |
| delete | the identifying key and every unique key, of the old image | the table |
| update | both images' identifying and unique keys | the table; the new image's parent keys |
| DDL | the database | — |

- Two exclusive keys conflict.
- A shared key conflicts with an exclusive key of the same hash.
- Two shared keys never conflict.

So a child inserted on B while its parent is deleted on A conflicts. A DDL
conflicts with every concurrent write in its database. Concurrent row writes
to the same table do not conflict unless their rows do.

A table with no identifying key (no primary key and no unique column) cannot
be written in certified mode. Its rows cannot be named on another node, so the
commit is refused with `0A000` before anything is proposed.

## 4. Certification

Each entry carries `snapshot`: the Raft index this node had applied when the
transaction captured its first op. Every node keeps the same window, in log
order:

- `last_excl[key]` and `last_shared[key]`: the index of the last passed entry
  that held that key, for the last `WINDOW` (100 000) entries.

Entry `i` passes unless:
- `snapshot < i - WINDOW`: too old to certify (it fails, deterministically);
- or one of its exclusive keys has `last_excl` or `last_shared` greater than
  `snapshot`;
- or one of its shared keys has `last_excl` greater than `snapshot`.

The verdict depends only on the log, so every node reaches the same one. A
node that restarts reads its log again from the start (the group applies
every committed entry past its snapshot). It certifies the entries it had
already applied once more, to rebuild the window, and writes nothing for
them. Its verdicts are the ones it gave before.

`snapshot` is conservative. A later statement of the same transaction may
have seen a newer remote commit, and certification still counts it as a
conflict. The cost is an extra `40001`, never a wrong answer.

## 5. A remote write and a local transaction on the same rows

A passed remote entry `j` is applied as images, under a fresh transaction. If
a local transaction `L` that has not committed holds any of `j`'s keys, `L`
cannot commit any more. `j` wrote those keys after `L`'s snapshot, so `L`
fails certification whenever it is proposed. And `L`'s row versions would
block the apply, which runs the whole log on one task.

So the apply **dooms** `L` first:
- `L` is marked doomed and aborted, which releases its row locks.
- Its session's `COMMIT` fails with `40001`, on every commit path (the
  read-only one included: an aborted transaction has no "wrote" mark left).

The apply finds `L` three ways:
- by its captured ops, which give its write set (transactions not yet
  proposed);
- by the origin registry, for this node's transactions proposed and
  waiting for their verdict. Such a transaction is later in the log than
  the entry being applied, so an overlap means it fails anyway;
- by the write conflict the apply meets ("transaction N got there first"):
  the applier has priority, as Galera's does. It aborts that transaction
  and retries, up to 2000 times, before halting.

A passed entry can only meet local transactions that cannot commit, so the
applier never loses.

The transaction manager refuses to commit a transaction that has already
aborted. A commit recorded over an abort brought its given-up row versions
back beside the rows that replaced them.

## 6. Serving

Every node serves reads and writes. Reads are local: snapshot isolation on
the node's own state, which trails the cluster by the apply lag. A session
that needs to read its own writes reads on the node it wrote on. A commit
returns only once its entry is applied there.

The leader-only refusals of the sharding group (`serving`,
`statement_barrier`) do not apply in certified mode.

## 7. Sequences

`nextval` on two nodes must not hand out the same value, and the sequence row
must not be a certification hot spot. In certified mode:
- a sequence's row is written only on the node it lives on, uncaptured;
- each node takes values `start + (k * stride + slot) * increment`, with
  `stride` = `--raft-seq-stride` (default 16) and `slot` = the node's
  position among the voters.

There are gaps, as PostgreSQL allows, and no two nodes collide.

## 7b. How it runs

- **The apply has a task of its own.** Committed entries are handed to it
  in order. Proposals and reads are answered when it reports them applied.
  The Raft loop keeps ticking meanwhile. An apply that ran inside the loop
  (a schema change, a large entry, a wait for this node's own commit) held
  heartbeats up past the election timeout, and leadership changed under
  load.
- **This node's own entries.** Their commit path takes the verdict. On a
  pass, every later foreign entry waits until that commit is visible here,
  because it may build on those rows. Nothing is written into the
  committing transaction. A restart skips an own entry whose transaction
  committed, and writes the images of one whose transaction did not.
- **A schema change runs in an implicit block of its own.** A
  certification failure (or no leader) then undoes it, as a `ROLLBACK`
  does. Autocommitted, it stayed on the node alone. pgwire opens the block
  itself; MySQL and SQL Server run through pgwire sessions; the native
  protocol's autocommit path wraps one in `BEGIN … COMMIT`
  (`NativeSession::run_alone`).
- **Group commit.** The group's loop takes in every queued event before it
  drives the node, so concurrent proposals share one append, fsync and
  round trip. The hard state is rewritten only when the term or the vote
  changes. The commit index is relearned from the leader after a restart.
  An apply adds no sync of its own, because the Raft log is durable.
- **First-start rows.** Each node's own catalogues (its roles, its owner
  rows) are not captured, as under statement replication.
- **Raft fix.** A follower that missed entries while it was down was not
  sent them again until a new entry arrived: a heartbeat's reply moved
  nothing, and `next` stayed past the lost appends. An idle cluster left it
  behind for good. The leader now rewinds to the follower's match on such a
  reply (`raft_sim_a_restarted_follower_catches_up_while_idle`).

## 8. Configuration

```
rasterizeddb_core --location /data --raft-mode certified \
  --raft-id 1 --raft-listen 10.0.0.1:7100 \
  --raft-peer 2=10.0.0.2:7100 --raft-peer 3=10.0.0.3:7100 \
  --shard-cert node.pem --shard-key node.key --peer-ca ca.pem
```

- `--raft-mode leader` (the default) is the sharding group as before.
- `certified` needs no `--role shard`.
- It refuses `--replication`: one replication path per node.
- `--raft-fsync on|off` (default on): off skips the log's sync before a
  node acknowledges an entry (etcd's `--unsafe-no-fsync`). A commit is then
  lost only when a majority of the nodes lose power at once.

Measured on one host (three nodes, random single-row updates, pgbench,
`tools/certified/bench.py`):

| setup | 1 client | 8 clients |
|---|---|---|
| one node, no replication | n/a | 205 tps |
| certified, `--raft-fsync on` | 57 tps, 17.5 ms | 72 tps |
| certified, `--raft-fsync off` | 82 tps, 12.2 ms | 131 tps |
- `--profile multi-primary` sets `--raft-mode certified` and a statement
  timeout.

## 9. Phases

1. The Raft core forwards a follower's proposal to its leader (`Propose` and
   `ProposeResp`, like ReadIndex). The group answers it once the entry is
   applied on the proposer.
2. Command v2: snapshot and keys; key derivation from images and schema.
3. The certifier: the window, verdicts, replay on restart, the verdict
   delivered to the origin.
4. The commit path: the snapshot point at the first op; propose; `40001` on
   failure; `0A000` for a table with no key.
5. Dooming: at apply, conflicting local transactions are aborted; a doomed
   transaction fails at its next statement or its commit.
6. Serving from every node, and `rdb.read_after`.
7. Sequences by stride.
8. Flags, the profile, `SHOW REPLICATION` and metrics, docs.

Tests:
- the Raft simulation for forwarded proposals, and for idle catch-up after
  a restart;
- certifier unit tests;
- `tools/certified/cluster_test.py`, three real nodes over mTLS:
  - converge: DDL and disjoint writes on every node;
  - overlap: two nodes update one row, exactly one 40001, every node
    identical;
  - no-lost-update: 3 nodes × 4 clients increment one counter with
    retries, and the counter equals the commits;
  - doomed: a held row loses to a foreign commit;
  - parent-child: no orphan;
  - serial: concurrent SERIAL inserts with no collision;
  - restart: a node restarts and catches up, and each node in turn is
    killed while writes go on.

## 10. Not done yet

- In-band snapshots: a replica too far behind is reseeded from a backup.
- `ALTER SEQUENCE` on one node rewrites the sequence row everywhere, and a
  restart then loads that node's reservation.
