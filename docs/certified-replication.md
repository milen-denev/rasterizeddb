# Certified multi-primary replication

Status (2026-12-01): built behind the Cargo feature `replication_certified`
(in the default list, dormant until `--raft-mode certified`). Tested by
`tools/certified/cluster_test.py`: thirteen scenarios on three real nodes, run by hand (not in CI).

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
| DDL | the database; the layout of every table it holds in ACCESS EXCLUSIVE | — |
| delete of a column-only table's rows | each row, by what it held (over 4096 rows: the table's rows as a whole) | the table |

- Two exclusive keys conflict.
- A shared key conflicts with an exclusive key of the same hash.
- Two shared keys never conflict.

So a child inserted on B while its parent is deleted on A conflicts. A DDL
conflicts with every concurrent write in its database. Concurrent row writes
to the same table do not conflict unless their rows do.

Every row write also holds the layout of its table as a shared key. A schema
change does not fail for rows of other tables written before it, but it does
for rows of the table it changes: `ALTER TABLE` on one node while another node
writes the table fails with `40001`, and is run again.

A table with no identifying key (no primary key and no unique column) cannot
be written in certified mode. Its rows cannot be named on another node, so the
commit is refused with `0A000` before anything is proposed. A column-only
table is the exception: its rows are named by what they held. Its unique keys,
if it has any, are among the exclusive keys of the rows it gets.

A constraint skips a row with a NULL in it, as the constraint itself does. A
value that equals another written otherwise (`1.5` and `1.50`, `0` and `-0`)
clashes with it.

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

A transaction that waits for its verdict is doomed by its keys only when the
certifier will fail it, by the same rule. Its session is woken at once,
undoes what it did, a schema change included, and reports `40001`. One that
held something else the entry needed (a row it had locked) may still pass: its
session reports `08007`, and its entry is then applied here as on any node.

An entry that writes a table whose schema an open transaction of this node has
changed waits until that transaction is undone. An entry holds the tables it
writes as a statement does, so an open transaction that has locked one of them
(`LOCK TABLE`) makes it wait too. A client that leaves such a block open holds
up replication on its node: set `idle_in_transaction_session_timeout`.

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

**With no leader.** A commit goes through the leader. While the group has
none (one has stopped, the next is not elected yet) a COMMIT waits for one,
up to `--raft-leader-wait-ms` (5000; 0: it fails at once), and then fails
with `40001`: nothing was sent, so the transaction may be run again. It keeps
its row locks while it waits; a commit from another node that writes the
same rows dooms it (§5) and ends the wait. A commit that was sent is never
sent again. When its leader goes away before it answers, the commit waits
about 5 s for the entry to be applied under the next leader, and is
reported as `08007` when it is not.

**A planned stop.** A member that gets `SIGTERM` hands leadership to the
voter whose log is furthest (not a witness; one that does not take it within
about a second is passed over), and again if it comes back to it while its
own sessions end. This takes one round trip where an election takes a second
or two. When no voter can take it, the member stops all the same after 5 s
at most, and the others elect a leader when they can. Both modes do this;
in leader mode it happens after the last session has ended.

## 7. Sequences

`nextval` on two nodes must not hand out the same value. In certified mode
each node takes values `start + (k * stride + slot) * increment`, with
`stride` = `--raft-seq-stride` (default 16) and `slot` = the node's position
among the voters.

The row of a `CREATE SEQUENCE` sequence says how far its values are reserved.
It goes to every node, in leader mode too, and only ever moves on: a node
that starts again, takes over as leader, or starts from another's snapshot
goes on past every value handed out. When nodes write it at once, all but one
give way (`40001`) and try again; a node that finds the row far enough by then
has nothing to write. A sequence that every node takes values from at a high
rate therefore costs commits through the group.

A node keeps its counters in memory and reads the rows again when an entry of
another node has written one, before the next statement. An `ALTER`, `CREATE`
or `DROP SEQUENCE`, and a `setval` past the reservation, are then followed on
every node. In certified mode a node goes on from about where the other one
is, not from the end of what that one reserved; in leader mode it goes on
after the reservation. `ALTER SEQUENCE` without `RESTART` leaves a gap in
certified mode, since other nodes may be further than the one that runs it.

`SERIAL` and identity columns have no such row. In leader mode a follower
raises its counter to the ids of the rows it applies, so it goes on after them
when it leads, deleted ones included; for a hash-partitioned table it reserves
them on disk as it applies them. Rows of a partition that was attached without
a `nextval` default of its own raise the parent's counter. In certified mode
each node counts its own class of values and needs nothing of the others'.

What no row says, a leader records in a table of the engine's own,
`__rdb_serials`, before the client is answered: how far `nextval` got (32
values ahead), where `setval` put the counter, and, at `PREPARE TRANSACTION`,
how far the ids of the prepared transaction reach. What a block takes or sets
after a `TRUNCATE … RESTART IDENTITY` of its own is recorded with its `COMMIT`,
which fails when it cannot be; so is where an `ALTER … RESTART` of it put the
counter. A table that is renamed has its record under the
new name before; the old one goes once the rename has committed. The other
members receive it as rows, so that a 1.2.9 member keeps it, but such a member
does not go by it when it leads. An insert's own ids cost nothing more: their
rows are the record.

`setval` of a `CREATE SEQUENCE` sequence is written to its row as it is, also
to a lower value or one that is reserved already, before the client is answered,
on a server of its own too. Not in certified mode, nor with statement
replication, where the other nodes take values at the same time. The first
value after it is reserved before the row that takes it commits.

The ids an open block has taken are known to nobody before it commits. In
leader mode a block that took some, and whose node followed another leader
that wrote ids meanwhile, is refused at `COMMIT` or `PREPARE TRANSACTION`
(`40001`): run it again. One that is prepared already is not: the group knows
how far its ids reach before `PREPARE TRANSACTION` answers, and leaders after
that go on past them. (`57P03` when that could not be recorded; the transaction
is rolled back.)

While a transaction has changed a sequence (`CREATE`, `ALTER`, `DROP
SEQUENCE`, `TRUNCATE … RESTART IDENTITY`), its values are that transaction's.
Other sessions that ask for one wait for its end, within their `lock_timeout`.
A statement that was already taking values when the change came fails
(`40001`). The apply of another member's entries never waits here.

A leader that cannot record how far a sequence got, because it has lost its
quorum, refuses the statement that took the values (`57P03`): the next leader
gives them to someone else. The same goes for a `setval`, which this node may
follow all the same: set it again.

In leader mode only the leader takes values: `nextval` and `setval` on a
follower are refused (`25006`). `last_value` read there is what the row says,
up to 32 values further than the leader's, as on a PostgreSQL standby.

A leader that is stopped (`SIGTERM`) records where each of its sequences is
before it hands the lead over, and the next leader goes on with the next value.
A serial column's counter that this leader has not used since it was started is
recorded as a value taken is, 32 further on, for the others may know of ids that
it does not.
It has five seconds for that; what is not recorded by then, or for want of a
quorum, leaves a gap of what was reserved, as a crash does. So does a stop of a
node in certified mode or with statement replication, where the others take
values meanwhile.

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
- **`DROP TABLE` in a block is in the block's entry.** The node that runs it
  drops the table after its commit; the entry has the statement in its place
  among the block's changes, and the other members drop the table there. (It
  was missing from the entry, in leader mode too, and a later `CREATE TABLE`
  of the name halted them.) A commit that waits for its verdict while another
  member's schema change is applied fails at once with 40001: it comes after
  that change, which needs the block's table locks.
  After the `DROP`, a statement of the block that needs the table (an index on
  it, a key naming it, `LIKE`, `TRUNCATE`) is refused with 42P01, and so is, with
  its own error, the `DROP` of a ledger table that its policy keeps: the other
  members would halt at either.
- **Group commit.** The group's loop takes in every queued event before it
  drives the node, so concurrent proposals share one append, fsync and
  round trip. The hard state is rewritten only when the term or the vote
  changes. The commit index is relearned from the leader after a restart.
  An apply adds no sync of its own, because the Raft log is durable.
- **Databases dropped by the only member** (leader mode too). The log keeps
  the entries of a database that is dropped, and a restart reads them again.
  A member that alone holds data notes in `raft/earlier_databases` through
  which entry a name was a database it dropped, or one before the database of
  that name it has now, and passes over those. An entry of a database that is
  not there for another reason halts the member, as before.
- **First-start rows.** Each node's own catalogues (its roles, its owner
  rows) are not captured, as under statement replication. A member may
  therefore hold such a row when another does not. The deletion of an owner's
  or PUBLIC's row in `__rdb_acl` travels as a statement, not as a row image,
  and a member that applies one replaces what it has. The insertion of an
  owner's row, or of a grant to PUBLIC, travels after that same statement: a
  member may have derived the row, and one of an earlier release halts on a
  row it has. Such an entry counts as a schema change (it ends the open
  writers it meets).
- **Raft fix.** A follower that missed entries while it was down was not
  sent them again until a new entry arrived: a heartbeat's reply moved
  nothing, and `next` stayed past the lost appends. An idle cluster left it
  behind for good. The leader now rewinds to the follower's match on such a
  reply (`raft_sim_a_restarted_follower_catches_up_while_idle`).

## 7c. Snapshots, log compaction, witnesses and a preferred leader

These apply to both modes (`leader` and `certified`).

**Log compaction.** Every `--raft-log-keep` entries (default 50,000), once
the log holds twice that many, it is cut through a *checkpoint*:
- an index the data is synced through (every database's outcomes and
  data);
- every own commit at or below that index has landed;
- in certified mode, the certification window as of that index, kept in
  the Raft snapshot file so a restart resumes it;
- on the leader, at or before every follower's match, unless a follower is
  more than ten times the keep behind (it will take a snapshot).

`--raft-log-keep 0` never cuts the log.

**In-band snapshots.** A follower the log no longer covers gets one from
the leader:
1. The leader copies every database live (the branch copy: files, then the
   log replayed over them, one consistent copy per database) under
   `<location>/raft/snapshots/<id>/`.
2. It sends a descriptor in the Raft `Snapshot` message: the id, its root,
   the machine's point, and each file with its length and SHA-256.
3. The follower fetches the files over the group's own mTLS link, in 4 MiB
   chunks, verifying each and resuming a file it already holds whole. Only
   then does Raft see the message.
4. The install is a synced record, then a restart in place (`exec`, same
   process id; elsewhere an exit for the supervisor).
5. At the next start, before anything reads the directory, the old data
   moves aside and the copy moves in, two phases each redone after a crash.
   The node keeps its own `raft/` directory and `rasterizeddb.conf`.
6. The files of ledgers and vaults are put in place next, once the node knows
   where it keeps them (`RDB_LEDGER_DIR` or the data directory): the leader's
   chain, audit log and acknowledged rollbacks, its vaults' keyrings and its
   registry of encrypted columns. Keys travel wrapped, as they are stored;
   the leader writes no copy of them, and the node writes them only where it
   keeps its own. The key that signs anchors stays with its node.

Where `RDB_LEDGER_DIR` is inside the data directory, an install leaves it.
Inside the directory of one of the databases it cannot: the node then refuses
the snapshot and logs why. Move the directory out.

**Update every member before one gets a snapshot.** A member of 1.2.9 or older
that takes a snapshot from a newer leader gets the rows without the keys, as
before. After its own update, give it a new snapshot.

What the node had of those files itself is not deleted. Keys only it has go
into the leader's keyring. A chain, an audit log or a keyring that cannot be
joined with the leader's stays beside it as `<file>.before-<unix time>`.

`VAULT … PURGE SECRET` holds on every member: each destroys its copies of the
secret's keys, those kept aside too, when it applies the purge. After an
install, before the group starts, the node also destroys any key of a secret
that the rows say was purged. A member of 1.2.9 or older does neither.

The log does not carry keys. A vault key or an encrypted column made after the
snapshot is on the leader that made it only, until the next snapshot. Every
member must be able to open the vaults' key provider.

A copy may hold entries past its index, and replay sorts them out exactly
once:
- an apply's entries by `__rdb_shard_applied`, which the copy holds;
- the leader's own commits by their transaction's outcome in the copy, for
  ids below the first id the node issued after the install (recorded per
  database in `raft/installed`).

A customer-controlled (TDE) database cannot be copied this way, so that
replica is relocated from a backup. A witness never builds one: a data
node must lead.

**Witnesses** (`--raft-witness ID`, repeatable, the same on every member).
A witness votes and keeps the log, holds no data and refuses every
session. It breaks the tie between two data nodes from a third place.

A witness can win an election. After a data node dies, it may be the only
voter with the newest entries, and a data node whose log is behind cannot
win against it. It then brings the most advanced data node up to date and
transfers leadership to it, refusing proposals and reads meanwhile.

Data members must be a majority.

**Preferred leader** (`--raft-preferred-leader ID`). A leader that is not
the preferred member hands leadership back to it once it has stayed within
one append of the log for three election timeouts (about 3 s). This is the
primary of a primary + standby pair.

**Serving and probes.** In leader mode, `/readyz` answers 200 on the leader
only (a witness never), so a DNS or load-balancer health check finds the
node that takes writes. `/metrics` reports `rdb_raft_leader`,
`rdb_raft_leader_id`, `rdb_raft_node_id`, `rdb_raft_witness`,
`rdb_raft_term`, `rdb_raft_commit_index`, `rdb_raft_applied_index`,
`rdb_raft_snapshot_index` and `rdb_raft_halted`.

**When a commit fails on its own node** (both modes). What may refuse a
commit there (strict statement replication, a slot's file on a full disk) is
asked before the entry is proposed, so a refusal is one on every member. The
log not taking the outcome of a commit the group has accepted is tried again
for 30 s: make room on the disk. After that, or when a sync of the log
fails, the member halts: it serves nothing, open sessions included
(`57P03`), and another member leads. A restart applies the entry from the
group's log. The client is told `08007` where the failure is found in the
commit itself: every member gets the write, so it must not be run again. A
shard of one member has no other to lead; it needs room and a restart.

Such a commit is never undone on its node: its row locks went when it
committed in memory, and a later one may stand on its rows. It reaches the log
with the next outcome that does, or a restart applies both from the group's
log, in its order. An exception is a block with schema changes that fails after
its outcome was logged: it is undone whole, and the member halts.

A transaction prepared with `PREPARE TRANSACTION` is the exception: its
place in the change streams is taken after the group's acceptance, and a
failure there halts the member.

**Prepared transactions** (both modes). A `COMMIT PREPARED` or `ROLLBACK
PREPARED` whose transaction may have an entry in the log already (an answer
that was lost, a restart since the `PREPARE`) first waits until this member
has applied it. In certified mode it orders an entry of its own for that,
which changes nothing on any member, so it needs a leader; without one it is
refused and can be repeated.

## 7d. Comparing the members of a group, and rebuilding one

These apply to both modes (`leader` and `certified`), with every member on
1.2.10 or later for the rebuilding. Stop the writes to the group first, and
leave them stopped until the members agree.

**Comparing.** `rdb_raft_applied_index` says how far a member has read the
log, not that it holds every row. So compare the rows, table by table, on each
member's own SQL port, in every database and as a superuser:

```
psql -h MEMBER -d DATABASE -c "COPY (SELECT * FROM orders) TO STDOUT" \
  | LC_ALL=C sort | sha256sum
```

One table must give the same sum on every member. Counting its rows is not
enough: a member can lack an `UPDATE`, or a `DELETE` and an `INSERT`. Where the
sums differ, keep the sorted output of each member and `diff` the files.

**Which member is right.** Where all but one agree, that one is wrong. Where
all differ, the files show which rows. Rebuild from the member that is the most
complete, keep the files, and write what it lacks by hand at the end. A row
that one member alone has may be one that was deleted: look before you add it.

**Rebuilding, in a group of three.** `G` is the member that is right, `X` the
one to rebuild, `Y` the third.

1. Stop all three.
2. Move the data directory of `X` aside; do not delete it yet. Make an empty
   one in its place, with the old one's `rasterizeddb.conf` if there is one,
   and any key or certificate file that was kept there.
3. Start `G` and `X`. Leave `Y` stopped. `G` is elected, because `X` has an
   empty log, and `X` gets everything from it: the log, or a snapshot of `G`'s
   data where the log was cut.
4. Wait until both show the same applied index, and compare them.
5. If `Y` is right, start it. If it is not, do step 2 for it now, and then start
   it.
6. Compare all three. Then let the writes begin. Remove the directories that
   were moved aside when a backup has been made.

**When the log does not go back to the beginning of the data.** A group that was
made over servers with data in them, or with a database besides the first one,
even an empty one, has a log that begins after that. An empty member cannot be
filled from such a log, and halts. It needs the snapshot,
which is taken only once the log was cut. Look at `rdb_raft_snapshot_index` of
`G` before step 1. If it is 0 and the group was made that way, start `G` and `Y`
with a small `--raft-log-keep` (20, say) and wait until it is above 0 on `G`:
the log is cut once it holds more than twice that many entries. If it stays 0,
the log is shorter than that: take 2. Then go on with
step 1, and take the option out again at the end.

Three things to keep to:

- **Never have two empty members at once.** In a group of three they are a
  majority, and could elect one another.
- **Do not empty a member while the others run on.** The leader takes it for
  up to date until another leader is elected, and it stays empty. A snapshot is
  also a copy of whichever member leads, so a wrong one that leads makes
  another wrong one.
- **Not for a database under a customer-controlled key.** A snapshot does not
  carry it; that replica is relocated from a backup.

In a group with a witness, start `G` and the witness first, and `X` when `G`
leads (`rdb_raft_leader 1`): the witness votes and holds no rows. In a larger
group, give every member `--raft-preferred-leader` with the id of `G` while you
rebuild, stop all, start `G` and as many of the others as a majority needs, none
of them empty, and start the empty member when `G` leads.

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
- `--raft-leader-wait-ms N` (default 5000; 0: no wait): how long a COMMIT
  waits for a leader while the group has none (§6).
- `--raft-log-keep N` (default 50000; 0 never cuts the log), `--raft-witness
  ID`, `--raft-preferred-leader ID`: §7c.

A primary + standby + witness across three places (leader mode):

```
# Frankfurt (primary), London (standby), Gravelines (witness): same flags
# on each, its own --raft-id and --raft-listen.
--role shard --cluster-map map --shard-id 0 \
--raft-id 1 --raft-listen fra:7100 --raft-peer 2=lon:7100 --raft-peer 3=gra:7100 \
--raft-witness 3 --raft-preferred-leader 1 --ops-listen 0.0.0.0:9187
```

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
  - sequence, leader-sequence: a value of a `CREATE SEQUENCE` sequence is not
    given again after every node is killed, or by the next leader;
  - leader-sequence-again, sequence-altered: a leader that followed for a
    while goes on after what the one between gave out, `SERIAL` ids too; an
    altered, new, moved or dropped sequence is so on every node;
  - leader-serial-moved, leader-serial-prepared, leader-serial-followed:
    `nextval` and `setval` of a `SERIAL` column's sequence, the ids of a
    prepared transaction, and those of attached and hash partitions are
    known to the next leader;
  - leader-block, leader-cut-off: ids of a block left open while another
    member led, and values a leader could not record, are not kept twice;
  - restart: a node restarts and catches up, and each node in turn is
    killed while writes go on;
  - planned-stop: each node in turn, the leader first, stopped with
    `SIGTERM` and started again under load; clients of the others see no
    error;
  - leader mode: leader-replicates, leader-failover, leader-prepared;
  - witness-failover: primary + standby + witness, failover in about 2 s
    and handback in about 3.5 s, `/readyz` on the serving leader only;
  - leader-snapshot and certified-snapshot: a follower down while the log
    is cut far past it catches up from the leader's snapshot.
- the Raft simulation for witnesses and a preferred leader, including a
  witness handing over to a data node that was behind.

## 10. Not done yet

- A witness cannot send a snapshot. A data node far behind waits for the
  other data node to lead.
- Snapshot copies of databases with storage locations outside the data
  directory point those at the follower's same paths.
- A `setval` of a `SERIAL` or identity column's sequence to a lower value holds
  with the next leader only above the rows there are, and not for a
  hash-partitioned table, nor on a member that was started again since: these
  go on after the ids they have on disk. No id is given twice for it.
- `setval` to a lower value of a `CREATE SEQUENCE` sequence, or to one its
  reservation covers, is known only to its node in certified mode and with
  statement replication.
- The ids of a hash-partitioned table's rows that were deleted before a member
  first applied one with 1.3.0 are not known to it once it was started again,
  unless a leader of 1.3.0 has been stopped cleanly since, which records them.
  Nor, after a start, are ids of an attached partition without a default of its
  own that were taken by inserts and deleted.
- In certified mode an `ALTER SEQUENCE … RESTART` is not seen by a node whose
  own reservation the restarted sequence has reached already. It goes on with
  values of its own class from where it was, which no other node gives.
- A schema change of a table while another node writes to that table can
  lose those rows, or leave the table unreadable, on the node that runs it,
  or halt that node. Stop the writes to the table first. The same holds for
  `TRUNCATE`: the nodes can then hold different rows, with no message.
- Schema changes on two nodes at the same moment can halt one of them, or
  leave a table, a column or an index on one node only: the same name on
  both, or two changes of one table. Run migrations on one node, and those
  of the other application servers after it. (Since 1.2.10, the first view
  of a database made on two nodes at once no longer halts one, nor the first
  sequence, function, type, trigger or partitioned table: two of the same
  kind. One of them can get `40001`.)
- The internal table that each of those kinds is kept in is made by a
  statement of its own. If that gets `40001`, because another node made an
  object of another kind or changed a table at the same moment, or finds no
  leader, or the node ends inside it, the table can be on that node alone.
  The next such object made there, the same statement run again too, then
  halts the others.
- A schema change inside a `DO` block or a function that runs outside a
  transaction commits by itself: one that fails, or is cut short by a crash,
  can stay on that node alone. So can `CREATE UNLOGGED TABLE` and `SELECT
  ... INTO` a new table: use `CREATE TABLE` and `CREATE TABLE ... AS`. In
  leader mode too, and there also `CREATE ANALYTICS TABLE`, and `ALTER
  TABLE` with `PARTITION BY`, `SET TABLESPACE` or `SET ACCESS METHOD`. Run
  other schema changes as statements of their own.
- `CREATE ROLE` and `CREATE USER`, `COMMENT ON` and `CREATE POLICY` are not
  available in a certified group.
