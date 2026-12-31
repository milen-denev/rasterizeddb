# Multi-Primary Replication — Design & Implementation

Status: **implemented**, off by default (`rasterizeddb_core::replication`).
Transport: `rastcp` (TLS 1.3). Target: `rasterizeddb_core`, edition 2024.

## 0. What exists

| Component | State |
|---|---|
| `replication::protocol` — frames, records, negotiation | **Done.** 12-byte header, little-endian, bounds-checked decode |
| Compressed and uncompressed exchange | **Done.** Zstd behind `replication_compression` (on by default), negotiated per link |
| `replication::hlc` — hybrid logical clock | **Done.** 48-bit ms + 16-bit counter, monotonic under clock skew |
| `replication::log` — this node's stream, applied positions | **Done.** Written ahead of the commit through the database's write-ahead log; CRC-framed; size-bounded |
| `replication::manager` — capture hooks, commit path | **Done.** One relaxed load when replication is off |
| `replication::peer` — outbound link | **Done.** Reads the log from where the peer is; batching, linger, adaptive compression, reconnect |
| `replication::server` — inbound listener, apply path | **Done.** Own port, own `rastcp` listener; one apply at a time per origin, one sync per batch, each transaction once |
| Peer authentication | **Done.** Mutual certificate pinning or a cluster CA. See §4.4 |
| `replication::sql` — `REPLICATION …` / `SHOW REPLICATION …` | **Done.** See §7 |
| CLI flags | **Done.** See §6 |
| Loop prevention in a mesh | **Done.** See §3.2 |
| Conflict policies | **Done.** `abort` (default), `skip`, `last-writer-wins`. See §5 |
| Tests | 170 in the library (unit, end-to-end over real TLS sockets, power-cut images of both sides), and 8 authentication tests in `rastcp` |

**Known limits** are in §9, and they are not small: this is eventually-consistent
multi-primary replication, not consensus.

## 1. The shape

Every node accepts reads and writes. A transaction committed on one is shipped to
the others and applied there. There is no primary to fail over from, and no
promotion step when one goes away.

```text
        ┌──────────┐   commits, batched + compressed   ┌──────────┐
        │  node 1  │ ───────────────────────────────▶  │  node 2  │
        │ (primary)│ ◀───────────────────────────────  │ (primary)│
        └──────────┘                                   └──────────┘
              ▲   ╲                                     ╱   ▲
              │    ╲            ┌──────────┐           ╱    │
           clients   ────────▶  │  node 3  │  ◀───────      clients
                                │ (primary)│
                                └──────────┘
```

The intended topology is a full mesh: every node configured with every other, so
each commit reaches all of them first-hand. Relaying — forwarding what arrived
from one peer to the others — exists (`--replication-relay`) for chains and hubs,
and is off by default because in a mesh it sends every transaction *N* times over.

## 2. What travels, and why it is statements

A record is one committed transaction:

| Field | Meaning |
|---|---|
| `origin` | the node that took the write |
| `seq` | its position in that node's stream — contiguous, gap-free, in commit order |
| `commit_hlc` | when it committed, on the cluster's hybrid clock |
| `statements` | the SQL that ran, in order |
| `tables` | what it wrote, for the conflict comparison |

`(origin, seq)` is the global identifier and the deduplication key.

**Why not ship pages or WAL records.** The engine's write-ahead log records byte
ranges of specific files. Two nodes that both accept writes lay their files out
differently — different insertion orders, different free-list decisions,
different compaction timing — so the same physical record means different things
on either side. There is no byte-level correspondence to ship. Statements are the
level at which two nodes agree about what happened, and applying one is a call
the executor already offers (`execute_in_txn`).

**What that costs** is determinism, and §9.1 is about the cost.

## 3. The write path

### 3.1 Capture

Two hooks, both behind one relaxed atomic load:

- `note_statement(tx, sql, table)` — called at the point a write is *known to
  have succeeded*, not when it parsed. A statement that failed is never
  replicated.
- `prepare_family(…)`, then `publish_prepared(tx)` — called from
  `Database::commit_transaction` and `Database::publish_transaction`, which is
  what the autocommit path and pgwire's `COMMIT` both go through. §3.3 says
  why there are two.

The buffer is keyed by `TxId`, so a `BEGIN` block accumulating statements over
several round trips ships as one record and a replica cannot apply half of it.

**Savepoints make a block several ids.** A write inside a `SAVEPOINT` carries the
sub-transaction's id, not the block's, so publishing on the outer id alone would
ship what was written outside the savepoints and silently drop what was written
inside — a replica holding a subset of a transaction that committed whole, with
nothing reporting a problem. `Database::commit_transaction` therefore gathers the
whole family:

- the family is read **at commit**, because a rolled-back savepoint already
  resolves as aborted while its parent runs, and asking afterwards would depend
  on the transaction manager keeping bookkeeping it is not obliged to keep;
- a sub-transaction that was rolled back to contributes nothing, but its buffer
  is still drained;
- statements carry a database-wide order number and are re-sorted, because two
  sub-transactions interleave and concatenating them by id would put an `UPDATE`
  before the `INSERT` it depends on.

Three details that matter for correctness:

- **The numbers of sequences travel.** A row is sent with the number that its
  `SERIAL`, identity or `nextval(…)` column was given here, and the peer's
  counter follows it. (Before 1.3.0 each node counted for itself, and a rolled
  back insert was enough for one key to name two different rows.) An `UPDATE`
  that calls `nextval` or `setval` is sent whole, so it is refused (`0A000`)
  unless it names one row by its primary key. So is one that reads the
  sequence's name from the row.
- **The statement recorded is the one that ran.** Where the engine rewrites a
  statement — a JSON document decomposed into its shadow table — capture happens
  at the leaf, after the rewrite, so a generated UUID travels as a literal
  instead of being generated afresh on each node.
- **Foreign-key cascades are not captured** (`depth == 0` only). A replica
  running the parent statement triggers the same cascades itself; shipping both
  would apply them twice. An action put off to the end of its statement (one
  that fires triggers, or is of a statement with several writing parts) runs as
  a statement of its own and is captured; the parent's statement then carries a
  mark (`/*rdb:keys=…*/`) by which a replica leaves the action to it.
  The same mark tells a replica that the statement's foreign keys were asked
  once the statements after it had run too: the rows of one statement come as a
  statement each when its triggers fire, and one may reference the next.

### 3.2 Loop prevention

The failure mode a mesh has to rule out is each node re-originating what it was
sent, so two nodes bounce a transaction forever under ever-changing sequence
numbers that deduplication cannot recognise.

`enter_apply(tx, origin)` marks a transaction as applying a peer's record;
`note_statement` sees the mark and captures nothing. This is asserted directly —
`a_replicated_transaction_is_not_echoed_back` writes on one node and checks the
other's local sequence has not moved.

### 3.3 Record first, commit, then release

A transaction's record is **written before the transaction commits**, and
**released to the peers only once that commit is durable**. Three failures
this order rules out, all of which happened or could be made to:

- **A committed transaction no peer ever hears of.** The record used to be
  built after the commit, from a buffer in memory, and appended to a file that
  was flushed once a second. A crash between the commit and that flush left a
  transaction that was durable here and unknown everywhere else, with both
  nodes reporting themselves in step. Now the record is in the replication log
  and described to the database's write-ahead log *before* the outcome is, and
  the commit's one sync covers both, record first. Whatever a crash leaves,
  it leaves the record without the commit (the record is voided at the next
  start) or both.
- **A transaction the peers hold and this node disowned.** Nothing is sent
  before it is durable here: the record, and the outcome it depends on. After
  a commit that waited for its sync that is immediate; after one that did not
  (`synchronous_commit = off`) it is the log writer's next round.
- **Two dependent transactions sent in the wrong order.** The sequence number
  is taken while the transaction still holds its row locks. A transaction that
  waited for one of those rows can only be numbered afterwards. Numbered after
  the locks were released, as it was, the waiter could be numbered first, and
  a peer ran the `UPDATE` before the `INSERT` it depended on: no rows matched,
  no error, different data.

A record whose transaction turned out not to commit (its sync failed, or the
node stopped first) keeps its sequence number and carries nothing: a *void*.
A peer applies it by moving past it, so a stream never has a hole for anyone
to wait on.

The cost on the commit path is one positional write and one write-ahead log
record, under a short lock, and no second `fdatasync`. A record that cannot be
written fails the commit, before anything is committed.

A statement that changed no row here (an `UPDATE` matching nothing, a schema
change) has no durable outcome to tie its record to. A schema change's record
is synced on its own account before the statement returns; a row write that
changed nothing is not, since a crash loses nothing a peer could be missing.

Under `--replication-mode sync|majority|quorum:N|all` the commit additionally waits
until that many peers report the transaction applied, bounded by
`ack_timeout`. The local commit has already happened; the timeout bounds how
long a slow peer can hold a client's write open. A peer that refuses the
transaction has not applied it, so the wait times out and the timeout is
counted in the status view.

By default that wait is a best effort: a commit that times out still returns
success (with a warning in the server log), and paused peers are left out of
the count, so pausing every peer quietly makes `sync` asynchronous.
`--replication-strict` (`REPLICATION SET strict on`) makes the mode a
guarantee:

- every configured peer counts, paused or not;
- a commit whose peers have not acknowledged it within `ack_timeout` **fails**
  with SQLSTATE `08007` (transaction resolution unknown). It committed on this
  node; the client is told it may not have reached the others. With
  `ack_timeout_ms = 0` the commit waits without bound instead, as PostgreSQL's
  synchronous replication does;
- a write is refused before it commits, with SQLSTATE `25006`, while fewer peers
  are streaming than the mode needs. A node cut off from its peers stops taking
  writes, so the minority side of a partition cannot grow a second history.
  Reads continue. This is about partitions only: two nodes that are both
  connected and write the same row at the same moment still both commit, and
  the conflict policy decides afterwards (docs/replication-guarantees.md §2).
  The peer count is read when the write starts, so a partition that begins
  during the commit is reported as `08007`, not refused.

The question is asked of the node a client writes to. A transaction that a peer
sends is applied whatever this node can reach, because its origin has committed
it: a node that comes back takes its peers' records first and is counted by them
as soon as it does. (Before 1.3.0 such a node refused them, and restarting a
strict cluster node by node could end with every node refusing writes.)

What a server writes for itself as it starts, before it serves anyone (its role
catalogue, its first role, the owners of its relations), is not asked whether
peers are there, and waits for none: a new strict cluster comes up in any order.
A client's writes are refused until enough peers stream. (A 1.2.9 node exits at
its first start with `25006`: start such a node once without
`--replication-strict`.)

The price is write availability: under `sync` with one peer, losing either node
stops writes on the other. Use `majority` to keep writing through the loss of a
minority: a commit waits for half the peers, rounded up, which with this node is
more than half of the cluster, and the number follows the peers as they are
added and removed. `quorum:N` sets the number by hand. Refusals are counted as
`strict_refusals` in `SHOW REPLICATION STATS`.

**Prepared transactions** (`PREPARE TRANSACTION`, builds with `sharding_2pc`)
reach the peers at their `COMMIT PREPARED`, which waits for them as a `COMMIT`
does, its locks already released, and answers `08007` where that would. The
transaction is then committed here and its identifier is gone.

- Under strict, a transaction that wrote is refused with `25006` at `PREPARE
  TRANSACTION` too. A `COMMIT PREPARED` that is refused leaves it prepared: ask
  again when the peers are back.
- `PREPARE TRANSACTION` refuses one that began before replication was turned on
  (`55000`), and one whose statements do not fit one record (`54000`).
- `COMMIT PREPARED` is refused (`55000`) while the node replicates if the
  transaction's statements were not kept: it was prepared while replication was
  off or by a server older than 1.2.10, or restored at a backup mark. It stays
  prepared. `ROLLBACK PREPARED` undoes it; after `REPLICATION DISABLE` it can be
  committed on this node alone, and the peers then lack its rows (§7.1). One
  that only locked rows is not refused, unless a server older than 1.2.10
  prepared it.

## 4. The wire

```text
+--------+--------+--------+--------+
| 'R' 'R'| ver    | kind   | codec  |
+--------+--------+--------+--------+
| flags  |    reserved     |
+--------+-----------------+
|            raw_len       |   payload length *before* compression
+--------------------------+
|         payload ...      |
+--------------------------+
```

`raw_len` in the header lets the receiver size its decompression target exactly
once and reject an implausible expansion before spending memory on it. Every
length field is checked against what is actually in the buffer before it is used
to reserve anything, so a malformed frame is an error and never a panic in an
accept loop.

`rastcp` supplies TLS and length-prefixed framing, so this layer does not
concern itself with either.

### 4.1 Compression

Negotiated once per connection: the caller advertises a mask of codecs it can
decode, the answerer picks from the intersection and says which. A build without
`replication_compression` advertises only `none` and interoperates fine — the
link falls back to uncompressed rather than failing.

Three modes:

| Mode | Behaviour |
|---|---|
| `off` | never; right on a loopback or a dedicated link where CPU is scarcer than bandwidth |
| `always` | above the size floor (default 512 bytes) |
| `auto` (default) | as `always`, but stops while the observed ratio shows it is not paying for itself |

A compressor context is kept per link rather than per frame — zstd's context owns
its window and hash tables, and rebuilding one per batch would put an allocation
and a table clear on every send.

Compression that *expands* a payload is discarded and the original bytes are
sent, so a frame is never larger for having tried.

### 4.2 The sender reads the log

Each peer's sender reads this node's log from where *the peer says it is*, up
to the release mark of §3.3, and sends what it finds in one frame: up to a
record and byte limit, after waiting at most `batch_linger` (default 500 µs)
for more. One TLS record, one round trip and one compression pass are
amortised over a batch, and at low load the batch is one record.

There is no queue between the commit path and a peer. There used to be a
bounded one, with the log as its overflow, and the two paths disagreed: the
queue delivered in arrival order, an overflow dropped records and fell back to
the file, and a relayed record that was dropped was never caught up at all.
The log is in sequence order and holds everything; its newest few thousand
records are served from memory.

Every handshake and every acknowledgement carries the peer's own account of
how far it has applied each origin, and the next read starts there. So a
refused record is offered again and never passed over, and a peer that was
rewound is followed back.

A link is in one of three states, shown by `SHOW REPLICATION`:

| State | Meaning |
|---|---|
| `up` | the peer is taking what it is sent |
| `stalled` | the peer refuses the next transaction; it is offered again, less and less often, and the stream picks up by itself once the cause is gone |
| `needs reseed` | the peer needs history this node no longer holds; **nothing** is sent, because sending the rest would skip the missing part |

One transaction is one record and travels in one frame, up to 64 MiB. A
transaction whose statements could not fit is refused at commit.

### 4.3 Measured

360 rows inserted by six concurrent writers, two nodes, `always:zstd:1`,
20 ms linger:

```text
captured 361, published 361, applied 361, duplicates 0
conflicts 0, failures 0, gaps 0, ack timeouts 0
61 batch(es), 60 compressed: 52439 bytes of payload went out as 12331 (76.5% smaller)
```

`applied`, `duplicates` and `conflicts` count this node's own transactions
by what its peers answered, so a node that writes nothing shows `applied 0`
however much it receives. What a node has taken from each peer is the
`applied through: <node> → <sequence>` line.

Roughly six transactions per batch and **76.5%** off the wire. Repetitive SQL is
what zstd is good at, and replication traffic is nothing but.

With one statement at a time — a single client, serial round trips — batches are
one record each, fall under the 512-byte floor, and go uncompressed. That is the
floor working: compressing 150 bytes costs a call and a header and saves nothing
a TLS record notices. The status view says `none compressed` rather than
reporting a negative saving.

### 4.4 Authentication

TLS gives a private channel for free and gives *identity* only when someone
configures it. Without that second half the link is encrypted against a passive
eavesdropper and open to an active one: an attacker in the network path presents
any certificate, is believed, and from then on reads and rewrites everything —
including the shared token, which travels inside the tunnel and so protects
nothing against an attacker already inside it.

`--replication-auth` picks one of three:

| Mode | What it proves | Setup |
|---|---|---|
| `insecure` | nothing | none; refused on any non-loopback listen address |
| `pinned` | each node holds the other nodes' exact certificates | one self-signed certificate per node, fingerprints distributed |
| `ca` | each node holds a certificate the cluster authority signed | one CA, a signed certificate per node |

Both authenticated modes are **mutual**: a client verifies the server it reached
*and* presents a certificate the server verifies. Half of that is not much use —
verifying the server stops you talking to an impostor, and requiring a client
certificate stops an impostor talking to you.

The token (`--replication-token`) stays available and is now what it should
always have been: a second, cheap check that catches a misconfigured node, rather
than the only thing standing between the cluster and the network.

#### Setting up pinned mode

Once per node:

```text
$ rasterizeddb_core --replication-generate-identity /data --replication-addr 10.0.0.1
wrote /data/replication-cert.pem
wrote /data/replication-key.pem (mode 0600)

fingerprint: f954bd37c0086d024b2dd4c790adc0e502b634f62c12efc324a9fbb0ab4ece98
```

Then start each node with its own certificate and every other node's
fingerprint:

```bash
rasterizeddb_core --location /data --replication --node-id 1 \
    --replication-auth pinned \
    --replication-cert /data/replication-cert.pem \
    --replication-key  /data/replication-key.pem \
    --replication-peer-fingerprint <node 2's fingerprint> \
    --replication-peer-fingerprint <node 3's fingerprint> \
    --peer 'two@10.0.0.2:61171' --peer 'three@10.0.0.3:61171'
```

The fingerprint is SHA-256 over the certificate's DER, which is the same value
`openssl x509 -fingerprint -sha256` prints, so it can be checked without this
tool. Each node also logs its own at start-up.

A wrong pin fails the handshake and says so:

```text
last error: could not connect to 10.0.0.2:61171: the server presented certificate
f954bd37…ce98, which is not among the pinned ones
```

Naming `--replication-cert` without `--replication-auth` selects `pinned`, and
naming `--replication-ca` selects `ca` — an operator who went to the trouble of
supplying certificates gets them used rather than silently running
unauthenticated.

#### Why `insecure` is refused off loopback

It is the one configuration that looks safe and is not: the traffic is
encrypted, so nothing about it appears wrong, and anyone who can intercept the
address can impersonate a peer and write to every node. `validate()` rejects the
combination outright rather than warning about it.


## 5. The apply path

Records of one origin are applied **one at a time, in order, under that
origin's lock**: the same record arriving on two connections (a link that
reconnected while its old request was still being served, a resync during a
push) is applied by one and reported as already held by the other. A batch
runs in a task of its own, so a transport timeout cannot cut an apply between
two statements and leave a transaction open.

Per record:

1. **Own record** (origin is this node) → `Duplicate`, ignore.
2. **Already applied** (`seq <= high_water`) → `Duplicate`.
3. **Gap** (`seq > high_water + 1`) → refuse. A record cannot be applied over
   a hole; the statements before it may be what make it valid. This holds from
   nothing as well: a stream is taken from its first transaction or not at
   all. (It used to be taken up wherever the first record arrived, which in
   practice skipped a transaction this node had just refused.)
4. **Void** (the origin's transaction did not commit) → move past it.
5. **Superseded** under `last-writer-wins` → `Conflict`, advance past it.
6. Otherwise: begin a transaction, mark it as an apply, run the statements,
   write the position (§5.2), commit.

The records of a batch share **one `fdatasync`**, and nothing is acknowledged
before it. The origin commits many writers under one sync; a peer paying one
each could never keep up, and falling behind is where the other failures
start. If the sync fails, nothing of the batch is acknowledged and the
origin's stream is halted until the node is restarted (§5.2). A schema change
is synced on its own.

### 5.1 Conflict policies

Two nodes writing the same key at the same time is what this topology *permits*,
so one of the two arrivals will not apply cleanly.

| Policy | Behaviour |
|---|---|
| `abort` (default) | abort the transaction and **stall that origin's stream**, loudly |
| `skip` | skip the failing statement, apply the rest, move on |
| `last-writer-wins` | drop records a strictly later local write supersedes; skip failures |

`abort` deliberately does not advance the applied position. The stream stops and
says so — a visible stall an operator can act on, rather than a transaction
silently skipped and quiet divergence afterwards. PostgreSQL's logical
replication makes the same choice.

`last-writer-wins` compares hybrid timestamps **per table, not per row**: the
engine stores no per-row commit stamp, so the finest granularity available is
"when did this node last commit anything to this table". A record older than the
local write to *every* table it touches is dropped; one that is newer for any of
them still carries information and applies. Ties are broken by node id so both
ends of a link reach the same verdict. Schema changes are never dropped this way
— a `CREATE TABLE` discarded as superseded would leave everything after it with
nowhere to go. Of a transaction that has row writes beside a schema change, the
change is made and the superseded row writes are passed over (1.2.10 and older
drop such a transaction whole). A `TRUNCATE` is a row write here, and a transaction with a
`setval` in it is dropped with its rows.
The temporary relation that a `WITH` feeds a write
from travels with it, and is neither a table it writes nor a schema change.

When each table was last written is rebuilt at start from the replication log,
as far back as the log goes. It used to be kept in memory only, so after a
restart nothing was superseded and the first old record to arrive won over a
newer row.

### 5.2 Each transaction is applied once

Applying a record and noting that it was applied are two writes. Noted first,
a crash between them loses the transaction; noted after, as it was, the
transaction is applied again on restart, and a replayed `INSERT` into a table
without a unique key, or a `SET n = n + 1`, lands twice.

So the note is conditional and goes first. Before an applying transaction
commits, an *intent* is written through the write-ahead log: "this origin
moves from `prev` to `seq`, if transaction `tx` committed". The outcome is
logged after it, in the same log, and one sync covers both. After any crash
the log holds a prefix, so an outcome is never there without its intent. At
start each origin's position is its last settled one, moved along its intents
for as long as each one's transaction committed: exactly the last transaction
whose rows are there, including when the cut fell part-way through a batch.

A **schema change** makes itself durable over several syncs, so it is undone
with its transaction as one in a client's `BEGIN … COMMIT` is: what it replaces
is kept aside until the record is durable, a table it makes is dropped again,
and a `DROP TABLE` runs only once the record is. A record that fails at its
last statement, or that a crash cuts short, therefore leaves nothing of the
ones before it, whatever it mixes, and is applied when the origin offers it
again. (A 1.2.9 node leaves such changes in place: the record then fails with
"already exists", and the link reports `stalled`. Upgrading the node does not
take back what is there already; a fresh base copy does, §9.5.)

Room for this: a change that rewrites a table's rows on a peer takes a copy of
the table for as long as the record runs. A transaction of nothing but one
`ADD COLUMN`, `DROP COLUMN` or named `CREATE UNIQUE INDEX` takes none.

Those, the conversion of a plain table to a partitioned one, and the drop of a
table that this node could not open are made at once. A mark that one was
started is written ahead of it. Until the record is applied, such a change that
fails because its work is already there (the column exists, the table is
already gone, or is partitioned by the key the conversion names) is taken as
done, where this node made it in a try before, or may have made it before it
was restarted. So are the changes of a table that stand before its conversion
in the record, which nothing can undo once the table is converted. Any other failure of the kind is a conflict,
at every delivery, wherever the statement stands in its transaction. (A mark
that a 1.2.9 node left is read as that release meant it: all that the
transaction had made stayed. 1.2.9 does not read a mark of 1.3.0.)

`ATTACH PARTITION` and `DETACH PARTITION` are not sent as such: the changes and
catalogue rows they are made of are, and are undone with their record. `SET
TABLESPACE` changes nothing.

A `DROP TABLE` in a block is sent where it stands in the block, with the rest
of it, so a block may drop a table and make another of its name.

**A log sync that fails** under an applied batch is treated as a failed commit
sync is everywhere else: the write-ahead log refuses further commits until the
node is restarted, the origin's stream is halted until then, nothing of the
batch is acknowledged and nothing is undone. The restart's replay decides what
survived, and the positions, which ride the same log, come back agreeing with
the rows.

Only the log's sync counts for this. Once it has succeeded the batch is
durable and is acknowledged, even if copying the transaction outcomes into the
status file then fails: the log already holds them, the copy is retried at the
next sync and redone by a restart's replay, and the failure is logged as an
error for the operator. The stream is not halted over it.

## 6. Configuration — CLI

```bash
# node 1
rasterizeddb_core --location /data --replication --node-id 1 \
    --peer 'two@10.0.0.2:61171' --peer 'three@10.0.0.3:61171'

# node 2
rasterizeddb_core --location /data --replication --node-id 2 \
    --peer 'one@10.0.0.1:61171' --peer 'three@10.0.0.3:61171'
```

| Flag | Default |
|---|---|
| `--replication` | off |
| `--node-id <N>` | unset; required, and must be unique and non-zero |
| `--peer <name@host:port>` | none; repeatable |
| `--replication-addr <IP>` | `127.0.0.1` |
| `--replication-port <PORT>` | SQL port + 1 (`61171`) |
| `--replication-cluster <NAME>` | `rasterizeddb` |
| `--replication-token <SECRET>` | unset |
| `--replication-compression <SPEC>` | `auto:zstd:1` |
| `--replication-mode <MODE>` | `async`; also `sync`, `majority`, `quorum:N`, `all` (see §3.3) |
| `--replication-ack-timeout-ms <MS>` | 5000 |
| `--replication-strict` | off (see §3.3) |
| `--replication-conflict <POLICY>` | `abort` |
| `--replication-batch-records <N>` | 256 |
| `--replication-batch-bytes <N>` | 1 MiB |
| `--replication-linger-us <US>` | 500 |
| `--replication-queue <N>` | 8192 |
| `--replication-relay` | off |
| `--replication-retention-mb <N>` | 256 |
| `--replication-auth <MODE>` | `insecure`, or inferred from the certificate flags |
| `--replication-cert <PATH>` / `--replication-key <PATH>` | unset |
| `--replication-ca <PATH>` | unset |
| `--replication-peer-fingerprint <HEX>` | none; repeatable |
| `--replication-generate-identity <DIR>` | writes a certificate pair, prints its fingerprint, exits |

The replication listener is a separate port from the SQL one, deliberately: a
deployment usually exposes SQL to applications and replication only to the other
nodes, and that distinction is a firewall rule, which needs a port.

## 7. Configuration — SQL

```sql
REPLICATION ENABLE
REPLICATION DISABLE

REPLICATION ADD PEER 'berlin' ADDRESS '10.0.0.2:61171'
REPLICATION ADD PEER 'tokyo'  ADDRESS '10.0.1.7:61171' WITH (COMPRESSION = 'zstd:3')
REPLICATION DROP PEER 'berlin'
REPLICATION PAUSE PEER 'berlin'
REPLICATION RESUME PEER 'berlin'
REPLICATION RESYNC PEER 'berlin' FROM 0
REPLICATION ADOPT PEER 'berlin'      -- only when it holds more of this node's stream than this node does (§8)
REPLICATION CHECK                    -- compare every table with every peer, row for row (§7.1)
REPLICATION CHECK PEER 'berlin' TABLE orders

REPLICATION SET compression = 'auto:zstd:1'
REPLICATION SET mode = 'quorum:1'
REPLICATION SET conflict = 'last-writer-wins'
REPLICATION SET batch_linger_us = 500

SHOW REPLICATION            -- summary and a line per peer
SHOW REPLICATION STATUS     -- counters
SHOW REPLICATION PEERS
SHOW REPLICATION SETTINGS
SHOW REPLICATION KEYS       -- what SET accepts
```

Runtime changes are **not persisted**. A peer added with a statement is gone
after a restart unless the flag is added too. That is deliberate: what a node
comes up as should always be what its command line says.

`node_id` cannot change while replication is running — moving a node's identity
under a live cluster makes its stream ambiguous. A server started without
`--node-id` has none: its settings can still be changed (`REPLICATION SET`, or
`SET CONFIG replication.<key>`), and `REPLICATION SET node_id = <N>` gives it
one, but a peer cannot be added and replication cannot be enabled until it has
one. The token is never echoed by
`SHOW`; it reports `(set)` or `(unset)`.

**Where a lagging peer's time goes.** `SHOW REPLICATION STATS` carries three
counters for this. On the sending node, `push_round_trip_us` is the total time
its batches took to be acknowledged: the wire both ways and everything the peer
did in between. On the receiving node, `batches_applied` and `apply_us` are how
many batches it applied and how long that took. Read both nodes before and
after a spell of load: if the receiver's `apply_us` is nearly all of the
sender's `push_round_trip_us`, the peer is short of apply, and no amount of
network will help it; if it is a small part, look at the link. On two nodes on
one machine, 16 writers gave an apply of 20.4 ms in a round trip of 20.9 ms.

**Batches in flight.** A link keeps up to `pipeline_depth` batches of its own
node's stream on the wire before it waits for an answer (8 by default;
`--replication-pipeline-depth`, or `REPLICATION SET pipeline_depth`). Waiting for
each answer caps a link at one batch per round trip, which on a long link is the
whole limit: at a 40 ms round trip, 24 single-transaction batches took 1.03 s
one at a time and 0.14 s eight at a time. The peer still applies the batches
one after another and in order — only the waiting overlaps — so on a short link,
where the apply is most of each round trip, it changes little. A batch the peer
refuses holds everything behind it exactly as before: the peer applies none of
the batches already sent after it, and the stream starts again from where the
peer says it is. `pipeline_depth = 1` waits for each answer.

**A quiet link is kept alive.** A node's link to a peer carries transactions
when there are some; when it has carried nothing for `keepalive_ms` (10 seconds
by default) — because there is nothing to send, or because the peer is refusing
what there is and the next offer is not yet due — it sends a `PING` instead. Two things follow. The receiving end closes
a connection it has not heard from for its request timeout, so without this the
first write after a quiet spell would find the link closed, rebuild it, and
arrive late by the reconnect delay. And a peer that has gone is reported down
within one interval, where a link that only spoke when it had something to send
would read "connected" for as long as nothing was written. `REPLICATION SET
keepalive_ms = 0` turns it off; whatever it is set to, a link is never left
quiet for more than a third of `request_timeout_ms`. Every build answers a
`PING`, so a node with this talks to a peer without it.

Example:

```text
$ psql -c "SHOW REPLICATION STATUS"
 node 1 of cluster 'rasterizeddb' — enabled
 listening on 127.0.0.1:7441, mode async, conflict abort, compression auto:zstd:1
 local sequence 361, clock 1787234791376.1, 1 peer(s), 0 open capture(s)
 released to peers through 361, 0 committing or awaiting their sync
 captured 361, published 361, applied 361, duplicates 0
 conflicts 0, failures 0, gaps 0, ack timeouts 0
 61 batch(es), 60 compressed: 52439 bytes of payload went out as 12331 (76.5% smaller)
 replication log holds 56527 bytes, retention 256 MiB
 peer             address                  node   state      acked    lag      queued   codec
 two              127.0.0.1:7442           2      up         361      0        0        zstd
```

### 7.1 Checking that two nodes hold the same rows

`SHOW REPLICATION` compares sequence numbers: how much of each stream a node
has applied. That is not the same as holding the same rows, and the one time a
pair diverged here both nodes reported the peer up with a lag of zero.

`REPLICATION CHECK` does not take the stream's word for it. Each node reduces
every table a client made to a row count and a checksum over its rows'
**values** (order-independent, so the two nodes need not store rows in the
same order), and the two are compared. Values, not stored bytes: two nodes
that both hold a row correctly can lay it out differently, with different
bytes left under a `NULL`, a dropped column still in one node's layout, or a
`CHAR(n)` padded on one and not the other. Each live column is read by name,
a `NULL` counts as a `NULL` whatever lies under it, and a `character(n)` is
compared without its trailing spaces. Only a `character(n)`: in `text` and
`varchar` a trailing space is part of the value, and `'a'` against `'a '` is
a difference:

```text
$ psql -c "REPLICATION CHECK"
 node 1 and berlin (node 2) are in step: each has applied all the other has committed (5120 from here, 14 from there)
 3 table(s) compared: 1 DIFFERENT, 0 on one node only
 DIFFERENT  orders: 5100 rows here, 5099 on berlin
```

The comparison only counts when the two nodes are **in step**: nothing was
committed or applied on either while it read its tables, and each has applied
all the other has released. Otherwise it is tried again a few times and then
reported as `NOT in step`, since a table read while a transaction is in flight
differs for an honest reason. Run it when the nodes are quiet.

A table of more than two million rows is read in slices of its integer primary
key (`pk % K`, each slice about two million rows), so memory stays bounded; the
note column says how many. One without an integer primary key is counted but
not read, because its rows would be held in memory while they are hashed. It
says which table differs, not which rows.

## 8. The files

Beside the data, all named `db_replication.*`, and none is a source of truth
for user data — the WAL and the transaction status log remain that.

- **`db_replication.log`**, then **`db_replication.log.<n>`** — this node's
  stream, and what it relays, in files that are only ever appended to.
  CRC-framed records, each a positional write described to the database's
  write-ahead log, so a commit's sync covers its record and a replay (after a
  crash, or in a restore) puts back whatever a file lost. A record of a
  transaction that wrote rows names that transaction, and counts only if it
  committed. Bounded by `--replication-retention-mb`: a file grows to an
  eighth of the budget, the next one is started, and past the budget the
  oldest files are removed whole. Nothing is ever copied or rewritten: a file
  can be rebuilt from the write-ahead log only if everything in it went
  through that log, and a log that was compacted by copying came back from a
  restore empty.
  The budget is for a peer that is away. A file that a **connected** peer has
  not been sent all of yet is kept past it, up to four times the budget: under
  a burst the origin's many writers outrun a peer applying one transaction at
  a time, and letting go of what such a peer still needed turned a few seconds
  of lag into a node to reseed.
- **`db_replication.state`** — how far each origin's stream is applied and
  durable: one checksummed 64-byte slot an origin, overwritten in place. A
  slot that does not check out stops replication from starting rather than
  being guessed at. A state file of the earlier format (pairs) is converted
  at open.
- **`db_replication.intents`** — the steps of §5.2 not yet settled into a
  slot. Emptied when nothing is waiting on it.

All three are settled at **every server start that finds them**, whether or
not replication is switched on: an entry written ahead of a commit that never
happened is decided by asking how its transaction ended, and that has to be
asked before anything can forget the answer.

**Restoring this node** from a backup brings these files back with the
tables, to the same point: the positions especially, since a position older
than the rows would have the peers' transactions applied a second time. Keep
them.

**Seeding a different node** from this one's backup must remove every
`db_replication.*` file from the copy, and from the node it will pair with
(§9.5): they describe this node's stream and positions, not the new node's.

**A node restored to an earlier point** than its peers have seen is behind its
own stream: a peer holds transactions of this node that this node no longer
has. The link reports `needs reseed` and sends nothing, because the peer would
take every new transaction numbered below what it holds as one it already
has. Reseed one side from the other; or, to keep both as they are,
`REPLICATION ADOPT PEER '<name>'` moves this node's sequence past what the
peer holds.

An **in-memory** database has no files, and its log is the in-memory window
alone. It reports that window as its retention boundary.

There is **no downgrade** to a build from before this format: an earlier build
cuts the log at the first record it does not recognise.

## 9. Limits

### 9.1 Statements must be deterministic

`NOW()`, `RANDOM()`, `CURRENT_TIMESTAMP` and friends are re-evaluated on each
node and produce different rows there. The capture path warns once per marker per
process. It warns rather than refuses: `NOW()` in a `WHERE` clause is usually
harmless, and rejecting the statement would be a worse answer than replicating it
and saying why it might drift. Compute the value in the client and send a
literal.

Values the *engine* generates internally are not affected — see §3.1.

Each peer evaluates a statement by its own release's rules, so where a release
corrects how a value is read, peers of the older one store the older value.
1.2.10 and later read `'20240131'` written for a `timestamp` column as that day;
1.2.9 reads it as microseconds after 1970. Bring all peers to one release soon
after each other, and while they differ write dates as `'2024-01-31'`, which
every release reads alike. A Raft group ships rows, not statements, and is not
affected.

**Sequences are counted by each node.** What a node has not received it does not
count past, so two nodes that take a number from one sequence at the same moment
can take the same one. Nodes that write to one table at once are not promised
different numbers. Where the column is a key, neither node takes the other's
row: the stream stops with `23505` on both under the `abort` policy, and under
the others each keeps its own row. An `INSERT … ON CONFLICT` of that column that
made a row is sent as a plain `INSERT`, so it does not write over the other
node's. So is one that names the key by its constraint, and one that names none
where every unique key of the table has such a column. Any other is sent as it
was written, and a row that meets another there is kept or updated on each node
by itself. Where the column is no key, both nodes have both rows, with one
number. Insert into such a table on one node, give each node a sequence of its
own (`START 1 INCREMENT BY 2` and `START 2 INCREMENT BY 2`) and name it in the
statement, or use `UUID` keys.

**A `setval`, and `ALTER SEQUENCE … RESTART`, reach the peers.** The sequence of
a serial or identity column goes on there after the value that was set. One made
with `CREATE SEQUENCE` goes on after the 32 values this node has reserved from
there. Forward and back, and a `setval` at once, whatever becomes of its
transaction; in one that has changed the schema, with its commit, and on a peer
once all of that transaction is applied. Numbers that
another node takes at the same moment are not covered, as above. With strict
replication, a `setval` is an error (`25006`) while too few peers stream; the
node it ran on has moved the sequence then.

**A session's temporary tables** are made on the peers too, in memory, since a
later write may read them. A peer that is restarted has lost them: statements
that write only such a table are passed over from then on. A write of a
permanent table that reads one is sent with the values it read. The peers drop
the table when the session does, or ends, and empty it as `ON COMMIT DELETE
ROWS` says; in a prepared transaction, with its outcome. Where a node stops
without ending its sessions, its peers keep their temporary tables, in memory,
until they are started again themselves.

### 9.2 What authentication does not cover

`pinned` and `ca` establish that the peer holds a certificate this cluster
accepts. They do not express *authorisation* beyond that: every authenticated
node is a full peer and may write anything. There are no per-node privileges,
and revoking a node means removing its fingerprint (or revoking its certificate)
and restarting the nodes that trusted it — there is no CRL or OCSP check.

### 9.3 This is not consensus

No leader election and no quorum reads. By default there is no split-brain
protection either: two partitioned halves both keep accepting writes, and the
conflict policy decides what happens when they meet. `--replication-strict`
with `majority` closes most of that: the
minority side refuses writes (§3.3). It is still not consensus. A write that
committed on the majority side's node before the partition was noticed, and
was not yet acknowledged, is reported to its client as `08007`, not undone. If
you need a single serialisable history, use the sharded deployment with
`sharding_raft`.

### 9.4 Ordering is per origin

Each node's stream is applied in the order that node committed it. Two nodes'
streams are ordered against each other only by hybrid timestamp — enough to order
causally related commits, not enough to serialise concurrent ones. That is what
multi-primary means.

### 9.5 A new node needs a base copy

Replication ships what happens from now on, not what happened before. A node
joining a cluster that already holds data must be seeded from a backup first,
with every `db_replication.*` file removed on both sides (§8). A node that
holds nothing of an origin whose log no longer starts at its first transaction
is not sent anything: the link reports `needs reseed`.

What every node does for itself at first start — its role catalogue and its
first role — is not replicated. Its privileges table (`__rdb_acl`) and the
owner rows in it are: they are made with `CREATE TABLE IF NOT EXISTS` and one
upsert per row, so every node's copy arrives at the others as already in
place. A peer's create of any `__rdb_*` catalogue that this node already
holds is taken as applied. Releases up to 1.1.1 sent a plain `CREATE TABLE
__rdb_acl`, and two empty nodes started together stalled each other's streams
at the first transaction. Start such a node alone once before it joins, so
its catalogues exist first (tools/compat).

### 9.6 Conflict granularity

`last-writer-wins` resolves per table, not per row (§5.1). Row-level resolution
would need a per-row commit stamp, which the storage format does not carry.

### 9.7 Rows that others wrote while a transaction was open

An `UPDATE` or `DELETE` travels as its statement, at the place of its
transaction's commit. The peers run it after every transaction that committed
before that, also those whose rows it did not see here. `UPDATE t SET n = 1
WHERE n < 5` in an open transaction does not change a row that another session
inserts and commits meanwhile, and on a peer it does.

The longer the transaction is open, the likelier this is, and a prepared one may
be open for days. When a `COMMIT PREPARED` finds that others have written to a
table of the transaction since its `PREPARE`, and one of its statements may take
more than the rows it names, it commits and says so (a `WARNING`, and a line in
the server log). It knows the tables the transaction wrote, not those it only
read, and not a write that another node had committed before the `PREPARE` and
that arrived after it. An ordinary block is not checked. Compare the nodes with
`REPLICATION CHECK` (§7.1).

To avoid it, name the rows by primary key in such transactions, or lock the
table first (`LOCK TABLE t IN SHARE ROW EXCLUSIVE MODE`), which holds off the
writers of this node until the transaction ends.

### 9.8 Nodes of different releases

A node runs each statement again, so it has to know it. Bring every node to
1.3.0 before you use what is new in it. A 1.2.10 node is an older one here, as a
1.2.9 node is.

Some schema changes are refused (`0A000`) while a peer has not said that it
runs 1.3.0:

- a `DEFAULT` that names the session, is a condition (`(1 = 1)`) or is a number
  outside the range of its column, and a `CHECK`, a `DEFAULT` or a generated
  column that calls a function;
- `SET EXPRESSION`, `DROP EXPRESSION`, `DROP IDENTITY`, `SET GENERATED` and the
  options of an identity column's sequence;
- `EXCLUDE` constraints, `UNIQUE NULLS NOT DISTINCT` and `DEFERRABLE` keys;
- `DROP COLUMN … CASCADE` of a column that a generated column reads;
- a `PRIMARY KEY`, `UNIQUE` or `FOREIGN KEY` constraint of a column-only table;
- `REPLICA IDENTITY`.

A peer that this node has not reached since it started counts as one that has
not said so. Start that peer, or remove it from this node's peers. Partitions
are made, attached and detached while a peer is away; only one that has said
that it is older stops those that need any of this.

In a column-only table, `UPDATE`, `INSERT … ON CONFLICT` and most forms of
`ALTER TABLE` are refused (`0A000`) while a peer has said that it is older.

These are not checked. While a 1.2.9 node is among them:

- End every prepared transaction of a node before you update it. 1.2.9 did not
  keep the statements, so 1.2.10 refuses to commit it while it replicates
  (§3.3). One that 1.2.10 prepared reaches a 1.2.9 peer as any transaction does.
- Keep the sessions that write in UTC, and `DateStyle` at `ISO`. A 1.2.9 node
  reads a time written without an offset as UTC, whatever `TimeZone` the
  session has that wrote it, and refuses a date written day first.
- Do not insert into a table with a stored generated column on a 1.3.0 node.
  A 1.2.9 node refuses the row, from another 1.2.9 node as well, and with the
  `abort` policy the stream stops there until it is upgraded.
- Write a parent row before the rows that reference it, in a transaction with
  `DEFERRABLE` foreign keys and in one `INSERT` too, and do not call sequence
  functions (`nextval`, `currval`, `setval`) in statements on the 1.2.9 node.
  The stream stops at such a statement, between two 1.2.9 nodes as well.
- Run a `setval` on every node. A 1.2.9 node tells nobody of one. It passes over
  what a 1.3.0 node says of a serial column's sequence, and reads that of a
  `CREATE SEQUENCE` at its next start.
- Do not drop a table and make another of its name in one transaction on the
  1.2.9 node: it sends the drop after the rest, and the stream stops at the
  `CREATE TABLE`. A 1.2.9 peer takes such a transaction from a 1.3.0 node. It
  drops the table at once, and does not have it back if a later statement of the
  transaction fails there.
- Do not declare `EXCLUDE` constraints or `DEFERRABLE` keys on the 1.2.9 node. It
  takes them and does not enforce them, and a 1.3.0 peer does.
- Row security policies are kept by a 1.2.9 node and not enforced there.
- Close the sessions that have temporary tables before you restart a 1.2.9 node:
  it stops at the next statement about one.
- The temporary tables of sessions on a 1.2.9 node stay on its peers until those
  are started again: it does not say that they are gone, nor that `ON COMMIT
  DELETE ROWS` emptied one. A 1.2.9 peer drops those of sessions on a 1.3.0
  node.
