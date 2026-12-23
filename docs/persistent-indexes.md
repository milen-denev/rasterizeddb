# Persistent indexes

Status: **phases 0, 1, 2 and 3 built; `snapshot` is the default since
2026-12-07; crashed opens extend the snapshot (below).** `core/index_store`
is the code (slices B9-B18, listed in its module comment):
- Phase 1: the write gate, `.ixm` markers and FILTER snapshots, sealed at
  every clean point (shutdown, `rdb_index_checkpoint`, the idle checkpoint,
  a partition's idle close) and loaded at open instead of rebuilt;
  `_flt.db` is retired.
- Phase 2: B-tree, hash and path INDEX sections, written and loaded under
  `index_snapshot.index_storage = snapshot` (`--index-storage`, `SET
  CONFIG`), with the load audit and `rdb_index_check`. The open-time gate
  was met warm on 2026-11-08: 0.104 s against a 1.31 s rebuild, 7.9%.
- **Default `snapshot` (2026-12-07, owner's Q3).** Under `rebuild` a table
  larger than the memory it may use never finished its open: the rebuild
  read the whole table (11.5 GB for 10M YCSB rows) and, under a 2 GB cap,
  evicted what it read, so key lookups scanned for good (232 reads a
  second against 22,159 loaded; docs/performance.md). `rebuild` stays
  available.
- **Phase 3: GIN sections (2026-12-07).** A gin index held in memory is
  captured through its C3 stream into a GIN section, which is an INDEX
  section whose keys are the items' eight big-endian bytes (they order as
  the items do), and loaded through C9 (`GinIndex::load_sorted`). A vector
  (ANN) gin index, which is its graph, and a paged gin index keep their
  table on a rebuild at open, as before. The audit still does not compare
  gin indexes.
- **Crash delta (2026-12-07).** A crashed table whose writes since its
  last seal only appended slots loads the snapshot and indexes the slots
  after it, rather than rebuilding (§4 "Crash delta").
- Not built: the rest of phase 4.

The design below is as written, with "Deviations, as built" notes per
section.

This revision cuts the design to a small v1
and applies the 2026-10-17 verification round (43 corrections), the owner's
v1 review (27 findings, RV1-RV27, §17) and the verification of those fixes
(33 problems, P1-P33, §17), then the owner's re-check of those (R1-R12 and
four still-open items, §17), with §7 rebuilt on a table-lock manager, then
the verification of that revision (19 problems, Q1-Q19, §17). Line
anchors were read on 2026-10-17 from the `feat/partitioning` working
tree, relative to `rasterizeddb_core/src/`. `core/index/*` is owned by
rasterizeddb-99 and is changing, and `core/row/table.rs` is shared, so anchors
drift; function names are the stable part. Siblings:
[Hash partitioning](partitioning.md), whose phase 3 (lazy open, idle close)
v1 hooks into, and [Sharding](sharding.md), whose layout (§11) sizes it.

Today every B-tree, hash, path and gin index, and the filter, lives in memory
and is rebuilt by a full scan at open ([Indexes](indexes.md), "Lifetime"). The
filter sidecar `_flt.db` persists, but it is trusted on a dirty byte that the
code does not keep correct (§5).

**v1** persists a partition's (or plain table's) indexes and filter **only at
a clean point**: idle close, shutdown, or an explicit checkpoint. The snapshot
is written to new files and published by rename. It is trusted only while a
marker log ends in `CLEAN`, and `DIRTY` is made durable before the first write
of any kind after it. An open that proves the snapshot clean loads it; any
other open rebuilds exactly as today, that rebuild stays the source of truth,
and the next clean point rewrites the snapshot. While open, writes go to
today's in-memory structures only. There is no online flush, freeze, debt,
grace period, merge or frontier. Where a correction would have needed online
machinery, v1 refuses the snapshot and rebuilds instead.

**v2**, the previous revision's online LSM design, in which the index owner's
two reviews confirmed 64 defects, becomes requirements (§16), built only when a
measurement says v1 is not enough.

```
 CLEAN ─open─▶ proof ok? ──yes──▶ load snapshot (starts at routed open) ─┐
   ▲                      └─no──▶ rebuild as today (BuildToken) ─────────┤
   │                                                                     ▼
   │                    first mutation through the write gate:
   │                       append DIRTY, fdatasync (T1)
   │                                                                     ▼
   │                      writes land in RAM structures only
   │                                                                     ▼
   └─ append CLEAN, fdatasync ◀─ temp, fsync, rename, dir fsync ◀─ seal, land .tmp, barrier
                                                     (clean point only; writers preempt)
```

## What was asked, and what v1 gives

The target: 1,000,000 tenants × ~800,000 rows, 8×10¹¹ rows, ~207 TB, laid out
as in [sharding §11](sharding.md#11-capacity-planning-against-the-target): 128
shards of 6.25×10⁹ rows, each 4,096 partitions of 1.53M rows (1.9 tenants),
six shard processes per machine. The goal: **RAM proportional to active data.**

| Ask | v1 |
|---|---|
| RAM tracks active tenants | **Yes, with partitioning phase 3, while the hot set fits in RAM** (§9). A closed partition costs ~64 B and no index RAM; an open one holds today's in-memory index. v1 makes reopening cheap (read ~0.1-0.14 GB, not scan ~0.4 GB plus ~1.3 s CPU per index), so idle windows can be short and the open set follows the active set. |
| Startup without a rebuild | **Yes after a clean shutdown (within its deadline, §3) or idle close.** A partition written since its last snapshot rebuilds after a crash, as today. |
| No new commit cost | **Yes.** No index bytes in the WAL, no per-commit fsync. One `DIRTY` fdatasync at the first mutation after a clean open (§2). |
| Hot set larger than RAM | **No.** That is v2 (§16). |

## What v1 is not

- **Not online persistence.** Nothing is written while a partition serves
  writes.
- **Not a WAL-logged B+tree** (commit-log bytes, recovery changes, concurrent
  splits), and **not mmap**: snapshots are read with `pread`.
- **Not on KV-backed tables or `wal_enabled=false` directories.** These take no
  snapshot and keep **no persistent filter**: it is backfilled from rows at
  every open, with no `_flt.db`, no dirty byte and no runtime checkpoint (§5).
  A table in bulk-load mode, or with an unlogged write since open, passes the
  gate like any other, so its marker log ends `DIRTY`, and §3 refuses its
  snapshot.
- **Not a rewrite of `core/index`.** New code lives in `core/index_store/`;
  six small hooks land in `core/index` (§15).

## 0. The rule

Every index candidate is re-checked: the scan re-reads the pointer, checks
visibility and evaluates the whole `WHERE`, and UNIQUE compares bytes. A stale
entry costs a fetch; **a missing entry is a silent wrong answer.** v1 has one
trust rule, for indexes and filter alike:

> **A snapshot is used only if it is proven clean: no write of any kind was
> issued to the partition after it was taken, and its recorded identity
> matches the data. Otherwise everything is rebuilt from rows.**

This is owner's invariant 1 at its simplest: "checkpoint plus delta" with an
always-empty delta, since any write untrusts the checkpoint. The superset
becomes **"proven-clean snapshot, or rebuild"**: a snapshot is the in-memory
index captured with no write in flight, its outcomes durable and every index
ready (§3). The owner's traps T1-T4 (invariants file, item 11) bind both
halves: §2 (power loss, every mutator), §4 (identity against data), §5 (the
filter).

Bug letters (a)-(d) follow rasterizeddb-99's 2026-10-17 list of today's bugs;
(e), vacuum publishing pre-compaction free space (§2), came from this
design's verification (Q10).

## 1. Files

For partition `pid` of `__pt_<uid>`, in its pointer file's directory (a plain
table uses `<t>.ixs` and so on):

```
__pt_<uid>_<pid>.ixs       snapshot: filter section + one section per index
__pt_<uid>_<pid>.ixs.tmp   snapshot being written; never trusted, reaped at open
__pt_<uid>_<pid>.ixm       marker log: HEADER, then DIRTY / CLEAN records
__pt_<uid>_<pid>.ixm.tmp   marker log being rewritten; never trusted, reaped at open
rdb.ixe                    slot-epoch log, one per directory, WAL'd
```

**The stem is the physical name the rows file uses** (`physical`, or
`table_name` at open; `table.rs:869`, `:1003-1005`), never `schema.name`
(P32). `schema.name` is written through a filter keeping only `[A-Za-z0-9_]`
(`schema.rs:540-555`), so the legal tables `a.b` and `ab` would share one
pair, and a partition's `schema.name` is the logical table's, shared by every
partition (`table.rs:792`), so all partitions would share one log.

**No table file can have these names** (RV6, P20). Every file a table owns is
its name plus a `RENAMED_SUFFIXES` entry, all ending in `.db`, or that file
plus `.tmp` (`database/mod.rs:220-242`). The obvious `<t>.ixs` would be the
rows file of a table named `<t>.ixs`, which publish would rename over, the log
would truncate and DROP would sweep. A name ending `.ixs`, `.ixs.tmp`, `.ixm`,
`.ixm.tmp` or `.ixe` matches no table file, and two stems never yield the same
index-store name. The epoch log is `rdb.ixe` for the same reason: `rdb_ixe.db`
would be the rows file of a table named `rdb_ixe`, which `table_name_refusal`
accepts (it refuses only long names, `__pt_`, path separators and `.db`) and
`RESERVED_FILES` (`database/mod.rs:267-274`) does not list, so epoch records
and that table's rows would share a file. A leftover from a failed drop is
rejected by the incarnation (C7) and unlinked by the next create of that name.

| Item | Status | Losing it means |
|---|---|---|
| Rows, pointers, status log, schema, declarations | authoritative, unchanged | — |
| Table incarnation (random u128 in `_schema.db`, hook C7) | authoritative | snapshot rejected |
| `rdb.ixe` (incarnation, pid, slot epoch) | WAL'd; bumped durably before a renumbering's first effect | snapshot rejected |
| `.ixs`, `.ixm` | derived; raw `File`, error-returning `pwrite`/`fdatasync`, never WAL'd | rebuild |

`.ixs` and `.ixm` bypass `LocalStorageProvider` (five fds, an mmap, writes
that swallow errors, and WAL replay into a renamed file). Neither holds an fd
while the partition is open, and v1 drops the `_flt.db` provider (§5;
`table.rs:434`, `:1005`), so
[partitioning §7.1](partitioning.md#71-resident-cost)'s per-partition fd term
falls from 15 to **10** (two providers × 5); `rdb.ixe` costs five fds per
directory.

**Snapshot.** A header (magic `RZIXSNP1`, `format_ver`, `header_len`, the
identity of §4, a section table of kind, ordinal, offset, len, crc32c, and a
**header crc32c** over every header byte before it), then sections. The
header checksum lets a fan-out open (§4) trust the section table without
reading the whole file for the footer: a rotted offset would otherwise send
its FILTER `pread` elsewhere, and only that section's own crc32c would
notice. The sections:
- **FILTER**: today's `persist` base-image format, written by
  `serialize_sealed` with the true frontier (§5);
- **INDEX** per B-tree, hash or path index: sorted `(key ‖ slot)` blocks,
  prefix-compressed with restarts every 16 entries; `UNKEYED`, sorted distinct
  slots; `PRESENT`, the slot set vacuum's `holds` reads (`index/mod.rs:224-245`),
  run-length coded;
- **GIN** per gin index: `item_u64 BE` plus a delta-varint posting list,
  `UNKEYED`, `PRESENT`.

A footer holds an xxh64 (§8) of all preceding bytes. Hash indexes are stored
sorted by `encode_canonical` `KeyBuf` bytes; `RandomState` hashes never reach
disk. At ~14-24 B per entry, three indexes over 1.53M rows are 64-110 MB; with
the ~34 MB filter ([sharding §11.2](sharding.md#112-ram-per-machine)) a
snapshot is **~98-144 MB**, against ~395 MB of rows and pointers.

**Marker log.** Records are `len u32 ‖ crc32c u32 ‖ kind u8 ‖ rec_seq u64 ‖
body`: `HEADER` (format, incarnation), `DIRTY` (no body), `CLEAN` (identity,
snapshot length, footer checksum). Rules (finding 11, N33):
- Records are read up to the first bad frame. The snapshot is proven clean
  only if the last good record is `CLEAN` **and no bytes follow it**.
- **The file never shrinks to end at a `CLEAN`.** Bytes after the last good
  record may be a torn tail, or a `DIRTY` that was durable, had writes after
  it, and then rotted. Cutting back to the `CLEAN` and crashing before the next
  `DIRTY` is durable would leave `CLEAN` last over changed data. So an append
  after bad bytes overwrites in place: `pwrite` the new record at the last good
  record's end, fdatasync, `ftruncate` just past it, fdatasync, with nothing
  else issued in between and no write admitted until the last fdatasync has
  returned. Some bytes follow the `CLEAN` at every instant, so a crash
  anywhere leaves it untrusted. The second fdatasync matters as much as the
  first: `rec_seq` binds a record to its position, so a stale record that
  happens to be valid and sits right after the new one reads as its successor
  until the truncate is durable (an old `CLEAN` there would prove a snapshot
  the new `DIRTY` revoked). B11 pins the order in a crash-image test.
- Compaction happens only inside a publish while `DIRTY` is last, **before**
  the `PUBLISHING` compare-and-swap (§3 step 6), so a writer's `PUBLISHING`
  wait never includes it (P31): rewrite as `HEADER` + `DIRTY` via `.ixm.tmp`,
  fsync, rename, directory fsync; then the compare-and-swap and the `CLEAN`
  append (failpoint `marker_compaction_after_rename`). The `Unknown` rewrite
  (§2) uses the same `.ixm.tmp` (P29); the two never overlap, since a seal
  starts only from `Dirty`, the `Unknown` slow path runs only in `Unknown`,
  single-flight, and seals hold the maintenance lock (§3).
- A log that cannot be read (EIO, a read racing an unlink or rename, a bad
  header) proves nothing and puts the gate in `Unknown` (§2). A missing log
  (`ENOENT`) means no `CLEAN` was ever durable.

## 2. The write gate and `DIRTY`

**T1.** `DIRTY` is appended to `.ixm` and fdatasynced **before the first
post-snapshot write of any kind is issued** in the partition: data, WAL,
sidecar, filter or index store. Issued means `write(2)`: writeback may persist
any issued page, so a `DIRTY` that is only appended, or appended after the
write, can be lost while the write survives, leaving `CLEAN` over changed data.

**The state is the marker log's, not the proof's** (N21). Three states:
- **`Clean`**: the last good record is `CLEAN`, even if this open rejected the
  snapshot (version mismatch, load checksum failure, transient EIO on
  `.ixs`, bytes after it). Otherwise a binary that rejected it could write
  without `DIRTY`, and a later binary or a retry would accept it.
- **`Dirty`**: the last good record is `DIRTY` or `HEADER`, or there is no log.
- **`Unknown`**: the log could not be read at open; or a `CLEAN` write was
  issued and its fdatasync, or anything after it, failed (§3 step 7); or a
  `_flt.db` could not be deleted (§5). It behaves as `Clean`, and its slow
  path trusts none of the log's bytes: first rewrite the log as `HEADER` +
  `DIRTY` (`.ixm.tmp`, fsync, rename, directory fsync, failpoint
  `unknown_rewrite_after_first_write`), or else unlink `.ixs` and fsync the
  directory; only then delete a lingering `_flt.db`. **One rule for every
  path** (R9): `_flt.db` is deleted only after the log durably ends `DIRTY` or
  `.ixs` is durably gone, since it is the only evidence that an old binary
  wrote after `CLEAN` (failpoint `unknown_flt_delete_order`). **The word
  leaves `Unknown` only after the `_flt.db` delete returns `Ok`** (Q12): if
  the rewrite or unlink succeeds and the delete then fails, the ticket fails,
  the word stays `Unknown`, and the next slow path repeats the harmless
  rewrite and retries the delete. Moving to `Dirty` once the log is durably
  `DIRTY` would let later tickets take the fast path and write beside the
  surviving `_flt.db`, which a downgraded binary would then trust.

**The gate belongs to the file set, not the `Table` instance** (RV1, RV14).
It lives in the table's map slot (§7 step 4), so a reload's old and new
instances, and the old instance's maintenance tasks, count against one word.
The word's continuity is part of the design (P6):
- only the **first** open of a file set derives the word from `.ixm` (§4); a
  reload's open within the same slot keeps the existing word, count and flags,
  untouched;
- each ticket holds an `Arc` to its word, so a ticket that outlives a DROP
  decrements a detached word harmlessly;
- RENAME and MOVE carry the word, with the caller family's ticket on it, to the
  target's slot (§6, §7); an ALTER rewrite makes a new file set and a new word
  (§7);
- a debug assertion checks that no decrement wraps the count, which would
  borrow into the state and flag bits.

**T2: structural, not per call site.** A guard that enumerates its cases
misses one ("a guard is an allowlist"), so the gate has two layers.

**1. Tickets for in-memory mutations.** The gate is **one packed `AtomicU64`**
per partition: the state (2 bits), `SEALED`, `MANDATORY`, `PUBLISHING`,
`CANCEL`, and the count of outstanding tickets.
- `ticket()` is `fetch_add(1)`. If the returned word is `Dirty` and either
  `SEALED` is clear or `CANCEL` is set without `PUBLISHING`, the ticket is
  held: one RMW, no lock. If it shows an **optional seal** (`Dirty`,
  `SEALED`, not `MANDATORY`, not `PUBLISHING`, not `CANCEL`), the writer
  keeps its count and sets `CANCEL` by a compare-and-swap loop that succeeds
  only while the word still shows that same seal; it is then held. If the
  word has moved on (the seal skipped, became mandatory or reached
  `PUBLISHING`), it does `fetch_sub(1)` and starts `ticket()` again from the
  top, so `CANCEL` is never left on an unsealed word, where it would let later
  tickets skip a mandatory seal's queue (P7). The seal cannot publish
  meanwhile: the `PUBLISHING` compare-and-swap requires `CANCEL` clear **and a
  count of zero** (§3 step 6), and the writer's count is held throughout. The
  writer does not wait for the sealer's fdatasync, rename or barrier to notice
  (RV7). The log still ends `DIRTY` (a seal starts only from `Dirty`, §3), so
  T1 holds. Otherwise it does `fetch_sub(1)`, wakes a sealer waiting on the
  count, and takes the slow path: it waits for a mandatory seal or a
  `PUBLISHING` window to end; then, single-flight, `Clean` appends `DIRTY` and
  fdatasyncs and `Unknown` rewrites or unlinks, then deletes a lingering
  `_flt.db`, as above; the state becomes `Dirty` only when every step returned
  `Ok`, and it retries. **A writer's wait on an optional seal is bounded by
  one `PUBLISHING` window** (one `CLEAN` append and fdatasync) plus any
  landing or device writeback already in flight (§3 Cost).
- **Lock order** (RV16): a ticket is taken after the table lock (§7) and
  before the maintenance lock (§3),
  `compaction_gate`, `write_lock`, the unique-key stripes and row locks, never
  while holding any of them, so no reader queues behind a gate wait. The
  sealer holds no writer-path lock (`compaction_gate`, `write_lock`, stripes,
  row locks, index write locks) across a capture block boundary, an
  fdatasync, a rename or the barrier (P15).
- Dropping a ticket is `fetch_sub(1)`, waking a sealer at zero.
- A seal is `fetch_or(SEALED)`, then a check of the count. Under a mandatory
  seal each ticket is either counted before the seal looks or sees `SEALED`
  and backs out. Under an optional seal a ticket may stay counted, and held,
  after the seal looked; the count at the `PUBLISHING` compare-and-swap is
  what then stops the publish. Either way **no ticket is held while the state
  is `Clean`**. A plain load can do neither: a writer whose load ran just
  before the seal could then mutate the index during capture with nothing left
  to reach `GatedIo`, and `CLEAN` would be published without its entry.
- A loom model test interleaves `ticket()`, drop, seal, `CANCEL`, a `GatedIo`
  write and retirement's seal cancel (§7 step 2, R8), asserting that no ticket
  is held and no `GatedIo` write is in flight while the state is `Clean`, and
  that `CANCEL` is never set on an unsealed word. Mutations that must fail it:
  either `fetch_add` replaced by a load; the `PUBLISHING` compare-and-swap
  ignores the count; the second RMW (writer or `GatedIo`) ignores the state or
  `SEALED`; retirement sets `CANCEL` with a `fetch_or`.

**Mutation reach (hook C10): the proof is in the signature** (RV3, RV8,
RV13). `pub(in crate::core::row)` cannot be written for items in
`core::index` or `core::filter` (E0742: the path must be an ancestor; checked),
and every ancestor that compiles admits `vacuum.rs`, `database/*` and
`executor.rs`. Instead every mutator of `LiveIndex`, `GinIndex`,
`TableIndexes` and `TableFilters` takes a proof (P14):

```rust
pub struct Proof<'a> { kind: ProofKind, _borrow: PhantomData<&'a ()> }
pub enum ProofKind { Ticket, Build }
impl<'a> From<&'a WriteTicket> for Proof<'a> { … }
impl<'a> From<&'a BuildToken> for Proof<'a> { … }
```

One byte, `Copy` and passed by value; the lifetime keeps the token borrowed
while the proof lives, and phase 1 needs only the kind. With no address in
it, a forged kind is a forged proof, so its fields are private, the two
`From<&token>` impls are its only constructors, and neither `Proof` nor
`ProofKind` implements `Default` or any conversion from a kind (the source
test pins all three).

`WriteTicket` and `BuildToken` have private fields and are defined in
`core::index_store::gate`. Neither implements `Clone`, `Copy`, `Default` or
`From`: a cloned `WriteTicket` would drop twice, and the second `fetch_sub`
would borrow into the state bits. Today's mutators are `LiveIndex` `insert`,
`remove`, `forget`, `clear` (`index/mod.rs:247-296`); `GinIndex` `insert`,
`forget`, `compact`, `clear` (`gin.rs:141-237`); `TableIndexes` `on_insert`,
`index_row`, `index_unreadable`, `on_replace`, `forget`, `clear`, `set_ready`
(`:707-818`); `TableFilters` `on_insert`, `on_insert_batch`, `on_delete`,
`backfill_row`, `backfill_batch`, `set_unindexed_prefix`,
`clear_unindexed_prefix`. v1 adds C9's `load_sorted`, the demotion flag's
setter and clearer inside `TableFilters` (§6), the generation-checked
readiness setter (§6) and the `cleared_below` restore (§2) (P11). The list is
the census's checklist, not the mechanism: the source test below is.
Visibility stays `pub`. `indexes()` (`table.rs:530`) and the catalog views
(`catalog_views.rs:990`, `:1056`) get a read-only `IndexView`. C10 proves the
caller holds *a* proof, not that it is this gate's or this structure's; that
the right gate was ticketed is the census's (V3) and `GatedIo`'s job.

Pinned by:
- **an in-crate source test**, in three parts (P9, P11, R6), parsing every `.rs`
  file under `src/` with `syn` (a dev-dependency), not grepping, and following
  `#[path]`. Two rules come first, because syn neither expands macros nor
  resolves names (Q16, Q17). **Macro bodies are read**: syn keeps every
  invocation's body as an unparsed `TokenStream` (`Expr::Macro`,
  `Stmt::Macro`), and `tokio::select!`, `join!`, `assert!`, `matches!` and
  `lazy_static!` all take expressions here. So for each invocation the test
  scans the tokens for `WriteTicket`, `BuildToken` and `Proof` anywhere, and
  for `unsafe`, `forget`, `ManuallyDrop` and `leak` inside the fns the
  no-`unsafe` rule below covers. It fails unless the invocation is on a short
  allowlist (`matches!`). It also runs the full
  visitor on whatever parses as a `Block` or a comma-separated expression
  list. **Names are pinned**: no `type` alias names `WriteTicket`,
  `BuildToken` or `Proof`, no `use … as` renames them, and no re-export gives
  them another name. Both tokens are braced structs with named fields
  (`Fields::Named`), so `Name(..)` and `Self(..)` cannot construct one.
  (1) **Construction, crate-wide.** Private fields are visible to
  `gate` *and all its descendants*, and a token can be handed out without being
  returned, so return types alone prove nothing. The test asserts: a
  `WriteTicket` or `BuildToken` struct literal, or `Self { .. }` inside an
  `impl` of either, appears only in the bodies of the three mints,
  `WriteGate::ticket`, the `BuildToken` mint (below) and one
  `#[cfg(any(test, feature = "test_tokens"))]` `test_mint`, whatever module the
  literal sits in (inline and file child modules of `gate`, the loom model's
  included, are scanned like any file; a `#[path]` or `include!` reaching
  outside `src/` fails the test); no `macro_rules!` body names either type; outside the mints and `Proof`'s variants, no item names
  either type in a return type (nested in `Option`, `Result`, tuples, `Box` or
  `impl Trait` included), a closure or `Fn*` bound (`FnOnce(&BuildToken)`,
  `FnOnce(Proof<'_>)`), a `Deref` target or associated type, a `static`,
  `const` or `thread_local!`, except the mutators' `Proof` parameters and a
  named allowlist of fields that store an already-minted ticket (the family's
  lock-owner record, §2); the `BuildToken` mint is called only from the named
  rebuild paths, and `test_mint` only from `cfg(test)` or `test_tokens` items
  (R10); no `impl` of `Clone`, `Copy`, `Default` or `From`, and no `derive`
  but `Debug`, exists for either token. **No `unsafe`** (Q18): no `unsafe`
  block or `unsafe fn` anywhere in `index_store`, in any fn that names either
  token or `Proof`, or in any fn that touches an allowlisted ticket-holding
  field. A structural rule, not a list: every way to duplicate a ticket
  (`ptr::read` and `.read*()` on a raw pointer, `ptr::copy*`, `transmute*`,
  `zeroed`, `assume_init_read`, a generic `dup<T>`) needs `unsafe`, and a
  duplicate decrements twice. The same fns may not name `mem::forget`,
  `ManuallyDrop`, `Box::leak` or `Vec::leak`, by path or as a method, since a
  leaked count is a seal waiting forever. A
  `pub(crate) fn with_build_token(f)` in `gate.rs`, a mint in `gate/loom.rs`,
  a guard with `Deref<Target = WriteTicket>` and a mint inside a
  `tokio::select!` arm each fail it.
  (2) Over **every** `impl` block, inherent and trait, of `LiveIndex`,
  `GinIndex`, `TableIndexes`, `TableFilters` and `ColumnFilter`, every fn **at
  any visibility, private ones included** (Q15), takes a `Proof` unless it is
  on a named read-only allowlist (`holds`, `sizes`, `plan*`, `lookup*`,
  `evaluate`, `stats`, `resident_bytes`, `for_each_sorted`, …) or on a named
  list of internal helpers, and the test checks that every caller of a
  helper takes a `Proof`. A visibility filter would skip exactly the callers
  C10 fences out: syn gives trait-impl methods `Inherited` visibility, and
  `pub(super)` on an item in `core::index` reaches all of `core`.
  `ColumnFilter` is listed because its own mutators (`set`, `set_prepared`,
  `set_reindex`, `set_hash`, `apply_delta`, `mark_checkpointed`;
  `column.rs:478-1030`) are reachable through `TableFilters.columns`. These
  types mutate through `&self` (`RwLock`s and atomics), so `&mut self` cannot
  pick out a mutator. A new method fails the test until someone puts it on a
  list. (3) **Private fields stay inside their impls.** Private fields are
  visible to descendant modules (`filter::{persist, sarg, column, …}`,
  `index::gin`, `index::tests`), so outside the five types' own `impl`
  blocks, no `ExprField` names their mutable fields: `columns` (a
  `Vec<RwLock<ColumnFilter>>`, `filter/mod.rs:365`), the `LiveIndex` and
  `GinIndex` maps and slot sets, `disk_dirty`, and so on. A new
  `filter/vacuum_clear.rs` calling `tf.columns[i].write().set_hash(..)`
  fails it;
- **one pair of doctests** in `gate.rs` (P13). rustdoc builds each doctest as
  an external crate against the library without `cfg(test)`, like trybuild, so
  these are signature checks: a `compile_fail` call of a mutator without its
  proof, and a twin that compiles and differs only in that line, taking the
  proof as a function parameter (`fn _f(ix: &LiveIndex, t: &WriteTicket) {
  ix.insert(Proof::from(t), …) }`), so it needs no mint. Stable rustdoc does
  not check `compile_fail,E…` codes (checked); the twin catches a doctest
  failing for another reason, such as a path that stopped resolving, so
  `index_store` and `gate` stay `pub mod`. There is no "token built outside
  `gate`" pair: every external crate fails on a private field, a `pub(crate)`
  field and a `pub(crate) fn new` alike, so it could only pin that the fields
  are not `pub`. Per-mutator coverage is the source test's;
- the census (V3).

**Callers without `cfg(test)`** need a mint too (P9, P28). Doctests,
`rasterizeddb_core/benches/filter_benchmarks.rs` (`on_insert` `:195`,
`on_insert_batch` `:199`, `:205`, `backfill_row` `:340`) and the
`rasterizeddb_filter_tests` crate (15 call sites in `src/lib.rs` and `tests/`)
link the library built without `cfg(test)`, where a `#[cfg(test)]` item does
not exist (E0425, checked). They use `test_mint` behind the non-default
feature `test_tokens`, enabled only where a server build cannot see it: the
bench target's `required-features` (run as `cargo bench --features
test_tokens`), and a `[dev-dependencies]` entry in `rasterizeddb_filter_tests`,
whose library helpers (`backfill_all`, `src/lib.rs:229-237`) take the proof as
a parameter. `cargo build --release` never carries it, the same arrangement as
`index_store_failpoints` (§11), but a server build *can* see it (R10): the
server is this package's bin target, and `cargo bench --features test_tokens`
or `cargo test --release --workspace` (dev-dependency features unify for the
whole invocation) rebuild `target/release/rasterizeddb_core` with the feature
on. So `main.rs` refuses to start, logging why and exiting non-zero, when
`cfg!(any(feature = "test_tokens", feature = "index_store_failpoints"))`; a
`compile_error!` would break the bench build of the bin. The benches change
only by that argument.

Callers today: `table.rs:714-726`, `:1143`, `:1177`, `:1858-1869`,
`:3395-3400`, `:4782`, `:4841`, `:4892-4895`; `vacuum.rs:996-998`, `:1074`;
`filter/sarg.rs:882-884`, `filter/mod.rs:1273-1274`; tests in
`index/tests.rs`, `gin.rs`, `filter/tests.rs`, `integration_tests.rs`; the
bench and `rasterizeddb_filter_tests` sites above.

**`BuildToken`: rebuilds take no ticket.** `build_indexes` (`table.rs:4861`),
`backfill_into` (`:4762`) and the open-time `set_unindexed_prefix` (`:1143`)
add entries to a structure that is not ready, which no snapshot can capture
(§3 eligibility), and change no data. Their `BuildToken` is minted only for a
structure that is unready at the current generation (P16): for
`TableIndexes`, `ready == false` (its initial state, `index/mod.rs:665`); for
`TableFilters`, demoted, or not yet installed in the `Table`. A fresh
`TableFilters` from `for_table` (`table.rs:1136`) has no unindexed prefix, so
`is_complete()` (`filter/mod.rs:799`) is true and a readiness test would
refuse the open path; the open path therefore mints the filter's token before
installing the filter, and the `set_unindexed_prefix` that makes it unready
runs under that token. The readiness test is made only at mint, so a token
also records the slot epoch it was minted at, and every batch it applies is
re-checked against it (Deferred work, below; Q9). A `BuildToken` appends no
`DIRTY` and is not counted by the seal. So the open future never writes the marker
log, and a read-only partition stays read-only. Persisting what a rebuild
produced is the clean-point rule's job (§3), not the gate's.

**2. A provider backstop for disk writes.** Every provider the partition owns
(rows, pointers, schema family, `_seq`, `.tmp`) is wrapped in `GatedIo<S>`.
Each write registers with the ticket RMW (`fetch_add` on the count, judged on
the returned word) and holds it until the inner write returns, so a seal's
count covers writes parked inside the provider (RV15). A plain load would
let a write checked before `SEALED` land after `CLEAN`. On the returned word:
- `Dirty`, not sealed: issued.
- `Dirty` with `SEALED` and `CANCEL`, without `PUBLISHING`: issued, no panic
  (P8). The seal can no longer publish, and a writer that preempted it (layer
  1) legitimately writes while the abandoning sealer still has `SEALED` set,
  for instance during a long fdatasync. A ticketless write in this window is
  caught only by the census journal (V3).
- `Dirty` with `SEALED`, without `CANCEL` or `PUBLISHING`, and a returned
  count of zero: no ticket exists anywhere, so the write is ticketless. Tests
  panic with its call site. In release builds it sets `CANCEL` by the same
  compare-and-swap rule as `ticket()` (only while the word still shows that
  unpublished seal; P7), so every seal, mandatory ones included, is cancelled
  before any `CLEAN` (§3 step 6), and the write is issued. With a nonzero
  count the write may belong to a ticket holder that a mandatory seal is still
  waiting for, so it is issued without a verdict: its registration keeps the
  count above zero, so the seal cannot publish until it returns, and a
  ticketless one is again the census's to catch.
  The one write a seal admits is the sealer's own `.tmp` landing (§3 step 2),
  made through its `SealGuard`.
- `PUBLISHING`: the write waits for the seal to end and re-checks, so after a
  published `CLEAN` it takes the slow path.
- `Clean` or `Unknown`: tests panic with the call site; release takes the slow
  path inline before issuing.

**A gate failure cannot be returned by the write itself:** `append_data_txn`
returns `(u64, u64)` and `write_data_txn` returns `u64` (`traits.rs:139-160`).
So `GatedIo` records it with `failed_appends::record(file, txn, e)`
(`file_sync.rs:509`, widened from `pub(super)`), skips the write, and
`commit_durable` fails the statement (`file_sync.rs:476-520`); nothing reaches
the file. Untokened writes come only from maintenance paths, which take a
ticket explicitly before their first write and fail on its error; if one
forgot, `GatedIo` records the error under `failed_appends::STAGED`, which the
next `commit_durable` reports, and skips the write.

**Ticket ownership** (P2). There is **one ticket per (family, file set)**,
where a family is a top-level transaction with its savepoints, identified by
its root (`row_locks` `owner_of`; savepoints are separate `TxId`s,
`pgwire.rs:1924-1934`, `:6055`). The ticket is stored on the family's
lock-owner record (§7), keyed by the root, taken at the family's first mutation
of the file set, and reused by every later statement and every savepoint;
`ROLLBACK TO` (which aborts the sub-id and opens a fresh one,
`pgwire.rs:6098-6112`) and `RELEASE` keep it. It is released with the family's
table locks and is the seal's writer count only, and nothing keeps a set of
families per slot, since §7's waits and deadlock edges come from the table
locks. An autocommit statement is its own family. Maintenance batches and
`GatedIo` registrations take transient tickets of their own and are not
families.

**Ticket lifetime.** A family that mutates a partition holds its ticket
until **its outcome is final and its post-commit work is done**:
- the outcome is final after the commit path's last durability step returns
  (`commit_written_transaction`, `flush_deferred`, `sync_own_location`;
  `pgwire.rs:4769-4801`), or after `abort_transaction` on a failure path;
- the post-commit work is the in-place bytes a WAL'd provider applies at
  commit, and `apply_pending_filters` (`table.rs:701-726`).

Otherwise an in-place write logged before a snapshot and committed after it
would be replayed by recovery onto data the snapshot claims to describe, and a
seal could complete between `commit()` recording `Committed` and a failed
flush recording `Aborted` (N26, §3). Holding the ticket makes the seal wait
through both.

**If `DIRTY` cannot be made durable** (ENOSPC, EIO), the gate unlinks
`.ixs` and fsyncs the directory, which needs no free blocks, and the write
proceeds with nothing left to protect. If that fails too, the mutation fails
before anything is issued, through `failed_appends` as above. Readers are never
failed.

**What passes the gate**: everything the snapshot captures. This list is the
census test's checklist (V3), not the mechanism: INSERT, UPDATE, DELETE with
post-commit applies and in-place overwrites; vacuum forgets and filter clears
(`vacuum.rs:981-998`, `:1065-1076`), `neutralize_aborted`, free-space reuse;
VACUUM FULL, ALTER rewrites, CREATE/DROP INDEX builds; sequence
paths writing `_seq.db`; replication apply; `.tmp` landing; reshape copies;
the `VacuumService` of a live or retiring instance.

**Maintenance takes a ticket only when it has a change to make** (RV2). A
reopen restarts vacuum with `cleared_below = 0` (`table.rs:831`, `:1270`), and
its first tick always sweeps (`vacuum.rs:1513-1517`). As written it would
re-clear every tombstone's already-empty codes, take a ticket, and make every
churned partition `DIRTY` with no user write. So `cleared_below` is persisted
in the FILTER section (a FILTER format change, so `persist::FORMAT_VER`
bumps), and `scan_pointers` collects clear and forget candidates outside its
synchronous closure and takes one ticket per batch only if some candidate
still has non-empty codes or `holds(slot)`. A pass with nothing to apply
writes nothing. A clear candidate is a reclaimable slot with `xmax == NO_TX`
**or** `xmax >= previous_bound` (R11): `should_clear` alone
(`vacuum.rs:658-662`) never again selects a rolled-back INSERT or a
neutralized tombstone (`xmax = NO_TX = 0`) once the persisted bound is above 0,
so their codes would stay until VACUUM FULL; the non-empty-codes check keeps
already-cleared ones ticket-free. Two orderings keep the persisted bound
honest (P23):
- **The bound advances only after every clear below it is applied in
  memory**: inside the last clear batch's ticket, or with no ticket when the
  pass found nothing to apply, since every code below it is then already
  empty. Today it advances right after the scan (`vacuum.rs:1345-1353`),
  which is safe only because the clears happen inside the scan; with them
  moved out, a seal between the advance and the clear batches would capture a
  bound above uncleared slots, and `should_clear` (`xmax >= previous_bound`,
  `vacuum.rs:658-662`) would never select them again.
- **Vacuum waits for the filter**: the `VacuumService`'s first tick is held
  until the load or the fallback rebuild has finished; the load restores the
  snapshot's bound with a plain store before vacuum starts; and the bound
  never advances while the filter is unready. Otherwise the first tick sees
  the unloaded filter's empty codes, applies nothing, advances the bound, and
  slots with `xmax` between the snapshot's bound and that horizon stay
  uncleared for good.

**Deferred slot- and offset-addressed work carries the slot epoch** (R2, Q9,
Q10). Three kinds of work choose slot numbers or byte offsets first and apply
them later:
- vacuum's clear and `forget_reclaimed` batches;
- vacuum's free-space output (`publish` and `quarantine`,
  `vacuum.rs:380-443`);
- every `BuildToken` writer outside `compact()`: the open-time filter backfill
  and index build (`table.rs:1150-1240`), the audit's in-place rebuild (§4) and
  the scheduler's rebuild after a failed compaction (§6).

None of them holds `compaction_gate` today. `run_once` (`vacuum.rs:1322`),
`vacuum_now` and the spawned `backfill_into` (`table.rs:1216`, `:4762-4841`)
all run beside `compact()`, which takes only `compaction_gate.write()`
(`table.rs:1592`). So a compaction can move live row R into dead slot S (or
dead extent E) and rebuild the filter, and afterwards:
- a clear batch's `on_delete(S)` (`filter/mod.rs:885-889`) sets `CODE_EMPTY`
  on every column of R;
- a stale backfill batch's `set_reindex(S, …)` (`filter/mod.rs:1094-1107`)
  writes a superseded version's codes over R's, and its closing
  `clear_unindexed_prefix` trusts a prefix that compaction's failed backfill
  left on purpose (§6);
- a pre-compaction extent published to the free list hands the next INSERT
  bytes that now hold R, and the INSERT overwrites them
  (`row_pointer.rs:2356-2361`).

In the first two cases, every pruned scan and the composite-UNIQUE probe miss
R, and the next clean point persists the bad codes. The free-space case is
**today-bug (e)**, fixed in phase 0. It needs no ticket wait: a pass whose
reader drain outlasts a compaction publishes with no check. Separately,
`FreeSpace::clear` (`vacuum.rs:447-450`), the only free-space call
`compact()` makes, clears `extents` but not `quarantined`, so `take_matured`
publishes pre-compaction extents on the next run.

So each table keeps an in-memory slot epoch, mirroring its `rdb.ixe` record
where it has one, and VACUUM FULL bumps it under `compaction_gate.write()`
before its first effect (§6). One rule covers all three kinds of work:
- the work reads the epoch under a brief `compaction_gate.read()` when it
  starts; a `BuildToken` records it at mint;
- each batch takes its ticket if it needs one, then `compaction_gate.read()`
  (the lock order holds), re-reads the epoch, and reads its pointers and rows
  and applies the batch inside that hold;
- **any change discards that batch and the rest of the work**: no bound
  advance, no `clear_unindexed_prefix`, no `set_ready`, no publish, no
  quarantine. Compaction has already rebuilt, cleared the free list and reset
  the bound. A pass with no clear or forget batch, the normal case once
  `cleared_below` persists, re-checks the epoch at its publish too;
- `compact()` clears `quarantined` as well as `extents` under its write hold.

`compact()`'s own rebuild runs inside its write hold, under the epoch it set,
and takes no `read()`, since tokio's `RwLock` is not reentrant. Failpoints
`vacuum_batch_after_compaction` and `backfill_batch_after_compaction`.
Mutations: drop the per-batch re-check; read the start epoch without the gate;
publish without the re-check; `compact()` leaves `quarantined`; a stale
backfill still calls `clear_unindexed_prefix`.

**`neutralize_aborted` takes one ticket per pass, before
`compaction_gate`** (P24). The pass holds `compaction_gate.read()` across its
candidate scan and every batch (`vacuum.rs:1850-1868`), so a ticket per batch
would be taken under that gate, against the lock order: a mandatory seal waits
for the ticket, `compact()` waits for the gate's write behind neutralize, and
readers queue behind compact's pending write. So the pass scans without a
ticket; if it found candidates it drops the gate, takes one ticket, re-takes
`compaction_gate.read()`, rescans, and applies its batches, checking `alive`
between them (§7 step 2).

**Cost:** one fdatasync per writing open session (~2-5 ms on consumer NVMe),
beside partitioning's own durable `DIRTY(pid, floor)` on a cold partition's
first write ([partitioning §7.2](partitioning.md#72-lazy-open-and-idle-close)
point 1); plus one at the clean point that rewrites a snapshot this open
rejected (§3).

**As built (B11).** The gate is wired in. No snapshot is written yet (B13
seals), so in production the state reaches `Clean` only from a log a later
binary wrote; until then every file set starts `Dirty` (no log) and pays one
`fetch_add` per ticket. Tests reach `Clean` through a test-only "force Clean"
hook (`FileGate::force_clean_for_tests`: a durable `HEADER` + `CLEAN`, the word
set `Clean`).
- **Where the word lives.** `index_store::file_gate::FileGate` holds the word,
  the file set's paths and incarnation, and its slot epoch. `FileGate::open`
  is called once per instance in `Table::assemble` (plain tables and
  partitions alike, keyed by directory, stem and incarnation): the first open
  derives the state from `.ixm` (the §1 table; an open writes nothing),
  later opens of the same live file set get the same word. The map slot keeps
  it (`Slot.gate`, swapped only for another file set's word), as does every
  instance and ticket; the vacuum service holds it weakly. Partitions have
  one word each (own stem). Backends with no directory (memory, key/value,
  mirrored pools) get a detached word, `Dirty` for good (P33).
- **The mint.** `gate::ticket(&FileGate, Option<Family>)` is the one
  production `WriteTicket` mint; the B10 `Hold` is wrapped (owner's decision
  (c)) and `test_mint` counts on a detached word of its own. With a family
  (the task's owner scope, `owner::family_for`: a block's root, a statement's
  O, a named owner), the first ticket on a file set is also kept in
  `TransactionManager::family_tickets()` (allowlisted field
  `FamilyShard.held`), and later tickets of the family are sibling counts
  that never wait. `RowLocks::release_owner` gives the family's tickets back
  first, before the table locks, so after the outcome is final on every exit
  path the owner guards already cover. The slow path is boxed so its state
  machine stays out of every statement future's type.
- **Where tickets are taken.** `insert_row_in_txn`, `insert_version`,
  `delete_rows_as_of`, `update_rows_locked` (in-place overwrites included) and
  `compact` take one at entry, after the table lock and before
  `compaction_gate`; `apply_pending_filters` and the renumbering guard
  borrow it. Vacuum (`run_once`) takes a transient ticket only when the sweep
  has a change (`TableFilters::any_codes_in_runs`, `TableIndexes::holds`),
  letting the compaction gate go and re-checking both renumber epochs after;
  `neutralize_aborted` takes one per pass with candidates, before the gate,
  rescanning under it. A provider's background landing of staged bytes takes
  the fast path or waits a round (`StorageIO::attach_write_gate`).
- **`DIRTY`.** The `Clean` slow path runs `MarkerScan::plan_append`: `pwrite`,
  fdatasync, and when stale bytes follow, `ftruncate` and fdatasync, nothing in
  between (owner's decision (a)); ENOSPC or EIO unlinks `.ixs` and fsyncs the
  directory, and a failure there fails the ticket with nothing issued. The
  `Unknown` slow path sets `INDEX_STORE_V1`, rewrites through `.ixm.tmp`, or
  unlinks `.ixs`. Single flight is `WriteGate::acquire`'s mutex.
- **`rdb.ixe`.** `FileGate::bump_epoch` appends the record through a provider
  opened beside the table (so through the directory's WAL), commits it
  durably, and only then does `compact` take its first effect; the open reads
  the recovered record. The file is a fixed-record file in `torn_tail`
  (header 16, stride 32) with its durable floor (owner's decision (b)).
- **The census** (`index_store::census`, test builds only): holds and
  releases on a word, `DIRTY` made durable, every raw mutator of the four
  structures (each calls `census::mutation` with its proof) and every write
  entry of `DbStorageProvider` plus landings. `census::check` asserts a durable
  `DIRTY` and a held ticket on the table's own gate before each of the gate's
  mutations and writes. `_flt.db` is exempt from the held-ticket rule only
  (its runtime checkpoint loop writes under no ticket until B14 retires it).

Deviations, as built:
- **DELETE and UPDATE take their ticket at entry**, before the scan, so one
  that matches no row still marks the table `Dirty` once. Taking it between
  scan and write would put it under `compaction_gate`.
- **RENAME and MOVE do not carry the word** (P6): the stem changes, `.ixm`
  and `.ixs` are not renamed with the table, and the renamed file set opens
  with a fresh word (no log, `Dirty`). DROP, and RENAME's and MOVE's source,
  unlink the stem's `.ixm`, `.ixs` and their `.tmp`s in the sweep, so a rename
  back cannot find a `CLEAN` that vouches for rows changed under the other
  name. B13 renames the pair and carries the word.
- **The reopen-then-vacuum test** sees no ticket on the *second* pass: an open
  rebuilds the filter and the indexes from every pointer, dead versions
  included, so the first sweep after a reopen has real clears and forgets to
  make. B14/B17's loads make the first pass the empty one.
- `incompat::require` is set in the `.ixm` directory; for tables in pool
  directories that is not the root `check` reads (B13 creates the first log).
- The `Unknown` path does not delete `_flt.db` (still the live checkpoint until
  B14). Schema-family and `.tmp` writes outside a write path are B12's
  `GatedIo`'s.

**As built (B12).** Layer 2 is wired in (`index_store::gated_io`).
- **Where it sits.** Not a `GatedIo<S>` wrapper type: a table's providers are
  `Arc<S>` throughout the row layer, and wrapping them would change every
  signature that takes one. Each file provider (`LocalStorageProvider`, the
  only backend with a directory, so the only one whose word can be `Clean`;
  memory, key/value and mirrored tables have a detached word, P33) carries a
  `GatedIo` in the commit state its clones share, and every write entry point
  registers on it first: `write_data_txn` (so `write_data`), `append_data_txn`
  (so an immediate `append_data`), a staged append into the `.tmp`,
  `write_data_seek`, `truncate`, the commit's landing of staged bytes, and
  `swap_temp`. The background landing keeps B11's fast-path count.
- **What is attached.** `Table::assemble` attaches the word to rows, pointers
  and `_flt.db`, and for a plain table to `_schema.db` and `_seq.db`. A
  provider opened from an attached one for a file named after it inherits the
  word (`create_new`: `<t>_schema.db` opens `<t>_schema_FIELDS.db` and every
  `_schema_*` sidecar), so the schema family is covered wherever its writers
  open it; `rdb.ixe` or a rename intent opened from a table provider is not.
  A partition's schema and row-id files are the logical table's, shared by
  every partition, and attach to none. The provider holds the word strongly
  and the file set weakly: a provider clone a background task keeps for a
  moment after its table is dropped must not keep the file set in the
  registry, or the next open would reuse the old word instead of deriving
  one from `.ixm`.
- **Verdicts** (the table in the module documentation): the registration is
  the B10 `IoOp` (`WriteGate::register_write`, a guard that borrows the word:
  one `fetch_add` in, one `fetch_sub` out, no `Arc` clone), taken by a
  synchronous fast path (`GatedIo::admit_now`); only release's slow path is a
  boxed future, so a write's future carries one pointer for it. An `async`
  admission nested in every write future measured +0.4% to +0.55%
  instructions per point UPDATE and INSERT (9 of 9 reps); the synchronous one
  is within noise (`.claude/reviews/b12-perf/`). Tests panic, naming
  the entry point and the file, on `Clean`, `Unknown`, `PUBLISHING`, and a
  ticketless write during an unpublished seal (count zero). Release takes the
  slow path inline for the first three (`acquire`: wait out the window, make
  `DIRTY` durable or rewrite the log) and cancels the seal for the last.
  `SEALED` with `CANCEL` (a writer preempted an optional seal) issues without a
  verdict. A registration is not a ticket: the census records no hold for it,
  so B11's check still sees a ticketless write as one.
- **`failed_appends`, widened** (`pub(crate)`, and keyed by transaction). A
  release slow path that fails skips the write and records the error: under
  its transaction, keyed by the directory and the transaction id rather than
  by the file, so whichever file of the directory commits that transaction
  reports it (an `INSERT` writes its row and commits through the pointers);
  or, for a write with no transaction, under the directory's gate key, which
  the next commit in the directory reports once. `truncate` and the landing
  return it. `abort_txn` forgets what its transaction recorded. Keying by
  transaction also fixes a bug that predates B12: a row append that failed
  part-way was recorded under the rows file, where no commit looked, so the
  pointer committed naming bytes that had been cut back off, and the next
  append landed on them.
- **DDL takes its tickets.** The backstop found two missed ticket sites,
  both fixed: a DDL's own schema-family writes (the reload's work), and a
  parent's DDL rewriting its foreign-key children's sidecars. Every table a
  statement is granted ACCESS EXCLUSIVE on now gets a family ticket there
  (`Database::ticket_exclusive`, in `lock_table`: the lock set is exactly what
  a DDL may change, finding L11); a reload also takes one of its own for its
  work, which is what covers a reload outside every statement.
- **The allowlist** (`gated_io::UNGATED`, each entry with its reason): `_flt.db`
  is registered but judged as release judges it, tests included
  (`FilterCheckpoint`: its checkpoint loop writes under no ticket until B14);
  staged bytes landed when a provider of a live file set opens
  (`OpenLanding`); an ALTER rewrite's files and its schema backup's restore,
  written through the database's seed under the table's names while the old
  word is live (`SchemaRewrite`, under the reload's ticket). In tests a
  provider with no word that writes a file of a live file set
  (`file_gate::live_gate_for`) outside an `ungated` scope panics if that word
  is `Clean` or `Unknown`, so a missed attach is caught like a missed ticket.
  Outside `GatedIo` by construction, since no table's provider writes them:
  `.ixm`, `.ixm.tmp` and `.ixs` (the gate's own), `rdb.ixe`, the directory's
  log, floors file and status log, a table's files before its word exists
  (CREATE TABLE's, a RENAME's or MOVE's target, a rewrite's backup copy), and
  a partitioned table's own files.

Deviations, as built:
- **Not a wrapper type**, as above.
- **An open whose filter backfills makes the table `Dirty`**: the backfill
  checkpoints `_flt.db`, which now passes the gate, so on a `Clean` or
  `Unknown` word it makes `DIRTY` durable (or rewrites the log) first. T1 holds;
  "an open writes nothing" holds only for an open that loads its filter
  checkpoint. B14 retires `_flt.db` and its checkpoint. (B11's `Unknown`-rewrite
  test now checkpoints the filter before its reopen, so the INSERT is still the
  first write.)
- **`PUBLISHING` panics in tests at once** rather than waiting first: no ticket
  can be held while it is set, so any write that sees it is ticketless.
- **A gate failure on a write with no transaction** is recorded under a
  directory-wide gate key, not the file's `STAGED` key, which only a landing
  commit of the same file reads: an `INSERT` committing through its pointers
  would never have reported it.
- **The in-place apply at commit is not registered**: it runs inside
  `commit_durable` after the logging write registered, and the family's ticket,
  held until the outcome is final, is what covers it (§2 Ticket lifetime).

## 3. Taking a snapshot

**Clean points.** Two optional ones: partitioning phase 3's exclusive idle
close (strong count 1), and the scheduler, for an open plain table with zero
outstanding tickets and none issued for `index_snapshot.idle_checkpoint_secs`
(default 300), so an idle plain table does not rebuild after a crash. Two
mandatory ones: database shutdown (below), and
`rdb_index_checkpoint(regclass)` (a function, since new grammar has repeatedly
mis-parsed here). A retired instance (§7) never snapshots.

**When to write one.** Every index and the filter must be ready, and one of:
1. the log ends in `DIRTY`;
2. this open did not load the existing snapshot (none, rejected, or `Unknown`);
3. something was rebuilt since the load (an audit mismatch, §4).

`rdb_index_checkpoint(t)` from a transaction whose family holds a ticket on
`t` returns a notice at once instead of waiting `seal_timeout` on its own ticket.

Otherwise the partition closes writing nothing. Rule 2 is what makes "a
version bump rebuilds once, then loads" true for a read-only partition: its
log still ends `CLEAN` after the rejection, and without rule 2 it would
rebuild on every reopen. When the state is not `Dirty`, the snapshot task
first takes and drops a `WriteTicket`, so `DIRTY` is durable before
`.ixs` is replaced.

**The maintenance lock** (P15) is a per-partition lock that no writer path
takes. A seal holds it, and only another seal and reload's retirement (§7
step 2) wait for it. `compact()` does not need it: its ticket cancels an
optional seal and queues behind a mandatory one (§2). Capture takes each
index's read lock for one block at a time and releases it between blocks
(§2 lock order), so a writer that cancelled the seal never waits on a lock
the sealer holds across an fdatasync, a rename or the barrier.

**Steps**, under the maintenance lock:
1. **Seal.** `fetch_or(SEALED)` (with `MANDATORY` for shutdown and
   `rdb_index_checkpoint`). An optional seal that finds outstanding tickets
   clears `SEALED` and skips at once. A mandatory one queues new tickets, which
   do not cancel it, and waits up to `index_snapshot.seal_timeout` (5 s) for
   outstanding ones, then skips, leaving `DIRTY`. While an optional seal
   runs, a ticket request sets `CANCEL` and proceeds (§2): **writers preempt
   optional snapshots**. The sealer checks `CANCEL` before each step below and
   between capture blocks, then abandons and unlinks `.ixs.tmp`; nobody waits
   for it.
2. **Land staged appends.** Through its `SealGuard`, the sealer lands every
   provider's `.tmp` durably (`land_staged_durably`, `file_sync.rs:1054`),
   which waits out a background landing already in flight. `flush_loop`
   (`file_sync.rs:2364-2376`) then has nothing left to land after the publish,
   and the identity's file lengths are final.
3. **Eligibility.** Every index ready; the filter ready and not demoted; no
   bulk or unlogged mode; `outcome_revocations` unchanged since open (below);
   `CANCEL` clear. Otherwise skip.
4. **Barrier: the one poison check** (RV4, P26). Stage outcomes
   (`status.flush()`), then sync the root log and every directory log the
   partition uses with a primitive that checks poison first
   (`commit_through(issued)` behind `is_poisoned()`), never `sync_pending`,
   which returns `Ok` on a poisoned log with nothing owed
   (`wal.rs:959-965`). In-memory forgets and filter clears were decided on
   in-memory outcomes; this makes them durable before anything depending on
   them is persisted. It is finding 1's barrier, once per snapshot. Failure,
   a poisoned log included, skips (failpoints `barrier_root_sync_fails`,
   `barrier_dir_sync_fails`, `apply_held_fails_then_shutdown`,
   `keep_tail_after_rename_fails`, `lazy_open_fails_after_marker`). A `commit_durable` error after
   the commit marker is written leaves memory without a key that replay
   restores (the dropped `pending_filters`, `table.rs:4013-4034`). The barrier
   relies on every such error poisoning the log, and **today one does not**
   (R7, checked at `7fc0dd0`): `finish_txn` (`wal.rs:732`) writes the marker
   (`issued += 1`), takes the held payloads out of `pending`, then calls
   `commit_through`, whose slow path opens `sync_handle` lazily with `?`
   (`wal.rs:916-921`) and returns the error without poisoning; only a failed
   `sync_data` (`:935-937`) and a failed `apply_held` (`:817-821`) poison. The
   keep-tail checkpoint resets `sync_handle` to `None` (`:1603`), so the first
   sync after each one reopens and can fail with EMFILE. A later committer's
   sync, or the barrier's own, then makes the marker durable, replay applies
   the new key, and a snapshot taken meanwhile is missing it. So **phase 0
   changes `wal.rs`, and the barrier keeps assuming it**: every error
   `commit_through` returns is a poisoned log. The handle is opened at
   `Wal::open`. The keep-tail checkpoint installs a `try_clone` of the file it
   reopens after the rename as both writer and sync handle, before it releases
   the writer lock. **Once `rename` has returned `Ok`, any failure before both
   are replaced poisons the log** (Q13): the directory fsync, the open, the
   seek and the `try_clone` (`wal.rs:1771-1777` on `feat/partitioning`, read,
   not run). Otherwise the writer and the cached handle stay on the unlinked
   old inode, so `commit_through` returns a false `Ok` that no assertion
   catches, and acknowledged commits are fsynced to a file the log path no
   longer names. `truncate_locked` (`wal.rs:1368-1385`) gets the same rule
   (Q19): it resets `write_pos` and `bytes_since_checkpoint` right after
   `set_len(0)` succeeds, and a failed `seek` or `sync_all` after that poisons
   (fsyncgate). Otherwise in-place payloads record `log_offset`s past the real
   bytes, and a later cut-back `set_len(write_pos)` leaves a zero gap that
   replay stops at, dropping every later commit. The lazy open, kept as a
   fallback, poisons on failure. A debug assertion checks that
   `commit_through` returns `Err` only when `is_poisoned()`. Hence v1 keeps no
   separate `diverged` flag and no poison check at step 3: either would mask
   this one in mutation testing, and a partition reopen inside the process
   replays nothing that could clear a flag.
5. **Capture.** Sample the identity (§4), then stream every index through C3
   and the filter through `persist::serialize_sealed` into `.ixs.tmp`, checking
   `CANCEL` between blocks and holding each index read lock for one block only
   (P15). Capture issues `sync_file_range(SYNC_FILE_RANGE_WRITE)` every
   `index_snapshot.writeback_mb` (default 64) behind the token bucket, so step
   6's fdatasync has little left to write and a large snapshot never queues
   gigabytes of writeback ahead of a writer's commit fsync on the same device
   (P12). **C3 emits every listed entry and unkeyed slot,
   except the gin entries of `forgotten_slots`, exactly those; nothing filters
   by the presence bit** (owner's invariant 3, de3651a). Exactly, not "at
   most": a forgotten slot whose items were kept would come back after a load
   with its presence bit clear and `forgotten_slots` empty, so `holds` would be
   false, vacuum would never forget it again, and every later snapshot would
   copy its items forward (N37).
6. **Publish (T3).** fdatasync `.ixs.tmp`; rename to `.ixs`; fsync the
   directory; compact the marker log if due (§1), still before `PUBLISHING`;
   re-read `outcome_revocations` and skip if it moved; set `PUBLISHING` by a
   compare-and-swap that requires `CANCEL` clear **and a ticket count of zero**
   (P7). Under an optional seal any count above zero is a writer between its
   two RMWs or already held, so the seal skips as if cancelled; a mandatory
   seal retries while the count reflects only transient back-outs. Then append
   `CLEAN(identity, len, checksum)`; fdatasync.
7. **Unseal.** On success the state becomes `Clean` and the filter's columns
   are `mark_checkpointed()` (§5). A failure before `PUBLISHING` leaves the
   state `Dirty` and unlinks `.ixs.tmp`. **A failure after `CLEAN`'s write was
   issued** (its fdatasync, or anything later) sets the state to `Unknown`,
   never `Dirty`, before any waiter is released: writeback may persist the
   `CLEAN` page now or later, and Linux may keep or drop pages after an fsync
   EIO, which is why the WAL poisons itself on a failed flush
   (`wal.rs:1041-1049`). The next ticket's slow path then rewrites the log or
   unlinks `.ixs`. Then `SEALED`, `MANDATORY`, `PUBLISHING` and `CANCEL` clear and
   waiters wake. Every skip or failure counts `rdb_index_snapshot_failed_total`.
   A cancelled or skipped seal releases queued tickets the same way.

**Outcome revocation (N26).** The commit path can record `Committed`, fail
`flush_deferred` or `sync_own_location`, then record `Aborted`
(`transaction.rs:907-919`, `pgwire.rs:4769-4801`). A forget taken in between
removes a version that is visible again; restart heals that today, a snapshot
would not. The preferred fix is the commit path's owner's: fail-stop once
`commit()` ran, and assert in `StatusLog::record` that `Committed` never
becomes `Aborted`. Until then v1 adds a process-wide `outcome_revocations`
counter, bumped when an abort overwrites `Committed`, checked at step 3 and
re-read at step 6 immediately before `PUBLISHING`. Because a family holds
its ticket until its outcome is final (§2), no seal can complete inside the
window between `Committed` and the revoking `Aborted`, and the flip is seen
before any `CLEAN` (failpoint `seal_between_commit_and_failed_sync`).

**Shutdown.** Sessions go first (RV17): after pgwire's drain grace
(`DRAIN_GRACE`, 10 s, `pgwire.rs:577-612`) the sessions left are terminated
with 57P01 and their open transactions aborted, releasing their tickets,
before any seal. Otherwise a lingering writer is queued, released after
`CLEAN` and re-dirties the partition, and an idle-in-transaction session
makes every partition it wrote wait `seal_timeout` and skip. Today
`shutdown::finalize` runs beside live sessions (`main.rs:1244`). Termination
never interrupts a statement after its `commit()`: it waits for that commit
path to finish, since `outcome_revocations` is process-wide and one
revocation would void every remaining seal. **The other writers stop next**
(P30), because each passes the gate (§2) and a ticket queued behind a
shutdown seal is released after `CLEAN` and re-dirties it: clear `alive` and
join every `VacuumService`; stop replication and follower apply; let
`flush_loop` finish its landing. Then shutdown snapshots every partition the
rule selects, in parallel
up to the device's bandwidth and with no token bucket, ordered by rebuild cost
saved per byte written (rows × indexes ÷ snapshot bytes), under
`index_snapshot.shutdown_deadline` (default 120 s, and never past the server's
`--stop-deadline-secs`, 50, for the whole stop), which includes any
`seal_timeout` waits. That deadline must stay
below the unit's `TimeoutStopSec`; `deploy.sh` should set it to the deadline
plus 60 s, a change for that script's owner. Whatever the deadline leaves is
skipped, counted in `rdb_index_snapshot_skipped_shutdown_total`, and rebuilds
after the restart. At a = 5%, 382 written partitions × ~120 MB is ~46 GB per
process and ~275 GB per machine of six: ~90 s at 3 GB/s of machine write
bandwidth, but ~7.5 min on a 600 MB/s consumer disk, where the deadline skips
most of the set.

**Cost.** An optional seal stalls a writer for its `PUBLISHING` window, one
`CLEAN` append and fdatasync (~2-5 ms on NVMe; one small-record fdatasync on
any disk), plus I/O already in flight that cancellation cannot recall (P12,
P31). A writer arriving earlier cancels the seal and needs no gate wait,
whatever step the sealer is in, but two couplings remain. A staged append
still waits out a landing already in progress: step 2's `flush_temp_to_main`
holds `append_blocked` across `main.sync_all()` (`file_sync.rs:1096-1114`),
and appends yield and reads spin on it (`:1821`, `:1399`), exactly as they do
behind `flush_loop` today. And a writer's commit fdatasync shares the device
queue with step 6's fdatasync of `.ixs.tmp`, which cannot be cancelled once
issued; under ext4 `data=ordered` its journal commit can also have to write
ordered data blocks of the snapshot. Step 5's periodic
`sync_file_range(WRITE)` keeps what is left for that fdatasync small. **RV7 is
closed at the gate and measured, not claimed, at the device.** The
measurement (phase 1, ext4 on the consumer disk at 192.168.1.7 and tmpfs,
both reported): autocommit single-row INSERTs into a bigint-PK table,
`synchronous_commit = on`, on the same device as a 12M-row, three-index plain
table that takes an optional snapshot every 30 s; five alternating 60 s runs
with and without snapshots. Reported: commit p50, p99 and max; the time spent
in `ticket()`'s slow path, separately; and device flushes from
`/proc/diskstats`. It passes when the gate wait's p99 is at most one measured
`CLEAN` fdatasync and the commit p99 with snapshots lies within the
no-snapshot runs' range plus one such fdatasync. Otherwise RV7 stays open and
`writeback_mb` and `max_mb_per_s` are lowered until it passes, or optional
snapshots are disabled on that device class. A
busy plain table that never goes quiet takes no optional snapshot and
rebuilds after a crash, as today. A mandatory seal stalls writers for its whole
run: ~0.2-1 s for a 1.53M-row partition (estimate), and seconds to tens of seconds
for a 100M-row plain table with three indexes (a 6-9 GB snapshot). That is why
only shutdown and an explicit call are mandatory. A per-device token bucket,
`index_snapshot.max_mb_per_s`, bounds optional snapshot I/O. When the bucket
is empty, the evictor prefers clean or read-only victims, which close for
free. It closes a written partition without a snapshot only when no clean
victim exists, and counts that in `rdb_index_snapshot_skipped_evict_total`, a
v2-trigger signal (§16). Otherwise memory pressure would turn cheap reopens
into rebuilds just as the system churns.


**Several at once (1.2.10).** A server stops every one of its databases
first (what a clean stop records, replication, then vacuum, backfills and
idle watchers everywhere) and then seals all their file sets together
(`index_checkpoint::seal_stopped`), each as a task of its own, the most
rebuild saved per snapshot byte first. `index_store::seal_queue` admits them
by two counts: at most `index_snapshot.parallel_seals` at once (0, the
default, is four per core within 2 and 16; 1 is one after another), and at
most a quarter of the memory free below the server's limit held together, by
each table's estimate (`Table::seal_cost`); a table estimated over the whole
budget runs alone. One that fails is logged and stops no other. At the
deadline the seals still running are cancelled and given 2 s. The final
checkpoint then works on up to 8 logs at once and leaves out a log that holds
no record.


**Written as a stream (1.2.10).** Steps 5 and 6 above no longer build the
snapshot in memory first: `index_store::snapshot_file` writes each section
into `.ixs.tmp` as its index is read out, 256 KiB at a time, and fills in
afterwards what is known only then: a section's entry count, and the header,
whose length follows from the number of sections. The footer covers the
header, so the file is read back once, from the page cache, before the
fdatasync. The bytes and the format version are the same as before, so an
older release reads the file. What a seal holds is the filter's image, a hash
index's keys while they are sorted, and one piece. A key/value table's
snapshot is one value in its store and is still built whole.

**A short tail (1.2.10).** A stop asks each changed file set first whether
its last snapshot still stands (`index_store::seal::kept_base`): the word is
`Dirty`, this instance loaded or published the snapshot, nothing was revoked,
the marker log ends in the `CLEAN` a crash delta would extend, the files only
grew since, and `.ixs` is the file that `CLEAN` names, with a section for
every index. When at most 10,000 slots were added after it, and at most one in
a hundred of the table's, the stop writes the staged rows out, makes the
outcomes durable as a seal does, and leaves the snapshot as it is. The next
open loads it and indexes the added slots from their rows, the same proof and
the same code as after a crash, which 1.2.9 has too. The table is then not
vouched and is sealed at its next clean point. Never for a key/value table,
whose snapshot names the exact state of its files. `index_snapshot.delta_stop`
(on) turns it off: a stop then writes every changed table's snapshot.

An overwrite of a row in place unlinks the snapshot, so one integer `UPDATE`
is enough to lose it. The prepare before a restart (`prepare.rs`,
[zero-downtime.md](zero-downtime.md) "Preparing a restart") therefore writes
the snapshots while the server serves and holds overwrites in place back until
the stop; an update writes a new row version meanwhile.

**As built (B13).** Seal and publish write FILTER-only snapshots; nothing
loads them yet (B14). `index_store::seal` is the sequence, over a
`SealTarget` the row layer implements per open instance
(`row::table::table_seal::SealParts`, built in `Table::assemble` from the
instance's shared handles).
- **The sequence**, under the file set's maintenance lock (a
  `tokio::sync::Mutex` on `FileGate`): a word that is `Clean` and *vouched*
  (this process published the `CLEAN`; B14's load will set it too) returns
  "already clean"; otherwise a transient ticket is taken in every state (in
  `Clean` or `Unknown` its slow path makes `DIRTY` durable first, §3 rule 2)
  and, under it, `_flt.db`'s runtime checkpoint is brought up to date, so its
  loop has nothing to write after the `CLEAN`. Then: seal (optional skips on
  any ticket; mandatory waits `seal_timeout` for them); land every provider's
  staged appends (`StorageIO::land_staged`, `land_staged_durably` for files)
  under the sealer's own count (`WriteGate::seal_guard`, the `SealGuard`);
  eligibility (indexes ready, filter ready, complete and not renumbering, no
  bulk load, a directory log, an epoch `rdb.ixe` proves, `outcome_revocations`
  unchanged since the instance opened); the barrier (status log flushed, then
  the root's and the directory's logs through `Wal::sync_issued`, poison
  checked first); capture (identity after the landing; FILTER through
  `persist::serialize_sealed`); `.ixs.tmp` written with
  `sync_file_range(WRITE)` every `writeback_mb`, fdatasynced; renamed,
  directory fsynced; `INDEX_STORE_V1` set in the directory and the root; the
  marker log compacted when missing, foreign, unreadable, not ending `DIRTY`
  or over 64 KiB; `outcome_revocations` re-read; the `PUBLISHING`
  compare-and-swap; `CLEAN` by `plan_append` (pwrite, fdatasync, ftruncate
  and fdatasync when stale bytes followed); unseal to `Clean`, vouched.
  `CANCEL` is checked before each step. A failure before `PUBLISHING`
  unlinks `.ixs.tmp` and leaves `Dirty`; one after the `CLEAN`'s pwrite was
  issued leaves `Unknown`. Counters: `seal::failed_total`
  (`rdb_index_snapshot_failed_total`), `published_total`,
  `skipped_shutdown_total`.
- **Clean points.** `SELECT rdb_index_checkpoint('t')` (or `'t'::regclass`;
  superuser) is answered by pgwire above the engine, with one row
  (`"n of m clean"`) and a notice per file set left unclean; it runs
  `Database::index_checkpoint` under the block's owner (or a statement owner
  of its own), ACCESS SHARE on the name, a mandatory seal per file set, a
  partitioned table's materialized partitions in turn, and a file set the
  calling family holds a ticket on is reported, not sealed. The idle
  checkpoint is a watcher task per instance (plain tables and partitions):
  an optional seal once the word has been `Dirty`, unsealed and unticketed
  at every look, and the table's committed-mutation counter
  (`cache_generation`) still, for `index_snapshot.idle_checkpoint_secs`
  (default 300, 0 off); it holds the instance's parts weakly. Shutdown: after
  pgwire's drain grace the sessions still open are ended with 57P01, their
  blocks rolled back (`end_remaining_sessions`: the server shuts down the read
  half of each session's socket through a dup'ed descriptor it kept at
  admission, and a session whose read then fails while its server is ending
  terminates; nothing is raced on the statement path, which an earlier
  version paid ~0.7% for), then `shutdown::seal_all` runs per database
  `Database::seal_for_shutdown` (since 1.2.10 all databases together, see
  "Several at once"): replication off, every instance quiesced
  (vacuum, the filter loop, the watcher and the providers' landing stopped,
  vacuum joined), then a mandatory seal of every file set, up to the core
  count at once, the most rebuild saved per snapshot byte first, under
  `index_snapshot.shutdown_deadline_secs` (120). `main.rs` calls it after
  either listener returns. The four `index_snapshot.*` knobs are hot `SET
  CONFIG` keys.
- **RENAME and MOVE carry the word** (B11's deviation 2 closed). After the
  data copy and before the commit point, under the source's maintenance lock,
  `.ixm` and `.ixs` are copied under the target's stem and directory (a file
  the source lacks is removed at the target), and `FileGate::carry_to`
  registers a gate for the target that shares the word: state, flags and
  count, the statement's ACCESS EXCLUSIVE ticket included. The target's open
  finds it. The incarnation moves with `_schema.db`; within one directory
  the slot epoch moves too, into another it is that directory's recovered
  record. The source's pair is unlinked with its files; a failed rename or
  move sweeps the target's copy with the rest. Renaming back finds the
  carried log, so no stale `CLEAN` is left under either name; DROP and
  CREATE is a new incarnation and starts from no log.
- **`INDEX_STORE_V1` in the root** (B11's deviation 4 closed): the seal sets
  it in the table's directory and in the database root (the status log's
  directory) before it creates a directory's first `.ixm`.
- **Retirement** (§7 step 2(a)): `Table::retire` marks the instance's seal
  parts retired, cancels a running seal and waits for the maintenance lock.

Deviations, as built:
- **Dispatched in pgwire, not the executor**: the statement returns a row,
  and the describe path must name its column (both live in pgwire).
- **`mark_checkpointed()` is not called on publish**: `_flt.db` is still the
  filter's live checkpoint until B14, and resetting its delta bookkeeping
  without writing it would make its next delta skip zones. B14 adds the call
  when it retires `_flt.db`.
- **A table opened after a restart is `Clean` but not vouched**, so its
  first clean point rewrites the snapshot after a `DIRTY` (rule 2) until B14
  loads snapshots and vouches for them.
- **Session termination at the session's next read**: a statement running
  finishes first (its commit path is never cut); a session mid-batch ends at
  its next read; the wait is bounded (5 s), and a mandatory seal then waits
  `seal_timeout` for whatever ticket it still holds.
- **Not built**: the token bucket (`max_mb_per_s`), the evictor and idle
  close (partitioning phase 3), INDEX sections (B17), the staged-append
  landing failpoint test (`staged_tmp_at_snapshot`), and the
  `apply_held_fails_then_shutdown` / `seal_between_commit_and_failed_sync`
  scenarios (their checks are in place: the barrier's poison check and the
  revocation re-read).
- The `SealGuard` count is a counted `Hold` (census-visible), not a separate
  type; the B10 interleaving model does not include it.

## 4. Opening

The snapshot is trusted only if **every** check passes; cheap checks run in
the open future, the rest at load.

| Check | Catches |
|---|---|
| `.ixm` readable; last good marker is `CLEAN`, nothing after it | a write after the snapshot; a crash anywhere in the publish; an unreadable log (state `Unknown`) |
| `CLEAN`'s identity, length and checksum equal `.ixs`'s header and file | a stale or half-renamed snapshot under a newer `CLEAN`, or the reverse |
| no `<t>_flt.db` beside an existing `.ixm` | a pre-v1 binary opened the table since (each recreates it at open, `table.rs:516-520`) and may have written in place, which no length shows (RV5) |
| `incarnation` equals `_schema.db`'s (C7) | DROP + CREATE TABLE, or an ALTER rewrite, under one name |
| `slot_epoch` equals the WAL-recovered `rdb.ixe` record | a renumbering the marker log never saw: point-in-time replay, reseed, a `DIRTY` bug |
| `n_slots` and pointer and rows file lengths equal the recovered files | appended or truncated data, lost unsynced tails |
| `format_ver`, `key::ENCODING_VERSION`, `TEXT_RENDER_VERSION`, `ITEM_DERIVE_VERSION`, `GIN_HASHER_ID`, `FILTER_DERIVE_VERSION` and `persist::FORMAT_VER` equal the binary's (§8) | format, encoding, rendering, navigation, gin item or filter derivation drift |
| `shape_hash` equals `for_schema(schema).shape_hash()` (C6); filter configuration hash equal | changed declarations, dedup survivor, type or scale, filtered columns or width |
| At load: section CRCs, footer xxh64, strictly increasing slots per key and item, well-formed `UNKEYED` and `PRESENT` | torn or rotted bytes; owner's invariant 4 |

**The shape hash** covers, per index in `for_schema` order: kind, method,
unique, implicit, `(write_order, DbType, scale)` per column, path steps and
cast, opclass; never a name. All-or-nothing per partition, v1 needs no
per-index identity, `constraint_epoch` or orphan retirement (17, N38, N39).

**Load at the routed open.** A routed open runs the cheap checks and **starts
the load at once**, single-flight on the scheduler. Routed readers wait for it
up to `index_snapshot.load_wait` (default 0.6 s, twice phase 2's load gate)
and fall back to a scan only on a load error or that timeout. Waiting on first
use instead would cost more: the first reader would scan the partition
unpruned, ~395 MB against a ~120 MB load, above phase 4's first-touch target.
A write waits for the load (the snapshot equals data at open, so it stays a
valid base after `DIRTY`); on a load error it proceeds into the unready
structures while the fallback rebuild runs, as writes do today.

**Fan-out opens read only the filter.** A scan-only fan-out open runs the
cheap checks and, if they pass, `pread`s only the FILTER section, using the
section table's offset and length and checking that section's crc32c, for
read-only pruning. It never reads the index sections. If the proof fails, it
scans unpruned. This keeps the filter pruning that partitioning and sharding
assume now that `_flt.db` is gone (partitioning §7.1, §7.2 point 4; sharding
§11.6).

**The load** streams each section into staging structures, checking each
section's crc32c, and checks the footer xxh64 on the same pass. It never
buffers the whole file, and a failure discards the staging. It builds each
index from the sorted stream (C9), restores `PRESENT` and `UNKEYED`, loads the
filter with its `cleared_below` (§2), and sets readiness. A gin load
recomputes `live` (popcount of `PRESENT`) and `entries` (sum of list
lengths), with `forgotten = 0` and `forgotten_slots` empty: `live` changes
only in `set_present`, so a load writing bitmap words directly would leave it
0, and the first forget would wrap it (`gin.rs:115-200`, RV19). Concurrent loads and audits share a semaphore,
`index_snapshot.max_concurrent_loads`, sized from the resident budget, and
staging bytes count against `partition_resident_budget` (§9). Without that
cap, 382 first touches after a restart would hold ~46 GB of buffers per
process.

**Fallback.** Any failed check or load error rebuilds as today
(`build_indexes`, `table.rs:1136-1160`; filter backfill, `:1173-1240`), under
`BuildToken`s, unique and implicit B-trees first. Queries scan meanwhile.
UNIQUE, PK and ON CONFLICT probes (`find_row_with_value`, `table.rs:2244`)
also scan until their B-tree is ready, since the filter is rebuilding too
(RV18, §5 Cost). The
open future never fails because of the index store and never writes the marker
log (N41). The next clean point persists the rebuild (§3 rule 2).

**Audit.** The proof checks what someone thought of, so 1 in 64 loads
(`index_snapshot.audit_rate`) also builds a scratch copy from rows in the
background and checks **containment in the dangerous direction**, not
equality (RV9, RV11). Live structures legitimately hold more than a rebuild:
zone bounds only widen (`column.rs:638-643`), an in-place gin update keeps the
old items (`index/mod.rs:780-800`), and a rebuild re-adds versions vacuum
already forgot, since their pointers stay un-`deleted`
(`row_pointer.rs:507`). Over slots not reclaimable under the status log:
every rebuilt `(key, slot)` is in the snapshot or the slot is in `UNKEYED`.
**The filter is recomputed, not compared code for code** (P18): a slot's code
is `fingerprint(h, f)`, with `f` and planelessness chosen per zone from
history (`column.rs:706-721`; `gen_index_for`, `:559-590`). The live filter's
HLL counts values in completion order and keeps values an in-place UPDATE
overwrote, and updates widen its bounds, so a scratch backfill in slot order
can pick another width for the same zone and its codes are not comparable.
Instead, for each such slot in the snapshot's trusted range (below its
`valid_upto`, outside its unknown range), the recovered row's value is hashed,
and the snapshot's code must equal the code the snapshot's own width for that
zone gives it (`fingerprint(h, f_snapshot(zone))`, or `CODE_NULL`), unless
that zone is planeless or gated out; the snapshot's SuperBloom must report
`may_contain(superzone(slot), h)`; and its zone bounds must contain the value.
No scratch filter is built. A failure is a **mismatch**; differences in
widths, planes or HLL state are soft divergence. Any other difference is counted in
`rdb_index_snapshot_soft_divergence_total` and nothing else happens.
- It runs **only while the gate stays `Clean`**, meaning no ticket since the
  load, so nothing moves under the comparison. It is abandoned at the first
  ticket, and at retirement, which cancels it before it can drop a verdict
  (§7).
- A pass discards the scratch.
- **A mismatch never swaps the scratch in.** A separately built structure lacks
  the entries that writes add to the live one after the build has passed their
  slots. Instead the audit takes a `WriteTicket`, so `DIRTY` is durable and the
  bad snapshot is never loaded again. Then it demotes (`set_ready(false)`,
  `filters_ready = false`, generation bumped), clears, and rebuilds in place
  exactly as `build_indexes` does today, into the installed structures that
  writes keep feeding. It logs, counts `rdb_index_snapshot_mismatch_total`, and
  the next clean point rewrites the snapshot (§3 rule 1).
- The scratch copy doubles the partition's index RAM while it runs. It takes
  the load semaphore and counts against the resident budget.

`rdb_index_check(regclass)` does the same on demand.

**Crash delta (2026-12-07).** Rule 0's "any write untrusts the
checkpoint" is narrowed to the writes that can make a captured entry
*missing*: those that change the indexed bytes of a slot the snapshot holds.
Every other write appends a slot (an insert, a new version), stamps one
(`xmax`, a tombstone, `neutralize_aborted`), reuses a dead extent for a new
slot, or renumbers (`VACUUM FULL`, which moves the slot epoch). A captured
entry under any of those is current or stale, never missing, and stale is
what §0 tolerates. Two writers change a held slot's bytes in place:
`write_columns_in_place` (a fixed-width `SET` with no other transaction
running) and `RowPointer::update_encoded`'s overwrite of a row that does not
grow, outside a transaction.
- **The promise.** Every binary since this one writes `DIRTY_TRACKED`
  (marker kind 4) where it wrote `DIRTY`. Until the next `CLEAN`, each of
  the two writers first makes the unlink of `.ixs` durable
  (`FileGate::forfeit_snapshot`, once per seal interval), under the ticket
  it holds until its bytes land, so no seal publishes in between.
- **The open.** A word that is `Dirty`, whose log ends `CLEAN`,
  `DIRTY_TRACKED` with no byte after (`MarkerScan::delta_base`) and whose
  `.ixs` is the `CLEAN`'s, passes the proof with every identity field
  equal except the slot count and the two file lengths, which may have
  grown (`Identity::first_mismatch_grown`). The filter loads its sealed
  image with every column's coverage cut to the sealed slot count
  (`load_sealed`'s `covered_upto`: an image records a frontier rounded up
  past its last slot, and trusting it skipped the backfill of the slots
  appended after the capture, which the power-loss suite caught as a
  pruned row) and backfills from there; the indexes load their sections
  and then index the slots from that count on (`build_indexes` from a
  slot), before they read as ready, with origin `Extended`. Nothing is
  vouched: the next clean point seals again. A `Dirty` word whose log is
  not a delta base is refused as `not_clean`, as before.
- **The audit.** A mismatch also forfeits the snapshot: `DIRTY_TRACKED`
  alone would leave the snapshot the audit refused as a crash delta's
  base.
- **Compatibility.** A binary before it reads `DIRTY_TRACKED` as a bad
  frame: the log proves nothing to it, it rebuilds, and its first write
  appends its own `DIRTY` over it. A plain `DIRTY`, which made no promise,
  is never a delta base.
- **Cost.** One unlink and directory sync at the first overwrite in place
  after each seal; none for appending workloads.
- **Tested by** `load_tests::a_crash_after_appends_loads_the_snapshot_and_indexes_the_rest`,
  `load_tests::a_crash_after_an_overwrite_in_place_rebuilds`,
  `marker_tests::only_clean_then_dirty_tracked_is_a_delta_base`,
  `audit_tests::an_audit_after_a_load_finds_a_dropped_entry_and_rebuilds_in_place`
  (the `.ixs` is gone after a mismatch), and the phase-1 power-loss suites,
  which require at least one image to extend (62 of 270 in the root suite
  did) and check those images' answers and index superset like the rest.
- **Observed** in `rdb_index_snapshot_delta_total` (`/metrics`, beside
  `_loaded_total`, `_built_total`, `_forfeited_total` and the audit's).

**As built (B17): INDEX sections, loaded at open.** A table or partition
opens without rebuilding its B-tree, hash and path indexes when its snapshot
proves clean and `index_snapshot.index_storage` is `snapshot`. The default
was `rebuild` (owner's decision on Q3: opt-in until phase 2's gate, a
power-loss soak and a real-driver run) until 2026-12-07, when the owner made
`snapshot` the default after a larger-than-memory run (docs/performance.md)
showed `rebuild` never finishing under a memory cap.
- **The setting.** `index_snapshot.index_storage` = `rebuild` | `snapshot`,
  a hot `SET CONFIG` key and the server flag `--index-storage` (the flag is
  what the opens at startup see). Beside it: `index_snapshot.
  max_concurrent_loads` (0, the default, is half the cores, at least two)
  and `index_snapshot.load_wait_ms` (600). Under `rebuild` nothing changes:
  seals write FILTER only and every open builds its indexes.
- **Capture** (`index_store::load::capture_sections`, called from the seal
  target's `capture`). Under `snapshot`, a table whose indexes are B-tree,
  hash or path, with no gin index, gets one INDEX section per index, ordinal
  = its position in `for_schema` order, each streamed through C3 and encoded
  as it comes; `CANCEL` is checked every `SORTED_BLOCK` parts and a
  cancelled capture is a skip. A table with a gin index writes FILTER only
  and rebuilds all its indexes (persistent phase 3).
- **The section's bytes** (`index_store::index_section`, `INDEX_SECTION_VER`
  1): `ver u16 ‖ flags u16 (0) ‖ n_entries u64`, then the `(key ‖ slot)`
  pairs in that order, each `shared varint ‖ unshared varint ‖ unshared
  bytes ‖ slot varint`, a restart (whole key, whole slot) every 16 pairs, a
  slot under the same key as the pair before it written as the gap minus
  one; then the unkeyed slots (count, the first whole, then gaps minus
  one); then `PRESENT` as alternating runs, zeros first (the first may be
  empty, the last is ones). Varints are LEB128, never overlong. A golden
  vector covers an empty key, a key whose slots cross a restart, shared
  prefixes, a 31-byte key, unkeyed slots and every run shape, pinned by a
  `check_history` row (`0x9a31_76c2_d6b6_ad91`). Measured: 6-8 bytes an
  entry (1M rows: primary key 7.9 MB, `(tenant_id, id)` 5.8 MB, hash 6.4 MB,
  FILTER 3.4 MB; 23.5 MB in all).
- **Version 2 (2026-11-08) adds a chunk table** after `PRESENT`: `n_chunks`,
  then per chunk its first entry, byte offset and key ordinal (each a
  difference from the chunk before), `n_keys`, the tail's offset, and the
  table's length as the section's last four bytes. A chunk starts at a
  restart that is a key's first pair, every `CHUNK_ENTRIES` (65,536) pairs
  or more, so no key is split between two; the layout check refuses a
  table whose chunks do not tile the pairs exactly, start off a restart, or
  hold other key counts than they claim. Version 1 is still read (as one
  chunk), so an upgrade loads rather than rebuilds. Golden vector pinned by
  its own row (`0x08f8_e8fe_3eea_a6cc`); 23 chunks add ~210 bytes to a
  1.5M-pair section.
- **C3 no longer leans on the gate for presence** (owner's hardening, in
  `core/index`). Both `for_each_sorted` read the presence bits **before**
  the entry sweep and still emit them last. `insert` lists a slot's entries
  before it sets its bit, so every bit the stream carries names a slot the
  sweep finds: a loaded index holds no slot it cannot find, whether or not a
  write overlapped the capture. Gin reads them after `forgotten_slots`, so a
  forget between the two leaves a stale superset (N37's leak), never a held
  slot whose items were dropped. An in-place move during the sweep can
  still leave a slot under neither key; the seal's gate still keeps every
  write out of a published capture.
- **The proof streams `.ixs`** (`snapshot::verify_stream`): the file is read
  once, front to back, in 1 MiB pieces, checking the header crc32c, each
  section's crc32c and the footer xxh64 as `decode` does, keeping only the
  FILTER section; it hands the INDEX entries on. B14's deviation (the whole
  file in memory) is closed.
- **The load** (`index_store::load`). `plan` decides at the open: load when
  the proof passed, the setting is `snapshot`, the table captures (above),
  and the snapshot has exactly one INDEX section per index; otherwise build,
  as before. A load raises the file set's `LoadBarrier` (on `FileGate`,
  shared by the gates RENAME and MOVE carry the word to) before the open
  returns, and runs on the open's task:
  - **writes wait** in `gate::ticket`, before the slow path: a load runs
    only on a word the open found `Clean`, so every first ticket comes
    there, and nothing is issued until the load has finished or failed;
  - **readers wait** in `Table::build_candidates` up to `load_wait`, then
    scan;
  - **loads queue** on one process-wide queue of `max_concurrent_loads`
    slots, the costliest (slots × indexes) first, so the opens at startup,
    which queue as they open, are served largest first; a load dropped while
    it waits gives back a slot it was granted;
  - each section is read again alone and checked against its crc32c
    (`snapshot::read_section`), decoded into a checked `SortedLoad`, one
    thread per section; only once all decoded is any index touched, with
    `load_sorted` per index (one thread each), then `set_ready_at(epoch)`;
  - **any error** (read, crc32c, version, bytes, a refused stream, a
    renumbering) clears the indexes, releases the barrier and builds from
    rows with `build_indexes` under the open's `BuildToken` (minted in
    `assemble`, as before);
  - a load vouches for the word when the open's FILTER load did and the
    word is still `Clean`; a failed one leaves it unvouched (§3 rule 2).
- **The seal** waits for a load in flight before it looks
  (`SealTarget::settle`), and a vouched word whose snapshot lacks the INDEX
  sections the setting now asks for is sealed again
  (`SealTarget::snapshot_current`), so turning `snapshot` on rewrites the
  snapshot at the next clean point without a reopen.
- **Counters**: `load::loaded_total` (`rdb_index_snapshot_index_loads_total`),
  `load::built_total` (`rdb_index_builds_total`, every open-time build),
  `load::failed_total` (`rdb_index_snapshot_load_failed_total`); per
  instance, `Table::index_origin` (`Pending`, `Loaded`, `Built`,
  `FellBack`) and `Table::index_load_settled`.

**Measured** (release build, `load_tests::b17_measure_open_time`, one mode
per process, the pair put back before each run, five alternating rounds,
medians with min-max; 1M rows, a bigint primary key, `(tenant_id, id)` and
a hash index; rows 36 MB, pointers 37 MB, snapshot 23.5 MB; warm page cache;
load average 1.2):

| Venue | Open to indexes ready: load | rebuild | RSS after: load | rebuild | Peak: load |
|---|---|---|---|---|---|
| tmpfs | 0.116 s (0.113-0.125) | 0.669 s (0.667-0.680) | 168 MiB (anon 153, file 15) | 338 MiB (anon 253, file 15, shmem ~70) | 284 MiB |
| `/mnt/Volume4` (fuseblk, NVMe) | 0.184 s (0.176-0.213) | 0.741 s (0.733-0.805) | 167 MiB (anon 152, file 15) | 338 MiB (anon 253, file 85) | 281 MiB |

The index load itself is 0.10-0.11 s (decode 0.038 s, install 0.062-0.072
s); the rest is the database open (0.013 s on tmpfs, ~0.08 s on fuseblk).
Before the per-index threads it was 0.20 s (decode 0.088, install 0.114).
RSS after a load is **not** "within noise" of a rebuild's: it is half. The
rebuild's scan maps the rows and pointers files (the shmem column on tmpfs,
the file column on fuseblk: ~70 MB), and leaves ~100 MB more anonymous
memory: the allocator's share of the scan's row buffers, and B-tree nodes
grown by ascending inserts, half full where a load's bulk build fills them.
The load's peak (281-287 MiB) is every section's decoded stream at once,
still below the rebuild's. tmpfs hides disk cost; both runs are warm; the
cold, 1.5M-row gate is B18's on a quiet box.

Deviations, as built:
- **The section's version is in the section, not the identity.** The
  identity's layout is frozen (its own history row); a section of another
  version is a load error, so the open rebuilds once and its clean point
  rewrites the section, exactly as a bumped identity field would.
- **Capture is in memory**: the seal encodes the whole snapshot, then
  writes it (B13's `write_tmp`), so a seal holds the snapshot's bytes once
  (23.5 MB at 1M rows × 3 indexes). The design's streaming capture and its
  token bucket are not built.
- **"Unique and implicit B-trees first"** has nothing to order: the
  fallback is one pass over the rows for every index, and readiness is the
  table's, all at once (per-index readiness would be `core/index`'s).
- **Writes wait at the ticket's slow path**, not at each write path. A
  ticketless provider write (a bug the census catches; GatedIo's inline
  slow path in release) does not wait.
- **The load decodes every section before installing any**, so its peak
  holds all of them; the install is all-or-nothing per table.
- **"Queued at once" at startup** is the queue: tables open one by one, so
  the first `max_concurrent_loads` take slots as they open and the rest are
  granted costliest first as slots free.
- **The phase-1 suites read `vouched` after the load settles**, and a live
  instance is not asked whether its `vouched` came from a load (a publish
  vouches too).

Not built: the audit and `rdb_index_check` (B18); GIN sections (phase 3);
staging bytes against `partition_resident_budget` and the token bucket
(phase 4); the fan-out FILTER-only open (phase 4).

Tests (each mutation-verified, `// MUTATED`, failed by assertion, restored
byte-exact; `grep -rn MUTATED` clean):
- `index::tests::a_capture_overlapping_inserts_never_holds_a_slot_it_cannot_find`
  and `index::gin::tests::…` (the hardening: inserts land mid-stream with no
  gate; every slot the stream marks present is findable after the load;
  killed by reading presence last, in either index);
- `index_section::tests` (frozen bytes and history row, 400 random streams
  round trip, every truncation and malformed field refused, 30,000
  corruptions never panic, the writer refuses parts out of order);
  `snapshot::tests::the_streaming_check_agrees_with_decode`;
- `load::tests::a_loaded_index_finds_every_row_a_rebuilt_one_finds` (the
  false-negative guard: inserts, deletes, updates of every indexed column in
  place and as new versions, vacuum, `VACUUM FULL`; the reopen loads, the
  load counter moves, the instance built nothing, the loaded streams equal
  the sealed ones, every visible row is found in every index, a rebuild of
  the same files lists nothing for a visible slot the load lacks, answers
  equal the twin through the indexes (`KEY_LOOKUPS` moves); a write and an
  abandoned close rebuild; mutation: drop a section);
- `a_version_bump_rebuilds_once_then_loads` (`FellBack`, `Loaded`,
  `Loaded`; mutations: vouch whatever the load did, a failed load marked
  ready unbuilt); `turning_snapshot_on_rewrites_a_vouched_snapshot_at_the_next_clean_point`
  (mutation: `snapshot_current` always true);
- `a_bad_index_section_checksum_falls_back_and_answers_as_the_twin`;
  `a_section_its_index_refuses_falls_back_and_answers_as_the_twin` (valid
  checksums, a slot past the table; then a section missing);
  `a_stale_pair_never_loads_indexes_over_changed_files` (mutation: skip an
  identity row);
- `writes_wait_for_the_load_and_readers_wait_up_to_load_wait` (mutations:
  the ticket does not wait, the reader does not wait);
  `loads_queue_costliest_first_and_never_past_the_limit` (mutations: arrival
  order, no limit);
- `every_partition_loads_after_a_clean_shutdown` (six partitions'
  primary keys through `seal_for_shutdown`, `KEY_LOOKUPS` counted, the
  twin equal); `a_table_with_a_gin_index_writes_filter_only_and_rebuilds`;
- the B15 suites extended: `power_loss::phase1_tests::the_indexes_survive_power_cuts_at_every_phase_1_failpoint_{in_the_root,on_a_second_location}`
  (the table with a B-tree, a hash and a composite index; every image that
  proves its snapshot loads its INDEX sections, 50 of 270 per placement, and
  every index finds every visible row; mutation: load when the log ends
  `DIRTY`, which loads a stale index and answers `WHERE a = 767139` with
  nothing where the twin has a row); compat
  `index_store_power_loss::{a_clean_reopen_loads_the_indexes_*,
  the_indexes_survive_power_cuts_over_pgwire_*}` over pgwire, every image's
  sampled rows asked through each index;
- `gin::tests::the_sorted_stream_drops_exactly_the_forgotten_slots` still
  kills "C3 keeps forgotten GIN slots".

**As built (B18): the audit, `rdb_index_check`, the priority bump.**
- **The audit after a load** (`row/table_audit.rs`, `index_store::audit`).
  1 in `index_snapshot.audit_rate` loads (64, a hot `SET CONFIG` key; 0
  audits none; process-wide: the process's first load, then every 64th) is
  checked on a task of the instance once the load has installed. Every
  check, on demand too, holds a slot on the load queue at the lowest rank
  (`load::admit_audit`) while its scratch lives, and gives it back before
  any rebuild (whose ticket may wait for a load of the same file set,
  which may wait for a slot). A build from rows is the source of truth and
  is not audited.
  - **The scratch** is every row visible to a snapshot taken when the
    check begins, read back as `build_indexes` reads it (one fetch of the
    indexed and filtered columns). Visible only: a build re-adds versions
    vacuum already forgot, which the live indexes rightly lack, and a
    version no snapshot sees is never returned, so a missing entry for it
    misleads nobody.
  - **Indexes, the dangerous direction**: per B-tree, hash and path index,
    the row's key (`LiveIndex::key_of`, as the build keys it) and its slot
    are collected, sorted, and merged with the live index's own C3 stream
    (`audit::missing_from`, one thread per index): a pair is missing unless
    the slot is listed under its key or among the live unkeyed slots; a
    slot the scratch could not key is missing unless the live index lists
    it unkeyed or holds it. What the live index has beyond the scratch is
    the superset the design allows. Gin is not compared.
  - **The filter, on its meaning**: each visible row's own value must keep
    its slot a candidate for `col = value` in the live filter
    (`TableFilters::admits_eq`, owner hunk in `core/filter`). That is bit
    `slot` of `probe_pred_into(Eq)`, computed for one slot: the zone's own
    generation width (the snapshot's), its plane-less state, the
    SuperBloom, the zone bounds, the untrusted range. No scratch filter is
    built; `admits_eq_is_the_probes_bit` pins the per-slot form to the
    probe over every branch.
  - **When a verdict counts**: no ticket held when the check begins, and
    none taken until the verdict. `WriteGate::tickets_taken` counts every
    ticket (`try_acquire` that held, `Hold::beside`) beside the word. A
    write takes its ticket before it writes a row or touches an index
    (T1), so a row written after the load, before or during the scratch
    scan, or between the scan and the merge, abandons the check, counted
    (`audit::abandoned_total`) and logged, never a mismatch: an in-place
    update that moved a key the scan read, a version vacuum forgot after
    the scan read it, a reused slot. After a load the word is `Clean`,
    where every first ticket takes the slow path, so this is the design's
    "only while the gate stays `Clean`".
  - **A mismatch** (`mismatch_total`): a transient `WriteTicket` makes
    `DIRTY` durable, so the bad snapshot never loads again; under it the
    failed structures are demoted and cleared (indexes `set_ready(false)`
    and `clear`; the filter's prefix unindexed and `filters_ready` off),
    the word unvouched, the query caches retired; then the open's own
    `build_indexes` and `backfill_into` rebuild them in place, into the
    installed structures writes keep feeding, and mark them ready (the
    indexes at the epoch read before the demotion). Never the scratch. One
    check per file set at a time.
- **`rdb_index_check(regclass)`**: `Database::index_check` runs the same
  check, and its rebuild, over a table's file set or each materialized
  partition, under `rdb_index_checkpoint`'s owner and ACCESS SHARE; a
  file set the caller's family has written is reported abandoned. Over
  pgwire (owner hunk), superuser only, one row: `relation`, `file_sets`,
  `rows_checked`, `index_entries`, `missing_entries`, `filter_values`,
  `filter_misses`, `result` (`clean`, `mismatch: rebuilt`, `abandoned:
  …`), a notice per problem found, per part not compared and per
  abandoned file set. 42P01 for an unknown name, 42809 for an index or a
  catalogue view, 22023 for an argument that is not a string literal.
- **The priority bump** (owner's decision). A write whose first ticket
  meets a load not yet granted a slot (`LoadBarrier::settled_for_write` in
  `gate::ticket`), or a reader about to wait for one (`settled_within`),
  marks the file set's load urgent. The queue ranks its waiters at each
  grant: marked first (the earliest marked first), then the costliest,
  then arrival. Only the order changes: the slots stay
  `max_concurrent_loads`, and the write still waits for the load to
  finish, so nothing writes an index before its load installs and a load
  meets exactly the snapshot. `load::bumped_total`.
- **CRC-32C by the SSE 4.2 instruction** (`core::hash::crc32c`; the table
  where the CPU lacks it; one function, `the_instruction_is_the_table`).
  The proof reads and checks the whole snapshot, and the load each
  section again; at 1.5M rows × 3 indexes the proof went from 0.026 s to
  0.017 s and the hash section's re-check from 0.022 s to 0.017 s. In
  `core::hash` because `index_store` admits no `unsafe`.
- **The bench** (`examples/index_rebuild_bench.rs`, committed): `load`,
  `ddl`, `open [--snapshot] [--cold]` (open to indexes ready, rebuild or
  load, same binary and data; `--cold` is `syncfs` then
  `posix_fadvise(DONTNEED)` on every file, with `mincore` reporting what
  stayed resident), `ptload`/`ptopen`, `bumpload`/`bumpopen`, `mb2`. The
  load logs each phase at debug.

Deviations, as built:
- **The stability rule is "no ticket held at the start, none taken until
  the verdict"**, not the state `Clean`: the same thing after a load, and
  it lets `rdb_index_check` check a table written since its open,
  provided nobody writes it during the check.
- **The filter check is the probe's answer for one slot**, not the
  design's three conditions spelled out (code at the snapshot's width or
  `CODE_NULL`, SuperBloom, bounds); they are the probe's steps, and the
  per-slot form is pinned to the probe. A NULL is not checked: the
  filter records none (`set(slot, None)`), and no equality matches one.
- **`rdb_index_snapshot_soft_divergence_total` is not built**: with the
  meaning compared and no scratch filter, there is nothing to call soft.
- **The remediation holds its ticket only for the demotion**: `DIRTY` is
  durable once it is taken, and a seal refuses unready structures, so
  the rebuild needs none.
- **Scratch memory is not counted against `partition_resident_budget`**
  (phase 4), only a queue slot; it is one `(key, slot)` vector per index
  over the visible rows, freed after the merge.
- **A residual window**: a shutdown seal between a mismatch verdict and
  the audit's ticket finds the word `Clean` and vouched and keeps the bad
  snapshot, which loads once more after the restart (and is audited with
  probability 1/64).
- **`rdb_index_check`'s columns are text**: the reply is built above the
  engine, which cannot honour a binary result format.

Tests (each mutation-verified, `// MUTATED`, failed by assertion, restored
byte-exact; `grep -rn MUTATED` clean):
- `audit::tests::an_audit_after_a_load_finds_a_dropped_entry_and_rebuilds_in_place`
  (an INDEX section re-encoded without one entry under valid checksums
  loads and answers `a = …` without that row through the index; the
  audit finds exactly one missing, `DIRTY` is durable, the rebuild
  answers as the twin; a close without a seal builds on reopen, the
  build counter moving; a seal and a reopen load and audit clean.
  Mutations: the safe direction checked; a mismatch that neither demotes
  nor rebuilds);
- `rdb_index_check_finds_dropped_entries_and_reports_a_healthy_table_clean`
  (four indexes and every filtered column compared on a healthy table; a
  dropped hash entry and a row's dropped filter codes found and rebuilt;
  partitions; refusals. Mutations: raw filter codes compared, at the
  column's current width (9,171 false misses on the healthy table);
  invisible versions compared (1,480 false missing entries));
- `a_write_during_a_check_abandons_it` (the audit after a load held after
  its scan while 39 in-place updates move keys and rows are deleted and
  vacuumed: abandoned; the same on demand. Mutation: the verdict ignores
  the tickets taken: a false mismatch of 78 entries);
- `checks_under_concurrent_writes_never_report_a_mismatch` (checks back to
  back for 4 s beside bursts of inserts, in-place and new-version updates,
  deletes and vacuums: none a mismatch, some clean, some abandoned);
- `a_mismatch_rebuilds_in_place_keeping_what_writes_added_meanwhile`
  (held at its verdict while 300 rows are inserted and others updated.
  Mutation: the scratch swapped in, and those rows are missing);
- `missing_from_checks_the_dangerous_direction_only`;
  `column::admits_eq_tests::admits_eq_is_the_probes_bit`;
  `crc32c::tests::the_instruction_is_the_table`;
- `load::tests::a_load_someone_waits_for_is_granted_next_and_never_past_the_limit`
  (mutations: the bump removed; the queue ignoring the mark; a marked
  load granted past the limit) and `a_write_moves_its_queued_load_to_the_front`
  (four sealed tables, one slot, the first load held: the written
  table's load is granted second and the write never goes ahead of it.
  Mutation: the bump removed puts it last);
- compat `index_check` (one row over the wire, Describe's columns the
  reply's, a partitioned table, the three refusals).

**Measured (B18)**, `examples/index_rebuild_bench.rs`, release, one process
per open, the snapshot pair put back before each; five runs per cell,
rebuild and load interleaved (the order alternating by round); medians with
min-max. Rows from the bench's `load` (`id` bigint primary key, `tenant_id
= i % 1000`, a 33-byte unique `email`); then `(tenant_id, id)` and a hash
index on `email` added by `ddl`, each set sealed under `snapshot`. Cold is
`syncfs`, then `posix_fadvise(DONTNEED)` on every file of the table
(`mincore` found 0 bytes still resident on ext4; on tmpfs the pages are the
storage and nothing can be evicted, so cold is warm there). Load average
(1 min) 0.95-1.16 on ext4 and tmpfs, 1.55-1.69 on fuseblk; the box is
shared. Raw logs and scripts: `.claude/reviews/b18-perf/`.

1.5M rows (rows 91.5 MB, pointers 55.5 MB), open to indexes and filter
ready:

| Indexes | Venue | Cold: rebuild | Cold: load | Ratio | Warm: rebuild | Warm: load | Ratio | Snapshot |
|---|---|---|---|---|---|---|---|---|
| PK | ext4 `/var/tmp` | 0.417 (0.405-0.574) | 0.164 (0.163-0.169) | 39% | 0.395 (0.388-0.405) | 0.160 (0.158-0.173) | 41% | 14.7 MB |
| PK | tmpfs* | 0.369 (0.368-0.379) | 0.140 (0.137-0.153) | 38% | 0.369 (0.365-0.379) | 0.139 (0.137-0.140) | 38% | |
| PK | fuseblk | 0.427 (0.423-0.524) | 0.177 (0.170-0.202) | 41% | 0.432 (0.406-0.447) | 0.182 (0.178-0.188) | 42% | |
| PK + (tenant_id, id) | ext4 | 0.857 (0.841-0.878) | 0.192 (0.190-0.210) | 22% | 0.838 (0.812-0.879) | 0.182 (0.176-0.216) | 22% | 26.5 MB |
| | tmpfs* | 0.787 (0.783-0.801) | 0.164 (0.155-0.167) | 21% | 0.800 (0.790-0.811) | 0.159 (0.157-0.167) | 20% | |
| | fuseblk | 0.856 (0.843-0.889) | 0.201 (0.193-0.208) | 23% | 0.876 (0.835-0.891) | 0.213 (0.200-0.224) | 24% | |
| PK + (tenant_id, id) + hash | ext4 | 1.358 (1.353-1.363) | **0.329** (0.318-0.336) | **24%** | 1.322 (1.291-1.336) | **0.278** (0.277-0.283) | **21%** | 65.8 MB |
| | tmpfs* | 1.285 (1.271-1.298) | **0.266** (0.264-0.272) | **21%** | 1.282 (1.276-1.294) | **0.262** (0.261-0.266) | **20%** | |
| | fuseblk | 1.361 (1.348-1.384) | **0.303** (0.292-0.319) | **22%** | 1.446 (1.354-1.528) | **0.328** (0.326-0.381) | **23%** | |

\* tmpfs hides fsync and read cost (200-695× on ext4 elsewhere in this
repo): its numbers are a CPU floor, not a disk result.

- **Instructions** (`perf stat`, user + kernel, the whole process; tmpfs,
  warm, three indexes): rebuild 12.04 G, load 4.54 G (38%). Wall time
  favours the load more than instructions do: it installs one index per
  thread, where the rebuild is one pass over the rows.
- **RSS after** (VmRSS, three indexes): load 404 MiB (anon 393), rebuild
  684 MiB (anon 533, plus the rows and pointers mapped: 140 MiB shmem on
  tmpfs, 150 MiB file on ext4). The load's peak is 579 MiB, every decoded
  section at once, still below the rebuild's. PK alone: 106 against 320;
  two indexes: 192 against 476. As at B17, about half a rebuild's, not
  "within noise".
- **Where the load's 0.26 s goes** (tmpfs, warm, three indexes, the load's
  debug log): the proof reads and checks all 65.8 MB, 0.017 s (0.026 s
  before the CRC change); then per section, one thread each: read and
  check 0.005 / 0.005 / 0.017 s, decode 0.047 / 0.047 / 0.085 s (the hash
  index's 39 MB section, 1.5M 33-byte keys, the slowest); then per index,
  one thread each: install 0.091-0.099 s (both B-trees) and 0.134-0.144 s
  (the hash index). Critical path ≈ 0.017 + 0.105 + 0.137 + the open. A
  `perf record` puts the install (`LiveIndex::load_sorted`) at 46% of
  samples with page faults, and `SortedLoad::push` with its allocations at
  16%: 19% of all samples are `malloc` and the kernel paging in fresh
  memory. Both are `core/index`'s.
- **12M rows, tmpfs* only** (CPU floor; rows 732 MB, pointers 444 MB,
  snapshot 556 MB; warm; load average 1.22-1.36): three indexes, rebuild
  12.30 s (12.25-12.45), RSS 5,324 MiB; load 2.31 s (2.29-2.33), 19%, RSS
  2,883 MiB (peak 4,246); decode 0.84 s, install 1.33 s, proof 0.14 s.
- **Partitioned**, 64 partitions × 25k rows (1.6M), a `(tenant_id, id)`
  primary key, after `seal_for_shutdown`; startup to every partition's
  indexes ready (snapshots 12.6 MB in 64 files):

| Venue | Cold: rebuild | Cold: load | Warm: rebuild | Warm: load | RSS: rebuild / load | CPU (task-clock): rebuild / load |
|---|---|---|---|---|---|---|
| ext4 | 0.136 (0.134-0.330) | 0.129 (0.120-0.133) | 0.112 (0.105-0.123) | 0.106 (0.085-0.109) | 306 / 129 MiB | 546 / 167 ms |
| tmpfs* | 0.075 (0.067-0.077) | 0.064 (0.055-0.081) | 0.076 (0.069-0.079) | 0.060 (0.053-0.061) | 315 / 135 MiB | 650 / 214 ms |

  The database open of 64 partitions (0.05-0.13 s) dominates both: 25k-row
  rebuilds run on every core at once and finish within ~20 ms of it, where
  loads take `max_concurrent_loads` (8 here) slots. The load saves two
  thirds of the CPU and 57% of the memory, not the wall time.
- **The priority bump**: B big tables sealed with three indexes and a
  2,000-row `hot` table; a fresh process opens them (every load queued,
  costliest first) and writes one row into `hot` at once; time from before
  the open to that write's commit, five runs each, interleaved:

| Venue, tables | `max_concurrent_loads` | Bump off | Bump on | All tables ready (either) |
|---|---|---|---|---|
| tmpfs*, 8 × 250k rows | 1 | 0.295 (0.292-0.301) | 0.059 (0.054-0.062) | 0.30 s |
| | 2 | 0.203 (0.193-0.212) | 0.067 (0.066-0.070) | 0.21 s |
| ext4 (warm), 6 × 150k rows | 1 | 0.252 (0.245-0.256) | 0.148 (0.145-0.185) | 0.24-0.25 s |
| | 2 | 0.211 (0.209-0.214) | 0.155 (0.152-0.156) | 0.19-0.21 s |

  Without the bump the write waits for every bigger load; with it, for the
  load running when it arrived and its own (the ext4 open itself is 0.13
  s of either). The total is unchanged.
- **MB2** (B15's open item, RV7): autocommit single-row INSERTs into a
  bigint-PK table `w`, each waiting for its commit's sync, for 60 s, beside
  the 1.5M-row three-index table `t`; with snapshots on, at 30 s a row goes
  into `t` and `t` gets an optional seal (its 65.8 MB snapshot captured,
  written and synced on the same device; 0.98-1.30 s on ext4, 0.86-0.88 s
  on tmpfs, every one published). Three runs each, alternating; device
  flushes from `/proc/diskstats` (nvme1n1, which also holds `/`):

| Venue | Snapshots | Commits | p50 ms | p99 ms (min-max of runs) | p99.9 ms | max ms | Flushes |
|---|---|---|---|---|---|---|---|
| ext4 | off | 11,066-11,439 | 4.92 | 9.31 (8.96-9.98) | 10.08-11.29 | 19-23 | 11,099-11,471 |
| ext4 | on | 10,371-11,437 | 4.91 | 10.38 (10.02-11.11) | 13.19-17.28 | 46-213 | 10,429-11,478 |
| tmpfs* | off | 5.1-5.8 M | 0.010 | 0.018 (0.017-0.018) | 0.024-0.026 | 6-2,003 | 14-19 |
| tmpfs* | on | 5.0-5.7 M | 0.009 | 0.017 (0.016-0.017) | 0.023-0.025 | 497-2,090 | 16-21 |

  On ext4 the p99 with snapshots (10.0-11.1 ms) is within the no-snapshot
  range plus one fdatasync (p50 4.9 ms is one), MB2's pass; the p99.9 and
  the max carry the seal's write and sync on the same consumer disk (load
  average 0.75-2.11 over the runs). `w` is another file set, so no write
  ever waited at a gate: this measures the device, not the gate. On tmpfs
  a commit's sync is free and the seconds-long maxima come with snapshots
  off too (the box, not the seal). The 12M-row form needs .7.

**The gate (§12 phase 2): not met.** A clean reopen of 1.5M rows × 3
indexes loads in 0.262-0.329 s, 20-24% of the re-measured rebuild, on every
venue. Under 0.3 s holds on tmpfs (0.262/0.266) and warm ext4 (0.278), not
cold ext4 (0.329) nor fuseblk (0.303/0.328); under 10% holds nowhere. The
load is bounded by building the in-memory structures, which a rebuild also
builds: installing the primary key's B-tree from its sorted stream alone
(0.09 s) is a quarter of the primary key's whole rebuild (0.37 s), so 10%
is out of reach while the load fills `BTreeMap<KeyBuf, Slots>` and
sharded `HashMap`s entry by entry. Inside `index_store` only the
checksums were worth changing (above). What would close the gap, all in
`core/index` (proposals to the owner, not built):
1. **`LiveIndex::load_sorted` for a hash index fills its 64 shards in
   parallel**, each into an empty, pre-sized map with `insert` rather than
   `entry().or_default()` + `merge_sorted`, without the dealt
   intermediate vectors: the hash install is the critical path (0.135 s of
   0.26 s).
2. **`SortedLoad::with_capacity(n_slots, n_entries)`**: the section header
   carries the entry count; the key and slot vectors now grow by doubling
   (`realloc` and `memmove` are 8% of samples).
3. **`SortedLoad` keys in one arena** instead of a `KeyBuf` per key: a key
   over 24 bytes (every email here) is a heap allocation, 1.5M of them in
   the hash section's 0.085 s decode.
4. **Decode-then-install per index** (index_store, possible once 1-3
   land): the slowest section then overlaps the others' installs; today
   the hash index is slowest in both phases, so it would save nothing.
   With 1-3 the estimate is ~0.15 s (≈12%) at 1.5M × 3; under 10% would
   need the B-tree install itself cheaper (a bulk-built, arena-backed
   tree, or the v2 mapped sections, §16).

**After acda6fd (owner, proposals 1-2 and the in-place pairs).** Same
dataset, tmpfs, warm: ready 0.228-0.246 s (was 0.264-0.281), install
0.085-0.095 s (was 0.139-0.150), RSS ~375 MiB (was ~405). That is about 18%
of the rebuild. Each B-tree now installs in ~0.08 s, near `BTreeMap`'s own
bulk-build floor (`load_sorted` already collects sorted input). The longest
chain is the hash section: a serial decode (0.095 s, 1.5M heap keys) and
then its install. Pipelining decode into install per index (4) would bring
it to ~0.19-0.21 s (~16%). Under 10% would need restart offsets in the
section (`INDEX_SECTION_VER` 2, so the longest section decodes in parallel)
and a different in-memory structure for big sections.

**Decision (user, 2026-10-25): accepted as measured.** The gate's 10% is
not met and is not being pursued. What the phase was for holds: a clean
reopen loads the indexes rather than rebuilding them, 4-5x faster, with
about half the RSS. `index_storage` stays opt-in (Q3) until the power-loss
soak and a real-driver run. Proposal 4 and `INDEX_SECTION_VER` 2 are
recorded here and not scheduled.

**Reopened 2026-11-08 at the owner's request (`feat/index-routes`).** Three
changes, each its own commit:
1. **Decode, then install, per index** (`load_now`): each index goes from
   its read to its install on one thread, so a fast section installs while a
   slow one decodes. An error still fails the whole load once every thread
   stops, and `open_indexes` clears what the others installed.
2. **`INDEX_SECTION_VER` 2** (above): a section's chunks decode on up to
   eight threads, each **straight into its share of the one vector of
   entries** (`SortedLoad::assemble`), checked as `push` checks and joined
   by comparing each chunk's first key with the previous chunk's last. The
   first build decoded each chunk into a vector of its own and joined them;
   the join copied every entry again into pages faulted in on one thread,
   and the open was no faster than serial decoding.
3. **A loaded B-tree is range shards** (`core/index::Ranged`): a load into
   an empty B-tree builds one `BTreeMap` per run the stream came as, in
   parallel and each from its decoded vector in place; reads chain the
   shards in order, writes go to the shard their key falls in, and an index
   never loaded keeps one map. `BTreeMap`'s bulk build was the floor once
   the sections decoded in parallel (~0.1 s for the primary key, ~0.18 s
   while overlapping the hash section's threads).
4. **The hash install hashes and deals on every worker**, each worker
   taking whole runs into buckets of its own, then fills each shard from
   every worker's bucket for it.
5. **`malloc_trim(0)` after a load past one chunk**, on a thread of its
   own once the barrier is down, one at a time: glibc kept what the
   workers freed in their arenas (settled RSS 753-768 MiB without it).

So the stream (`SortedLoad`) keeps its entries as runs; the earlier
attempt that decoded every chunk into one shared vector (unsafe, in place)
is gone with it.

**Measured** (`examples/index_rebuild_bench.rs`, release, the B18 dataset:
1.5M rows, primary key, `(tenant_id, id)`, hash on `email`; each binary
seals its own copy, the copy put back before every open, the order rotated
each round; load average 0.8-1.8; RSS "settled" is 300 ms after ready, the
figure to compare, since the one at ready precedes the open's other work):

| | open to ready, median (range) | of rebuild | settled RSS |
|---|---|---|---|
| tmpfs, warm: before (bd032384) | 0.219 s (0.212-0.243) | 16.6% | 604 MiB |
| tmpfs, warm: after | **0.104 s** (0.096-0.112) | **7.9%** | 604 MiB |
| tmpfs, warm: rebuild | 1.31-1.34 s | | 684 MiB |
| ext4 `/var/tmp`, cold: before | 0.286 s (0.280-0.291) | 18% | 603-663 MiB |
| ext4, cold: after | **0.167 s** (0.164-0.169) | **10.5%** (10.4-12%) | 589-600 MiB |
| ext4, cold: rebuild | 1.59 s (1.40-1.71) | | 684 MiB |

Per index after (warm): the primary key and `(tenant_id, id)` each read,
decode and install in ~0.035 s; the hash section is the critical path,
~0.03 s to read and check its 39 MB, ~0.015 s to decode, ~0.033 s to
install. **The gate's 10% holds warm and is at the line cold**: the cold
remainder is reading the snapshot itself.

## 5. The filter under the same rule (T4)

Today the sidecar is trusted when its dirty byte is clear. Deletes and updates
set it via `mark_disk_dirty` (`filter/mod.rs:675-691`); the background task
checkpoints on a threshold or request. Three paths break that trust:
- **Bug (c):** vacuum clears codes from in-memory outcomes
  (`vacuum.rs:1065-1076`) and a later checkpoint persists them and clears the
  byte with no root-log sync between. Power loss undoing the deleter leaves a
  trusted sidecar pruning a visible row, on any table whose directory has its
  own WAL.
- **Bug (d), the filter half of (a):** after a failed VACUUM FULL, a checkpoint
  writes old-numbered planes as clean (N5).
- **The checkpoint error bug:** the checkpoint writes through `write_data`,
  then clears `disk_dirty` and sets `has_checkpoint` whatever happened
  (`filter/mod.rs:656-667`). Fixed in phase 0 (`try_checkpoint`).

Until v1 replaces it, the runtime checkpoint logs its whole base image as one
WAL record, so a sidecar over the WAL's 256 MiB `MAX_RECORD_PAYLOAD`
(`wal.rs:144`) fails every checkpoint and is rebuilt at each open. That limit
predates phase 0; `.ixs` sections are not written through the WAL.

v1 makes the filter an `.ixs` section under the one rule. It is written only
at a clean point after seal and barrier, which closes (c) and (d)
structurally. For **every** table, whatever `index_storage` says, the runtime
checkpoint loop (`table.rs:1225-1236`) and the dirty byte go, and `_flt.db` is
never trusted or created again (`table.rs:879`, `:1005`):
- **Every** v1 open where `_flt.db` exists deletes it before any write, not
  only the first. A pre-v1 binary run in between recreates it and checkpoints
  it with the byte clear; v1 does not maintain the byte, so a second downgrade
  would trust stale fingerprints (§10). The delete goes **through the
  provider family** (RV20): a KV delete for a KV table, every location of a
  mirrored pool, not a raw unlink of the primary's copy. **If `.ixm` exists,
  the `_flt.db` is evidence** (RV5) that a non-v1 binary opened the table and
  may have overwritten in place: the proof fails, and `.ixs` is unlinked and
  the directory fsynced **before** `_flt.db` is deleted, so a crash between
  them cannot erase the evidence and leave a stale `CLEAN` trusted (failpoint
  `flt_evidence_before_ixs_unlink`). **If the `.ixs` unlink or its directory
  fsync fails** (EIO, EACCES), `_flt.db` is kept and the gate starts
  `Unknown`, whose slow path makes the log durably `DIRTY` or `.ixs` durably
  gone before it deletes `_flt.db` (§2, R9). If the delete fails, the gate
  starts `Unknown`, whose slow path retries it, and a mutation fails rather
  than write beside a surviving `_flt.db`. The word leaves `Unknown` only
  once that delete returns `Ok` (§2, Q12).
- **`_flt.db` stays reserved** (RV6): it stays in `RENAMED_SUFFIXES`, so
  `table_files_conflict` keeps refusing a table `<t>_flt` beside `<t>`. For a
  legacy pair that older builds accepted, where `<t>_flt.db` is another
  table's rows, v1 never deletes it. That table takes no snapshot (logged
  once per open), since the evidence row cannot be read. **The test uses the
  full catalogue name set, not the live map** (P19): `possible_owners` and
  `table_files_conflict_beside` consult `self.tables` (`database/mod.rs:351-356`,
  `:2489-2497`), but at startup `Database::new_named` opens tables one by one
  in catalogue order and inserts each only after it opened
  (`database/mod.rs:1110-1179`), and skips unopenable backends and unreadable
  schemas entirely. So the open receives the catalogue's whole `tables_names`
  set, unopenable entries included, and a `_flt.db` any catalogue name could
  own as its rows is never deleted, on files and through KV providers alike.
- **Excluded tables** (KV-backed, `wal_enabled=false`) take no snapshot and so
  keep no persistent filter: it is backfilled from rows at every open. They
  have no gate, so a failed `_flt.db` delete sets a per-table pending flag:
  the next write retries the provider-family delete, single-flight, and only
  that write fails if it fails again (P33). Plain KV tables do not idle-close,
  so waiting for "a later open" would leave the table unwritable until a
  restart, against V12.
- **`filter.backfill_on_open = off`** leaves the unknown prefix standing, so
  the filter is never ready and §3 refuses the table's snapshot instead of
  persisting the prefix at every clean point (`persist.rs:209`). Phase 1 warns
  when the setting is used.

**The frontier.** `persist::serialize` writes `persistable_valid_upto() =
min(valid_upto, dirty_min)` (`persist.rs:207`, `column.rs:466-468`).
`dirty_min` is lowered by any vacuum clear, frozen DELETE or in-place UPDATE
(`column.rs:750-753`, `filter/mod.rs:885-889`) and reset only by
`mark_checkpointed()` inside the runtime checkpoint (`filter/mod.rs:629`),
which v1 removes. Reused as it is, every snapshot would record the frontier at
the first such slot. Every clean reopen would then backfill from there
(`resume_slot`, `table.rs:1196-1197`), breaking phase 1's "no backfill after a
clean reopen" gate and §9's reopen cost. So the FILTER section is written by
**`serialize_sealed`**, which records `valid_upto` and `unknown_below` as they
stand: under the seal, memory equals data. A successful publish calls
`mark_checkpointed()`. `dirty_min` and `touched_min` can go with the runtime
checkpoint, which is 99's call.

**Cost** (accepted, decision 12): after a crash, a written partition's filter
backfills from zero, where today an insert-only table resumes. Queries stay
correct, unpruned until done. Writes pay too (RV18): until the unique B-tree
is ready, every PK, UNIQUE or ON CONFLICT probe walks the whole pointer file,
for roughly a full index build where today it is roughly the tail's backfill.
Every open that backfills logs the rows and seconds taken and exports
`rdb_filter_backfill_rows_total` and `rdb_filter_backfill_seconds_total`. If
huge insert-only tables make this painful, "trusted tail resume" becomes a v2
requirement (R14) with its own durability argument. KV-backed and
`wal_enabled=false` tables backfill at every open (§14).

**As built (B14).** The filter is under T4: an open that proves its
snapshot loads the FILTER section and does not rebuild; any other open
rebuilds exactly as before; `_flt.db` is retired.
- **The proof** (`index_store::open_proof::prove`, run in `Table::assemble`
  for plain tables and partitions alike, writing nothing). In order, each
  failure a `Reject` logged at info (debug for a table that never had a
  snapshot) and counted by name (`open_proof::rejected_total`): the file set
  has a directory; no `_flt.db` evidence and no legacy pair; the word is
  `Clean`; the slot epoch is the recovered `rdb.ixe` record's; `.ixm` reads
  as this incarnation's log; its last good record is `CLEAN` with no byte
  after it (B9's `proven_clean`); the `CLEAN`'s identity equals the one the
  open builds from the files and the binary, field by field (incarnation,
  slot epoch, slot count, pointer and row file lengths from the providers
  as the seal sampled them, the whole version tuple with
  `FILTER_DERIVE_VERSION` and `persist::FORMAT_VER`, the shape hash, and the
  configuration hash of the filter a rebuild would start from); `.ixs`
  reads and its length is the `CLEAN`'s; its header crc32c, every section's
  crc32c and the footer xxh64 verify (`snapshot::decode`); its footer is the
  `CLEAN`'s and its header identity the `CLEAN`'s; it has a FILTER section
  exactly when the table has a filter. `rdb_index_snapshot_loaded_total` is
  `open_proof::loaded_total`.
- **The load.** `TableFilters::load_sealed` reads the section against the
  rebuild's template (`for_table` on the live schema and `SET FILTER`
  settings): the same columns in order by write order and type, each
  restored with the template's per-column configuration
  (`persist::deserialize_columns`), so a loaded filter differs from a
  rebuilt one only in what it has indexed; a section that replays delta
  records is refused. A load restores `cleared_below` (below) into the
  table's atomic before the `VacuumService` is spawned, so vacuum's first
  tick sees it (P23's "vacuum waits for the load" holds by construction: the
  load is synchronous in the open). The word is vouched only when the
  loaded filter covers every slot and the word is still `Clean`; a rejected
  open clears vouched (a reload's live word may have carried it), so its
  next clean point rewrites the snapshot (§3 rule 2). The word's **state**
  stays the log's either way (N21): a rejected `CLEAN` is still `Clean`, and
  the first write makes `DIRTY` durable.
- **`cleared_below` persisted**: `persist::FORMAT_VER` 6 records it in the
  superblock (offset 48). v4 and v5 read as 0, which is what every open
  assumed before, so `OLDEST_READABLE_VER` stays 4 and `FILTER_DERIVE_VERSION`
  stays 1 (`DERIVE_VERSIONS` gains the row `(1, 6, 4, …)`).
- **`_flt.db` retired.** No provider opens it: a table holds four files
  (rows, pointers, schema, sequence; a partition two), the runtime
  checkpoint loop, the delete/update dirty byte and the checkpoint requests
  are gone from `table.rs`, compaction no longer checkpoints the filter, and
  `begin_renumbering_on_disk` is replaced by the in-memory
  `begin_renumbering`. `Table::checkpoint_filters` is now a mandatory seal
  (kept for callers that predate B14). At every open,
  `FileGate::retire_flt` deletes `<stem>_flt.db` and its `.tmp`: beside an
  existing `.ixm` it is evidence, so `.ixs` is unlinked and the directory
  fsynced first (failpoint `flt_evidence_before_ixs_unlink` after that
  sync); the directory log's records for the file are voided before the
  delete (every open replays the log, which would write it back); a failure
  of either step keeps the file and starts the word `Unknown`
  (`WriteGate::start_unknown`, only on an unused word). The `Unknown` slow
  path deletes a lingering `_flt.db` after the log rewrite or `.ixs` unlink
  returned, and the word leaves `Unknown` only once that delete returned
  `Ok` (R9, Q12; failpoint `unknown_flt_delete_order`). The B11 census
  exemption (`Scope::exempt`) and B12's `Ungated::FilterCheckpoint` are
  removed: the census is strict for every file of the set. B12's deviation
  (a) is gone: an open that loads, or rebuilds, writes nothing.
- **Size reporting** (`relation_size`, introspect's `filters`, the
  partition totals) counts `.ixs` + `.ixm` (`Table::index_store_bytes`).
- **S3 snapshots leave the index-store files out** (§10;
  `backup::excluded_file`): now that an open trusts a proven pair, a fuzzy
  walk must not pair a copied `CLEAN` with rows changed after it. `rdb.ixe`
  is kept. A restore rebuilds.
- **The reaper and DROP**: `partition::files::parse_name` reads
  `__pt_<uid>_<pid>.(ixs|ixm)(.tmp)?` as the partition's data files, so the
  startup reaper sweeps an unmaterialized partition's and a dead uid's pair
  and `remove_all` (a partitioned DROP) removes them; `DATA_SUFFIXES` drops
  `_flt.db` (a materialized partition must have only rows and pointers), and
  a materialization deletes leftover `_flt.db`, `.ixs`, `.ixm` and their
  `.tmp`s with the data files. A plain DROP already swept the pair (B11).
- **`mark_checkpointed`** is called by the seal under its transient ticket
  (`SealTarget::before_seal`, `TableFilters::mark_checkpointed` with the
  ticket's proof), not after publish: after `CLEAN` no ticket may be held,
  and the bookkeeping it resets (`dirty_min`, `touched_min`) was read only
  by the retired runtime checkpoint. Their removal is the owner's call.
- **B11's deviation 3 is gone for filter-only tables**: after a clean
  reopen the first vacuum pass finds every reclaimed slot's codes already
  empty and takes no ticket. A table with secondary indexes still rebuilds
  them at open (B17), dead versions included, so its first pass forgets
  them under a ticket.

Deviations, as built:
- **Legacy pairs are judged from the directory, not the catalogue** (P19):
  `<t>_flt.db` is kept, and `<t>` takes no snapshot, when `<t>_flt_schema.db`
  or `<t>_flt_pointers.db` exists beside it or its bytes are not a filter
  image (`RDBFLT01`). That covers unopenable catalogue entries as long as
  their files exist, without threading the catalogue into the open.
- **Excluded tables** (memory, key/value, mirrored) delete `_flt.db` through
  their provider family only when it holds a filter image; an empty file is
  left (no binary trusts one). The provider's delete reports no error, so
  P33's pending-delete flag is not built.
- **Not built**: vacuum's R11 clear-candidate rule (`xmax == NO_TX`) and
  P23's "no bound advance while the filter is unready" (both pruning
  quality only, never rows); the
  downgrade-upgrade-downgrade cycle on KV and mirrored tables (V8); the
  failpoints `ixm_read_eio_at_open` (already B11's) and
  `backfill_batch_after_compaction` / `mid_vacuum_full_phase2` (phase 0's).
- **The whole `.ixs` is read into memory** at the load (one FILTER section,
  ~34 MB at 1.5M rows); B17's streaming load replaces it (closed in B17:
  the proof streams the file and keeps only the FILTER section).

Tests (`index_store::open_proof::tests`, each mutation-verified): the
false-negative guard `a_loaded_filter_answers_every_query_a_rebuilt_one_does`
(writes, deletes, single-row updates to fresh values, vacuum, two `VACUUM
FULL`s, seal, reopen; 162 predicates against a model and against a rebuild
of the same files, row for row; the loaded filter prunes exactly as the one
sealed; then a stale pair put back under compacted, regrown files must
rebuild: with the identity comparison skipped, rows go missing);
`every_identity_field_that_differs_forces_a_rebuild`;
`every_mismatch_in_the_files_forces_a_rebuild` (trailing bytes, a `DIRTY`
after the `CLEAN`, a foreign log, no or a longer snapshot, a header,
section or footer byte, another valid snapshot of the same length, `_flt.db`
evidence); `an_unreadable_epoch_log_refuses_the_snapshot`;
`an_open_that_loads_writes_nothing_and_its_first_vacuum_takes_no_ticket`
(with `cleared_below` restored); `no_crash_image_loads_a_snapshot_that_does_not_match_its_files`
(cuts around every seal step and around a post-load UPDATE, compaction and
regrowth; every image answers as its rebuilt twin; mutation: the doc's
"load when the log ends `DIRTY`" with the identity row skipped);
the `_flt.db` cases (no log, evidence and its unlink-then-delete order, a
failed unlink, a failed delete and the `Unknown` retry and its order, the
legacy-pair rule); `drop_and_the_reaper_remove_the_pair`. Elsewhere:
`backup::tests::index_store_files_are_left_out_of_snapshots`,
`compact_failure_tests::a_checkpoint_after_a_failed_compaction_persists_nothing`,
`integration_tests::{a_leftover_sidecar_is_never_read, no_mutation_or_timer_writes_a_sidecar}`,
`gated_io::tests::the_filter_has_no_file_of_its_own`, the reaper test with
planted pairs. The `_flt.db`-format tests of the `rasterizeddb_filter_tests`
crate write the library checkpoint to a `<t>.sidecar` file of their own.

**Measured** (B15's indicative RV7; filter only, a table with four
filtered columns and no index, 1M rows: rows 56 MB, pointers 37 MB,
snapshot 3.2 MB; release build, three alternating rounds, open to
filter-ready): on tmpfs, snapshot 0.004 s median (0.086 s the first, cold
round) against rebuild 0.618 s; on `/mnt/Volume4` (fuseblk on NVMe),
snapshot 0.060 s median against rebuild 0.673 s (the first snapshot round,
1.82 s, is the database open's own recovery after a 94 s load, not the
filter). tmpfs hides disk cost; neither venue is the consumer ext4 disk the
gate names.

**Measured again in B15** (the same tool, `b14_measure_open_time`, release
build at e72a399 plus B15, three alternating rounds, open to filter-ready,
medians with min-max; load average 1.2-1.7 on a 16-thread desktop with
other sessions' work):

| Rows | Rows file / snapshot | tmpfs: snapshot / rebuild | `/mnt/Volume4` (fuseblk, NVMe): snapshot / rebuild |
|---|---|---|---|
| 250k | 14 MB / 0.8 MB | 0.003 s (0.002-0.312) / 0.166 s (0.160-0.171) | 0.056 s (0.054-7.406) / 0.212 s (0.206-0.252) |
| 1M (B14) | 56 MB / 3.2 MB | 0.004 s / 0.618 s | 0.060 s / 0.673 s |
| 2M | 112 MB / 6.4 MB | 0.005 s (0.004-0.145) / 1.263 s (1.238-1.287) | 0.084 s (0.078-3.246) / 1.359 s (1.303-1.653) |

The rebuild grows with the rows (0.63 µs a row on tmpfs) and the load
does not (it reads one FILTER section, 3.2 bytes a row). Each venue's
worst round is the first, the database open's own recovery right after the
bulk load, not the filter. tmpfs hides disk cost (memory
`tmpfs-hides-disk-cost`), and fuseblk is not the consumer ext4 disk of
§12. **Phase 1's gate still needs a real ext4 run on the deployment box
(192.168.1.7), to which no access has been granted**, and the writer-p99
half of RV7 (§3 Cost) and RV18 are still to be measured there.

**Observed, not changed**: after `VACUUM FULL` a long-lived filter prunes
far worse than a fresh rebuild of the same rows (993 against 4 candidate
slots for one equality on a distinct column, 6,110 slots). The snapshot
records the live filter faithfully, so a clean reopen keeps that state (as
a loaded `_flt.db` did before); only a rebuild resets it. Correctness is
unaffected (it is a superset). Worth the owner's look: compaction's in-place rebuild
(`backfill_filters_from(0)` over the demoted filter) is the suspect.

## 6. Renumbering and other invalidations

`compact()` (`table.rs:1581`) renumbers in place, committing phase 2 in
batches (owner's invariant 6). Before its first effect:
1. take a ticket, so `DIRTY` is durable (replacing `mark_disk_dirty`), before
   `compaction_gate.write()` (§2 lock order: readers never queue behind a
   seal through compact's exclusive hold, RV16);
2. under the exclusive gate, append `epoch + 1` to `rdb.ixe` as its own WAL
   transaction and sync the directory log, so any replay containing an effect
   contains the bump, and bump the in-memory epoch that deferred vacuum
   batches, free-space publishes and `BuildToken` batches re-check (§2, R2,
   Q9, Q10); clear `quarantined` along with `extents`;
3. **demote**: `set_ready(false)`, `filters_ready = false`, bump the table's
   in-memory slot generation.

Then today's rebuild and backfill run under the gate, through `BuildToken`s on
the demoted structures. **Success means compaction, rebuild and backfill all
returned `Ok`.** Today `compact()` sets `filters_ready` even when
`backfill_filters_from` failed (`table.rs:1846-1849`). `backfill_into` returns
early on an iterator error and skips rows whose fetch fails (`continue`),
after which `clear_unindexed_prefix` trusts their stale old-numbered codes
(`table.rs:4762-4841`). So, from phase 0:
- the compaction backfill first sets an unindexed prefix `[0, n)`;
- a backfill that skipped a row or failed returns `Err` and leaves the prefix
  in place;
- the demotion clears, and generation-checked readiness is set, only after a
  backfill that returned `Ok`.

A failed backfill leaves the partition demoted, so §3 refuses the snapshot and
the next open rebuilds.

Step 3 is **today-bug (a)**: `compact()` returns `Err` from a later batch
(ENOSPC on a nearly full disk) and the index and filter keep serving old slot
numbers. Three parts close it:
- **Refusal at the source** (N17): the demotion flag moves inside
  `TableFilters`, whose `evaluate` and zone-map reads answer nothing while it
  is set, covering `filter_mask` (`table.rs:3163`),
  `find_row_with_value` (`:2650`), the composite-UNIQUE `find_row_with_tuple`
  (`:2306`) and `monotonic_scan_ceiling` (`:3045`). An unready `TableIndexes`
  already answers `None`.
- **Generation-checked readiness** (N5): an async build or backfill
  (`table.rs:1150-1158`, `:1222`) captures the generation at start and sets
  ready only if it is unchanged. That alone does not stop its writes, so each
  of its batches also re-checks the slot epoch under `compaction_gate.read()`
  (§2 Deferred work, Q9).
- **No snapshot while demoted** (§3 step 3): `DIRTY` stands, the next open
  rebuilds, and the scheduler queues a rebuild under the new numbering.

The rest, each taking the ticket first:
- **TRUNCATE does not exist in the engine** (Q11): no parser or executor arm,
  only a DDL-in-block warning prefix (`pgwire.rs:4570`). v1 specifies no
  TRUNCATE path. When it is added, it is an AE reload (§7), and what protects
  deferred work against it is retirement's `VacuumService` join and the new
  instance's fresh structures, not the epoch.
- **ALTER rewrite** (`rewrite_table_with_columns`, `rql/executor.rs:2129`;
  `retype_column`, `:3079`): one reload whose step-3 work is the whole rewrite,
  under one AE (§7, P3), each version keeping its visibility (R5). `DIRTY` on
  the old table before its drop; the new table has a new incarnation and a new
  gate word; declarations are carried by column name, path indexes included
  (owner's invariant 7), as today.
- **CREATE/DROP INDEX, path-index DDL, other ALTER arms**: reload (§7).
- **RENAME and MOVE TABLE**: `DIRTY` on the source before copying; `.ixs` and
  `.ixm` are not copied, so the target rebuilds and a rolled-back copy leaves
  the source `DIRTY`. They take AE like a reload (§7), so only the caller's
  family can still hold a ticket, and the word moves with the file set to the
  target's slot (§2): its state is `Dirty`, which a target with no `.ixm`
  derives anyway, and its count keeps the caller's ticket counted by the
  target's seals until the outcome is final (N26).
- **DROP TABLE** deletes `.ixs`, `.ixm`, `.ixs.tmp`, `.ixm.tmp`. **Reshape** targets,
  **restores**, **reseeds** and **relocations** have no snapshot and rebuild.

There is no remap in v1 (it needs the order proof and debt handling of N19).

## 7. Reload: DDL takes ACCESS EXCLUSIVE (owner's items 10, 14)

`reload_table` (`database/mod.rs:3153`) removes the map entry and opens a
second `Table` over the same files with no wait. A statement still holding the
old instance, such as a long INSERT … SELECT, writes into indexes nobody reads:
a wrong answer today that restart heals (finding 4), and that v1's snapshot
would persist. So every DDL that reloads, rewrites, renames, moves or drops a
table follows PostgreSQL's lock rules through **one owner-keyed table-lock
manager**: it waits for every transaction holding the table, a transaction
that already holds it goes ahead of a waiting DDL, and a real cycle ends in
40P01 (P1, P17). The previous revision's slot queue with its run-ahead and
own-family exemptions hung every extended-protocol client (re-check R1):
Describe resolves tables with no transaction (`handle_describe`,
`pgwire.rs:2485`; `param_infer::infer`), so it queued behind a drain that
waited on its own block's ticket, and `set_waiting` drops `FROZEN_TX` waiters
(`row_locks.rs:607-611`). The exemptions go. Anchors new in this revision are
from `feat/secondary-indexes` at `7fc0dd0`, where `reload_table` is
`database/mod.rs:2493`.

**Modes.** One lock per table name, in the table space `RowLocks` already keeps
for `LOCK TABLE` (`TableLockMode`, `row_locks.rs:55`; `table_blockers`, `:584`),
widened to five modes (X since 1.2.10). A PostgreSQL mode with no exact match maps to a
stricter one, never a weaker one.

| Mode | Taken by | Conflicts with |
|---|---|---|
| AS (ACCESS SHARE) | SELECT; the FK parent check | AE |
| RX (ROW EXCLUSIVE) | INSERT, UPDATE, DELETE, COPY FROM, `SELECT … FOR UPDATE`, replication apply, plain VACUUM (B4; finding L6) | S, X, AE |
| S (SHARE) | `LOCK TABLE … SHARE`; an FK parent for ADD/DROP FOREIGN KEY and `CREATE TABLE … REFERENCES` (B4; finding L11) | RX, X, AE |
| X (EXCLUSIVE) | `LOCK TABLE` in EXCLUSIVE, SHARE ROW EXCLUSIVE or SHARE UPDATE EXCLUSIVE; `SETTLE TABLE`, `UNSETTLE TABLE` and a drain, on the table rows leave | RX, S, X, AE |
| AE (ACCESS EXCLUSIVE) | every reloading DDL: CREATE/DROP INDEX, path-index DDL, every ALTER arm (and the FK children whose sidecars it rewrites), DROP, RENAME (both names), MOVE, CREATE TABLE (its name), VACUUM FULL (B4: was RX here), a JSON shadow type widening (below; a shadow ADD COLUMN takes none); `LOCK TABLE … ACCESS EXCLUSIVE` | all |

CREATE INDEX under S, as PostgreSQL runs it, is v2.

**Owner.** A lock is held by the family root (`owner_of`, `row_locks.rs:241`)
and requested through a **`LockOwner` newtype that cannot be built from
`FROZEN_TX`** (Q1). It is minted only at BEGIN, in `execute_recorded_inner`
and for named internal owners, and `table_for` takes nothing else, so
`FROZEN_TX` can never hold or request a table lock. If it could, it would be
one owner shared by every session: rule (b) below would let any `FROZEN_TX`
request jump a waiting AE because another session's `FROZEN_TX` holds the
table, and nothing ever calls `release_all(FROZEN_TX)`. A debug assertion in
`set_waiting` still checks that a `FROZEN_TX` waiter holds nothing, since its
edge would be dropped.

Blocks get a `TxId` at BEGIN, autocommit statements one per attempt
(`execute_with_sync`). New: an autocommit statement, DDL included, gets its
owner O before its first lock, in `execute_recorded_inner`
(`pgwire.rs:4468`). **O is a real top-level id begun in `TransactionManager`**
(`begin_autocommit`; Q5). Every table-lock conflict check filters holders
through `live`, meaning an outcome of `InProgress` (`executor.rs:4644-4649`,
`:4836-4841`; `table_conflict` and `blockers_of`, `row_locks.rs:480-530`). An
id that was never begun, or one the bounded status log has forgotten, may not
read as live, and then every lock the statement holds is invisible: a CREATE
INDEX is granted AE beside a running INSERT … SELECT, which is finding 4
again. So O reads `InProgress` for the statement's whole life, and the status
log never forgets an in-progress id. *(B8b: O is the first attempt's id, so
it reads `InProgress` for that attempt's life; past it the scope registers O
as live and the lock manager asks that first. See "As built (B8b)".)* Each retry attempt's `TxId` maps to O
through `RowLocks::owner_alias`, which `owner_of` consults, so the lock and
its graph node survive retries, and `deadlock_victim` ages the statement by
O. A guard ends O (`release_all`, then its outcome) on every exit path,
cancellation and panic included. When a reload runs on its spawned task
(step 2), the task takes O over and ends it after the swap.

**Every sub-execution of a statement runs under the statement's owner**
(Q1): CTE bodies, derived-table bodies, `catalog_views::materialize` and its
builders, `drop_temps`, `run_returning_rows` and `run_statement`,
`json_default_reference`, `run_ddl` and `substitute_in_subqueries`. Today an
autocommit statement without `WITH` runs derived bodies, catalog relations
and `drop_temps` under `FROZEN_TX` (`pgwire.rs:4540`, `:4612-4729`;
`cte.rs:444-449`). One with `WITH` runs its CTE bodies under a separate
`begin_autocommit()` id, and `run_returning_rows` under `FROZEN_TX` calls
`execute()` with a fresh owner (`executor.rs:546-550`). Under two owners, one
task deadlocks with itself and no edge shows it. For example,
`SELECT * FROM t1 JOIN (SELECT * FROM t2) d ON …` takes AS on {t1, t2} as O,
and a CREATE INDEX ON t2 queues for AE. The derived body's `table_for(t2)`
under another owner holds nothing on t2, so rule (b) does not apply, and it
queues behind the AE. O waiting on its own body is an await inside one task,
not a lock edge, so no cycle is ever found. So the statement's `WITH`
transaction **is** O: one `begin_autocommit`, not two.

**As built (B2).** Owners are threaded; nothing new takes a table lock yet
(only `LOCK TABLE`, in its old two-mode space, until B3b routes lookups
through `table_for`).
- *Where O is minted.* The owner rides in a task-local scope
  (`core/mvcc/owner.rs`), not in parameters, so every sub-execution finds it
  however its call reached it. The wire opens the scope in
  `pgwire.rs:execute_recorded`, around `execute_recorded_inner`: the open
  block's root (`owner::under`), or for an autocommit statement a lazy O
  (`owner::statement`), begun the first time something asks
  (`owner::ensure`: the engine's attempt loop now, every `table_for` from
  B3b). `execute_with_sync` opens a scope only when none is in place, which
  is how the native protocol, login lookups, the importer's DDL and any other
  `execute()` caller get one (finding L3), and `execute_in_txn` falls back to
  its transaction's root. A nested entry point joins the scope it finds
  only when that scope belongs to the same database (the same
  `TransactionManager`): a sub-execution against another database (CREATE
  DATABASE's role catalogue, an import into a target) gets an owner of its
  own there, released when it ends. Joined across, its locks were taken in
  the other database's manager under an id of the first's transactions and
  released only in the first, so they were never released. `SET`, `SHOW`, `BEGIN` and other statements answered above the
  engine begin no O.
- *O is an owner-only id.* `TransactionManager::begin_owner` begins O in
  `running` (so it reads `InProgress`, holds `oldest_active`, and the status
  log can neither settle nor forget it: `settle_now` and `try_forget` assert
  the settled horizon stays at or below the oldest running id) and marks it
  owner-only: it never snapshots, reads or writes, so the in-place gate looks
  past it (counting it would close the gate for every autocommit statement).
  `end_owner` commits it with no durable record. A `WITH` statement's
  transaction is adopted as O (`owner::adopt_transaction`), a regular
  transaction the statement ends itself. *(Superseded by B8b: O is the
  statement's first attempt; `begin_owner` remains for standalone owners
  that never write. See "As built (B8b)" below.)*
- *Release by space (finding L4).* `RowLocks` resolves two identities: row
  and referenced-key locks belong to the **transaction** (`txn_of`, the
  top-level id) and go when it ends (`release_rows`, from
  `Database::commit_transaction` and `abort_transaction`, which no longer
  release table locks); table locks and the wait-for node belong to the
  **owner** (`owner_of`, which consults `owner_alias`) and go with
  `release_owner`. Each autocommit attempt is aliased to O for its life, so
  attempt 1's `FOR UPDATE` and referenced-key locks never carry into attempt
  2, while O's table locks and graph node survive every attempt's abort. For
  a block the two identities are one id.
- *Release points.* An autocommit scope releases O, then ends it, when its
  future is dropped: after `execute_with_sync`'s commit, flush and sync, and
  on error, cancellation, a departed client, a panic or a dropped future
  alike. A block's owner is an `OwnerRelease` in the session's block,
  released by COMMIT, ROLLBACK, a failed block's COMMIT, the idle timeout and
  disconnect after their last durability step and before the reply, and by
  its drop on any other path. Replication apply runs under its
  transaction's root (`OwnerKind::Replication`), now ends a failed apply
  through `abort_transaction` (finding L2, part 1) and releases after the
  outcome is durable; import batches run under theirs
  (`OwnerKind::Importer`), released at the batch's commit or abort.
- *Deviation to settle in B3b* (settled: see "As built (B3b)", release
  before the reply). On the wire an autocommit statement's reply
  is sent inside `execute_single_statement_inner`, before `drop_temps`, so
  O is released after the reply. Harmless in B2, where an autocommit
  statement holds no table lock (`LOCK TABLE` is refused outside a block);
  from B3b its AS/RX locks would outlive the reply by the temp drops, so a
  waiting AE is granted a little later than the client's next statement
  could start. B3b either releases before the reply or accepts that.
- *Representation and cost (Q4).* O is a `TxId` per autocommit statement,
  as decided, behind `owner::StatementOwner` and `LockOwner`; swapping it
  for a tagged registry touches `owner.rs` and `begin_owner`. Measured by
  `owner_tests.rs:owner_cost` (release, in-memory database, load average
  ~18, 20,000 point SELECTs through `execute_with_sync`): ids per autocommit
  statement went from 1 to **2.00**, so the status bitmap grows twice as fast
  between settles (two bits per id; settled blocks compress as before). O's
  own work (begin, alias one attempt, release, end) costs **~210 ns**, about
  **0.3%** of a ~68 µs point SELECT there; one plain autocommit id costs
  ~130 ns. B3b's perf gate on ext4 decides Q4. *(B8b took Q4's
  alternative: one id per statement. See "As built (B8b)".)*


**Lifetime.** A family's locks are released with its tickets, once its outcome
is final and its post-commit work is done (§2 Ticket lifetime); an autocommit
statement's at its end. AS is held to the end of a block, which matters at
REPEATABLE READ: a rewrite reinserts only rows visible now
(`visibility_now_for`), dropping versions an older snapshot still reads. A
block's `CREATE TABLE` or `ALTER TABLE` rolls back with it
(`database::block_ddl`, 2026-11-09) and keeps its AE to the block's end, as
PostgreSQL's does. Other DDL is not transactional here, so an AE it takes in a
block is released when the statement ends, and the family keeps what it held
before (as built in B5, downgraded to ROW EXCLUSIVE where the family wrote the
table: finding L5).

**Granting.** PostgreSQL's rule (`ProcSleep` and `ProcLockWakeup`), keyed by
owner. A request is granted when it conflicts with no mode another owner
holds and no request of another owner that conflicts with it waits ahead of
its place in the queue:
- (a) every conflicting waiter counts, weak ones included (PostgreSQL's
  `waitMask`);
- (b) the requester's place is just ahead of the first waiter that a mode it
  already holds conflicts with (that waiter waits for it, so queueing behind
  it would deadlock), and otherwise the end of the queue. Waiters past that
  place never hold it back; waiters before it do when they conflict.

Both clauses are about starvation. Under a rule (a) that counted only S and
AE waiters, S requests (which do not conflict with S) kept passing a waiting
RX, so a stream of CREATE INDEX-style S holders starved writers. Under a rule
(b) that let a holder of *any* mode go ahead, a holder passed waiters it does
not block: AS holders asking for RX passed a waiting S, and the S waited for
as long as that traffic lasted. One owner per statement (above) is what keeps
(b) sound: a task that waits under a second owner for a lock its first
owner's statement needs is on a cycle that no graph sees. In R1's case,
`BEGIN; INSERT INTO t` (RX), a waiting autocommit `CREATE INDEX ON t(x)` (AE),
and the first session's next Execute and COMMIT go through by (b), since RX
conflicts with AE; the AE is granted after COMMIT. An owner's own locks never
conflict: upgrading RX to AE waits only for other owners, which replaces the
drain's own-family exclusion (RV1, P2). A queued request's wait-for edges are
the conflicting holders plus the conflicting waiters ahead of its place.

**Acquisition.** A statement requests its whole known table set at once and
holds none of it while waiting. A table found late (a CTE body, an FK parent, a
JSON shadow read, a subquery) is taken try-or-restart: a reader that cannot
have it at once releases everything and starts again with the larger set,
which is safe because it has written nothing. So **autocommit readers never get
40P01**. Restarts are counted (`rdb_lock_restarts_total`); after
`max_lock_restarts` (default 8) the reader stops restarting and waits holding
its set, with graph edges, so steady DDL churn cannot livelock it. A writer
that finds a table late keeps its locks and waits with edges, as its row-lock
waits do.

**The wait** is one loop, today's `LOCK TABLE` loop (`executor.rs:4646-4690`),
woken by a per-table `Notify` instead of the 5 ms poll:
- it polls `cancel::tripped()`, so `statement_timeout`, `pg_cancel_backend`, a
  departed client and shutdown end it with 57014 or 57P01;
- after `DEADLOCK_TIMEOUT` (1 s, `row_locks.rs:228`) it calls `set_waiting` and
  `deadlock_check` (`executor.rs:1257`) on every poll, with `table_blockers`
  extended to the mode matrix and to waiters ahead of it;
- past the session's `lock_timeout` it fails with **55P03**, replacing the
  fixed `LOCK_WAIT_TIMEOUT` (10 s, `executor.rs:4900`) for table locks. pgwire
  stops reporting `lock_timeout` as a hard-coded `"0"` (`pgwire.rs:6836`), and
  the default stays PostgreSQL's `0`, no bound (decision 12). A server default,
  `ddl_lock_timeout_default`, is opt-in and unset: a bounded default would fail
  long migrations under load.

No statement gets 40001 or 42P01 from a DDL. A statement can get 40P01 on a
real cycle (never an autocommit reader), or 55P03, 57014 or 57P01 on its own
bound or cancellation.

**Victims.** A cycle fails, in order of preference: a DDL that has not begun
retirement (step 2), and so has written nothing (with two such, the younger);
otherwise any other S, X or AE requester, `LOCK TABLE` included (Q6); otherwise
its youngest member that is not an autocommit reader. A reader past
`max_lock_restarts` waits holding its set with edges, so it can sit on a
cycle. But AS and RX conflict only with S and AE, so every cycle through a
reader contains an S or AE requester, and **an autocommit reader is never the
victim**. Together with all-or-nothing acquisition this extends "never fail
readers" to block readers and to ORM traffic, which does not retry 40P01
reliably.

**An error ends the block** (R3). On any error in a block with no open
savepoint, 40P01 and 55P03 included, `fail_statement` (`pgwire.rs:3870`) runs
`abort_transaction` and `flush_outcomes` at once, releasing table locks,
tickets, row locks and wait edges (`release_all`, `row_locks.rs:507`). The
block stays failed: later statements get 25P02, ROLLBACK is a no-op, COMMIT
reports ROLLBACK, and the COMMIT and ROLLBACK paths tolerate an id that is
already aborted. This is PostgreSQL's TBLOCK_ABORT; before it, a victim kept
its ticket until its client sent ROLLBACK, and the survivor waited for that.
Under an open savepoint only the sub-id is aborted and the family keeps every
lock, which is stricter than PostgreSQL (it releases the subtransaction's
own); per-savepoint release is v2. So under pgjdbc's autosave a victim's block
stalls a DDL until the block ends: a wait, not a cycle.

**Describe and catalog reads take no lock: a deliberate deviation.** PostgreSQL
takes AS at Parse and Describe and holds it to the end of the transaction; R1
does not hang there only because of rule (b). Here
`Database::schema_view(name) -> Arc<SchemaView>` reads the slot's current
instance and exposes the schema plus **a read-only stats accessor** (Q3):
provider lengths, the ids counter (`last_row_id`) and the `owns()` file
lengths, which is what `relation_size` and `tuple_counts` read today
(`catalog_views.rs:1195-1289`, through `table.data()`). It offers no scan, no
mutator and no `Table`. It takes no lock, and during a rewrite it returns the
old instance's figures (the retired instance's last figures once it is
retired), never an error. Without it the catalog builders would need
`table_for(name, owner, AS)` on every user table, since `pg_class` builds a
row per table (`catalog_views.rs:731-760`). Then every JDBC `getTables`,
psql `\d` or ORM introspection would queue behind a pending AE on any table,
and inside a block would hold AS on every table until the block ended.
Describe (`describe_for_wire`, `describe_query`, `describe_resolved`),
`param_infer::infer` (synchronous: it never could await a lock),
`learn_prepared`, `catalog_views.rs` and `introspect.rs` use it. Everything
that executes goes through `Database::table_for(name, owner, mode) ->
TableHandle`, which acquires or confirms the lock, then loads the slot; this
includes `substitute_in_subqueries`, the DML lock check (`executor.rs:4834`,
which fails at once today and now waits) and every `reload_table` caller, and
`reload_table` asserts AE. `Database::tables` becomes private, so a raw lookup
on an execution path does not compile ("a guard is an allowlist"): every lookup
executes with an owner or reads metadata with no lock, so R1's class cannot
come back. The slot is never empty during a rewrite, so a lockless reader sees
the old or the new instance, never 42P01 except after DROP. The deviation is
safe only because Describe reads nothing but metadata and Execute reconciles
the shape:
- **The client's shape changes only at Describe.** Each prepared statement and
  portal records the shape the client was last told by Describe, and Execute
  never updates it. When the columns the statement produced differ (compared
  exactly: the engine builds the result before sending, `pgwire.rs:2855`), the
  session's shape-change reply (next bullet) is sent. In `rowdescription`
  mode, a RowDescription goes ahead of the DataRows **on every Execute** until
  the client describes again. Today's backstop (`pgwire.rs:2758-2801`) records the
  new shape after the first notice (`:2778-2786`), so later Executes send none.
  sqlx refreshes only that execution's metadata from an unrequested
  RowDescription, not its statement cache (the driver gate confirms this), so
  its next Execute decodes against the stale shape: a silent wrong answer in
  today's code, fixed in phase 0. `schema_generation` stays only as the skip
  path: unchanged since Describe means no comparison.
- **The reply is a per-session mode** (Q2), `rdb.shape_change`, set by a
  startup option or GUC (`options=-c rdb.shape_change=…`). In
  `rowdescription` mode the server sends the unrequested
  RowDescription above. sqlx needs it, and it is what today's code sends. In
  `error` mode it sends PostgreSQL's 0A000 `cached plan must not change result
  type`, which pgjdbc, npgsql and psycopg answer by re-preparing. sqlx never
  re-prepares on 0A000, so every later use of the statement failed
  (`pgwire.rs:2786-2797`). Owner's item 14 ("0A000 only if the shape truly
  changed") therefore holds in `error` mode. A driver that keeps a named
  statement past its Describe (pgjdbc past `prepareThreshold`, npgsql
  auto-prepare, tokio-postgres and deadpool) never re-describes. So in
  `rowdescription` mode it gets the RowDescription on every later Execute,
  and pgjdbc's `processResults` and tokio-postgres's `RowStream` may treat it
  as a protocol error and drop the connection (read from memory of their
  source, not run), where 0A000 would have healed it once. The driver gate
  (below) records which mode each driver needs. Where the startup packet
  names the driver (pgjdbc's default `application_name`), that sets the
  session's default; otherwise the default stays `rowdescription`, because
  sqlx sets no `application_name` by default (from memory, not checked) and is
  the one driver shown to need it. *(Decided otherwise, Q1, B8b: the default
  is `auto`, by behaviour, not by `application_name`: 0A000 first, then the
  RowDescription if the same statement is executed again without a new
  Parse. See "As built (B8b)".)* Bind's
  result formats apply as the protocol says for the new columns: none means
  text, a single format applies to all, otherwise positionally, and a column
  past the formats given goes as text (as built; B8's pgjdbc replay sends
  three formats for four columns); the RowDescription states the formats
  used.
- **`shape_epoch`**, separate from `schema_generation`, is drawn from **one
  database-wide monotonic counter** (Q7) and stored per table, so a DROP and
  CREATE, or a RENAME and then CREATE, of the same name can never repeat an
  epoch an old instance used. A per-instance epoch starting at 0 would let a
  plan learned on the old `t` (keyed by name, `pgwire.rs:4228-4300`) pass
  against a recreated `t` with another NUMERIC scale and render wrong values
  as success. It is carried on `PreparedRun` and re-checked after `table_for` grants the lock
  (today `execute_watched` loads the generation before any lock,
  `pgwire.rs:4196-4206`). A mismatch falls back to the text path in the same
  Execute and sets `info.prepared` back to `Unknown`. Index-only DDL leaves it
  unchanged, so CREATE INDEX discards no `Ready` plan and sends no
  RowDescription. It also covers a cached plan's NUMERIC scales, which must
  match the instance the rows come from.
- **Generation order.** The end-of-change `schema_generation` bump (the
  `SchemaChanged` drop) happens after the `ArcSwap` store, so a describe-cache
  entry made from the old instance during a DDL is filed under a generation
  that never answers after the swap.

**As built (B3a).** Slots, `schema_view` and the private map; nothing takes
a new lock yet (B3b).
- *Slots* (`core/database/slots.rs`). Each name owns a `Slot`: the instance
  behind an `ArcSwapAny` (through a local `RefCnt` wrapper over the engine's
  `rclite::Arc<Table>`), plus a live/dropped state. `Slot::swap` is B4's
  primitive; until then a reload removes the slot and installs a new one,
  exactly as the map entry was removed and reinserted. A partitioned table's
  shell has the slot under the logical name, its `PartitionedTable` sits in
  `partitioned_tables` beside it, and a partitioned table whose schema could
  not be read has no shell and no slot.
- *Private maps.* `Database::table_slots` and `partitioned_tables` are private
  and named only in `slots.rs` (and by the struct and its constructor), pinned
  by `slots_source_tests` and a `compile_fail` doctest. Every lookup by name
  goes through `Database::resolve`, the one place identifier case folding
  drops in (also pinned).
- *`schema_view(name) -> Option<SchemaView>`* (not `Arc<SchemaView>`: the view
  holds one `Arc` of the instance, so it costs no allocation). It answers
  exactly when `tables.get` did, so a shell-less partitioned table is `None`
  and its error stays `relation()`'s. `schema()`, `is_partitioned()` and
  `stats().totals()`: file lengths, the id counter and the pointer-record
  count of the view's own instance (a partitioned table's summed over its
  partitions), never the shell's data. Describe (`describe_query`, the
  simple-query RowDescription, `join_output_columns`, `returning_scales`),
  `learn_prepared`, `param_infer`, the CTE type lookup, `catalog_views`
  (`columns`, `relation_size`, `tuple_counts`) and `introspect` (`columns`,
  `schema_map`) read it. `relation()` keeps its type, built from the slot;
  its callers in `catalog_views` and `introspect` (indexes, vacuum figures)
  are B3b's to place.
- *Escape hatches.* `table_unlocked` and `each_table_unlocked` hand executing
  code an instance with no lock. `slots_source_tests::ESCAPES` lists every
  caller by file and function (DROP's internals, the FK-sidecar and index
  walks, the rebalance plan, and 31 executor functions); B3b drains it to the
  two definitions. Metadata walks use `each_schema`; existence checks
  `has_table`. Tests, benches and tools outside the engine use
  `table_for_tests`, which no engine code may call.
- *Tests.* `slots_tests` (a swap is atomic for readers and returns the
  instance it replaced; a view keeps one instance's schema and figures across
  a swap; a held view never blocks an INSERT, a reload or an ALTER; a
  partitioned table's view and slot cover its logical name) and
  `pgwire/schema_view_tests` (V10 case 6's stand-in: `pg_class` and
  `pg_stat_user_tables` answer at once while another block holds ACCESS
  EXCLUSIVE with a write pending).

**As built (B3b).** `table_for` takes table locks for real.
- *The API* (`core/database/table_for.rs`). `Database::table_for(name,
  owner, mode)` acquires (or confirms: a held mode is granted again from the
  fast path) the lock for the statement's owner, then loads the slot;
  `relation_for` is the same for a partitioned name, locked by its logical
  name, never a partition's; `tables_for(set, owner)` takes a set at once,
  deduplicated with the strongest mode per name and in name order. The
  owner is `owner::ensure()`; no scope at all (start-up, recovery, tests
  below the statement layer) takes no lock. Statement-private temporaries
  (`__cte_…`, `__cat_…`) and JSON shadow tables (`__json_…`, covered by
  their parent; B5 adds their internal lock) are exempt (finding L12).
- *Modes.* SELECT and every read of another table (an FK parent's check, a
  join's relations, a subquery's table): AS. INSERT, UPDATE, DELETE, `SELECT
  … FOR UPDATE/SHARE`, the importer's rows, ON CONFLICT's update, FK
  actions that write a child: RX. ALTER (every arm), CREATE/DROP INDEX
  (path and partial unique included), DROP TABLE: AE, before the schema is
  read (B4 adds the reload under it). `LOCK TABLE` takes
  `PgLockMode::table_mode` of the mode it names (never weaker), with
  `NOWAIT` asking once (55P03 `could not obtain lock`). VACUUM takes RX per
  table, and a bare VACUUM gives each table's back as it moves on, so it
  never holds every table at once (finding L6's concern; B4 gives each
  table an owner of its own).
- *The whole known set at once* (`core/rql/lock_set.rs`). Before any part of
  a statement runs, the relations its text names at every depth (FROM, JOIN
  and USING lists; INSERT INTO, UPDATE, DELETE FROM targets, a
  data-modifying CTE's included; ALTER/DROP/CREATE INDEX targets) plus the
  FK parents of every table it writes are taken through `tables_for`: at
  `execute_with_sync`'s and `execute_in_txn`'s entry, and in
  `execute_single_statement` before CTE and derived bodies run. A
  single-target write (`INSERT … VALUES`, `UPDATE t … WHERE`, `DELETE FROM
  t …` naming nothing else; `lock_set::is_single_target_write`) skips the
  scan: its set is its target, which its arm takes, and its FK parents are
  taken where their check reads them (the late find §7 lists). The scan is
  over tokens (literals, quoted names and comments skipped; `FROM` inside a
  function call and `IS DISTINCT FROM` ignored). A name that is no table is
  skipped. A table the text cannot show (an FK child a cascade reaches, an
  index's table, a rewrite's) is taken where it is reached; `apply_on_delete`
  and `apply_on_update` take their children as one set too.
- *Late finds wait with edges* (deviation). The plan's try-or-restart for
  readers (`max_lock_restarts`) is not built: a table found late is waited
  for while holding the set, with graph edges, readers and writers alike.
  The victim rule still never picks an autocommit reader (every cycle
  through one contains an S or AE requester, which it picks first), so the
  cost is a DDL that is failed where a restart would have let it through.
- *The wait.* One loop (`TableLocks::wait_for`): woken by the grant,
  polling `cancel::tripped()` (57014), bounded by the session's
  `lock_timeout` (`StatementCancel::with_lock_timeout`; 55P03, mapped by
  pgwire before 57014), and from `deadlock_timeout` on checking one graph
  with the row and referenced-key waits: `RowLocks` owns the `TableLocks`,
  a table waiter's edges are its queue's and any other owner's are
  `RowLocks::waits`, and both sides pick the victim by `choose_victim` over
  the same cycle (a cycle of row waits alone still fails its youngest), so
  exactly one wait fails. A dropped wait leaves the queue. `LOCK_WAIT_TIMEOUT`
  no longer bounds table locks (row waits keep it). The DML lock check's
  table half (`table_conflict`, which failed at once) is gone: the writer's
  RX waits behind S and AE in the manager.
- *Safety net.* Every engine path releases its owner explicitly; a holder
  whose transaction **aborted** without releasing is released by the first
  request it blocks (`TableLocks::set_liveness`). A committed one never is:
  its locks outlive its commit until its release, after durability (L4).
- *`lock_timeout`* is a real GUC: `SET`, `RESET`, `SHOW` (`300ms`, or `0`),
  and `-c lock_timeout=…` in the startup packet. `0`, the default, waits as
  long as it takes. `ddl_lock_timeout_default` is not built.
- *Release before the reply* (B2's deviation, settled). An autocommit
  statement's reply ends (`CommandComplete`, `ErrorResponse`,
  `EmptyQueryResponse`, `PortalSuspended`, and anything after them) are held
  in a per-statement `ReplyHold` from the first such message and written
  once O's scope has ended: after the commit, the outcome flush and sync and
  the temporaries' drops, and after the release. An `ErrorResponse` is
  flushed at once as before, and a result's rows still stream; only its end
  waits. A client that reads its reply and acts at once (another
  connection's `LOCK TABLE … NOWAIT`) never meets the statement's lock.
- *Escapes drained.* The executor, the rebalance plan and the DROP INDEX
  name lookups moved to `table_for`/`relation_for` or, for schema-only
  readers under the statement's set, `schema_view`
  (`slots_source_tests::FORMER_ESCAPES`; the executor never calls
  `relation`). Three callers stay, each with its reason: DROP's internals
  (`drop_table_to_depth`, under the AE `execute_drop_table` takes) and the
  two FK-sidecar walks over other tables (`other_foreign_keys`,
  `retarget_parent`), whose lock set is B4's (L11).
- *Cost, and Q4* (`examples/table_lock_bench.rs`; instructions per
  statement by differencing two run lengths under `perf stat -e
  instructions:u`, release build, tmpfs, three interleaved runs, load
  average 0.8-1.6, medians against `18a0141`): prepared point SELECT
  76,758 → 77,537 (+1.0%), prepared point UPDATE 203,676 → 208,058
  (+2.2%), prepared bigint-PK INSERT 135,963 → 141,008 (+3.7%), CTE
  1,058,979 → 1,072,532 (+1.3%), derived table 1,062,563 → 1,076,616
  (+1.3%), `pg_class` 2,269,447 → 2,278,305 (+0.4%). The manager itself is
  small: a statement's AS, one confirmation and the owner's release cost
  77 ns on the fast path (`table_locks_tests::fast_path_cost`), the set scan
  100-170 ns (`lock_set::cost`); the rest is the extra lookups at each
  `table_for` site. Two costs were found and removed on the way: a reply
  hold wrapped around the statement copied its whole future once more per
  statement (it now rides on the statement's cancel signal), and SipHash on
  the owner-keyed maps (now one multiply). Q4 is decided for the `TxId`:
  O's own cost is unchanged from B2's ~210 ns, and nothing in the gate
  points at it. tmpfs hides fsync and read cost; instructions do not depend
  on the filesystem, and the ext4 run is left to B8's gate.
- *Seams left to B4.* RENAME locks the old name and then the new one, not
  both in name order; DDL's FK parents and children, and `reload_table`'s
  AE assertion; DROP's waiters see 42P01 only because the slot is gone
  (B4 marks it dropped under AE); VACUUM's per-table owners.

**As built (B4).** The reload under ACCESS EXCLUSIVE; DROP, RENAME, MOVE
and VACUUM under it.
- *The reload* (`core/database/reload.rs`: `Database::reload_with(name,
  work)`; `reload_table` is it with no work). **Step 1:** the caller holds
  AE on the table and on the rest of its complete lock set, all taken
  before anything is written; `reload_with` asserts it
  (`Database::exclusive_held`, a debug assertion: true outside every owner
  scope and for exempt relations), and `lock_table` asserts that no request
  queues inside steps 2-4 (a task-local is set around them).
  `forget_pause` is taken after the lock, then the entry bump of
  `schema_generation`. **Step 2:** `Table::retire` clears
  `maintenance_alive`, then takes the instance's `maintenance_tick` mutex,
  which the `VacuumService` holds for each sweep (after its permit) and
  `vacuum_now` for a manual VACUUM; so it returns with no vacuum writing
  through the old providers (RV14). `neutralize_aborted` checks the flag
  between batches and while readers drain (`NeutralizeParts::alive`), so
  the join waits for one batch, not one sweep. The reclamation sweep
  (`run_once`) does the same (`ReclaimContext::alive`, a B4 follow-up): it
  checks the flag after each pointer chunk and through its drain wait, and
  a retired one returns `deferred` having cleared, forgotten and published
  nothing, so a DDL landing mid-sweep on a big table holds ACCESS
  EXCLUSIVE for one chunk, not the rest of the sweep, as PostgreSQL's
  autovacuum cancels itself when it blocks a lock request. Reads through a retired
  instance go on. **Step 3:** `work` (the DDL's sidecar write) runs here,
  then the new instance is opened from disk (`open_instance`). A failing
  `work` still opens a fresh instance and swaps it in, never the retired
  one; a reopen that fails removes the slot (absent, not stale), as before.
  **Step 4:** `Slot::swap` (the slot stays, and stays live), then the end
  bump of `schema_generation`, so a reader that sees the final generation
  sees the new instance. AE is released by the owner when the statement
  ends, after durability.
- *Work inside the reload.* The sidecar write is `work` for CREATE INDEX,
  path-index CREATE and DROP, DROP INDEX, a partial unique index's DROP,
  ALTER … DROP CONSTRAINT (FK, UNIQUE, CHECK and the inline UNIQUE flag; a
  name that matches nothing in the open schema reloads nothing), ADD
  FOREIGN KEY, ADD UNIQUE/PRIMARY KEY, ADD CHECK and ALTER COLUMN SET/DROP
  DEFAULT. The other ALTER arms (ADD COLUMN on an empty table, DROP and
  RENAME COLUMN, SET NOT NULL, a NUMERIC scale change, RENAME TO's sequence
  defaults) still write before calling `reload_table`, but under the
  statement's complete lock set, so a lock failure (55P03, 40P01, 57014)
  still writes nothing; moving them into `work` comes with B5's rewrites
  (done: see "As built (B5)").
- *The complete lock set* (finding L11). `lock_statement_set` adds
  `ddl_lock_extras` to an ALTER's or DROP's text set and takes it through
  `Database::lock_names`: every name, registered or not, in one name order.
  `executor::alter_lock_set` gives, beyond the table's own AE: for RENAME
  TO, the new name and every FK child (AE; each is reloaded); for ADD, DROP
  and RENAME COLUMN, the FK children whose keys reference that column (AE),
  never the rest; for ADD FOREIGN KEY and the DROP CONSTRAINT of one, the
  parent (S). The arm reads the set again under its AE (no child can appear
  then: adding one takes S on the parent) and takes anything new, with
  graph edges, before its first write. CREATE TABLE takes AE on its own name
  and S on each FK parent (`lock_create_target`). **Deviation:** S, not the
  never-weaker mapping of PostgreSQL's SHARE ROW EXCLUSIVE (AE). S conflicts
  with what L11 is about, a parent DELETE's RX and a parent DDL's AE, and
  unlike AE it does not make the FK DDL wait for the parent's readers, as
  PostgreSQL's does not; it lets two FK DDLs on one parent run together,
  which is harmless since neither writes the parent.
- *Escapes drained.* `table_unlocked` and `each_table_unlocked` are gone.
  DROP's internals and the FK-sidecar walks (`other_foreign_keys`,
  `retarget_parent`) reach their tables through `Database::table_held`,
  which asserts the statement's AE and never waits;
  `slots_source_tests::HELD` pins its callers with their reasons, and
  `ESCAPES` is empty.
- *DROP* asserts AE, retires the instance once it is out of the map (not a
  statement's own temporary, finding L12) and, on a failure after that,
  opens a fresh instance instead of putting the retired one back. A
  statement queued behind a DROP finds its slot dropped and resolves the
  name again: 42P01 by design, because a CREATE of the name takes AE on it
  too and so queues behind that statement. **Deviation:** the map entry
  goes during the DROP, not after AE is released; a statement arriving
  after that gets the same 42P01 without queueing.
- *RENAME* takes both names in name order at the statement's entry, so
  crossed RENAMEs serialise and a CREATE of the target waits for the RENAME
  (or the RENAME for it); `rename_table` asserts both. The old instance is
  retired and stays in the old name's slot until the commit point (a
  statement queued on the name waits there); before it a failure reopens
  fresh; after it the old slot is removed and the new one installed.
- *MOVE.* `STORAGE MOVE TABLE` and each `STORAGE REBALANCE` step take AE
  (`storage/relocate.rs`, after the partitioned refusal);
  `move_table_to_backend` asserts it, retires the instance, keeps it in the
  slot through the copy and swaps the moved instance in, so a statement
  queued on the name never finds it missing. A failure before the flip
  reopens fresh from the source. Retiring fixed a quiet miss: the old code
  took the slot out to stop the instance's maintenance but kept the `Arc`
  in a local, so the maintenance ran on through the copy (RENAME had the
  same). REBALANCE gives each moved table's AE back once its move is done
  (`relocate::MoveRelease`, a B4 follow-up; a block that held AE on the
  table before keeps it): each move is complete and durable on its own,
  the plan is fixed up front, and no step touches another step's table, so
  no later step needs an earlier table held.
- *VACUUM* (finding L6, `executor::vacuum_mode`): plain VACUUM takes RX,
  which runs beside DML and conflicts with DDL; VACUUM FULL takes AE, as in
  PostgreSQL (the modes table said RX). A bare VACUUM in autocommit takes
  each table under an owner of its own (`VacuumOwner`: `begin_owner`, then
  `release_owner` and `end_owner` when the table is done); in a block,
  under the block's owner, given back per table unless the block held it.
- *Temporaries* (finding L12) stay exempt from locks, and their DROP skips
  retirement.
- *Not built here.* Steps 2-4 run on the caller's task, not a spawned one:
  statement cancellation is cooperative (`core/cancel.rs`; a statement
  future is not dropped to stop it) and is polled only by lock waits and
  scans, which steps 2-4 do not make; a spawned task would also lose the
  statement's owner scope. The gate, ticket and seal parts of step 2 are
  B11's. Partitioned ALTER and CREATE INDEX are refused before their set
  is taken. `CREATE TABLE … AS SELECT` is still not executed; `lock_set`
  now reads its source (AS) all the same.
- *Tests* (each mutation-verified): `reload_tests` (a held old instance
  reads on, a new reader sees the new schema; no reader sees the final
  generation with the old instance, by step probes and a racing reader;
  the AE assertion; no wait inside the steps; a failing work leaves a
  fresh instance; a temporary's DROP takes no lock and no retirement),
  `pgwire::ddl_lock_tests` (CREATE INDEX waits for a block's AS; DROP
  waits for readers and its waiters get 42P01 with a CREATE queued after
  them; crossed RENAMEs serialise with no 40P01; RENAME and CREATE of its
  target serialise; L11 both ways; plain VACUUM beside a writer, VACUUM
  FULL behind it; a bare VACUUM gives each table back), and
  `lock_set::create_table_as_locks_its_source`.

**As built (B5).** ALTER rewrites as one reload keeping each version's
visibility (R5); the multi-write arms inside the reload; a block's DDL
giving its ACCESS EXCLUSIVE back (finding L5); JSON shadow DDL keys first
under an internal lock (finding L9, R4, Q4).
- *The rewrite is one reload* (`core/database/rewrite.rs`:
  `Database::rewrite_table(name, read, prepare, fill)`, over
  `reload_with_instance`, which is `reload_with` whose work may hand back
  the new instance; `executor::rewrite_rows`). Under the AE the statement
  holds, after retirement: `read` gets the retired instance and reads the
  rows; the table's files are copied aside to `__rwb_<name>` (a reserved
  prefix) and an **intent** naming the table and its backup is written
  beside the catalogue (a temporary file, synced, renamed, the directory
  synced); the old files are released (relocation barriers first); the new
  files are created with every carried declaration (constraints, defaults,
  JSON registrations, NUMERIC modifiers, generation expressions, checks,
  index and path-index declarations by column name, and the PRIMARY KEY
  header, which the old rewrite dropped); `prepare` writes the index
  declarations against the new numbering; the new instance is opened,
  `fill` writes every version into it (`Table::insert_version`), the whole
  is made durable (`sync_durable`), then the intent goes, then the backup,
  then the swap. Waiters stay queued on the name throughout and a lockless
  reader sees the old instance until the swap, so nobody gets 42P01. The
  rewriters are ADD COLUMN on a table with rows, DROP NOT NULL (a new
  companion) and a JSON shadow's widening (`retype_column`); a real type
  change, a DROP COLUMN rewrite and `ALTER … USING` are refused or never
  rewrite in this engine (USING's silent-drop guard still holds, tested).
- *Each version keeps its visibility* (R5), more strictly than the plan's
  "committed rows frozen": every version some snapshot can still see is
  written back with **its own** `xmin` and `xmax`. A version whose creator
  aborted, or that is dead for every snapshot that exists or can
  (`VersionHorizon::is_reclaimable`), is left behind, and an aborted
  deleter's stamp is cleared. So a committed row stays committed whoever
  wrote it; the caller's family's uncommitted versions stay its own (a
  savepoint's sub-id included), gone if it rolls back; a committed row it
  deleted or updated keeps that `xmax` and comes back on a rollback; and a
  snapshot older than the ALTER, held by a block that never touched the
  table (so the ALTER did not wait for it), reads exactly the rows it read
  before, in the new shape. (PostgreSQL's rewrite shows such a snapshot an
  empty table.) Under AE no other family has uncommitted versions; if one
  did, they would keep their stamps too. The new files carry no aborted
  id, so no forgotten-id hazard is introduced (`forget_pause` is held from
  the lock to the swap, as in B4).
- *Crash and failure atomicity.* A failure after the backup puts it back
  and swaps a fresh instance of it in; a crash leaves the intent, and the
  next open puts the backup back before any table opens
  (`recover_interrupted_rewrites`, also removing an intent's temporary
  left by a cut before its rename). So a rewrite leaves the old table or
  the new one, never a mix; the statement reports success only after the
  intent is gone. Cost: one copy of the table's files beside the rewrite's
  own pass. A failed barrier on a mirror's log now fails the rewrite and
  keeps the old table (it used to go on).
- *The multi-write arms inside the reload* (`reload_atomic`,
  `reload_atomic_with`): the same backup and intent, for the `_schema*`
  files only, around each arm's writes as the reload's work:
  - **ADD COLUMN on an empty table**: the dead names retired, the DEFAULT,
    NUMERIC modifier and generation expression, the field and its
    companion, the JSON registration (a JSON DEFAULT's document is stored
    first, in its shadow; `retire_for_new_column`, one log transaction of
    its own, still runs before);
  - **DROP COLUMN**: the partial unique indexes reading the column, then
    `column_declarations::drop_column`;
  - **RENAME COLUMN**: `column_declarations::rename_column`;
  - **SET NOT NULL**: the companion tombstoned;
  - **the NUMERIC modifier change** (`numeric_modifier_change` decides,
    the work appends; a restatement that changes nothing reloads nothing);
  - **RENAME TO's sequence defaults**: every default that follows, all or
    none, the counters renamed only after (the rename itself is its own
    crash-safe step before, and `retarget_parent` of the children after).
  DROP and RENAME COLUMN hold the FK children whose keys reference the
  column aside under the same intent (`fk_children_on`), since their
  sidecars change in the same log transaction: a crash or failure puts all
  of them back together. Every arm now ends the statement itself; nothing
  writes and then reloads. **Found on the way**: `ALTER COLUMN … SET NOT
  NULL` was parsed as DROP DEFAULT (it dropped the default and enforced
  nothing, reporting success), and `SET DATA TYPE` the same; both fixed
  in `lexer_alter` (e0a8cb4).
- *Block DDL* (finding L5, `executor::BlockDdl`, wrapped by pgwire around
  each block statement whose head is ALTER, CREATE or DROP): at the
  statement's end, on every way out, each table it newly holds AE on is
  **downgraded to ROW EXCLUSIVE** when the block holds ROW EXCLUSIVE there
  (it wrote the table, or the rewrite carried its versions and confirmed
  the lock: its uncommitted versions are in the file set, so another
  owner's DDL keeps waiting for the block while readers go on; this is the
  "family holds or took a ticket" rule of L5, tickets being B11's), and
  **released** otherwise, back to what the block held before (an ACCESS
  SHARE stays). An AE held before the statement (LOCK TABLE) is untouched.
  A rollback after a block's DDL restores the rows (the stamps above);
  the shape stays, DDL not being transactional (V10 case 12).
- *JSON shadow DDL* (`core/rql/shadow_lock.rs`). A shadow's DDL (ADD
  COLUMN, widening, its CREATE) takes the shadow's latch exclusively for
  the one statement, re-resolving the column under it; a shadow row write
  takes it shared for the one INSERT. Neither waits for anything else
  while holding it nor holds it past its statement, so it adds no edge a
  cycle could use. Before the latch, DDL waits while another owner holds a
  **granted** AE on the parent, never a pending one (L9). **Keys first**:
  a statement's documents are walked once doing only DDL, then again
  writing rows. **Deviation**: the shadow ADD COLUMN is not metadata-only:
  that needs each row to record the columns it was written with, read by
  every reader (fetch, the predicate path, the filter's fingerprints),
  which v1 does not have. It is a rewrite under the latch, carrying other
  writers' uncommitted rows by their stamps; a new key still costs a pass
  over the shadow. Widenings take no AE on the shadow, so there is no
  40P01 to make `CONFLICT_RETRYABLE`. V10 case 11's "zero 40P01" and "the
  SELECT does not wait" hold; "metadata-only" does not.
- *Not built here.* Steps 2-4 still run on the caller's task (B4).
  `compute_generated_column` after an ADD COLUMN … GENERATED rewrite
  still fills the column by an UPDATE after the reload. The rename in
  RENAME TO, `retarget_parent` and `retire_for_new_column` are their own
  crash-safe steps outside the backup. An older snapshot reads old rows in
  the new shape (shapes are not versioned).
- *Tests* (each mutation-verified): `pgwire::ddl_rewrite_tests` (R5 under
  a block's ALTER with an old REPEATABLE READ snapshot, a reader between
  swap and rollback, and the rollback: versions written frozen, under the
  caller's id, without `xmax`, or only those visible now each fail; a
  block INSERT committed while the ALTER waits survives; L5's four cases:
  `end` doing nothing or releasing instead of downgrading each fail),
  `database::rewrite_tests` (each moved arm failed after its writes
  leaves the schema, through a reopen; a rewrite failed mid-fill keeps the
  old table; SET NOT NULL; USING; the PRIMARY KEY), `power_loss`
  `rewrite_crash_tests` (cuts at seven rewrite points and inside its
  syncs under every seed kind: old or new, never a mix; recovery skipping
  intents fails it), `shadow_lock::tests` and `executor::shadow_latch_tests`
  (granted AE waited for, pending not; a row written during a parked
  shadow rewrite waits and is kept), `tests/shredded_shadow_ddl.rs` (two
  blocks adding keys: no deadlock, SELECT does not wait; a writer behind a
  pending parent ALTER; keys first; concurrent writers lose no document).

**As built (B6).** Errors end blocks (R3); conflict retries are waits in
the graph (finding L1); a reader is an owner that has written nothing
(finding L8); replication retries a record that lost a lock (finding L2,
part 2).
- *An error ends the block* (R3, `pgwire.rs:fail_statement`,
  `SessionTransaction::abort_now`). With no savepoint open, every error
  reported in a block aborts its transaction before the error is sent: the
  outcome made durable if it wrote, its row and key locks released with the
  abort, its owner's table locks and wait edges released
  (`OwnerRelease::release_held`, which stays armed so the block's end
  releases anything taken after). The block stays failed: 25P02 for every
  later statement, SAVEPOINT, RELEASE and SET TRANSACTION included (one
  hanging off an aborted transaction would let `ROLLBACK TO` revive writes
  nobody sees, and `SET TRANSACTION` would pin a snapshot for a retired id);
  COMMIT reports ROLLBACK; ROLLBACK, the idle timeout and disconnect find
  nothing left to abort (`abort_unless_aborted`). Under an open savepoint
  the error only fails the block, as before, and `ROLLBACK TO` revives it.
- *Conflict retries wait on the blocker* (finding L1, option 1;
  `core/rql/conflict_wait.rs`). `check_write_conflict` (the version's
  `xmax`) and the two in-flight UNIQUE paths (`find_row_with_value`,
  `find_row_with_tuple`: the key's creator) name the transaction they met
  through a task-local side channel (`note_blocker`), never in the message.
  Each retry site runs its attempt under `capture`, which reads it back and
  passes it on to an enclosing capture: the autocommit loop
  (`execute_autocommit`), the block loop (`execute_in_txn_inner`) and the
  multi-row insert's tuple loop (`insert_values_tuples`). `Pacing::pause`
  then waits for that transaction to end (`TransactionManager::watch_ends`,
  a `Notify` signalled on commit, abort and savepoint rollback only while a
  wait is watching), polling cancellation (57014), the session's
  `lock_timeout` (55P03) and, from `deadlock_timeout` on, the graph: the
  waiter's owner (O, or the block's root) gets an edge to the blocker's
  owner, and `RowLocks::conflict_deadlock_victim` checks for a cycle. When
  the cycle's victim waits for a table lock (V10 case 9's CREATE INDEX), the
  conflict side fails that wait itself through the table side's check from
  the victim, since the conflict wait is bounded and the victim's own poll
  may come too late. An autocommit attempt is aborted before it waits, so it
  holds nothing anyone waits for but O's table locks. A blocker of the
  waiter's own family (a savepoint's key in flight) is never waited on.
  **Deviation: the budget stays.** PostgreSQL waits as long as the blocker
  lives; here a statement's waits are bounded together by
  `CONFLICT_WAIT_BUDGET` (1.5 s, the blind back-off's old total) from its
  first conflict, then 40001 as before, so `READ COMMITTED` still replays
  transparently within it and `REPEATABLE READ` still reports 40001 (its
  replay conflicts again with the committed version and runs at once,
  counted against `MAX_CONFLICT_RETRIES`). Unbounded, a block that
  conflicts with a block its own client waits on would hang
  (`write_conflicts::a_conflict_inside_an_explicit_block_is_reported`). A
  crossed pair of block writers now gets one 40P01 at `deadlock_timeout`
  where both spun to 40001.
- *Found on the way: two victims from one cycle.* The row side read a table
  waiter's edges and, under a second lock, its mode; when the waiter's own
  check failed it in between, the row side weighed it as a row waiter and
  failed itself too (seen once in `deadlock_detection::a_cycle_through_a_
  key_share_lock_and_a_table_lock_is_detected`: two 40P01). The cycle walk
  now weighs each table waiter with the mode and role its edges were read
  with (`TableLocks::wait_edges`, one lock).
- *The reader* (finding L8, `table_for::refine_role`). An autocommit
  statement's ACCESS SHARE request is an `AutocommitReader`, never a victim,
  only while its owner has written nothing: its own family (a `WITH`
  statement's adopted transaction) and every attempt aliased to it
  (`RowLocks::owner_wrote`). Asked only of a request that queued, which
  then has its role set (`TableLocks::set_role`), so the granted path pays
  nothing. A ROW EXCLUSIVE request stays `Other`, as before. Reader restarts
  (`max_lock_restarts`) are still not built (B3b), so L8's restart half has
  nothing to guard.
- *Replication retries the record* (finding L2, part 2;
  `replication/server.rs:apply_record`, `lost_a_lock`). A statement that
  fails with 40P01, 55P03, 57014 or 57P01 (classified by the wire's own
  `sqlstate_for`) aborts the apply's transaction, releases its owner, backs
  off (10 ms doubling, capped at 500 ms) and runs the whole record again in
  a fresh transaction, up to `APPLY_LOCK_RETRIES` (8), under every conflict
  policy: never skipped under Skip or LastWriterWins. Past the retries the
  record is refused as `Failed`, not advanced past, so the sender delivers
  it again (`apply_retries` counts the retries in the stats).
- *Tests* (each mutation-verified): `rql::conflict_wait::tests` (the
  autocommit, block and batch sites each wait on a live blocker and wake at
  its end, by per-site counters, and the block's wait shows its edge in the
  graph; a passed-in `None` blocker at each site fails its test; the
  own-family filter; L8's role both ways, `refine_role` ignoring the writes
  fails it), `pgwire::block_error_tests` (R3: the block reads aborted and
  its lock is free before ROLLBACK, 25P02 after, COMMIT says ROLLBACK, under
  a savepoint only failed; V10 case 9 with the DDL sent 600 ms into the
  writer's wait: one 40P01 to the DDL, the writer's UPDATE lands; no edge,
  no active table-victim fail and R3 off each fail it), and
  `replication::server::tests` (an apply behind a local `LOCK TABLE` under
  `lock_timeout` retries and lands under Skip; one that keeps losing is
  `Failed` and not advanced; `lost_a_lock` answering false fails both).

**As built (B7).** Execute's shape repair completed: the comparison after
the build (finding L7), RETURNING included (finding L13), `shape_epoch` from
one database-wide counter (Q7), and the per-session `rdb.shape_change`
(Q2).
- *The flow* (`pgwire.rs`). `handle_describe` reads the database shape epoch
  (`Database::shape_epoch`), then describes, and records `ToldShape { epoch,
  kind, fields }`: read before describing, so a change landing during the
  describe leaves the told epoch behind and the next Execute compares.
  `handle_execute` no longer decides anything before the run: it puts a
  `ShapeCheck` (the told shape, the statement text and portal values, the
  mode, whether a block is open) in a task-local around the statement and
  runs it with `omit_description` always set. `send_engine_response`, once
  the result is built and before a byte of it is sent, and while the
  statement still holds every table lock it took, calls `reconcile_shape`:
  it reads the epoch **now**; unchanged since Describe means no table
  changed what it returns, so rows go alone (the skip path, read after the
  lock: a DDL moves the epoch after its swap and before releasing ACCESS
  EXCLUSIVE). Otherwise the told columns are compared exactly (names and
  types) with `built`, the columns the rows were built and are encoded
  under (`result_columns`: the payload's own description, which the
  comparison and the RowDescription share). Equal: rows alone, and the told
  epoch moves forward so later Executes skip. Unequal: the shape the
  statement would be described with now is computed the way the client was
  told (`description_now`, under the same locks); if it still equals the
  told shape the difference lies between the describe and payload paths
  themselves (as it would without any DDL), and the rows go alone as they
  always did. A real change answers by the mode: a fresh RowDescription of
  `built` ahead of the rows, on every Execute until the client describes
  again (the told columns never change at Execute), or 0A000.
- *The text path's own description* (finding L7). The payload's field list
  and scales (`result_description`, extracted from
  `execute_single_statement_inner`) are read from schemas with no lock,
  before the statement waits for its own. The epoch is read before them and
  again after the build; a move recomputes them from the instance the rows
  came from, so the rows, the description they go out under and what
  `reconcile_shape` compares agree. The simple protocol gets this too: a
  `Q` parked behind an ALTER used to describe the old shape over the new
  rows.
- *RETURNING* (finding L13) needs nothing of its own: INSERT, UPDATE and
  DELETE … RETURNING send their rows through the same `send_engine_response`
  arm, with the payload description computed from the target's schema.
- *`shape_epoch`* (Q7; `core/database/slots.rs`). One `AtomicU64` per
  database. Each `Slot` keeps the value it drew. `install_table` (CREATE,
  RENAME's new name, a partitioned table's shell) draws a fresh value and
  moves the counter again once the slot is in place; `swap_instance` (a
  reload, MOVE, a failed change's reopen) draws one only when the new
  instance's result shape differs (`same_result_shape`: field names, types,
  sizes, offsets, write orders, dropped flags and scales, JSON columns and
  type modifiers; constraints, defaults, checks and indexes excluded) and
  moves the counter after the store. Engine-private relations (statement
  temporaries, shadow tables) move nothing. So CREATE INDEX moves nothing
  (pinned), a DROP and CREATE of a name can never repeat an epoch an old
  instance used, and a statement over several tables, a join included,
  compares one number. A partitioned table's epoch is its shell's slot,
  under the logical name; ALTER on one stays refused.
- *The learned parse* (`PreparedLearned::shape_epoch`, `PreparedRows::
  shape_epoch`). Learned from the epoch the plain branch read under its lock
  (`prepared::note_plain`), and equal on both verifying executions.
  `execute_prepared_rows` re-checks the slot's epoch right after
  `relation_for` grants: a mismatch reads nothing and answers
  `prepared::STALE_PLAN`, on which `execute_prepared` runs the statement's
  text in the same Execute, under the same owner, and `execute_watched`
  resets the statement to `Unknown` (and does not count the run in
  `PREPARED_RUNS`). The existing reset on a moved `schema_generation`
  before the run stays.
- *`rdb.shape_change`* (Q2). `rowdescription` (the default until B8b,
  which made `auto` the default) or `error`; `SET`, `SET … TO`, `RESET`, `= DEFAULT`, `SHOW`, and the startup
  packet (`options=-c rdb.shape_change=error`, or the parameter on its
  own); an unknown value is 22023. `SET LOCAL` is taken as a session
  setting, as `lock_timeout`'s is. In `error` mode the stale Execute gets
  PostgreSQL's `0A000 cached plan must not change result type` **before the
  statement runs** when the shape moved before it (describe now against
  told, as PostgreSQL's plan check), so a write is never applied and then
  reported failed. A change landing while the statement waits for its lock
  is caught by the check after the build: a read, or anything in a block
  (whose error aborts it, R3), gets 0A000; **deviation:** an autocommit
  write that has already committed gets the RowDescription instead, since
  0A000 would invite the client to apply it again. Behaviour-based
  switching (finding L10) and whether the default changes wait for B8's
  driver matrix (open question Q1); nothing reads `application_name`.
- *Test hook.* `table_for::test_hooks::park_next(table)` parks the next
  non-exclusive table-lock request on a table before it is made, so a test
  can land a DDL in the window between what a statement read before its
  lock and the lock itself.
- *Tests* (`pgwire::shape_repair_tests`, each mutation-verified, observing
  the RowDescription sent, its names and type OIDs, and the row cells):
  Describe, ADD COLUMN from another session, three Executes each repaired
  with the new column's type and values, re-Describe stops it, CREATE INDEX
  moves no epoch (no comparison after the epoch moves, Execute taking the
  shape it sent as told, and 0A000 in `rowdescription` mode each fail it);
  an ALTER while the Execute is parked before its lock, on the extended and
  the simple protocol (the skip decided from the epoch read when Execute
  began, and the description not recomputed after the build, each fail
  it); a learned parse parked across an ALTER, and case 17 (DROP and
  CREATE with another NUMERIC scale) parked and between executions, with no
  learned run on the first execution after (no re-check after the lock,
  and a per-instance epoch, each fail it); UPDATE, INSERT and DELETE …
  RETURNING across ADD COLUMN (a SELECT-only comparison fails it); a join
  whose two tables are retyped in turn (a per-table epoch fails it); the
  mode: SHOW, 22023, 0A000 with PostgreSQL's message before the run (the
  UPDATE not applied), re-prepare heals, 0A000 for a SELECT parked across an
  ALTER, the RowDescription for an autocommit write parked across one,
  RESET (no check before the run fails it); the startup spellings; and a
  plain table joined with a partitioned one, the plain side retyped and the
  partitioned name dropped and created with another type, plus ALTER on the
  partitioned table refused. Through real drivers
  (`rasterizeddb_compat/tests/prepared_shape_change.rs`): sqlx's cached
  `UPDATE … RETURNING *` decodes the new shape on three executes after an
  ADD COLUMN, and tokio-postgres connected with `options=-c
  rdb.shape_change=error` gets 0A000 with PostgreSQL's message on every
  stale execute for each of the four changes, then re-prepares into the
  twin's rows. `slot_shape_epoch` is allowlisted in
  `relation_dispatch_tests` (a slot primitive).
- *Found, not this slice's:* `SELECT *` over a join returns the engine's
  `__null_<col>` companion columns, in the Describe answer and the rows
  alike (seen on a plain join and on a plain-with-partitioned join), so the
  tests name their join columns.

**Driver gate** (phase 0, before W3 merges): sqlx, tokio-postgres, pgjdbc
(past `prepareThreshold`: named statements, binary formats) and npgsql
(auto-prepare) each run describe-before-DDL, execute-after and three
re-executes with values checked, **in both modes**, the non-sqlx ones through
the wire-probe harness. The gate records which mode each driver needs. A
stale shape reaches a client by two routes: a statement described before the
DDL, which no Describe rule can reach and only the mode answers, and, because
Describe takes no lock, any Describe made while an AE is pending or held.
Until the gate passes, this is proven for sqlx only. **If a driver works in
neither mode**, Describe falls back to PostgreSQL's rule for non-holders, for
the second route only: a Describe whose family holds nothing on `t` waits for
a pending or held AE (bounded by `lock_timeout` and cancellation, with a
graph edge when the family holds locks elsewhere) and returns the new shape;
rule (b) keeps holders lock-free.

**As built (B8).** The gate ran in both modes; no driver works in neither,
so the Describe fallback above is not built.
- *sqlx and tokio-postgres* (`rasterizeddb_compat/tests/driver_matrix.rs`,
  `shape_change_mid_prepare_through_each_driver_in_both_modes`): a
  statement prepared and described, another session's ADD COLUMN, DROP
  COLUMN or INT to BIGINT, four executes, then the driver's own recovery.
  Each execute is classed against a twin; `WRONG` (rows decoded under the
  old columns) appears in no cell:

  | Driver | `rowdescription` | `error` |
  |---|---|---|
  | sqlx 0.9 (cached statement) | ok ×4, ok after | 0A000 ×4, and 0A000 again: sqlx never re-prepares |
  | tokio-postgres 0.7 (kept `Statement`) | "unexpected message" ×4; a fresh `prepare` reads the new shape | 0A000 ×4; a fresh `prepare` reads the new shape |
  | pgjdbc 42.x (replay `pgjdbc-flip`) | a RowDescription after a Bind it sent no Describe for: from its source, `pendingDescribePortalQueue` is empty and `processResults` fails | 0A000 at Bind with `R=RevalidateCachedQuery`, then its own retry (Close `S_1`, Parse `S_2`) heals, as against PostgreSQL 17 |
  | npgsql 8 (replay `npgsql-auto-prepare`) | a RowDescription where it decodes by its cached one: from its source, an unexpected message | 0A000 at Bind, as PostgreSQL 17; re-preparing heals |

  The same file runs both drivers through lock waits (55P03 under
  `lock_timeout`, a wait and then the rows under `0`), a cancelled lock
  wait (57014 by CancelRequest and by `statement_timeout`), a deadlock
  across the two drivers (one 40P01, the victim's block over at once), R3
  through each transaction API (25P02, a waiting CREATE INDEX runs before
  the ROLLBACK) and DDL against DML (a cached INSERT and a kept read work
  after the ALTER).
- *pgjdbc and npgsql* are replayed frame by frame (Java and Npgsql are not
  installed; the owner's Q2 condition), each sequence first run against
  `postgres:17` (docker, tmpfs) and recorded, then required of this engine
  (§13, "The driver gate's sequences").
- *Found and fixed* (`pgwire.rs`): in `error` mode this engine answered
  BindComplete and then 0A000 at Execute, where PostgreSQL refuses at Bind;
  and its 0A000 carried no routine field, which is what pgjdbc's
  `willHealViaReparse` tests (`RevalidateCachedQuery`), so pgjdbc would
  have handed every stale execute's error to the application and never
  re-prepared. Bind now refuses (`stale_in_error_mode`, shared with
  Execute's check), and the cached-plan error carries `R`.
- *Finding L10, the input for Q1* (not decided here; the default stays
  `rowdescription`): sqlx needs `rowdescription` and fails forever in
  `error`. pgjdbc and npgsql need `error` (they heal from 0A000, and
  `rowdescription` sends them a message they do not expect).
  tokio-postgres heals in neither by itself; `error` gives the same
  PostgreSQL-compatible error an application already handles.
  Behaviour-based switching as L10 suggests (0A000 first, then the
  RowDescription if the same statement is executed again without a new
  Parse) would serve all four: sqlx re-executes the stale statement,
  pgjdbc and npgsql re-Parse.
- *The perf gate, W3 cumulative* (`.claude/reviews/b8-perf/`: the B3b
  bench `examples/table_lock_bench.rs`, instructions per statement by
  differencing 2,000 and 6,000 statements under `perf stat -e
  instructions:u`, release, tmpfs, three interleaved runs, medians, load
  average 1.6-3.3). Before is `dedd503`, the parent of B1. The commits
  between it and B8's tip are not all W3 (partitioning 2b, the SIMD
  kernels, the scan prefilter, fixed-shape binary rows, the CHECK fix, the
  join-star fix), so the bench was also built at the two points that
  bracket the non-W3 run, `801af73` (B2) and `cc09005` (before B3a), and
  at `18a0141` (B3b's base):

  | Workload | before | B1-B2 | non-W3 | B3a | B3b-B8 | tip | W3 total | all |
  |---|---|---|---|---|---|---|---|---|
  | prepared point SELECT | 69,322 | +3,561 | +3,466 | +493 | +1,825 | 78,667 | **+5,879 (+8.5%)** | +13.5% |
  | prepared point UPDATE | 199,220 | +2,833 | +1,654 | +724 | +2,540 | 206,971 | **+6,097 (+3.1%)** | +3.9% |
  | prepared bigint-PK INSERT | 132,012 | +3,379 | -58 | +842 | +6,155 | 142,330 | **+10,376 (+7.9%)** | +7.8% |

  CTE, derived table and `pg_class` moved +2.3%, +2.5% and +1.0% from
  `dedd503` to the tip, non-W3 included. Point SELECT and INSERT are over
  the ~5% the gate allows. A differenced profile (`perf record -e
  instructions:u -c 400000` at 10,000 and 50,000 statements, by symbol;
  `profile_diff.txt`; a smaller period is throttled and undercounts)
  finds no hotspot: the W3 cost is spread over the per-statement owner
  (O is a second `TxId` per autocommit statement: its begin and end in
  `TransactionManager`'s running set, `BTreeMap` insert and remove,
  `StatusLog::record` of a second id, `retire_family`,
  `execute_autocommit`'s alias and release, `owner_alias`, together about
  2.5-3k instructions), B7's boxed shape-check future and task-local per
  Execute (about 1k, `handle_execute`'s box, malloc and free), and the
  lookups at each `table_for` site (`DashMap` slot lookup,
  `TableLocks::shard`; about 1.5k on INSERT, which reaches more sites).
  B3b measured the manager itself at 77 ns a statement. The largest single
  lever is Q4's alternative (the first attempt's id as O, no second id);
  the owner decides whether the gate passes as is.
- *TODO before advertising persistent indexes*: a run of the real pgjdbc
  and Npgsql (downloading Java and the NuGet package) over these
  scenarios; the replays were written from the drivers' source as read
  from memory, not captured.

**As built (B8b).** A performance follow-up to the lock manager, and the
shape-change default.
- *O is the statement's first attempt* (Q4's alternative; `owner.rs`,
  `executor.rs:execute_autocommit`). `owner::ensure` begins O as an ordinary
  autocommit transaction and the attempt loop's first attempt runs as it
  (`owner::claim_attempt`): one id per autocommit statement, where B2 took
  two. A later attempt, and every attempt of a loop whose O was already
  taken (a nested statement, a scope's second statement, an adopted `WITH`
  transaction), begins its own id aliased to O as before; aliasing O to
  itself is a no-op. An O no attempt claimed (a statement that took locks
  but ran no attempt loop) wrote nothing and is committed by the scope's
  end; a claimed O whose statement future was dropped mid-attempt is
  aborted by it (B2 left that attempt `InProgress`).
- *The trap, and the rule that closes it.* O's **transaction** can now end
  before its **scope** does: a write conflict aborts attempt 1, which is O,
  and the statement retries still holding O's table locks and graph node.
  Anything that judged the owner by its id's outcome would take it for
  dead: the table locks' prune of "an aborted holder that never released"
  would give a waiting DDL the retrying UPDATE's ROW EXCLUSIVE and let it
  run beside the write. So **an owner is live while its scope is open**:
  before the attempt loop aborts O's transaction with the statement going
  on (a retry, a failure, a durability failure after the commit) it
  registers O (`owner::outlive`, `TransactionManager::owner_outlives`); a
  scope that acts for O again after O's transaction committed registers it
  at that ask (`owner::ensure`); the scope's end releases O's locks and only
  then unregisters it. A committing statement registers nothing (one atomic
  store). Every place that read an owner's outcome, audited:

  | Site | Reads | Handling |
  |---|---|---|
  | `TableLocks` prune of an aborted holder (`RowLocks::for_transactions`'s liveness) | owner | `outlives(o) \|\| outcome(o) != Aborted`: a registered owner is never pruned; an unregistered aborted one still is (the safety net B3b built) |
  | wait-for graph node liveness (`RowLocks::cycle_through`, under `deadlock_victim` and `conflict_deadlock_victim`) | owner | `is_live(o) \|\| outlives(o)`: a retrying statement's O stays a node, so a younger member's walk through it finds the cycle |
  | the callers' `live` closures (FOR UPDATE, referenced keys, `refuse_write_to_locked_rows`, `conflict_wait`) | holders and blockers: transactions | unchanged: a row or referenced-key lock and a conflict's blocker belong to a transaction, whose outcome is the right question; the same closures reach the graph only through `cycle_through`, above |
  | `conflict_wait`'s own-family filter (`owner_of(blocker) != waiter`) | owner ids | unchanged: the waiter is O's id, and O's own attempts (O itself, aliases) map to it |
  | victim choice (`choose_victim`, `victim_of`) and the reader role (`owner_wrote`) | ids, roles, `wrote` | no outcome read; `owner_wrote(O)` sees attempt 1's writes through O's own family while it runs, a later attempt's through its alias, and an aborted attempt's not at all, as before |
  | release paths (`release_owner`, `release_rows`, `OwnerScope::drop`) | none | `release_rows(O)` at attempt 1's end now clears O's edge (O is its own owner); none is set then, and the back-off sets it again. The scope releases, then aborts an unended claimed O, then unregisters |
  | settle and forget (`assert_no_running_id_settled`; B2's "O is `InProgress`, so never settled or forgotten") | running set | the assertion stands (it is about the running set). A claimed O can now be settled and forgotten while its scope still holds locks: table locks are keyed by id and read no outcome; a forgotten id reads committed, which the prune takes as live; the graph asks the registry. `end_owner`'s "O wrote nothing" assertion now applies to unclaimed O and `begin_owner` owners only |
  | the in-place gate's owner-only marking (`try_begin_in_place_for`) | running set | a claimed O is a real transaction: excluded for itself (`own`), counted for others, as any attempt was. An unclaimed O (begun at a lookup before the loop) is not owner-only, so other writers' gates count it: conservative, never unsafe. `begin_owner` owners stay owner-only |
  | `statement_snapshot` | none | no owner or outcome read; snapshots are attempts' |
  | the owner probe (`probe::Record`) | owner | `owner_in_progress` became `owner_live` (`TransactionManager::owner_live`) |

  Tests (`mvcc/owner_tests.rs`, each mutation-verified):
  `a_retrying_statements_lock_survives_its_first_attempts_abort` (attempt
  1 aborted, a DDL's request during the back-off, the block it also waits
  for released: the DDL waits until the UPDATE's scope ends; pruning by
  outcome fails it, first at "the DDL's request pruned the retrying UPDATE's
  ROW EXCLUSIVE" and, with that assertion off, at "the DDL got in while the
  UPDATE's statement still held its ROW EXCLUSIVE"),
  `an_outliving_owners_table_lock_is_not_pruned`,
  `an_outliving_owner_is_a_live_node_of_the_graph`,
  `an_autocommit_statement_takes_one_id_and_registers_nothing`, and the
  registry emptied at every scope end; `o_is_released_and_ended_on_every_exit_path`
  now also fails if a dropped attempt is not aborted.
- *Execute's shape check boxes only for a told shape.* `with_shape_check`
  returns an `Either`: a statement a Describe told a shape boxes its run
  into the task-local's scope; without one (a client that never describes)
  the run is awaited as it is, inside `handle_execute`'s own future, with no
  allocation per Execute.
- *An INSERT resolves its target once.* The INSERT arm takes ROW EXCLUSIVE
  through `relation_for` at its top and hands the relation to the seed
  (run, boxed, only when `has_unseeded_sequence`), the column list and
  generated values (now synchronous), the write and
  `check_foreign_keys_of`: one lock request per dispatch where a plain
  INSERT made five (`an_insert_takes_its_targets_lock_once_and_first`; an
  `INSERT INTO t VALUES (…)` is re-dispatched with its column list and
  makes one per dispatch). The lock is not weakened: it is taken before
  anything reads the table, and O holds it to the statement's end, so no
  reload, DROP or MOVE can swap the instance meanwhile.
- *Q1 decided by the owner: `rdb.shape_change` defaults to `auto`*
  (finding L10). A stale statement's first use answers as `error` (0A000
  with `R=RevalidateCachedQuery`, at Bind, at Execute's pre-check, or after
  the build for a read or a block); executed again without a new Parse, it
  answers as `rowdescription` from then on. A new Parse is a new statement
  and starts over, and so does a Describe of it, which refreshes what the
  client caches (`StatementInfo.shape_refused`). `rowdescription` and
  `error` stay explicit settings; `SHOW` reports `auto`; `RESET`,
  `SET … TO DEFAULT` and `default` restore it. Under the default (no
  option sent), the driver matrix (`driver_matrix.rs`, four executes after
  the change, then the driver's recovery; every change alike):

  | Driver | `auto` (default) |
  |---|---|
  | sqlx 0.9 (cached statement) | 0A000, then ok ×3, ok after: it re-executes its cached statement, which now gets the RowDescription |
  | tokio-postgres 0.7 (kept `Statement`) | 0A000, then "unexpected message" ×3; a fresh `prepare` (a new Parse) reads the new shape, as in both fixed modes |
  | pgjdbc 42.x (replay `pgjdbc-flip`) | identical to PostgreSQL 17: 0A000 at Bind with `R`, its retry (Close `S_1`, Parse `S_2`) heals (`pgjdbc_flip_under_the_default_answers_as_postgresql_17`) |
  | npgsql 8 (replay `npgsql-auto-prepare`) | identical to PostgreSQL 17: 0A000 at Bind, `_auto1` heals (`npgsql_auto_prepare_under_the_default_answers_as_postgresql_17`) |

  The B7 shape tests and `prepared_shape_change.rs` pin `rowdescription`,
  the repair they test; V10 case 3 runs in both. New:
  `shape_repair_tests::auto_refuses_a_stale_statement_once_then_repairs_it`
  and `prepared_shape_change::sqlx_cached_returning_under_the_default_is_refused_once_then_decodes`
  (the refused write is not applied), mutation-verified. **Condition (the
  owner's):** `auto` is not advertised until a real-driver run (Java's
  pgjdbc and the Npgsql package, the TODO above) confirms the replays.
- *The perf gate, re-run* as B8 ran it (the same bench, the same `before`
  binaries `dedd503`, `801af73`, `cc09005`; instructions per statement by
  differencing 2,000 and 6,000 statements, three interleaved runs, medians,
  tmpfs; W3 = (B1-B2) + (B8b tip - `cc09005`), the non-W3 run bracketed out):

  | Workload | before | B8 tip | B8b base (`52c2f0b`) | B8b tip | W3, 3 runs | W3, 7 runs |
  |---|---|---|---|---|---|---|
  | prepared point SELECT | 69,212 | 78,372 | 80,075 | 77,447 | **+4,871 (+7.0%)** | **+3,324 (+4.8%)** |
  | prepared point UPDATE | 198,266 | 208,982 | 209,291 | 208,564 | **+10,397 (+5.2%)** | **+9,143 (+4.6%)** |
  | prepared bigint-PK INSERT | 131,567 | 142,384 | 142,361 | 137,717 | **+6,068 (+4.6%)** | **+5,726 (+4.4%)** |

  (The 3-run row's figures; `.claude/reviews/b8b-perf/instr_final.txt` and
  `instr_final7.txt`, load average 0.3-1.6.) Against B8's tip measured in
  the same runs, the B8b tip is lower by 0.9-1.2k on SELECT, 4.7-4.9k on
  INSERT and within noise on UPDATE; against its own base, which includes
  the owner's batch-atomicity fix `52c2f0b`, by 2.6-3.2k, 4.6-5.7k and
  0.7-1.2k. **`52c2f0b` is counted, as the owner asked**: it costs a point
  SELECT 1.7-1.9k over B8's tip (the per-Execute read-ahead:
  `run_message_loop_inner`, `read_frame_body`, `opens_an_implicit_block`,
  `portal_sql`, `hold_reply` in the differenced profile), which is most of
  what keeps SELECT near the bound under the 3-run protocol. The bracket
  itself is noisy: `801af73` minus `before` moved by ±450 between runs,
  enough to move SELECT's W3 between 4.8% and 7.0%. CTE, derived table and
  `pg_class` moved +2.0%, +2.0% and +0.6% from `dedd503`, non-W3 included
  (B8: +2.3%, +2.5%, +1.0%). What is left of W3 on a point SELECT, by the
  differenced profile against `cc09005`: B3b's per-statement lock (the slot
  lookup, `TableLocks::request` and `shard`, `relation_for`, about 0.6k)
  and B6/B7's per-Execute work. Found by the gate and fixed in B8b:
  `auto` made every Bind and Execute resolve the mode and call
  `stale_in_error_mode` for statements no Describe told a shape
  (`told_shape_mode` now answers `None` in one lookup), and a first attempt
  that is its own owner took the wait graph's mutex to clear an edge it
  never set (`waits_len`). B6's blocker capture now wraps only a statement
  the loop can replay.

**Removed**: the reload mutex (AE conflicts with itself), the slot queue and
its `Ref` rule (the lock queue is keyed by name and survives the swap), the
run-ahead exemption (rule (b)), the own-family drain exclusion, the slot's
family set (§2) and two of the three waits.

**JSON shadow DDL** (R4, Q4) exists only in shredded mode
(`--json-shadow-tables`, off by default; otherwise documents are stored as
native JSONB bytes). Shredded documents run `ALTER TABLE <shadow> ADD COLUMN`
(`ensure_shadow_column`, `executor.rs:3025`) and type widenings
(`retype_column`, `:3116`, a rewrite) inside the writer's INSERT or UPDATE,
under its tx (`run_ddl`, `:6047`). As AE callers they would make document
writers wait and deadlock where PostgreSQL never makes a jsonb INSERT or
SELECT wait on other DML:
- Two blocks that each wrote a document hold RX on the shadow until they end.
  When each then inserts a document with a new key, each upgrades to AE and
  waits for the other's RX. One gets 40P01, which aborts its block (R3); ORMs
  wrap every save in a block and do not retry it. In a cycle with ordinary
  DML, the victim rule would always pick the document writer.
- An idle block that read a document holds AS on the shadow. A new-key
  INSERT's pending AE then queues every later SELECT of the column behind it
  by rule (a), with no bound under `lock_timeout = 0`.

So **a shadow ADD COLUMN stays off the user-visible AE path in v1** (as
built in B5 a rewrite under an internal latch rather than metadata-only:
see "As built (B5)"). Adding a
nullable column to an internal shadow table is metadata-only, with no rewrite
and no instance swap; rows written before it read the column as NULL. That
part of v2 comes forward for shadow tables only. The change is serialised per
shadow table by an internal lock that conflicts only with other shadow DDL and
with AE on the parent, and it takes a ticket like any mutation.

**Keys first.** `store_json_document` collects every new key and widening
across all elements and documents of the statement (`:2689`, `:2750-2822`) and
runs them before it writes any shadow row, so one INSERT of
`[{"a":1},{"b":2}]` never upgrades on itself. Only `retype_column` widenings,
which are rewrites, still take AE on the shadow, requested in name order while
holding nothing on those shadows. A 40P01 or 55P03 there has applied nothing
(the ensures already done are idempotent), so it carries
`CONFLICT_RETRYABLE` and the autocommit loop replays it. In a block it
surfaces: a deviation from PostgreSQL, limited to widening the type of a
shredded key. Internal tables skip `SchemaChanged`, so shadow DDL bumps no
generation.

Phase 0 proves through the twin suites in shredded mode that rows written
before the column read it as NULL. If that cannot land, shredded mode keeps AE
shadow DDL as a stated limitation (risk 12), and V10 case 11 is not claimed.

**Cost and behaviour.** Today DML with no table locks skips the lock mutex
(`table_count == 0`, `row_locks.rs:487`); here every statement takes and
releases a lock per table, readers included. AS and RX therefore take a fast
path in PostgreSQL's style (per-table sharded holder sets plus a "strong lock
pending" bit, moved into the main table only when S or AE is requested), so the
global `RowLocks` mutex is no serialisation point. Phase 0 gates point-SELECT
and bigint-PK INSERT p99 within noise, on ext4. Changes, each as PostgreSQL
behaves: an idle-in-transaction reader now blocks DDL, unbounded under
`lock_timeout = 0`, until `idle_in_transaction_session_timeout` (off by
default) or a cancel; DML waits behind `LOCK TABLE` instead of failing at once;
`LOCK TABLE` waits lose their 10 s bound; CREATE INDEX queues reads for its
whole build.

**Lock order** (RV16) gains one outer level: the table lock, then the ticket,
then the maintenance lock, `compaction_gate`, `write_lock`, stripes and row
locks.

**Steps** of a reloading DDL:
1. **Lock.** `table_for(…, owner, AE)` on the DDL's **complete** lock set, in
   name order, through the wait above (Q8): `t`; for DROP, and for ALTER DROP
   COLUMN of a shredded column, the whole shadow chain
   (`drop_table_to_depth`, `database/mod.rs:1553-1670`); for RENAME and MOVE,
   both names. **No `table_for` wait happens after step 2(a)** (asserted). A
   wait there would be unbounded under `lock_timeout = 0` and uncancellable on
   the spawned task, and a 40P01 there would land halfway through the work.
   Past `lock_timeout` the DDL fails with 55P03 having **written nothing**: no
   sidecar, no `DIRTY`. Once granted, no other owner holds anything on `t`:
   assert that the old instance's statement count is the caller's alone and
   that no family but the caller's holds a ticket on the file set. The caller's
   own ticket stays: the gate is the file set's (§2), so COMMIT or abort drops
   it from the same word, and nothing is handed over. A block leaves no
   post-commit work on the old instance (in-place overwrites never run in a
   block, `transaction.rs:617-620`; `pending_filters` are applied at each
   statement's `commit_durable`, `table.rs:4718-4724`), and the rebuild indexes
   its uncommitted versions like any other.
2. **Retire** the old instance (P5, P25): (a) mark its gate handle retired, so
   it refuses new tickets; cancel an in-flight audit (§4); cancel any seal of
   the old instance by `ticket()`'s compare-and-swap rule, setting `CANCEL`
   only while the word shows an unpublished seal, then wait for the maintenance
   lock (§3), never by `fetch_or`, whose stray `CANCEL` would survive the swap
   and make every later seal skip (R8). Clear `maintenance_alive`. (b) Join its
   `VacuumService` (RV14), bounded by one batch, since every batch loop checks
   `alive` between batches (today `neutralize_aborted` does not,
   `vacuum.rs:1866-1904`, and the forget sweep checks only between ticks,
   `:1511-1563`). That service holds providers, not the `Table`
   (`table.rs:809-836`), so no statement count sees it; its in-flight batch's
   ticket is released when it exits. Close writes nothing. `forget_pause` is
   taken here and held through the open and swap; today it is taken at the top
   of `reload_table`, which would pause status-log forgetting database-wide for
   the whole wait (N31). **Steps 2-4 run on a spawned task that nothing cancels
   once (a) begins**: a cancelled client or the shutdown deadline waits for it,
   and a failure inside it is handled by the fresh-instance rule below, never
   by dropping the future between retirement and swap.
3. **Invalidate** (`DIRTY` if not last), **do the DDL work, including its
   sidecar writes**, and open the new instance, which rebuilds. Every caller
   today writes its sidecar before calling `reload_table`: CREATE INDEX's
   declaration (`executor.rs:8101`), DROP INDEX's tombstone (`:8136`), the ALTER
   constraint arm's `unique_key::remove` (`:7592-7604`), the ALTER rewrite's
   declarations (`:2341`). A 55P03 after that would leave the declaration
   durable: the client sees an error, the next open builds the index or drops
   the constraint, and a retry reports "already exists". So each write moves
   into this step, passed to `reload_table` as the DDL's work.
4. **Swap.** Map entries become slots, one `ArcSwap<Table>` per table plus the
   file set's `WriteGate`, so the swap takes no map shard lock and executor code
   holding a `DashMap` `Ref` across an await cannot deadlock against it (N13).
   The new instance's open keeps the slot's word (§2). Then `schema_generation`
   is bumped (after the store, above) and AE is released.

**ALTER rewrites are one reload** (P3). `rewrite_table_with_columns`
(`executor.rs:2171`; ADD COLUMN at `:7381`) and `retype_column` read the rows
(`visibility_now_for`: committed rows and the caller's own), drop the table,
create it, reinsert, and only then reload for the carried indexes. Run as that
chain, the read precedes any wait: a block's INSERT that commits during the
drop is acknowledged and then deleted with the old files, and readers get
42P01 between the drop and the create. In v1 the whole rewrite is step 3's work
under AE: read, drop, create, reinsert and carry the declarations, then swap.
The read follows the lock, so it sees every write that committed, and waiters
stay queued on the name, so nobody gets 42P01. **Each reinserted version keeps
its visibility** (R5). Rows committed by anyone are written frozen, as today
(the reinsert is `insert_row`, which is `insert_row_in_txn(row, FROZEN_TX)`,
`row/table.rs:2886-2888`). The caller's own uncommitted versions are written
under the `TxId` that wrote them, a savepoint's sub-id included. A committed row
the caller deleted or updated is reinserted frozen with that `TxId` as its
`xmax`, so a ROLLBACK revives it. Under AE no other family has uncommitted
versions, and aborted ones are dropped. Every row under the caller's id would
make `BEGIN; ALTER …; ROLLBACK` erase the table; every row frozen (today) lets
the caller's own rows survive its ROLLBACK. The old word is
detached with the caller's ticket on it, which COMMIT later drops harmlessly;
the reinsert takes a new ticket for the family on the new file set's word, held
like any other.

**DROP, RENAME and MOVE** take AE by the same rules. DROP marks the slot
`Dropped` through its `ArcSwap` and releases AE; queued waiters are granted,
find the slot `Dropped` and get 42P01, as in PostgreSQL after a DROP. Only then
does it remove the map entry. RENAME and MOVE take AE on the source and target
names in name order and carry the word to the target's slot (§2, §6).

**A retired instance is never reinserted** (N14, N23): a drop, rename or move
failing after step 2 opens a **fresh** instance from disk, or removes the entry
if that fails.

## 8. Frozen encodings and derivations

Snapshots store exactly the bytes the evaluator is pinned to:
`key.rs::encode_ordered` (B-tree, path), `encode_canonical` (hash), and
`jsonb::canonical_key` (JSONB). That turns their property tests into on-disk
format tests (owner's invariant 5). Hook C5 enforces it in phase 0:
- **`key::ENCODING_VERSION`** in the identity;
- **golden byte vectors** for every type, covering escapes, NULL order,
  NUMERIC scales, JSONB, `encode_canonical`'s raw-bytes fallback for an
  unreadable document (`key.rs:240-251`), and a path index's empty key for a
  missing or JSON-null path; a byte change without a bump fails CI;
- **coverage**: a test walking `btree_supported` and `hash_supported` fails on
  any type without a vector or an evaluator property test (`CHAR` today).

**Derivations upstream of the encoders** (finding 12):
- **Path keys** are `encode_ordered(STRING, as_text(get_path(doc, steps)))`,
  versioned by `jsonb::TEXT_RENDER_VERSION`, bumped by any change to `as_text`,
  `render_text_into` **or navigation**: `get_path`, `get_key`, `get_index`,
  `Step` parsing, `Step::Either`'s integer parse (N36). Vectors
  `(doc, steps) → key` cover numbers at every scale, huge numbers, escapes,
  JSON null, and step kinds: Key, positive and negative Index, Either on
  object and array, out of range, leading space and sign.
- **Gin items** are versioned by `gin::ITEM_DERIVE_VERSION`: `gin_key_item`,
  `hash_scalar`'s number canonicalisation, the tags, `jsonb_path_ops` folding,
  the byte feed, and the hash under it (`GIN_HASHER_ID`). Version 2 is version
  1's feed under rapidhash instead of xxh64; version 1's vectors stay frozen
  as written, as `ITEM_VECTORS_V1`.

**The filter's derivations** fall under the same rule, since T4 trusts its
section at every clean reopen and a silent change would prune matching rows
(`filter/hash.rs:1-27`). They are `canonical_hash` (`filter/hash.rs:175`) with
its ±0.0, NaN-payload and string normalisation, the in-tree mix and
`hash_bytes` it uses, `fingerprint(h, f)` (`:222`), `CODE_EMPTY`, `CODE_NULL`
and `CODE_FIRST` (`:35-41`), the zone-map bound encoding, padded and
truncated string bounds included, **the comparator that picks zone bounds**
(`zonemap.rs:503-541` `observe` through `cmp_strict`, the evaluator's
`perform_comparison_operation`), and **the span summary's hashing** (SuperBloom
`SALT`, `bloom_hash`'s mix, the sub-block formula and `SUPERZONE_*`,
`bloom.rs:60-102`, `:182`) (RV10), and **the bit-sliced plane layout** that
`write_slot` writes and the SIMD `probe_fn` kernels read: code bit `j` of
zone-local slot `local` at `planes[j * ZONE_WORDS + (local >> 6)]`, bit
`local & 63` (`kernels.rs:175-210`) (P21). Planes are persisted as raw words,
and `kernels.rs` is hand-tuned, so an interleaving change made to writer and
kernel together would pass every value vector and prune matching rows at
every clean reopen. `ZONE_ROWS` and the hash seed are already written and
checked at load (`persist.rs:181`, `:424`, `:436`). Today only a hand-bumped
`persist::FORMAT_VER` guards them (`persist.rs:36-50`), and it has already
had to: PostgreSQL NaN ordering forced 3→4, since older bounds pruned NaN rows
from `f > x`. Phase 0 adds, in `core/filter`:
- `FILTER_DERIVE_VERSION` in the identity, beside `FORMAT_VER`;
- golden vectors `(type, value) → canonical_hash`, `fingerprint` and
  zone-bound bytes for every fingerprintable type;
- **sequence vectors**, since one value's bound is itself and per-value
  vectors cannot see an ordering change: `observe(seq) → (min, max)` bytes,
  and the prune or keep outcome of each `SargOp` against probes, across types
  including NaN, -0.0, truncated strings and NUMERIC scales;
- bloom vectors `(hash, superzone) → block words` and `may_contain` outcomes;
- plane vectors `(f, [(local, code)]) → exact plane words`, and probe vectors
  `(persisted plane words, query fingerprint) → candidate bitmap` run through
  every compiled `probe_fn` kernel;
- the same bump rule: a byte or outcome change without a bump fails CI;
- **coverage, enforced as C5's is** (RV10). The filter classifies a column by
  its declared `field.db_type` (`filter/mod.rs:433`, `:496`), not
  `physical()`. The vector test holds one `match` over every `DbType` variant
  with no `_` arm, so a new variant does not compile until classified:
  **fingerprinted** (the 18 of `is_fingerprintable`: I8-I128, U8-U128, F32,
  F64, STRING, DATETIME, CHAR, DECIMAL, UUID, INET), **bounds only** (BOOL),
  or **excluded** (the other 29, the sentinels, JSON, JSONB, BYTEA, ARRAY and
  the PostgreSQL wide types among them, several physically STRING). It asserts
  the class agrees with `is_indexable`, `is_fingerprintable` and `BoundKind::of`
  (`hash.rs:71`, `:115`; `zonemap.rs`), and requires per class: fingerprinted,
  `canonical_hash`, `fingerprint` at f = 4, 8 and 16, bound bytes and bloom
  vectors; every bounded type, BOOL included, `observe` sequence vectors and a
  `zone_may_match` outcome for each `SargOp` through a second exhaustive
  `match` (`Eq`, `Gt`, `Ge`, `Lt`, `Le`), plus a width-mismatched probe that
  must keep the zone; STRING additionally values longer than
  `STRING_BOUND_PREFIX` (16), an all-`0xFF` prefix (the `UNBOUNDED` sentinel)
  and the `round_up` and `successor` carries; excluded, `ZoneMap::new` returns
  `None`, and a load whose column set disagrees with the binary's is rejected.
  It also pins `CODE_EMPTY`, `CODE_NULL`, `CODE_FIRST`, `HashSeed::default`,
  `ZONE_ROWS`, `ZONE_WORDS`, `SUPERZONE_ZONES`, `BLOCK_BITS`, `LANES` and
  `SALT` to golden values. `choose_f` and the HLL are deliberately outside the
  version: they pick only future zones' widths, so a change costs pruning, never
  rows.

**Gin hashes with one frozen hash everywhere** (decision 9). Items came
from `ahash::RandomState::with_seeds(fixed)` (`jsonb.rs:2003`), not promised
stable across versions, CPU features or pointer width. The in-memory
`GinIndex` **and** the snapshot use one in-tree hash: a lookup probes with one
set of query-item u64s, so two hashers would mean silent misses.
`GIN_HASHER_ID` is in the identity. Pre-images are not stored
(`jsonb_path_ops` items hash whole paths). `gin_items` and
`numbers_hash_alike_exactly_when_they_compare_equal` stay unchanged: they test
relations.

That hash was xxh64 (`GIN_HASHER_ID = 1`, `core/hash/xxh64.rs`) and is now
**rapidhash V3** (`GIN_HASHER_ID = 2`, `ITEM_DERIVE_VERSION = 2`,
`core/hash/rapidhash.rs`): upstream `rapidhash.h` frozen at release tag
`rapidhash_v3`, commit `bc4b4baa48a15ff52ff4725e1ccdcda62815221c`, its
`rapidhash_withSeed` with the default secrets and both compile-time switches
at their defaults (`RAPIDHASH_FAST`, `RAPIDHASH_COMPACT`), ported to safe Rust
with little-endian reads and pinned to vectors from the C reference. A later
upstream version is a new `GIN_HASHER_ID`. The switch was made before
anything persisted a gin item, so it rebuilt nothing. Why gin differs from
everything else:

- **Cost.** An item is about forty bytes, hashed once per document per build
  and once per query. xxh64's serial chain of multiplies made 1M-document gin
  builds 22-25% slower than they were on ahash. On a 40-byte item fed as
  tag, key, length, class, value, length, one-shot xxh64 costs 14.2 ns
  dependent and 6.0 ns independent; rapidhash 8.4 and 3.9 (rustc `-O`, this
  repo's box).
- **Quality only moves false positives.** A gin index is a superset index:
  every candidate is rechecked against the document, so a collision costs a
  recheck, never an answer. Tests still pin that 5.3M distinct items from
  generated documents (200k always on) and the adversarial families (zero
  runs of every length, single-bit flips, the same bytes under two seeds)
  never collide.
- **Routing, shape hashes and the vector-history digests stay on xxh64.**
  Their outputs are already persisted or on the wire (a routed row
  sits in the partition its hash chose), so changing them strands data;
  `ItemFeed::new` is xxh64 and stays so. Only `ItemFeed::rapid`
  (crate-private) is rapidhash, and `core/hash/source_tests.rs` fails if
  anything but `jsonb.rs`'s `item_hasher` builds one, or if anything outside
  `core/hash/` names `rapidhash`.

**The feed is a dedicated type, not a `Hasher`** (N35, N44). `ItemFeed`
gathers an item's bytes in a 64-byte stack buffer and hashes them with one
call at `finish`, with no per-item allocation; past the buffer, xxh64 streams
and rapidhash (one-shot) gathers the rest too. It has only `u8`,
`u64_le`, `i64_le` and `bytes` methods, and it does not implement
`std::hash::Hasher`, whose inherited `write_u16` through `write_i128`,
`write_usize` and `write_isize` all feed native-endian bytes. `hash_scalar`
(`jsonb.rs:2013`), `gin_key_item` (`:2052`) and the path-item feeders take
`&mut ItemFeed`. Today's `h.write_i64(parts.point)` and `h.write_usize(len)`
calls (`jsonb.rs:2020-2058`) then stop compiling and are rewritten as `i64_le`
and `u64_le`. A wrong call cannot compile, so nothing panics in production. A
recording test pins the exact byte feed, and golden vectors pin the hash
(xxh64's and rapidhash's against their C references) and a handful of
`gin_key_item` and `hash_scalar` outputs.

## 9. RAM at the target, with partitioning phase 3

**What decides RAM.** With phase 3, a closed partition costs a ~64 B slot and
no index RAM. An open one holds today's indexes and filter, `rows × (C·f/8 +
k·(70-130)) B` ([sharding §11.2](sharding.md#112-ram-per-machine)): at 1.53M
rows, **141-233 MB at k = 1, 355-631 MB at k = 3**. RAM is open partitions
times that; v1 changes neither term.

**What v1 changes is the price of a reopen**, which decides how closely the
open set follows the active set. Phase 3 alone rebuilds on every reopen
(~395 MB read, ~1.3 s CPU per index at a borrowed rate, queries scanning
meanwhile), so idle close must wait long windows and the open set outgrows the
active set. With v1 a clean reopen reads ~98-144 MB (phase-2 gate: under
0.3 s); a read-only partition closes for free, a written one writes one
snapshot. Short windows become affordable, and partitions touched per window
shrink toward the tenants actually active.

**At the target**, per shard process (4,096 partitions, 7,812 tenants) and
per machine of six, with `a` the row-weighted fraction of tenants active per
idle window and `1 − (1 − a)^1.9` of partitions touched:

| a | Open partitions | k = 1: process / machine | k = 3: process / machine |
|---|---|---|---|
| 1% | 78 | 11-18 GB / 66-109 GB | 28-49 GB / 166-295 GB |
| 2% | 154 | 22-36 GB / 130-215 GB | 55-97 GB / 328-583 GB |
| 5% | 382 | 54-89 GB / 323-534 GB | 136-241 GB / 0.8-1.45 TB |
| all closed | 0 (4,096 slots) | 0.26 MB | 0.26 MB |
| today, all resident | 4,096 | 575-950 GB / 3.5-5.7 TB | 1.45-2.6 TB / 8.7-15.5 TB |

**Which window each replica uses.** The machine column assumes all six
replicas at the leader's `a`. Leaders close on the idle window. Followers
today are exempt from idle close for `shard_follower_warm_secs` (30 min,
[sharding §9.4](sharding.md#94-follower-apply)) after a write, because a
cold first apply stalled on a rebuild; four of the six replicas on a machine
are followers. With v1 a cold first apply loads a snapshot in ~0.2 s, so
sharding ties the follower window to the leader's idle window, and the
per-machine figures hold only then. With a longer follower window, size
followers separately at `a_follower`, the fraction written per follower
window.

**Where v1 is enough.** With half of a 512-768 GB machine for index and
filter, ~43-64 GB per process holds ~68-180 open partitions at k = 3 (a up to
**~1-2%**: 0.9% on 512 GB at the high per-row cost, 2.3% on 768 GB at the
low) and ~180-450 at k = 1 (a up to ~2-6%). Inside that envelope v1 plus phase
3 meets the goal: cold tenants cost nothing; a hot tenant costs its
partition's index.

**Where it stops** (each a v2 trigger, §16): the hot set's index exceeds RAM
(k = 3 above ~1-2% active, or one tenant's partition alone tens of GB that
`ISOLATE KEY` cannot shrink); snapshot rewrite bandwidth (written partitions ×
~120 MB ÷ window: 382 every 10 minutes is ~75 MB/s per process); or post-crash
rebuild of the written set missing the restart target.

**Sizing notes.** There is no block cache or write buffer, so
`machine_index_budget` and `block_cache` are v2 terms. Partitioning's
resident-bytes open-budget term (`partition_resident_budget`, §7.1 there)
caps the open set by evicting on Σ resident bytes against `machine budget ÷
processes_per_machine`. v1 supplies the measure:
- **Hook C11, `resident_bytes()`**, an O(1) atomic counter on `LiveIndex` and
  `GinIndex`, updated on insert, replace, forget, clear and load. Today's
  `sizes()` returns entry counts, not bytes, and walks the whole map under its
  read lock on every call (`index/mod.rs:305-317`);
- plus the filter's `bytes()` (`filter/mod.rs:893`);
- plus in-flight load staging and audit scratch copies (§4).

Net of the `_flt.db` it replaces, a snapshot adds ~64-110 MB per partition on
disk: ~0.26-0.45 TB per shard, ~1.6-2.7 TB per machine of six. One more file
per partition than today (`.ixs` replaces `_flt`, plus `.ixm`), one provider
fewer while open (fd term 10, §1).

## 10. Backup, replication, sharding, migration

- **S3 backup and restore** exclude `.ixs`, `.ixm`, `.ixs.tmp`, `.ixm.tmp`
  (a fuzzy walk could pair a `CLEAN` with later data) and include `rdb.ixe`. Restore
  rebuilds.
- **Replication** (statement or Raft row images) applies through the write
  path and the gate; each replica snapshots at its own clean points, and a
  follower's cold first apply ([sharding §9.4](sharding.md#94-follower-apply))
  loads a clean snapshot, which is why the follower window can follow the
  leader's (§9). A reseed by base copy rebuilds.
- **Sharding relocation and range moves** copy without `.ixs` and `.ixm`; the
  target rebuilds. Adoption of copied snapshots is v2.
- **Enabling.** Cargo feature `persistent_indexes`, default list. The filter
  rule applies to every table from phase 1; index sections need
  `index_storage = snapshot` (default after phase 4's gate).
- **Downgrade.** Phase 0 ships `incompat_features`, a root file of format
  flags; every later binary refuses, loudly, a flag it does not know, and the
  known set is feature-gated. `index_store_v1` is set durably **before the
  first `.ixm` or `.ixs` is created** (RV5), not at a first data write: a
  read-only open can publish under §3 rule 2, and a phase-0 binary, which has
  no gate, must refuse that directory. Pre-phase-0 binaries cannot be fenced.
  But each recreates `_flt.db` at open, which v1 treats as evidence: the
  proof fails and the table rebuilds (§4, §5). `rasterizeddb index-store
  disable` deletes every `.ixs` and `.ixm` and clears the flag.
- **File lists.** `index_store::owns(name)` matches `.ixs`, `.ixs.tmp`,
  `.ixm`, `.ixm.tmp`, for drop's `sweep_files` and the partition reaper (partitioning
  §12); rename and move deliberately do not copy them. `rdb.ixe` is named
  in drop-directory, mirroring and the S3 walk. Guard tests read the module's
  list, never a hand copy, and **reopen** a renamed table.
- **Size reporting and knobs** (RV21), phase 1: `relation_size` and
  `pg_total_relation_size` (`catalog_views.rs:1184-1206`), introspect's
  `filters` column (`introspect.rs:447`) and rebalance's `table_bytes`
  (`database/mod.rs:1584`) stat the `owns()` files instead of `io_filters`.
  `filter.checkpoint_interval_secs` and `--filter-checkpoint-secs`
  (`filter/settings.rs:147`, `main.rs:143`) are accepted with a deprecation
  notice and do nothing. Tests that assert the old path are rewritten:
  `tests/s3_backup_end_to_end.rs:1794-1799` (expects a `_flt.db`),
  `core/downgrade_tests.rs:121-131` (`checkpoint_filters()`), and the
  checkpoint cases of the `rasterizeddb_filter_tests` crate.

## 11. Test harness: power loss, not SIGKILL

SIGKILL keeps the page cache: it cannot lose a staged-but-unsynced outcome
(N7), cannot lose an appended-but-unsynced `DIRTY`, and cannot keep a write
while losing the `DIRTY` before it. v1 tests use **crash images**, built in
process as `core/database/cross_dir_commit_tests.rs` does: data files as of
their last fsync, and each log cut at the length of its last **completed**
`fdatasync`. `sync_audit` records both the issue and the completion of each
sync. Bytes between the last completed sync and an in-flight sync's issued
length are unsynced pages like any other, kept or dropped per seed below.
Cutting at the longest issued length instead would treat a sync still in
flight as done, and a write issued while `DIRTY`'s fdatasync was still running
would always pass. Extended so a "`DIRTY` after first write" bug is caught,
not masked:
- **Unsynced pages randomly kept or dropped, per page, seeded.** At each sync
  of a watched file the harness keeps a shadow copy (bounded by
  `MAX_SCENARIO_BYTES`). A file's image is its shadow with each differing
  4 KiB page independently kept (current bytes) or dropped (shadow bytes, or
  zeros past the shadow's length), and a length chosen between synced and
  current. Logs get the same past their cut, so a kept page after a dropped one
  is a torn tail recovery must stop at.
- **Keep probability per seed**: 0, 1, 0.5, random. Which seeds kill which
  mutation (RV24): "`DIRTY` without fsync" and "first write issued
  concurrently with `DIRTY`'s fdatasync" need a seed that loses the `DIRTY`
  bytes and keeps an acknowledged write: p = 0 or random, or p = 1 with the
  log's length cut at its last completed fdatasync. "`DIRTY` after the write,
  before commit" is invisible to every crash image on WAL'd writes: an
  in-place write is only a log record until commit (`file_sync.rs:1581-1610`),
  and an append changes a length. The census and the `sync_audit` order pin
  it, not the twin.
- **Directory operations** after the directory's last fsync (create, rename,
  unlink) are kept or reverted per seed, recorded by test hooks in the
  publish path, the unlink fallback, the `Unknown` log rewrite (RV12),
  marker-log compaction, the `_flt.db` evidence step and `.tmp` landing. An
  unhooked rename is always kept by images built from `read_dir`.

**Length-preserving mutations are required** (RV26). The identity's length
checks reject a snapshot after any INSERT or relocating UPDATE, so an
append-only scenario passes even with no `DIRTY`. **Every failpoint whose
mutation is "a write without `DIRTY`"** (first-write, `clean_fsync_fails`,
`marker_rot_after_clean`, `ixm_read_eio_at_open`, `unknown_rewrite_after_first_write`,
`ticketless_write_publishing`, the ENOSPC one) runs four variants: an
acknowledged in-place UPDATE of an indexed key (a test knob forces the fast
path), cut after the commit's in-place apply; a vacuum forget with filter
clear; `neutralize_aborted`; and a DELETE as a control.

**Oracles** (RV9, RV11, RV27). Raw entries are not comparable: live
structures hold history a rebuild lacks (§4 Audit), and a rebuild re-adds
versions vacuum forgot. So:
- **Answers** (`synchronous_commit=on`): the twin, every index answer equal. A statement that returned
  an error or was in flight at the cut may survive or not: its `Committed`
  record can be durable through another session's root sync
  (`transaction.rs:907-911`). A large UPDATE or DELETE can also survive in
  part: it commits in batches once the log is due for a checkpoint
  (`should_break_transaction`, `table.rs:4706-4720`, "atomic per batch"). So
  ambiguity is tracked **per committed batch**, and the harness fixes **one
  state per ambiguous batch per run** (P27), read from the recovered rows by
  an unprunable scan and applied to the twin; every index answer must then
  match. A per-query choice would let a stale load pass, `WHERE k = k_new`
  returning nothing matching "not survived" and `WHERE k = k_old` returning
  nothing matching "survived". The strict claims ride on the build counter.
- **Superset**: wherever a snapshot loads, §4's containment check against a
  rebuild from the recovered rows, over slots not reclaimable under the
  recovered status log. It catches the UPDATE variant and any load that drops
  entries a query did not exercise.
- **Forget, filter clear and `neutralize_aborted`** only remove entries or
  codes no snapshot can see, or rewrite rows into what visibility already
  concluded (`vacuum.rs:981-998`, `:1074`, `:1817-1826`). A pre-mutation
  snapshot stays a superset, so no post-crash oracle can see their missing
  `DIRTY`. They are pinned by the census (V3) and **`capture_race`**: capture
  parked between blocks, the mutation run, capture resumed; the journal must
  show the seal cancelled (optional) or the mutation queued (mandatory).
  Mutations: ungate forget; ungate the filter clear.
- **Pruning quality** (R12). Codes left uncleared only cost pruning, so the
  twin and superset pass them. After a clean reopen and one full vacuum tick,
  every slot reclaimable under the recovered status log must read `CODE_EMPTY`
  in every planed column, and a probe for a deleted value must prune as many
  zones as on the never-restarted instance. This kills "advance
  `cleared_below` before the clear batches", "first vacuum tick before the
  load" and the `NO_TX` selection mutant (R11).

**Suites** (RV22): `secondary_indexes.rs` and `json_indexes.rs`, each through
(a) a clean close and reopen from the snapshot (load counter moved, build
counter not) and (b) power loss at every failpoint below, 32 seeds in CI,
1,024 nightly. They are compat integration tests over pgwire, built without
`cfg(test)`, and the main model test runs in memory. So the failpoints and
image builder sit behind a test Cargo feature, `index_store_failpoints`, that
`rasterizeddb_compat` enables as a dev-dependency feature, and the suites run
file-backed. **The twin is a separate, never-restarted database outside the
image**, fed only acknowledged statements, with no index and no filter (or
queried with an unprunable spelling), so a filter fault cannot be shared by
both sides. `candidates_are_always_a_superset_of_the_matches` has no files; it
covers only the C3/C9 round trip. Each suite also runs on a second storage
location with its own WAL (in the root, the root log covers outcomes by
accident). Bug (c)'s scenario needs `synchronous_commit=off`;
its oracle is the recovered table scanned with an unindexable, unprunable
predicate spelling. Index use is asserted from `GIN_LOOKUPS`, `PATH_LOOKUPS`,
`GIN_DENSE_LOOKUPS` and the new `KEY_LOOKUPS`. Tests are bounded, clean up when
aborted, and are judged on exit code.

**v1 failpoints**, each a harness-only `failpoint!(name)` followed by a power
cut unless marked. "Twin" means the answers oracle above, with counters
moving; "superset" means the containment oracle. Reordering failpoints are
anchored where the mutant's moved step becomes visible, normally right after
the first data write (RV25).

| Failpoint | Window | After recovery |
|---|---|---|
| `snapshot_before_fsync` | `.ixs.tmp` written, not fsynced | log ends `DIRTY`: rebuild (build counter moved), twin; temp reaped |
| `snapshot_after_fsync` | `.ixs.tmp` durable, not renamed | rebuild, twin; temp reaped |
| `snapshot_after_rename` | renamed, directory not fsynced (kept or reverted per seed) | rebuild, twin. Defence in depth: with `CLEAN` appended before the directory fsync, a reverted rename leaves the old file under the new `CLEAN`, and the identity and checksum rows must reject it |
| `snapshot_after_dir_fsync` | published, no `CLEAN` | rebuild, twin |
| `clean_append_before_fsync` | `CLEAN` appended, unsynced (kept or dropped) | kept: loaded, no rebuild, twin, superset; dropped: rebuild, twin |
| `clean_after_fsync` | `CLEAN` durable | loaded, build counter unchanged, twin, superset |
| `clean_fsync_fails` | `CLEAN`'s fdatasync returns EIO; p = 1 page keep; a write follows before the cut | state was `Unknown`, so the write rewrote the log or unlinked `.ixs` first: rebuild, twin. *Mutation: set `Dirty` on a `CLEAN` fsync error* |
| `ticketless_write_publishing` (test build, backstop in release mode) | a ticketless `GatedIo` write between `PUBLISHING` and unseal; p = 1 | the write waited and took `DIRTY`: rebuild, twin. *Mutation: a sealed write only marks the seal broken* |
| `held_writer_during_cancelled_seal` (no power cut) | a writer cancels an optional seal parked in step 6's fdatasync of a large `.ixs.tmp`, then writes through `GatedIo` while `SEALED` and `CANCEL` are still set | admitted with no panic within one `PUBLISHING` window plus in-flight I/O; the seal never publishes; clean close, reopen, twin (P8). *Mutations: panic on `SEALED` with `CANCEL`; make the write wait for the seal to end* |
| `ticketless_write_parked_in_provider` (backstop in release mode) | a ticketless `GatedIo` write checked before `SEALED`, parked in the inner provider (`land_staged_durably`'s yield) while a seal runs | the seal counted it: it waited or was cancelled, no `CLEAN` over the write: rebuild, twin. *Mutation: `GatedIo` checks with a load* |
| `barrier_root_sync_fails`, `barrier_dir_sync_fails` | the step-4 barrier's root or directory log sync fails | no `CLEAN`; rebuild, twin. *Mutation: capture after a failed barrier* |
| `apply_held_fails_then_shutdown` | in-place UPDATE of an indexed key on a second location; commit marker durable, `apply_held` EIO poisons that directory log; clean shutdown | the step-4 barrier, the one poison check, refuses the snapshot: rebuild after replay, the new key found, twin, superset (RV4, P26). *Mutation: barrier through `sync_pending`* |
| `keep_tail_after_rename_fails` (sites: directory fsync, open, seek, `try_clone`; variant: `truncate_locked` after `set_len(0)`, failing `seek` or `sync_all`) | a keep-tail checkpoint's rename returned `Ok`, then the site fails; a commit follows; cut | the log was poisoned at the checkpoint: the next commit is refused, no append reaches the old inode, the barrier skips, rebuild after replay, twin (Q13, Q14, Q19). *Mutations: dir-sync failure returns `Err` unpoisoned; the writer is replaced but the sync handle left on the old inode; `truncate_locked` leaves `write_pos` stale*
| `lazy_open_fails_after_marker` | a test hook clears `sync_handle` to `None` after an autocommit in-place UPDATE of an indexed key writes its marker; the lazy open fails (EMFILE); another commit's sync covers the marker; idle checkpoint; cut | the failed lazy open poisoned the log, so the barrier refused the snapshot: rebuild after replay, the new key found, twin, superset (R7, Q14). A test counter also asserts that every keep-tail checkpoint installed the handle and that no lazy open ran outside the hook. *Mutations: the lazy open returns `Err` without poisoning; the checkpoint leaves the handle to a lazy open (killed by the counter)*
| `marker_compaction_after_rename` | compacted log renamed, directory fsync not done (kept or reverted) | either log: rebuild, twin |
| `marker_rot_after_clean` | a durable `DIRTY` after `CLEAN` is corrupted, writes follow; crash after the next append's overwrite began | bytes follow `CLEAN` at every instant: rebuild, twin. *Mutation: cut back to `CLEAN`, then append* |
| `dirty_append_before_fsync` | first mutation after a clean reopen: `DIRTY` appended, unsynced; mutation parked, nothing issued | twin (statement unacknowledged); if `CLEAN` is still last, the snapshot loads and is right |
| `dirty_after_fsync` | `DIRTY` durable, first write not issued | rebuild, twin |
| `dirty_enospc_after_first_write` | `DIRTY` hit ENOSPC, `.ixs` unlinked and the directory fsynced, first write issued | the unlink is durable: rebuild, twin. Correct code issues nothing before the directory fsync, so a cut right after the unlink would see no mutant write, and a reverted unlink there correctly loads the unchanged snapshot. *Mutation: issue the write before the directory fsync* |
| `first_write_after_snapshot` | first post-snapshot write issued, four variants; the UPDATE cut after its commit's in-place apply | UPDATE: rebuild, twin, superset; other variants: rebuild or a superset load. *Mutations (UPDATE variant, seeds losing `DIRTY`, keep-probability bullet): `DIRTY` without fsync; first write concurrent with `DIRTY`'s fdatasync; `DIRTY` taken at the UPDATE call site only with the backstop removed. `DIRTY` after the write is the census's; forget and clear are `capture_race`'s* |
| `seal_between_commit_and_failed_sync` | a seal attempted after `commit_written_transaction`, before a failing `sync_own_location` | the seal waited for the abort; the counter refused `CLEAN`: rebuild (build counter), twin with the failed statement in either state. *Mutations: release the ticket at commit; ignore the counter* |
| `ixm_read_eio_at_open` (no power cut) | EIO reading `.ixm` at open; a length-preserving write; fault cleared; abandoned close (no clean point), reopen | state was `Unknown`, so the write rewrote the log: rebuild, twin. *Mutation: treat an unreadable log as `Dirty`* |
| `unknown_rewrite_after_first_write` | `Unknown` slow path: rewritten log renamed and the directory fsynced, then the first length-preserving write issued (four variants); anchored after the write, where a reordering mutant becomes visible (RV25, P22) | the rename is durable: rebuild, twin (RV12). *Mutation: issue the write before the rewrite's directory fsync; seeds that revert the rename then load `CLEAN` over changed data, which the twin and superset catch* |
| `flt_evidence_before_ixs_unlink` | v1 open finds `_flt.db` beside `.ixm` after an old binary's in-place UPDATE and vacuum forget; `.ixs` unlinked, `_flt.db` not yet deleted | rebuild, twin (RV5). *Mutations: delete `_flt.db` first; trust `CLEAN` when `_flt.db` reappears* |
| `unknown_flt_delete_order` | as above, but the `.ixs` unlink fails (EACCES), so the gate starts `Unknown`; a later ticket runs the slow path; cut after its first step | the log is durably `DIRTY` or `.ixs` durably gone before `_flt.db` is deleted: rebuild, twin (R9). Variant: the rewrite succeeds and the delete fails with EACCES: that mutation fails, and every later ticket fails too until the delete succeeds, the word staying `Unknown` (Q12). *Mutations: delete `_flt.db` before the rewrite; set `Dirty` once the log is durably `DIRTY`* |
| `vacuum_batch_after_compaction` (no power cut) | a vacuum pass parked between its scan and its first clear batch; VACUUM FULL runs to completion and moves a live row into a scanned dead slot; resume. Variants: a pass with no clear or forget candidates parked in its reader drain, publishing after the compaction; a quarantine (drain timeout forced), then VACUUM FULL, then the next tick; then a batch of reinserts | the epoch moved, so no batch applies and the bound does not advance; every live row is found through a pruned query, the filter twin agrees, a composite-UNIQUE duplicate of the moved row is refused (R2). No live row's bytes change after the reinserts (Q10). *Mutations: drop the epoch re-check; read the start epoch without the gate; same for `forget_reclaimed`; publish without the re-check; `compact()` leaves `quarantined`* |
| `backfill_batch_after_compaction` (no power cut) | the post-crash open-time filter backfill parked with a full pending batch that holds a superseded version's slot; VACUUM FULL runs to completion and moves a live row into that slot; resume | the epoch moved, so the task abandons: no batch, no `clear_unindexed_prefix`, no `set_ready`. Every live row is found through a pruned query, the filter twin agrees, and a composite-UNIQUE duplicate of the moved row is refused (Q9). *Mutations: drop the per-batch epoch re-check; the stale task calls `clear_unindexed_prefix` after compaction left a prefix* |
| `staged_tmp_at_snapshot` | staged `.tmp` bytes present when an idle checkpoint seals; clean restart | snapshot loads (lengths match), twin. *Mutation: skip step 2's landing* |
| `invalidate_after_first_compaction_batch` | VACUUM FULL's first move batch committed | rebuild, twin. *Mutations: `DIRTY` and the epoch bump after the first batch; skip the ticket (the backstop panics; without it, the epoch row rejects)* |
| `mid_vacuum_full_phase2` (no power cut) | ENOSPC after compaction's first committed batch; variant: EIO in the post-compaction backfill after a successful compaction | same process: queries scan, no lookup or pruning counted, twin-equal, a composite-UNIQUE duplicate refused; a DELETE, then a clean close writes no snapshot; reopen, twin. *Mutations: skip `set_ready(false)`; demote per caller; build task ignores the generation; snapshot while demoted; set ready after a failed backfill* |

The suites green through (a) and (b) are owner's invariant 8.

**As built (B15): phase 1's suites.** Phase 1's power-loss suites run in
the core crate (`core::power_loss::phase1_tests`) and over pgwire
(`rasterizeddb_compat/tests/index_store_power_loss.rs`). They drive the
filter and snapshot lifecycle to a crash image at every §11 failpoint that
touches them, in the root and on a second storage location. Each image is
reopened and compared with a twin that never restarted.

- **The feature.** `index_store_failpoints` (core `Cargo.toml`) compiles
  `core::power_loss` outside `cfg(test)` (public, `doc(hidden)`), along with
  every failpoint site (`file_gate::failpoint` and so the seal's, the
  keep-tail site, and the new `apply_held_fails_then_shutdown` site in
  `Wal::apply_held`) and `sync_audit`'s crash-image recording.
  `rasterizeddb_compat` enables it as a dev-dependency feature only, so a
  normal build never carries it (resolver 3). The image API gained
  `image::cut_sink`/`drain` for callers outside the crate.
  `rasterizeddb_core::TEST_ONLY_FEATURES` names the test-only features the
  library was built with. `main.rs` refuses to start, exit 2, when the list
  is not empty, so it refuses `test_tokens` and now `index_store_failpoints`
  too. `cargo test --workspace` still builds the binary with both; it does
  not start. Correction to B14's deviations: the `test_tokens` refusal
  existed since B13. B15 generalises it.
- **The core suite**, one run per placement (`Place::Root`,
  `Place::Second`). The table has no primary key, so the filter alone
  prunes. It holds about 1,200 rows; its per-table `min_table_rows` is 0,
  set before it exists so every open (images included) builds the
  configuration the identity hashes. Without that, the filter is never
  consulted below 4,096 rows and every answer is trivially right.
- **The twin** is a model of the table fed only acknowledged statements. An
  image's unprunable scan (no `WHERE`) must equal one of the point's states.
  Every battery predicate must then answer as that state does: equalities on
  touched rows' old and new values, ranges, `OR`/`AND`, absent values.
- **The superset oracle**: every visible row's own `a`, `b` and `s`
  equalities keep its slot in the filter's candidate mask.
- **The right state**: whether the open loaded (`vouched`) or rebuilt, as
  the failpoint's row says.
- **Bounds**: `RDB_POWER_LOSS_SEEDS` images per cut (default 5, one per seed
  kind) and `RDB_POWER_LOSS_RUNS` runs (default 1). Held bytes plus
  directories stay under 384 MiB. Every directory is a `TempDir`.

| Failpoint / scenario | How it is reached | Must open as |
|---|---|---|
| `snapshot_before_fsync`, `snapshot_after_fsync`, `snapshot_after_rename`, `snapshot_after_dir_fsync`, `marker_compaction_after_rename` | cut at each, on three seals: no marker log; a log ending `DIRTY` with no `.ixs`; an old `.ixs` under the name | rebuild |
| `clean_append_before_fsync` | cut, the same three seals | either |
| `clean_after_fsync`, and a quiescent cut after the publish | cut | load |
| `dirty_append_before_fsync` / `dirty_after_fsync` / the statement's `sync:wal.log` / after it returned (`first_write_after_snapshot`) | the first write from a fresh clean point, in four variants: in-place UPDATE, DELETE, vacuum forget with its filter clear, `neutralize_aborted` | either / rebuild / rebuild for a statement / rebuild if the word left `Clean` |
| `clean_fsync_fails`, then `unknown_rewrite_after_first_write` | the `CLEAN` fsync fails with EIO (the word must be `Unknown`); cut in the next write's rewrite and after it | either / rebuild |
| `barrier_root_sync_fails`, `barrier_dir_sync_fails` | EIO; the seal fails | rebuild |
| `dirty_enospc_after_first_write` | ENOSPC on `DIRTY`; `.ixs` must be gone and the write go ahead | rebuild |
| `invalidate_after_first_compaction_batch` (`rdb.ixe`) | `VACUUM FULL` from a clean point, cut at its 1st, 2nd and 4th `sync:wal.log`; `rdb.ixe` must be in the table's own directory | either (the twin judges), rebuild after it |
| `ixm_read_eio_at_open` | EIO at open (the word must be `Unknown`), a length-preserving write, a quiescent cut, an abandoned close and reopen | rebuild |
| `marker_rot_after_clean` | the durable `DIRTY` after `CLEAN` corrupted while closed; reopen; cut in the next append and after it | rebuild |
| `flt_evidence_before_ixs_unlink` | an in-place UPDATE, then the clean point's stale pair put back beside a `_flt.db` image (a pre-v1 binary's run); cut in the open | rebuild |
| `unknown_flt_delete_order` | as above, with the `.ixs` unlink failing (EACCES); the word must start `Unknown`; cut in the first write's slow path and after it | rebuild |

  A suite run is 54 points and 270 images per placement, about 20 s
  (tmpfs). `RDB_POWER_LOSS_SEEDS=32 RDB_POWER_LOSS_RUNS=4` is the widened
  run.

- **Bug (c) on a second location** (`bug_c_holds_on_a_second_location_under_synchronous_commit_off`).
  The location has its own WAL and its own `rdb.ixe` (a compaction first,
  asserted). Under `synchronous_commit = off`: a DELETE, the vacuum that
  clears its codes (asserted non-zero), three UPDATEs, then a seal with
  every step's cut. An image must hold a **prefix** of the statements and
  answer as that prefix does.
  - Two layers keep it: vacuum's outcome barrier (6bfed18) and the seal's
    barrier. Removing both made 1,672 problems: the undone DELETE's rows
    pruned (`WHERE a = 313` answering nothing where the recovered table
    holds id 527). Each layer alone covers the scenario.
- **Found by it: sync-off ordering across locations, fixed in e72a399.**
  The owner's fix: an in-place overwrite only where the outcome log orders
  it. Before e72a399, an in-place UPDATE on a second location committed
  through that location's log, while every other outcome waits in the
  root's log. So a power cut could keep a later in-place UPDATE and lose an
  earlier DELETE: 29 of 40 images in
  `sync_off_outcomes_survive_as_a_prefix_across_locations`, whose first
  ordering is the oracle's mutation check. With e72a399, 0 of 80. Its
  reverse ordering (an UPDATE on the location, then a root INSERT) is a
  regression guard: an overwriting statement pre-syncs every other
  location's log in `commit_written_transaction`.
- **Named scenarios built here**:
  - `apply_held_fails_then_shutdown`: a held overwrite on a second location
    fails its apply with EIO and poisons that log; the shutdown seal must
    not publish; the restart rebuilds. Since e72a399 the overwrite is a
    DELETE's `xmax` stamp, the only in-place write left there; before it,
    an UPDATE's stale load pruned the new key under the mutation.
  - `staged_tmp_at_snapshot`: staged rows bytes landed by step 2 before the
    capture; a clean restart loads.
  - `retirement_cancels_a_running_seal`: a mandatory seal parked after its
    `.ixs.tmp` fsync. Retirement must set `CANCEL`; the seal must publish
    nothing; the reopen rebuilds. A mandatory seal, because a writer cancels
    an optional one first: an `ALTER` there passed with `retire`'s cancel
    removed.
- **The compat suite** runs over pgwire (sqlx), file-backed, a server per
  image, in the root and on a second location (`STORAGE ADD LOCATION`, then
  `STORAGE MOVE TABLE`).
  - (a) `SELECT rdb_index_checkpoint(...)`, then a clean close and reopen:
    `open_proof::loaded_total` moves, the word is vouched and answers match
    the twin. A write, then an abandoned close: the reopen rebuilds.
  - (b) every seal step on two seals; the first write's `DIRTY` (unsynced,
    durable) and after it; `clean_fsync_fails` then a write; on the second
    location, bug (c) with `SET synchronous_commit = off` on the session.
  - Default 8 seeds per cut (32, the CI figure, through
    `RDB_POWER_LOSS_SEEDS`); 42 points and 336 images in about 25 s.
  - A server's logs are taken out of the process-wide registry when it
    stops. Otherwise the next server at the same image path reuses the
    stopped one's `Wal`, its handles on replaced files and its durable
    position, and recovers the wrong bytes: an acknowledged UPDATE read back
    lost, which looked like an engine bug.
- **Mutations**: each new test was failed by assertion and restored (the
  table in the B15 slice report). `grep -rn MUTATED` is clean.

Deviations, as built:
- **The twin is a model**, not a second database: the same "never
  restarted, fed only acknowledged statements, no filter", with predicates
  evaluated in Rust.
- **Sites not added**:
  - `invalidate_after_first_compaction_batch` is reached through
    `sync:wal.log` cuts inside `VACUUM FULL`, not a site in `compact()`
    (`row/table.rs` is the owner's).
  - `first_write_after_snapshot` and `marker_rot_after_clean` are scenario
    labels over the `DIRTY` sites; the rot is injected while closed.
- **Not built**:
  - `seal_between_commit_and_failed_sync`: it needs a revoked outcome, and
    `outcome_revocations` is process-wide, so one revocation refuses every
    seal of every instance opened before it in the test binary. It needs a
    process of its own (an integration test with the feature).
  - The B10 loom model with `seal_guard`.
  - Vacuum's R11 and P23 (`vacuum.rs`, owner's; pruning quality only), so
    the suites check that the filter narrows, not R12's pruning quality.
  - P33's pending-delete flag (the provider delete reports no error,
    B14).
  - The V8 downgrade cycle on KV and mirrored tables: excluded tables never
    load a snapshot, so the cycle can only show the provider-family delete,
    which B14's tests cover on files.
  - The four length-preserving variants run for the first write, not for
    every failpoint whose mutation is "a write without `DIRTY`". The
    in-place UPDATE variant runs after `clean_fsync_fails`,
    `ixm_read_eio_at_open`, `marker_rot_after_clean` and both `_flt.db`
    cases.
- **The writer-p99 half of RV7** (§3 Cost: commit p50/p99 beside optional
  snapshots of a 3M-row table) and RV18 were not measured. B15 measured the
  open-time half, below.


## 12. Phased plan (v1)

Each phase is safe alone, and safe beside partitioning phase 3 whenever that
lands. Gates are measured on ext4 at 192.168.1.7, never only tmpfs (which
hides disk cost 200-695×). Partitioning phase 3 waits for none of this, but if
it is live when persistent phase 1 ships, phase 1 must include its idle-close
hook (below). Otherwise removing the runtime checkpoint and `_flt.db` would
make every partition reopen backfill its filter from zero, which is worse than
phase 3 alone.

| Phase | Ships | Gate |
|---|---|---|
| **0** | Nothing new trusted. `incompat_features`; C5 (versions, vectors incl. navigation, coverage, `CHAR` property test, xxh64 move, gin items in memory through `ItemFeed`, under rapidhash V3 since `ITEM_DERIVE_VERSION` 2, `KEY_LOOKUPS`); C6; C7; C10 (`Proof` mutator signatures, `IndexView`, the `test_tokens` mint for benches and `rasterizeddb_filter_tests`); filter derivations (`FILTER_DERIVE_VERSION`, vectors, §8). **Today-bug (a) with (d)**: demotion refused inside `TableFilters`, generation-checked readiness, no runtime checkpoint while demoted, compaction success only on an `Ok` backfill (§6). **The checkpoint error bug**: error-returning I/O, `disk_dirty` cleared only after success. N26: fail-stop or the counter. Reload (§7) on the table-lock manager: four modes with the ProcSleep grant rule and a weak-mode fast path, `table_for`/`schema_view` with a private `tables` map, autocommit owners before the first lock with `owner_alias`, one wait in the wait-for graph with the owner-first victim rule, cancellable and bounded by `lock_timeout` (real, default `0`), abort on error in a block, Execute's shape repair on every Execute with `shape_epoch` and the generation bump after the swap, keys-first shadow DDL, sidecar writes inside the reload, `forget_pause` after the lock, ALTER rewrites as one reload keeping each version's visibility, retirement only after AE, and the retired `VacuumService` joined; one `LockOwner` per statement for every sub-execution, O begun in `TransactionManager` and ended on every exit path, no `FROZEN_TX` lock (Q1, Q5); the owner-first victim rule never picking an autocommit reader (Q6); `schema_view` with its lock-free stats accessor (Q3); the per-session shape-change mode (Q2); `shape_epoch` from a database-wide counter (Q7); the DDL's complete lock set in step 1 (Q8); metadata-only shadow ADD COLUMN (Q4); the driver gate (§7) in both modes before W3 merges. **Today-bug (e)** and the slot epoch on every deferred slot- or offset-addressed writer: vacuum batches, free-space publish and quarantine, `BuildToken` batches (§2, Q9, Q10). `wal.rs`: every `commit_through` error poisons, and any failure after the keep-tail rename or after `truncate_locked`'s `set_len(0)` poisons (§3 step 4). The power-loss harness (issue and completion in `sync_audit`) with the suites through clean restart and crash images against today's rebuild. (e) rebuild rate, cold, for a bigint PK, `(tenant_id, id)` and a hash index at 1.5M and 12M rows | baseline green incl. `mid_vacuum_full_phase2` and its backfill variant; V10's reload cases, extended protocol included, each under a 10 s harness bound; the driver gate; point-SELECT and bigint-PK INSERT p99 within noise of today on ext4; `keep_tail_after_rename_fails`, `lazy_open_fails_after_marker`, `vacuum_batch_after_compaction` with its no-batch and quarantine variants, `backfill_batch_after_compaction`; C10's doctest pair and source test; benches run with `--features test_tokens` |
| **1** | **Gate and filter, every table**: `WriteGate` (packed word), `.ixm`, `Gated<…>`, `BuildToken`, `GatedIo`; FILTER-only snapshots through `serialize_sealed`; seal with writer preemption, `.tmp` landing, barrier, publish; shutdown plan, `rdb_index_checkpoint`, plain-table idle checkpoint; **if partitioning phase 3 is live, its idle close as a FILTER clean point** (otherwise partitions keep a close-time filter checkpoint until this ships); `_flt.db` deleted through the provider family at every open, as evidence beside `.ixm`; `index_store_v1` before the first `.ixm`; `cleared_below` persisted and ticket-free empty vacuum passes; session termination, then vacuum, replication and `flush_loop` stopped, before shutdown seals; `neutralize_aborted`'s one ticket per pass; size reporting and deprecated knobs (§10); excluded tables backfill at open; backfill rows and seconds logged; runtime checkpoint removed | every §11 failpoint for the filter; loom gate model; census test (V3); bug (c)'s scenario on the second location; no backfill after clean reopen, including after vacuum clears and a full vacuum tick, with the pruning-quality check (§11); an open performs zero `.ixm` writes; INSERT p99 on a bigint-PK table during the post-crash rebuild, measured and reported (RV18); one `DIRTY` fsync per writing session (`sync_audit`); writer p99 during an optional snapshot of a large plain table within noise of no snapshot, on tmpfs **and** on ext4 on a consumer disk, both reported (P12) |
| **2** | **Index sections** (B-tree, hash, path) behind `index_storage = snapshot`: C3, C9, full identity, load at routed open, fallback, audit (Clean-only, in-place rebuild on mismatch), `rdb_index_check`. Tables with gin wait for phase 3 | suites through (a) and (b); clean reopen of 1.53M rows × 3 indexes under 0.3 s and under 10% of (e) (**measured 0.23-0.33 s, 18-24%; accepted by the user 2026-10-25, §4**); RSS after load within noise of after rebuild; a version bump followed by two read-only reopens moves the build counter once; audit with concurrent INSERT/UPDATE (mutation: swap the side build); an injected dropped entry, audit, clean close and reopen moves the build counter |
| **3** | **GIN sections** once 99's `gin.rs` work settles | `json_indexes.rs` through (a) and (b), dense gin included; `ITEM_DERIVE_VERSION` bump rebuilds once, then loads; forget, clean close, reopen: the superset check passes and `sizes()` equals the live sizes before the close (a rebuild re-adds forgotten versions, RV11); load, forget, compact: `live` never wraps (RV19) |
| **4** | **Partitioning phase 3 hooks**: index sections on idle close with the bandwidth bucket and the evictor's clean-victim preference; load at routed opens with `load_wait`; fan-out opens read the FILTER section only; C11 `resident_bytes()` feeding `partition_resident_budget`; load semaphore; default `snapshot` | first-touch p99 of a clean partition under 0.5 s cold, asserted so the scan-first behaviour would fail it; 10⁴ open/close cycles, no fd or file leak; RSS tracks the open set by `resident_bytes`; snapshot MB/s at the measured window; shutdown within `shutdown_deadline`; §16 counters exported |

**Phase 2, measured (B18; tables and method in §4, "Measured (B18)").**
A clean reopen of 1.5M rows × 3 indexes (a bigint primary key, `(tenant_id,
id)`, a hash index on a 33-byte email): load 0.329 s cold and 0.278 s warm
on ext4 (`/var/tmp`, a consumer NVMe under `/`), 0.266 / 0.262 s on tmpfs
(which hides read and fsync cost), 0.303 / 0.328 s on fuseblk; the rebuild
re-measured beside it, same binary and data, 1.28-1.45 s. 20-24%: **the
gate is not met** (under 0.3 s only on tmpfs and warm ext4; under 10%
nowhere). 12M rows on tmpfs: 2.31 s against 12.30 s (19%). RSS after a
load is about half a rebuild's (404 against 684 MiB), not "within noise".
The load is bounded by `core/index`'s installs; §4 lists what would close
the gap. Not measured on 192.168.1.7 (§12's venue): it needs the owner's
leave.

## 13. Invariants and the tests that pin them

Each mutation must fail its test; afterwards grep for `MUTATED` and rerun with
the restore. Fix-confirming tests are first shown failing on the old code. The
full workspace is built before shared suites, not `check --lib`.

| # | Invariant | Enforced by | Test *(mutations)* |
|---|---|---|---|
| V1 | Lookup ⊇ true candidates after any open | proven-clean snapshot or rebuild | suites through (a) and (b), twin plus superset oracle. *(Load when the log ends `DIRTY`; drop a section or `UNKEYED`; skip an identity row; C3 keeps forgotten gin slots)* |
| V2 | `DIRTY` durable before the first post-snapshot write is issued (T1) | single-flight fdatasync; packed gate word; tickets held until the outcome is final and post-commit work done | `dirty_*`, `first_write_after_snapshot`, `unknown_rewrite_after_first_write`, `seal_between_commit_and_failed_sync`; census and `sync_audit` order (the only check for a `DIRTY` after a WAL'd write, §11); loom model of ticket, seal, `CANCEL` and `GatedIo`, asserting no ticket held while `Clean`. *(No fsync; append after the write; write concurrent with the fsync; background `DIRTY`; ticket as a plain load; `PUBLISHING` CAS ignores the count; second RMW ignores the state or `SEALED`; release the ticket before deferred applies or at commit)* |
| V3 | Every mutator passes the gate (T2) | C10 `Proof` in every mutator signature, tokens constructed only inside the three mints (crate-wide source test, R6); `GatedIo` registers each write and panics in tests | **census** (RV23): each mutator of §2, including `VacuumService`'s, runs from its **own fresh clean point** (clean reopen or `rdb_index_checkpoint`); the gate's test journal records ticket acquisition, each in-memory mutation at the raw mutator (which has the proof in hand) and each write issued; assert a ticket with a durable `DIRTY` preceded every mutation and write; a reopen followed by a vacuum pass with nothing new to apply records no ticket (RV2); `capture_race`; suites with the backstop armed; C10's doctest pair and three-part source test; ENOSPC on `DIRTY` with EACCES on the unlink: the statement fails, the data file is unchanged. *(Ungate vacuum forget, filter clear, sequence, replication apply, `.tmp` landing, one at a time; mint a `BuildToken` for a ready structure; drop the proof parameter; add a `pub(crate)` mint in `gate.rs`; derive `Clone` on `WriteTicket`; add a proofless `pub fn` mutator to `LiveIndex`; mint in a `gate` child module; a callback mint (`with_build_token`) in `gate.rs`; a `Deref<Target = WriteTicket>` guard; `ptr::read` of a ticket; a mint inside `tokio::select!` in `vacuum.rs`; a `type` alias or `use … as` rename of `WriteTicket`; a proofless `pub(super)` or trait-impl mutator; a descendant module writing `TableFilters.columns`; an `unsafe` generic `dup<T>` on the stored-ticket field; call `test_mint` from non-test code; re-clear empty codes under a ticket; advance `cleared_below` before the clear batches; first vacuum tick before the load)* |
| V4 | Gate state is the marker log's (N21) | `Clean`/`Dirty`/`Unknown` from the last good record; `Unknown` on unreadable log or failed `CLEAN` sync | reject by version, write in place, revert, reopen: rebuild; `ixm_read_eio_at_open`; `clean_fsync_fails`. *(Start `Dirty` when the proof fails; unreadable log as `Dirty`; `Dirty` after a failed `CLEAN` sync)* |
| V5 | Identity checked against data (T3) | §4 | corrupt each field; DROP + CREATE under one name; ALTER rewrite. *(Skip each row)* |
| V6 | Publish: temp, fsync, rename, dir fsync, then `CLEAN` + fsync (T3); the log never shrinks to end at `CLEAN` | §1, §3 steps 6-7 | `sync_audit` order asserted at every publish; `snapshot_*`, `clean_*`, `marker_*`, `ticketless_write_publishing`. *(`CLEAN` before dir fsync; rename before file fsync; `CLEAN` unsynced; cut back then append)* |
| V7 | Only a quiescent, durable, ready state is captured, and a published one stays unwritten | seal, `.tmp` landing, poison-checking barrier, eligibility, revocation counter, `PUBLISHING`/`CANCEL` with the count in the CAS | open writing transaction skips; writer arriving mid-capture cancels; a writer arriving during step 6's fdatasync of a large `.ixs.tmp` proceeds within one `PUBLISHING` window plus in-flight I/O, and its `GatedIo` writes are admitted without a panic (RV7, `held_writer_during_cancelled_seal`); a mandatory shutdown seal beside a running `VacuumService` and a follower apply: neither re-dirties the published snapshot (P30); `apply_held_fails_then_shutdown`; bug (c)'s scenario; failed VACUUM FULL then close writes nothing; injected `Committed`→`Aborted` skips; `staged_tmp_at_snapshot`; `barrier_*`; `keep_tail_after_rename_fails`, `lazy_open_fails_after_marker` (R7, Q13, Q14); the RV7 device measurement (§3 Cost). *(No seal; no barrier; unready index; ignore counter; no landing; a `CANCEL`-setting writer waits for the seal to end; barrier through `sync_pending`; the lazy open returns `Err` without poisoning; dir-sync failure after the keep-tail rename returns `Err` unpoisoned)* |
| V8 | Filter trusted only under the same rule (T4) | FILTER section via `serialize_sealed` with `cleared_below`; `_flt.db` deleted through the provider family at every open and treated as evidence beside `.ixm`; no runtime checkpoint | filter twin, distinct values, pruning asserted, codes differing both ways, through (a) and (b); vacuum clears then clean reopen and a full vacuum tick: backfill counter unchanged, no `.ixm` append (RV2); downgrade-upgrade-downgrade cycle with an in-place UPDATE and a vacuum forget under the old binary, asserting a rebuild, on a file, a KV and a mirrored table (RV5, RV20); `flt_evidence_before_ixs_unlink`, `unknown_flt_delete_order` (R9); pruning quality after a clean reopen and a full vacuum tick (R11, R12); a table `<t>_flt` refused beside `<t>`; a legacy pair `t` and `t_flt`, created in both catalogue orders and with `t_flt`'s schema unreadable, keeps every row of `t_flt` through reopen (P19); the audit passes after concurrent inserts and in-place updates, with no `rdb_index_snapshot_mismatch_total` (P18). *(Decide legacy ownership from the live map; compare raw filter codes in the audit; Trust `_flt.db`; keep the runtime checkpoint; persist `persistable_valid_upto`; unlink only at the first open; unlink only the primary's copy; ignore a reappeared `_flt.db`; delete `_flt.db` before the `Unknown` rewrite; select clear candidates by `should_clear` alone)* |
| V9 | Renumbering invalidates first; nothing re-enables a demoted structure | ticket, epoch, demotion at source, generation, `Ok`-only backfill (§6) | `invalidate_after_first_compaction_batch`, `mid_vacuum_full_phase2` incl. its backfill-EIO variant; a mandatory seal beside VACUUM FULL beside a `neutralize_aborted` and forget sweep delays no reader beyond the seal's step-1 wait (RV16, P24); `vacuum_batch_after_compaction` (R2, Q10), `backfill_batch_after_compaction` (Q9). *(Apply a deferred clear or forget batch, a free-space publish or a `BuildToken` batch without the epoch re-check; `compact()` leaves `quarantined`; Demote after the first batch; per caller; ignore generation; ready after a failed backfill; ticket inside `compaction_gate.write()`; neutralize ticket per batch under `compaction_gate.read()`)* |
| V10 | One instance per file set; retired never mutates, snapshots or returns; DDL takes AE as PostgreSQL does and writes nothing before it is granted; Describe never waits; a client never decodes against a stale shape | §7, §2 ticket ownership and word continuity | CREATE INDEX during bulk INSERT … SELECT then clean reopen, every row found; concurrent DDLs; 55P03 on timeout, nothing to statements, no declaration after reopen; ADD UNIQUE during a long writer; DROP with queued waiters (42P01, no deadlock); rename failing after retirement; a reload during a long `neutralize_aborted` sweep: no old-instance write after the new instance's `CLEAN` (RV14). **Under `lock_timeout = 0`, each case under a 10 s harness bound:** (1) own family: two INSERTs then CREATE INDEX; INSERT, SAVEPOINT, INSERT, CREATE INDEX; the ROLLBACK TO and RELEASE variants; `BEGIN; INSERT; ALTER TABLE … ADD COLUMN; COMMIT` (RV1, P2). (2) **R1 over the extended protocol**: A runs `BEGIN; INSERT INTO t` through Parse/Bind/Execute; B's autocommit CREATE INDEX, ADD COLUMN, DROP INDEX wait; A sends a new SELECT and a new `UPDATE t SET x=$1 WHERE id=$2` (Parse, Describe 'S' with inferred OIDs, Bind, Describe 'P', Execute): each Describe answers within 100 ms, both finish, COMMIT, B finishes, no 40P01 or 55P03; again pipelined JDBC-style (Parse/Bind/Describe/Execute/Sync in one write) and sqlx-style (Parse/Describe/Sync, then Bind/Execute/Sync). (3) A detached Describe and a block Describe holding nothing on `t`, during a pending AE: both answer within 100 ms with the old shape; Execute waits, and carries a RowDescription only if the shape changed (ADD COLUMN yes, CREATE INDEX no). (4) A prepared statement across ADD COLUMN, DROP COLUMN and INT to BIGINT, run three times after, in both modes: in `rowdescription` mode every Execute carries the RowDescription until the client re-describes and never 0A000; in `error` mode each stale statement gets one 0A000 and the driver re-prepares; decoded **values** (not names) equal a twin's, `PREPARED_RUNS` does not move on the first run after; a real sqlx `query_as` loop across the ALTER (the existing `rasterizeddb_compat/tests/ddl.rs` check, one re-execute and names only, is not enough). (5) Describe during a rewrite (failpoint between drop and create): old shape, never 42P01; a SELECT during ADD COLUMN waits, never 42P01, and a block INSERT that commits while ADD COLUMN waits survives (P3). (6) Catalog views and introspection (sqlx describe, JDBC `getColumns`) during an AE: immediate; `SELECT relname, reltuples FROM pg_class` and `pg_stat_user_tables` during an AE held behind an idle-in-transaction reader answer within 100 ms with the old instance's figures (Q3). (7) `INSERT INTO t SELECT FROM u` against a CREATE INDEX on `u` from a block that holds `t`: exactly one 40P01, to the DDL. (8) Two blocks each write `t` and each run CREATE INDEX, and on two crossed tables: one 40P01; the victim's client then sends nothing; the survivor finishes within `DEADLOCK_TIMEOUT` plus 2 s; the victim's next statement gets 25P02 and its ROLLBACK succeeds (R3). (9) `BEGIN; UPDATE t … WHERE id = 1; CREATE INDEX ON t(x)` against an autocommit UPDATE of row 1: one 40P01, to the DDL, no 40001 (P1). (10) An autocommit join over `t1` and `t2` with crossed DDLs: no 40P01. (11) Shredded mode: two autocommit sessions, and two blocks that have each already written a document, insert documents with new keys into one shredded column: all succeed, zero 40P01; one INSERT of `[{"a":1},{"b":2}]` does not wait on itself; an idle block that read a document, an autocommit new-key INSERT and an autocommit SELECT of the column: the SELECT does not wait (R4, Q4). (12) `BEGIN; INSERT (own row); DELETE a committed row; ALTER TABLE … ADD COLUMN; ROLLBACK`: other families' rows survive, the deleted row is back, the own row is gone, and a reader between the swap and the ROLLBACK sees every committed row (R5). (13) A queued Execute with `lock_timeout = 1s` gets 55P03 while its Describe succeeds; `statement_timeout = 1s` and `pg_cancel_backend` give 57014; a second DDL with `lock_timeout = 5s` behind an unbounded wait gets 55P03; `pg_cancel_backend` ends a DDL stuck behind an idle-in-transaction reader, no declaration after reopen; shutdown during a wait completes within `shutdown_deadline` (P4). (14) The driver gate (§7). (15) One owner per statement: an autocommit derived-table join `SELECT * FROM t1 JOIN (SELECT * FROM t2) d ON …`, a `WITH … SELECT`, and `SELECT … FROM pg_class JOIN t1`, each against a pending CREATE INDEX on the inner table: the statement finishes, then the DDL (Q1). (16) A reader past `max_lock_restarts` in a cycle with a block running `LOCK TABLE t2, t1 IN ACCESS EXCLUSIVE MODE`: the block gets the 40P01, never the reader (Q6). (17) Prepare a NUMERIC SELECT, DROP and CREATE `t` with another scale, re-execute: correct values, `PREPARED_RUNS` unchanged (Q7). (18) DROP of a shredded parent while a block holds its shadow: the DROP waits in step 1, and 55P03 or `pg_cancel_backend` ends it having written nothing; nothing waits after retirement (Q8). *(No AE; reinsert retired; retired snapshots; sidecar before the lock; a per-instance gate; no `alive` check between neutralize batches; Describe through `table_for` or AS under `FROZEN_TX` (case 2 hangs); a held lock re-requested queues behind a waiter; a FROZEN_TX waiter holding a lock; missing `owner_alias` on a retry attempt; readers hold and wait; a reader restart without a bound; youngest victim ignoring the owner-first rule; victim not aborted until ROLLBACK; AS released at statement end at REPEATABLE READ; Execute updates the client's shape (today's `pgwire.rs:2778`); the backstop sends 0A000; `shape_epoch` read before the lock; generation bumped before the `ArcSwap` store; shadow DDL per element; rewrite writes committed rows under the caller's id; rewrite reads before the lock; reload open reinitialises the word; the wait ignores `cancel::tripped()`; retire before AE is granted; retirement sets `CANCEL` with `fetch_or` (loom, R8); a derived body under `FROZEN_TX`; `cte_tx` a second owner not aliased to O; O never begun; O not ended on cancel; an autocommit reader chosen as victim; a catalog builder through `table_for`; `shape_epoch` restarting per instance; a shadow-chain lock requested after retirement; shadow ADD COLUMN under AE)* |
| V11 | Encodings and derivations frozen | C5, filter derivations (§8) | vectors, sequence and bloom vectors, coverage (C5's walk, and the filter's exhaustive `DbType` and `SargOp` matches, RV10), recording feed test. *(Make `DATE` indexable without vectors; change `STRING_BOUND_PREFIX` without a bump; `Ge` zone test through `Greater`; One escape byte; `1.0` rendering; `Either` parse; ahash in memory; `-0.0` or NaN normalisation in `canonical_hash`; NaN order in the zone comparator; bloom `SALT` or sub-block formula; plane word order swapped consistently in `write_slot` and the kernels)* |
| V12 | Failure means rebuild, never a wrong answer or an unavailable table | load checks, error-returning I/O, unlink fallback, audit invalidates durably | bit flips per section; EIO; ENOSPC on `DIRTY` (unlinks, write proceeds); ENOSPC in publish (no `CLEAN`); `dirty_enospc_after_first_write`, `apply_held_fails_then_shutdown`; injected dropped entry found by the audit, then clean close and reopen rebuilds; an excluded KV table whose `_flt.db` delete hits a transient error at open accepts a later write (P33). *(Excluded table refuses writes until reopen; Empty index on checksum error; `CLEAN` after failed rename; fail the open; swap the audit rebuild in memory only)* |
| V13 | Files in the right lists | `owns()`, explicit `rdb.ixe`, names no table file can take, stem from the physical name (§1) | rename and drop guards that reopen; reaper regex; tables `t`, `t_ixs`, `t_ixm`, `t.ixs`, `rdb_ixe`, `a.b` and `ab` side by side through publish, marker compaction, open, drop and reopen, every row of each kept; a crash leaving `.ixm.tmp` is reaped and swept by drop; `relation_size` counts `owns()` files. *(Copy `.ixs` on rename; miss `.ixs.tmp` or `.ixm.tmp` in drop; name the snapshot `<t>_ixs.db`; name the epoch log `rdb_ixe.db`; stem from `schema.name`)* |
| V14 | Downgrade fails loudly | feature-gated `incompat_features` | build without the feature refuses a v1 directory |

### V10's reload cases, as built (B8)

Every case runs with `lock_timeout = 0` (each session checks `SHOW
lock_timeout`) under a 10 s harness bound. New tests are in
`rasterizeddb_compat/tests/v10_reload.rs` unless named otherwise; each new
one was mutation-verified.

| Case | Test | Mutation it fails |
|---|---|---|
| 1 | `case_1_own_family_never_waits_on_itself` | an owner's own modes conflict (hangs) |
| 2 | `case_2_r1_over_the_extended_protocol` (CREATE INDEX, ADD COLUMN, DROP INDEX × one-by-one, pgjdbc, sqlx framings) | rule (b) off (the DDL gets 40P01); writes take no ROW EXCLUSIVE |
| 3 | `case_3_describe_during_a_pending_access_exclusive` | the skip path always taken (no RowDescription after ADD COLUMN) |
| 4 | core `shape_repair_tests` (B7; B8b adds `auto_refuses_a_stale_statement_once_then_repairs_it`); compat `prepared_shape_change`; `driver_matrix::shape_change_mid_prepare_through_each_driver_in_both_modes` (B8b: `rowdescription`, `error` and the default `auto`) | (B7's); the skip path always taken (sqlx decodes `WRONG`); B8b: `auto` resolved as `error` always (sqlx never heals), as `rowdescription` always (pgjdbc's and npgsql's replays diverge from PostgreSQL 17) |
| 5 | core `ddl_rewrite_tests::a_block_insert_committed_while_the_alter_waits_survives` (B5); `case_5_describe_and_select_during_a_rewrite` | reads take no ACCESS SHARE |
| 6 | core `schema_view_tests` (B3a); `case_6_catalog_reads_during_a_pending_access_exclusive` | the catalog's figures read through `table_for` (hangs) |
| 7 | `case_7_insert_select_against_a_blocks_create_index` | the youngest member is the victim; R3 off |
| 8 | `case_8_two_blocks_create_index_one_victim` (one table, crossed tables) | R3 off (the survivor waits for the victim's client) |
| 9 | core `block_error_tests::a_cycle_through_a_conflict_retry_and_a_ddl_fails_only_the_ddl` (B6) | (B6's) |
| 10 | `case_10_autocommit_join_with_crossed_ddls` | the youngest member is the victim (the join gets 40P01) |
| 11 | core `tests/shredded_shadow_ddl.rs` (B5) | (B5's) |
| 12 | core `ddl_rewrite_tests::a_rewrite_keeps_every_versions_visibility` (B5) | (B5's) |
| 13 | `case_13_bounds_and_cancellation`, `case_13_cancelled_ddl_declares_nothing_after_reopen`, `case_13_shutdown_during_a_wait`; `driver_matrix::a_lock_wait_is_cancelled_through_each_driver` | the wait ignores `lock_timeout`; the wait ignores `cancel::tripped()`; (shutdown: a harness bound, no engine mutation) |
| 14 | `driver_matrix` (six tests), `wire_replay` (five) | see below |
| 15 | core `owner_tests::every_piece_of_a_wire_statement_runs_under_one_owner` (B2), `owner_tests::a_granted_statement_finishes_before_a_ddl_queued_behind_it` | a derived body under a fresh owner (hangs) |
| 16 | `case_16_reader_in_a_cycle_is_never_the_victim` | the youngest member is the victim |
| 17 | core `shape_repair_tests::a_learned_parse_is_rechecked_after_the_lock` (B7) | (B7's) |
| 18 | `case_18_drop_of_a_shredded_parent_waits_and_writes_nothing` | DROP's three lock sites under ACCESS SHARE (the drop goes ahead; the debug assertion in `drop_table` stops it) |

Deviations, as built:
- `pg_cancel_backend` is not implemented; case 13 and 18 cancel with the
  protocol's CancelRequest, which reaches the same `cancel::tripped()`.
- There is no `shutdown_deadline`; the server stops its runtime with a
  2 s bound, and case 13 checks a lock waiter neither hangs nor answers.
- Case 7's waiter meets the block through a uniqueness conflict (the
  block's uncommitted key), the one edge from an INSERT … SELECT to a
  block that holds `t` in ROW EXCLUSIVE only.
- Case 16: reader restarts (`max_lock_restarts`) are not built, so every
  reader waits holding its set with edges; the reader holds `t1` while it
  waits for `t2` (sets are taken in name order, each held before the
  next).
- Case 5 over the extended protocol: a Parse that names the column an
  ADD COLUMN is adding answers 42703 at once, where PostgreSQL's Parse
  would wait for the ALTER and succeed (Describe takes no lock, §7). The
  simple protocol's SELECT waits and reads the new shape.
- The doc's "within 100 ms" is asserted as "while the DDL still waits,
  and within 2 s": the property is not queueing, and the box's load makes
  100 ms a flake.

### The driver gate's sequences (B8)

Named sequences in `rasterizeddb_compat/tests/wire_replay/`, recorded from
PostgreSQL 17.x (`postgres:17`, trust, tmpfs) by
`validate_against_postgresql_17` and required of this engine token for
token (message types, sqlstates, 0A000's message and routine, column names,
type OIDs and formats, cell bytes, command tags, transaction status).
Left out: ParameterStatus, BackendKeyData, notices, a RowDescription's
table OID, column number, size and modifier, other errors' messages.

| Sequence | Frames | PostgreSQL 17 | This engine |
|---|---|---|---|
| `pgjdbc-flip` (Q2 (a)) | P"" B D(P) E S ×4; P`S_1` B D(P) E S; B`S_1` formats `[1,0,1]` E S; ADD COLUMN; B`S_1` E S; C(S)`S_1` P`S_2` B D(P) E S; B`S_2` `[1,0,1,1]` E S | as recorded, incl. `E(0A000 R=RevalidateCachedQuery) Z(I)` at the stale Bind and `3 1 2 T D C Z` for the retry | identical in `error` mode and under the default `auto` (B8b); in `rowdescription` the stale Bind answers `2 T D C Z` on every execute |
| `npgsql-batch` (Q2 (b)) | P B(binary) D(P) E for INSERT and SELECT, one S | `1 2 n C 1 2 T D C Z` | identical |
| `npgsql-batch-error` (Q2 (b)) | INSERT, INSERT of a duplicate key, SELECT, one S | `1 2 n C 1 2 n E(23505) Z`: the SELECT skipped | identical, and the first INSERT is rolled back with it: a batch is one implicit transaction, as in PostgreSQL (found by B8; fixed after it, `implicit_batch_transaction.rs`, with the simple protocol's multi-statement string) |
| `npgsql-batch-lock` | SELECT u, SELECT t (held ACCESS EXCLUSIVE elsewhere, `lock_timeout` 300 ms), SELECT u, one S | the second Parse fails: `1 2 T D C E(55P03) Z` | `1 2 T D C 1 2 T E(55P03) Z`: Parse and Describe take no lock (§7), the Execute times out; the rest skipped alike |
| `npgsql-auto-prepare` | P B D(P) E S; P`_auto0` D(S) B E S; B E S; ADD COLUMN; B E S; P`_auto1` D(S) B E S; B E S | `E(0A000 R=RevalidateCachedQuery) Z` at the stale Bind | identical in `error` mode and under the default `auto` (B8b); `2 T D C Z` in `rowdescription` |

### Owner's invariants

| # | Invariant | v1 mechanism | Rows |
|---|---|---|---|
| 1 | Superset with a recovery story | proven-clean snapshot or rebuild; entries added and removed in memory as today; barrier and revocation check before capture | V1, V2, V7 |
| 2 | Unkeyed slots in every lookup | `UNKEYED` per section; rebuild unchanged | V1 |
| 3 | Removal exactly as `forget` recorded | C3 drops exactly `forgotten_slots`; `PRESENT` persisted, not inferred | V1; `gin.rs` compaction tests |
| 4 | Posting lists sorted, distinct | C3 emits so; load rejects otherwise | V12 |
| 5 | Encodings pinned, else versioned and rebuilt | C5; filter derivations; identity versions | V5, V11 |
| 6 | VACUUM FULL: rebuild under the gate, or remap | rebuild under the gate after `DIRTY`, epoch, demotion; no remap | V9 |
| 7 | ALTER carries declarations by name | unchanged; rewrite invalidates, new incarnation | V5; ALTER coverage test (B-tree, hash, composite, implicit unique, gin, path) through (a) and (b) |
| 8 | Twin and randomized tests through restart and crash | §11, power loss not SIGKILL | V1 |
| 9 | Gin one frozen hash everywhere (rapidhash V3, `GIN_HASHER_ID` 2; xxh64 for everything else); hash persists `KeyBuf` | §8 | V11 |
| 10 | Reload: DDL waits, 55P03, readers never failed | §7 | V10 |
| 11 | T1-T4 | §2, §3-§4, §5 | V2, V3, V5, V6, V8 |

## 14. Risks

1. **Divergences restart used to heal become durable.** The five known
   (second-instance reload, failed VACUUM FULL, revoked outcome, undurable
   filter clear, a commit applied by replay after a poisoned log) are closed
   (§3, §6, §7); the audit is for the next, and it invalidates durably before
   rebuilding.
2. **A mutator outside the gate**, if a future field exposes a raw
   `TableIndexes` or a new method skips the proof. C10's `Proof` signatures,
   its source test (a new `pub fn` on the four types must be classified, and
   no token may be constructed or handed out anywhere in the crate outside
   the three mints), the census and hunk review defend. C10
   does not prove the proof is the right gate's; the census does.
3. **Snapshot bandwidth** at short windows (§9), bucketed; an empty bucket
   prefers clean victims.
4. **Crashes still rebuild written partitions**, now including insert-only
   filters, and PK probes scan until their B-tree is back (§5, measured in
   phase 1), and so does whatever the shutdown deadline skips (§3).
5. **The load may not beat a rebuild by much**; then v1 ships only the filter
   rule.
6. **Pre-phase-0 binaries** cannot be fenced (§10); their writes are detected
   only through the `_flt.db` each recreates at open, an assumption the
   downgrade cycle (V8) pins.
7. **An unattended DDL can stall a table without bound**, as in PostgreSQL:
   `lock_timeout` defaults to `0` (decision 12); `ddl_lock_timeout_default` is
   opt-in. An idle-in-transaction session holding any lock on a table, a
   reader included, holds every DDL on it until
   `idle_in_transaction_session_timeout` or a cancel; a failed block no longer
   does (§7), except one with an open savepoint; real cycles end in 40P01.
8. **Excluded tables lose filter persistence**: KV-backed tables and
   `wal_enabled=false` directories backfill their filter at every open (§5).
9. **Mandatory seals stall writers** for a whole snapshot: an explicit
   `rdb_index_checkpoint` on a large plain table is seconds to tens of seconds.
10. **The shape-change reply is the remaining correctness edge** (§7). A
    statement described before a DDL, and any Describe during a pending or
    held AE, is stale, and only the session's mode repairs it: an unrequested
    RowDescription (sqlx) or 0A000 (pgjdbc, npgsql, psycopg). That each driver
    needs the mode named for it is a reading, not a result, until the driver
    gate runs in both modes. A driver that works in neither gets waiting
    Describe for non-holders, which covers only Describes made during the AE.
11. **Table locks on every statement** replace today's `table_count == 0`
    skip; without the weak-mode fast path the `RowLocks` mutex serialises
    readers. Measured on ext4 in phase 0. `owner_alias` is new state: an alias
    that is missing or outlives its statement splits the lock from its graph
    node and hides a cycle, R1's hang shape (pinned by a mutation). So does a
    sub-execution under a second owner (Q1), and an O that is not live hides
    every lock it holds (Q5); `LockOwner` and the O guard are the defences.
12. **Shredded mode depends on a metadata-only shadow ADD COLUMN** (§7, Q4).
    If phase 0 cannot make rows written before the column read it as NULL,
    shredded mode (opt-in) keeps AE shadow DDL: block document writers with new
    keys can get 40P01, and an idle reader of a document can stall reads of
    the column behind a new-key INSERT. That is stated, not claimed away.

## 15. Coordination with rasterizeddb-99 (owner of `core/index`)

New code lives in **`core/index_store/`**. Shared call sites get a message to
the other sessions first: `row/table.rs`, `vacuum.rs`, `database/mod.rs`,
`mvcc/transaction.rs`, `filter/`, `pgwire.rs`. 99 sees every `executor.rs` and
`table.rs` hunk before commit.

**Where the hooks land:** `feat/secondary-indexes`, 99's branch, with 99's
agreement, reaching `feat/partitioning` by merge. Its first commit moves xxh64
to `core/hash/xxh64.rs`, so C5 does not drag `core/partition` onto 99's
branch.

**Hooks inside `core/index`**, each its own small commit with no behaviour
change, in the owner's style, reviewed hunk by hunk:

| # | Change | Phase |
|---|---|---|
| C5 | `key::ENCODING_VERSION`, golden vectors, coverage test, bump rule for `key.rs` and `canonical_key`; `TEXT_RENDER_VERSION` (rendering and navigation) and `ITEM_DERIVE_VERSION` with document vectors; gin items through `ItemFeed` (fixed-width LE, no `Hasher` impl) into a frozen in-tree hash in the in-memory `GinIndex` (xxh64 at first; rapidhash V3 since `ITEM_DERIVE_VERSION` 2, through the crate-private `ItemFeed::rapid` and its source test), `GIN_HASHER_ID` (touches `jsonb.rs`, its own commit); `KEY_LOOKUPS` | 0 |
| C6 | `TableIndexes::shape_hash()` (§4) | 0 |
| C10 | Signatures: every `LiveIndex`, `GinIndex` and `TableIndexes` mutator, `load_sorted` included, takes `Proof<'_>` (a one-byte `Copy` struct of a private `ProofKind`, built only by `From<&WriteTicket>`/`From<&BuildToken>`, no `Default` or conversion from a kind; the tokens, minted only in `core::index_store::gate`, have no `Clone`/`Copy`/`Default`/`From`); test callers use `test_mint` (`cfg(test)` or the dev-only `test_tokens` feature); the three-part source test (`ColumnFilter` included); a read-only `IndexView` for `indexes()` and the catalog views (§2). Not a visibility change: `pub(in crate::core::row)` is E0742 | 0 |
| C3 | `for_each_sorted` on `LiveIndex` and `GinIndex`: entries, `UNKEYED`, `PRESENT`; gin drops exactly `forgotten_slots`; no presence filtering | 2 (gin 3) |
| C9 | `load_sorted` on `LiveIndex` and `GinIndex`: build from a sorted stream, refuse a non-increasing slot, restore present bits; gin recomputes `live` and `entries`, `forgotten = 0`, `forgotten_slots` empty (§4) | 2 (gin 3) |
| C11 | `resident_bytes()`: an O(1) atomic byte counter on `LiveIndex` and `GinIndex`, maintained on insert, replace, forget, clear and load (§9) | 4 |

C7 (incarnation in `_schema.db`) is shared schema code, phase 0. The
`core/filter` changes (`serialize_sealed`, `FILTER_DERIVE_VERSION` and its
sequence, bloom and plane vectors, `TableFilters` `Proof` signatures, `cleared_below`
in the FILTER section, the `Ok`-only backfill) are shared
code in phases 0-1. The previous revision's C1, C2, C4 and C8 move to v2.
Items 1-10 and the traps of item 11 are adopted verbatim as acceptance
criteria (§13), and `core/index_store` reaches into `LiveIndex` only through
these hooks.

**As built (B16): C3 and C9** (`core/index/sorted.rs`, with the methods in
`index/mod.rs` and `index/gin.rs`). Nothing calls them yet; B17 does.
- **The stream**, `Sorted<'_, K>` (`K` = key bytes `&[u8]`, or the gin item
  `u64`): every `Entry(key, slots)`, keys strictly ascending (bytes for
  B-tree, hash and path, so a hash index streams in one order whatever its
  `RandomState`), slots strictly ascending and never none; then
  `Unkeyed(slots)` once, sorted; then `Present(words)` once, without
  trailing zero words. Equal contents give equal streams.
- **C3**, `LiveIndex::for_each_sorted` and `GinIndex::for_each_sorted`
  (`fn for_each_sorted<E>(&self, f: impl FnMut(Sorted<'_, K>) -> Result<(), E>) -> Result<(), E>`),
  on the gate source test's `READ_ONLY` list. Nothing is filtered by presence;
  gin leaves out the entries of `forgotten_slots`, exactly those (a list left
  empty goes with them). A read lock is held for one block of
  `SORTED_BLOCK` = 1024 entries, never across `f` (P15); a hash index sorts its
  swept keys first. The stream is one state only while nothing writes, which
  the seal guarantees. `f`'s error stops it and is returned (`CANCEL`, I/O).
- **C9**, `SortedLoad<K>` (`KeyBuf` or `u64`) checks each part as it arrives:
  key order, empty entries, slot order, a slot or presence bit at or past the
  identity's `n_slots`, part order and repetition, and a missing `UNKEYED` or
  `PRESENT` (`SortedReject`). `LiveIndex::load_sorted` and
  `GinIndex::load_sorted` (`(&self, Proof<'_>, SortedLoad<K>) -> Result<(), SortedReject>`)
  record their census line, then install only a stream checked to its end, so
  a refusal leaves the index untouched. Entries before presence bits;
  `UNKEYED` and `PRESENT` restored as captured, never inferred. Gin sets
  `live` to the popcount of `PRESENT` under its lock and adds the entries it
  added to `entries`.

Deviations, as built:
- **A load adds, it does not replace.** Into the empty index an open builds
  that is the snapshot; beside a write that got in first it is the union, so
  the superset holds without relying on writes waiting for the load (§4).
  Gin's `forgotten` and `forgotten_slots` are therefore left as they are
  rather than reset: 0 and empty on a fresh index, as §4 requires, and still
  owed to a compaction otherwise.
- **`n_slots` is part of well-formed**, beyond §4's list: the index lists
  only slots the table had at capture, and the bound keeps a rotted
  `PRESENT` or slot from allocating.
- **`PRESENT` is streamed as words.** The run-length code, the INDEX/GIN
  section bytes, their version and golden byte vectors are B17's with the
  encoding; B16 has no byte format, so no history row. The stream order is
  pinned by a small literal stream (B-tree and hash) instead.
- **No `TableIndexes` wrapper.** B17 loads per index and marks ready with the
  existing `set_ready_at(epoch)`.

Tests (`index/tests.rs`, `index/gin.rs`, `index/sorted.rs`, each
mutation-verified): the stream is a model of every entry, unkeyed slot and
presence bit through inserts, in-place moves and forgets with and without
the key, over B-tree, hash, composite and path indexes across blocks;
contents give the stream, pinned for one small index; gin drops exactly the
forgotten slots and keeps a slot whose insert is under way; the planner's
superset property and identical answers after C3 then C9
(`a_loaded_index_answers_as_the_one_captured`, killed at its superset
assertion by a load that drops an entry or the unkeyed slots); every key,
range and presence bit of a loaded index; each rule of the stream, and a
differential fuzz of 3,000 broken streams against a separately written
checker (refused exactly when malformed, nothing left behind, the union
when accepted); a gin load's lookups and counters, then forgets and a
compaction after it (RV19; killed by `live` left at 0); the census sees
every load and no capture.

## 16. v2 requirements: online persistence

v2 serves a hot set larger than RAM: immutable runs behind today's in-memory
index, a bounded block cache, a paged filter, opens without a rebuild. The
previous revision specified it and two reviews found it unsound: findings 1-18
in `/tmp/claude-1000/-mnt-Volume4-Projects-Rust-rasterizeddb/73fe5448-c3c0-4404-8aec-909577d48a99/scratchpad/partitioning/pidx-review-from-99.md`
and N1-N46 in `…/pidx-rereview-from-99.md` beside it (a session scratchpad;
the numbers are the stable reference, and the old design is in this file's git
history). Its mechanisms are not carried forward. **v2 must meet every
requirement below, each with a named failpoint under the power-loss harness and
a mutation.**

| # | Requirement | Findings |
|---|---|---|
| R1 | No removal (dead-slot delta, flushed forget, filter clear, sealed segment) persists before the outcomes it rests on are durable; a `Committed` outcome is never revoked | 1, N1, N7, N26 |
| R2 | A durable frontier covers only slots with completed hooks, post-commit applies included, across failed flushes and re-streams, debt clears between flushes, and retained deltas of old epochs; no debt slot below a frontier | 2, 3, 5, N2, N3, N20, N27-N30, N32, N42 |
| R3 | A builder never loses `[F_build, F_s)`; seq rules for merge outputs and bases proven against the dead-slot rule and drop-by-seq; builders stop on retirement | 9, N4, N6, N24, N40 |
| R4 | No gate, debt or flush wait inside `compact()`'s exclusive hold or behind a queued gate writer; a remap carries debt rows | 14, N8, N11, N16, N18, N19, N22 |
| R5 | No lost flush trigger or wakeup; no writer stalled to an age trigger | N9, N10, N43 |
| R6 | Nothing a retired instance does reaches disk: canary, sweeps, queued VACUUM FULL (v1's §7 covers reload, its `VacuumService` included) | 4, N12-N15, N23, N31, N46, RV14 |
| R7 | A renumbering demotes every in-memory and on-disk reader at the source, permanently under the old numbering (v1's §6 covers memory) | 10, N5, N17 |
| R8 | One manifest appender, serialized generation appends; no trust-narrowing record lost to a torn tail, mid-log corruption, retry crash or cancellation; index-store errors never make a table unavailable | 11, N21, N33, N41, N45 |
| R9 | Persisted, stable proof inputs: no decaying `freeze_lsn`; identity and constraint state comparable without rebuilding every UNIQUE on any constraint change; epochs reconciled | 8, 13, 17, N34, N38, N39 |
| R10 | Completeness across layers: `[n_slots, now)` kept; debt snapshot ordered against clears; per-index tails | 6, 7, 18, N32, N42 |
| R11 | Read cost: equality re-costing, filter narrowing to candidates' segments, cheap per-run counts for cap checks | 15, 16 |
| R12 | Non-persisted gin and path layers still forget after a restart (v1's C3 drops exactly `forgotten_slots`) | N37 |
| R13 | A failpoint per durability window: barrier sync failure, manifest compaction, generation roll, segment seal, remap publish | N25 |
| R14 | Only if phase 1's logged backfill times make it painful: **trusted tail resume**, so a crashed insert-only filter resumes past a durable frontier, with its own durability argument against bug (c) | decision 12, RV18 |

Frozen encodings (12, N35, N36, N44) are already v1 (§8).

**Trigger.** Build v2 only if, over a representative week of phase 4's
counters and sharding §14's resident-bytes-per-window counter:
1. open partitions' index and filter bytes, at the shortest idle window
   keeping reopen I/O under 25% of measured device bandwidth, exceed the
   per-process index budget (~half of RAM ÷ `processes_per_machine`); at the
   target, k = 3 above ~1-2% row-weighted active (0.9% on 512 GB at the high
   per-row cost) or k = 1 above ~5%;
2. snapshot rewrites exceed 25% of measured device write bandwidth at that
   window, or `rdb_index_snapshot_skipped_evict_total` shows written
   partitions routinely closing without a snapshot;
3. one partition's in-memory indexes exceed 8 GB and `ISOLATE KEY` cannot
   split it;
4. post-crash index readiness of the written set misses the restart target
   (sharding §11.5); or
5. sharding phase 3's follower-apply gate fails on index readiness and the
   shard locator is not chosen instead.

## 17. Review response

For the two reviews of the previous revision, v1 resolves the findings that
touch it. The rest concern machinery v1 lacks: **obsolete in v1, moved to v2
requirements** (§16).

| Finding | v1 status |
|---|---|
| 4 reload opens a second instance; N12-N15, N23, N31, N46 retirement | resolved by the reload rule (§7): DDL sidecar writes after the drain, `Ref` dropped before queueing, DROP marks the slot before removing it, `forget_pause` only after the drain; the canary and sweep parts are obsolete in v1 (R6) |
| 9 build `Ready` transition | resolved by eligibility (every index ready), today's in-place rebuild under `BuildToken`, and an audit that never swaps a side build in (§4); the builder is obsolete (R3) |
| 10 failed VACUUM FULL; N5 checkpoint after it, tasks re-enable; N17 composite-UNIQUE reader | resolved by `DIRTY`, epoch, demotion inside `TableFilters`, generation-checked readiness, success only on an `Ok` backfill, no snapshot while demoted (§6), then T4 (§5) |
| 11 torn manifest appends; N21 proof failure not durable; N33 lost trust-narrowing records | resolved by the marker-log rules (never shrink to end at `CLEAN`), gate state from the log including `Unknown`, unlink fallback (§1, §2) |
| 12 upstream derivations; N35, N44 feed enforcement; N36 navigation | resolved (§8): `ItemFeed` has no `Hasher` impl, so a native-endian write does not compile; filter derivations versioned too |
| 13 epoch reconcile | resolved: a mismatch rebuilds, and §3 rule 2 makes the next clean point write a snapshot recording the current epoch, even on a read-only partition |
| 17 identity and orphans; N38, N39 | resolved by one `shape_hash` in header and `CLEAN`, all or nothing (§4) |
| N1 filter clear before the barrier | resolved by T4 (§5), closing today-bug (c) |
| N7 SIGKILL cannot lose staged data | resolved by the power-loss harness (§11), cut at completed syncs |
| N25 windows without failpoints | resolved for v1's windows (§11: barrier, marker compaction, unlink fallback, TRUNCATE, `CLEAN` fsync failure); the rest are R13 |
| N26 `Committed` flipped to `Aborted` | resolved by fail-stop, or tickets held until the outcome is final plus the revocation counter re-read before `CLEAN` (§2, §3) |
| N37 forgotten slots after a restart | resolved for v1's gin sections by C3 dropping exactly `forgotten_slots` (§3); R12 keeps it for v2 |
| N41 a failed reconcile fails the open | resolved: the open future never writes; failures rebuild (§4) |
| 1 (R1); 2, 3, 5, N2, N3, N20, N27-N30 (R2); N4, N6, N24, N40 (R3); 14, N8, N11, N16, N18, N19, N22 (R4); N9, N10, N43 (R5); 8, N34 (R9); 6, 7, 18, N32, N42 (R10); 15, 16 (R11); N45 (R8) | obsolete in v1, moved to v2 requirements. Finding 1's barrier still runs once per snapshot (§3) |

**2026-10-17 verification round** (43 corrections, all kept): packed gate
word with `fetch_add` tickets; `Unknown` state; `PUBLISHING`/`CANCEL`;
`BuildToken` and clean-point rule 2; `serialize_sealed`; Clean-only audit;
excluded tables keep no persistent filter; crash images cut at completed
syncs; gate failures through `failed_appends`; filter derivation vectors;
`Ok`-only compaction backfill; sidecar writes after the drain; tickets held
until the outcome is final; `ItemFeed`; the log never shrinks to end at
`CLEAN`; C3 drops exactly `forgotten_slots`; `Ref` and `forget_pause`
handling; load at the routed open and fan-out FILTER reads; phase 1's
idle-close hook; shutdown plan; C11; follower windows; `.tmp` landing; fd
term 10; load streaming and semaphore; clean-victim eviction; corrected sizes.

**v1 review** (rasterizeddb-99, 2026-10-17: 27 confirmed, 1 HIGH, 12 MEDIUM,
14 LOW; RVn is that review's Vn, not §13's rows). All are resolved in the
design; none is deferred. The eleven refuted claims are not acted on.

| Finding | Section | Fix |
|---|---|---|
| RV1 HIGH: the reload drain waits on the DDL's own transaction's ticket | §7 step 3, §2, §3, V10 | the caller's statement and its family's one ticket are left out of the drain (exactly, per family: P2); other holders' statements run ahead and real cycles get 40P01 (P1, P17); the gate belongs to the file set, so the ticket stays valid across the swap; in-place and `pending_filters` leave no post-commit work in a block; `rdb_index_checkpoint` on one's own written table returns at once; test under `lock_timeout = 0`, mutation counts the caller's ticket |
| RV2 M: vacuum re-clears after every reopen and dirties churned partitions | §2, §4, V3, V8, phase 1 | `cleared_below` persisted in FILTER and restored; candidates collected outside the closure; one ticket per batch only if a candidate has non-empty codes or is held |
| RV3, RV8, RV13 M: `pub(in crate::core::row)` is E0742; trybuild cannot pin it | §2 C10, §15, V3, phase 0 | `&Proof` (`WriteTicket`/`BuildToken`) in every mutator signature, minted only in `gate`; compile_fail doctests paired with compiling twins (stable does not check error codes); source test against a `pub(crate)` mint |
| RV4 M: a poisoned WAL passes the barrier | §3 steps 3-4, failpoints, V7, risk 1 | barrier syncs through a poison-checking primitive, never `sync_pending`, and is the one poison check (the `diverged` flag was dropped, P26); `apply_held_fails_then_shutdown` |
| RV5 M: an old binary's writes leave `CLEAN` trusted | §4, §5, §10, V8, risk 6 | a `_flt.db` beside `.ixm` fails the proof; `.ixs` unlinked before `_flt.db`; `index_store_v1` set before the first `.ixm`/`.ixs`; downgrade cycle with in-place UPDATE and forget; `flt_evidence_before_ixs_unlink` |
| RV6 M: sidecar names collide with table files | §1, §5, V13; partitioning §12, sharding | `.ixs`, `.ixs.tmp`, `.ixm`, `.ixm.tmp` and `rdb.ixe`, which no table file can be (P20, P29); `_flt.db` stays reserved in `RENAMED_SUFFIXES` and is never deleted when it is a live table's rows |
| RV7 M: writers cannot preempt an optional seal | §2 `ticket()`, §3 step 1 and Cost, V7 | a writer that sets `CANCEL` before `PUBLISHING` proceeds at once; wait bounded by one `PUBLISHING` window; sealer abandons at its next check |
| RV9 M: the audit wants snapshot == rebuild | §4 Audit | containment in the dangerous direction over non-reclaimable slots; other differences counted as soft divergence |
| RV10 M: `FILTER_DERIVE_VERSION` misses the zone comparator and SuperBloom hashing | §8, V11 | both in the version; sequence vectors for `observe` and `SargOp` outcomes; bloom vectors |
| RV11 M: the structural oracle fails correct code and cannot see forget/clear | §11 Oracles, phase 3, V3 | answers plus superset oracles; forget and filter clear pinned by the census and `capture_race` |
| RV12 M: the `Unknown` rewrite has no failpoint | §2, §11 | directory-operation hook; `unknown_rewrite_after_first_write`, anchored after the first write (P22), with its mutation |
| RV14 L: a retired instance's vacuum writes after the new `CLEAN` | §2, §7 step 4, R6, V10 | file-set gate; retirement joins `VacuumService`; `alive` checked between neutralize batches; a ticket per batch; retired handles refuse tickets |
| RV15 L: `GatedIo` checks with a plain load | §2 layer 2, loom, failpoints | each write registers with the ticket RMW until it returns; `ticketless_write_parked_in_provider`; loom covers `GatedIo` |
| RV16 L: `compact()` takes its ticket inside `compaction_gate` | §2 lock order, §6, V9 | ticket before every table lock; reader-delay test |
| RV17 L: shutdown releases queued writers after `CLEAN` | §3 Shutdown | sessions terminated (57P01) before shutdown seals; `seal_timeout` inside the deadline |
| RV18 L: PK probes scan during the post-crash rebuild; `backfill_on_open = off` | §4 Fallback, §5, risk 4, phase 1 | stated; unique B-trees built first; INSERT p99 gate; rows and seconds logged; R14; `off` refuses the snapshot |
| RV19 L: gin load leaves `live` at 0 | §4, §15 C9, phase 3 | load recomputes `live`, `entries`, `forgotten`; load-forget-compact test |
| RV20 L: `_flt.db` deletion misses KV objects and mirrors | §5, V8 | deleted through the provider family; excluded tables refuse writes while it survives |
| RV21 L: size reporting, knobs and tests still use `_flt.db` | §10, phase 1 | sizes from `owns()`; knobs deprecated; three test sites rewritten |
| RV22 L: the twin suites cannot reach crash images | §11 Suites | `index_store_failpoints` feature; file-backed; twin a separate database without filter; superset test limited to C3/C9 |
| RV23 L: the census is vacuous for in-memory mutators | V3 | a fresh clean point per mutator; journal records each in-memory mutation |
| RV24 L: the p = 1 kill claims are wrong | §11 keep probability, failpoint table, V2 | which seeds kill which mutation stated; `DIRTY` after a WAL'd write moved to the census and `sync_audit` |
| RV25 L: reordering failpoints sit where the mutant is invisible | §11 table, §6, V9, V12 | `invalidate_after_first_compaction_batch`, `dirty_enospc_after_first_write`, `truncate_after_first_effect` with an unsafe mutation |
| RV26 L: four failpoints need length-preserving writes | §11 | every "write without `DIRTY`" failpoint runs the four variants; `ixm_read_eio_at_open` closes without a clean point |
| RV27 L: a failed-after-`Committed` statement can survive | §11 Oracles, failpoint table | either state accepted for errored or in-flight statements; strict claims on the build counter |
| Decision 12 | §7, §5, risk 7, R14 | `lock_timeout` default `0`, session value honoured, server default opt-in; backfill rows and seconds logged |

**Verification of the v1-review fixes** (33 problems, P1-P33, 2026-10-17).
Applied except P10, whose claim the owner's review had refuted (tokens are
not bound to a gate, and C10 does not claim they are; §2 now says so).

| Problem | Section | Fix |
|---|---|---|
| P1, P17 (critical): the drain waits on other families' tickets while their next statement queues behind it; crossed DDLs and a row-lock cycle hang under `lock_timeout = 0` | §7, V10, risk 7 | ticket holders run ahead of the queue until retirement (PostgreSQL's ProcSleep rule); the mutex, queue and drain waits enter the `row_locks` wait-for graph, so a cycle gets one 40P01 |
| P2: ticket ownership undefined; savepoints are separate `TxId`s | §2 Ticket ownership, §7 step 3, V10 | one ticket per (family, file set), keyed by root, kept across savepoints, `ROLLBACK TO` and `RELEASE`; the drain exempts exactly the caller family's |
| P3: ALTER rewrites read before any drain and drop the table, losing a committing writer's row and giving 42P01 | §6, §7, V10 | the whole rewrite is one reload's step-5 work, after the drain; no `Dropped` state; caller reinserts under a new ticket on the new word |
| P4: the new waits are neither cancellable nor all bounded | §7 step 3-4, V10 | all three poll `cancel::tripped()`; mutex shares `lock_timeout`; newcomers honour their own `lock_timeout` and `statement_timeout`; steps 4-6 on an uncancelled task; `idle_in_transaction_session_timeout` noted |
| P5, P25: drain and retirement circular | §7 step 4 | retire only after the drain: queue, mark retired, clear `alive`, join (one batch), assert; 55P03 touches nothing |
| P6: word continuity across reload, DROP, RENAME | §2, §6, §7 | first open derives the word; reload keeps it; tickets hold an `Arc`; RENAME and MOVE carry it; no-wrap assertion |
| P7 (critical): two-RMW preemption lets a held writer follow `CLEAN`; stale `CANCEL` | §2, §3 step 6, loom | `PUBLISHING` CAS requires count zero; the second RMW is a CAS on the same optional seal, else back out and retry; same for `GatedIo`; loom assertion and two mutations |
| P8: `GatedIo` panics on a legitimate preempting writer | §2 layer 2, §11, V7 | `SEALED`+`CANCEL` admitted; panic only on `SEALED` without `CANCEL` and a zero count; `held_writer_during_cancelled_seal` |
| P9, P13, P14, P28: C10's source test misses the only possible mint; doctests are external; `Proof` undefined; benches and filter tests need a mint | §2 C10, §15, §12, V3 | `Proof<'a>` enum; no `Clone`/`Copy`/`Default`/`From`; source test over `gate.rs`'s returning items; one doctest pair with a parameter-taking twin; `test_tokens` dev-only feature; full caller list |
| P11: hand-listed mutators | §2 C10, V3 | source test over the four types' impl blocks with a read-only allowlist; v1's new mutators listed |
| P12, P31: preemption ignores the landing and device writeback; compaction inside `PUBLISHING` | §3 steps 5-6, Cost, §1, §12 | bound qualified; `sync_file_range` during capture; marker compaction before the CAS; phase-1 p99 on ext4 consumer disk and tmpfs |
| P15: maintenance lock undefined | §3, §2 lock order | defined; capture holds index read locks per block; no writer-path lock across fdatasync, rename or barrier |
| P16: filter `BuildToken` predicate | §2 | unready per structure; open path mints before installing the filter |
| P18: filter audit compares codes of different widths | §4 Audit, V8 | recompute each slot's code at the snapshot's width; bloom and bounds checked; no scratch filter |
| P19: legacy `<t>_flt.db` deleted before its owner opens | §5, V8 | ownership from the full catalogue name set |
| P20: `rdb_ixe.db` is a legal table's rows file | §1, §6, §10, V13; partitioning §7.1, sharding §11.1 | renamed `rdb.ixe` |
| P21: plane layout outside `FILTER_DERIVE_VERSION` | §8, V11 | layout versioned; plane and probe vectors |
| P22: `unknown_rewrite_after_rename` anchored where the mutant is invisible | §11, V2 | `unknown_rewrite_after_first_write` |
| P23: `cleared_below` orderings | §2, V3 | advance after the clears; vacuum waits for the load; `FORMAT_VER` bump |
| P24: neutralize ticket under `compaction_gate` | §2, V9 | one ticket per pass, taken before the gate, then rescan |
| P26: `diverged` and the poison checks mask each other | §3 steps 3-4, §11 | `diverged` dropped; the barrier is the one poison check |
| P27: ambiguous statements and batch commits | §11 Oracles | one state per ambiguous batch per run, from an unprunable scan |
| P29: unnamed marker-log temp | §1, §10, partitioning §12, sharding §10.1 | `.ixm.tmp` in `owns()`, drop, S3 exclusion and the reaper |
| P30: shutdown stops only sessions | §3 Shutdown, V7 | vacuum, replication and `flush_loop` stopped first; termination waits out a post-`commit()` path |
| P32: index-store stem source | §1, V13 | the physical name, never `schema.name` |
| P33: excluded tables unwritable after a transient delete failure | §5, V12 | retry at the next write, single-flight |

**Re-check of the P-fixes** (rasterizeddb-99, 2026-10-17: R1-R12, 2 HIGH, 5
MEDIUM, 5 LOW, plus four items still open from before; Rn is the re-check's
number). HIGH 1 follows the judged choice among three designs: one owner-keyed
table-lock manager, lockless Describe and catalog reads, with grafts from the
other two. It supersedes the §7 mechanism the RV1, P1, P2, P4, P5 and P17 rows
name (reload mutex, slot queue, run-ahead, own-family exclusion, family set);
their outcomes stand. The re-check's gate-ddl scope is to be re-run against the
new §7.

| Item | Section | Fix |
|---|---|---|
| R1 HIGH: Describe, `param_infer`, the prepared cache and catalog lookups carry no family, queue behind a drain with no edge, and hang every extended-protocol client | §7, §2 Ticket ownership, §12, V10 (2-7, 14), risks 10-11 | four-mode table locks keyed by family root with the ProcSleep grant rule; `schema_view` for Describe, `param_infer`, `learn_prepared` and catalog views (a stated deviation: PostgreSQL takes AS at Describe); `table_for` with a private map for execution; an owner before the first lock, `owner_alias`, no `FROZEN_TX` holder waits; owner-first victims; mutex, queue, run-ahead and family set removed; weak-mode fast path, ext4 budget |
| (graft) Execute's shape repair stops after the first notice, so sqlx decodes later Executes against a stale shape, today | §7, V10 (4), phase 0 | the shape the client was told changes only at Describe; RowDescription on every Execute until re-described, compared against the produced columns; never 0A000 (item 14 corrected); `shape_epoch` re-checked after the lock; generation bumped after the `ArcSwap` store; driver gate, with waiting Describe for non-holders as the fallback |
| R2 HIGH: deferred clear batches apply pre-compaction slot numbers after VACUUM FULL or TRUNCATE and prune a live row | §2 Deferred batches, §6, §11, V9 | slot epoch read under `compaction_gate.read()` at pass start; each clear and forget batch re-reads it under ticket then gate, held through the batch; any change discards the rest of the pass, no bound advance; `vacuum_batch_after_compaction`; mutations: no re-check, start epoch read without the gate |
| R3 M: a 40P01 victim keeps its ticket until ROLLBACK | §7 An error ends the block, V10 (8) | any error in a block with no open savepoint aborts at once (`abort_transaction`, `flush_outcomes`), releasing locks, tickets and edges; 25P02 after, ROLLBACK a no-op; under a savepoint stricter than PostgreSQL (v2) |
| R4 M: JSON shadow DDL inside INSERT/UPDATE drains writers on each other, non-retried 40P01 | §7 JSON shadow DDL, V10 (11) | shadow DDL listed as AE callers; keys first, AE in name order while holding nothing on the shadows; that phase's 40P01/55P03 retried in autocommit; blocks surface one 40P01 |
| R5 M: rewrite text said rows go under the caller's id; code writes them frozen | §7 ALTER rewrites, §6, V10 (12) | committed rows frozen; the caller's uncommitted versions under the `TxId` that wrote them; committed rows it deleted keep that `xmax` |
| R6 M: C10 source test reads only `gate.rs` return types | §2 Pinned by (1), V3, risk 2 | `syn` over the whole crate: literals only in the three mints, wherever the module (child modules and `#[path]` targets scanned); no macro mint; no hand-out by return, closure bound, `Deref`, field or static outside an allowlist; mint callers pinned; no `ptr::read`/`transmute`/`zeroed`/`forget` near tokens; five new mutations |
| R7 M (V4): a WAL error after the commit marker need not poison | §3 step 4, §11, V7, §12 | confirmed in `wal.rs` (`commit_through_slow`'s lazy open returns `Err` unpoisoned); phase 0 makes every `commit_through` error a poisoned log (eager handle, checkpoint installs it, reopen and lazy open poison, debug assertion), so the barrier keeps its assumption; `commit_through_open_fails_after_marker`, split by Q14 |
| R8 L: retirement sets `CANCEL` without the CAS rule | §7 step 2, §2 loom | CAS only on an unpublished seal; retirement in the loom model; mutation `fetch_or` |
| R9 L (V5): `Unknown` slow path deletes `_flt.db` before `DIRTY` is durable | §2 `Unknown`, §5, §11, V8 | log durably `DIRTY` or `.ixs` durably gone first, one rule for every path; a failed `.ixs` unlink keeps `_flt.db` and starts `Unknown`; `unknown_flt_delete_order` |
| R10 L: `test_tokens` reaches `target/release` | §2 Callers without `cfg(test)`, source test | `main.rs` refuses to start with either test feature; `test_mint` callers pinned; sentence corrected |
| R11 L: persisted `cleared_below` skips `xmax = NO_TX` | §2, §11 | candidates are reclaimable with `xmax == NO_TX` or `xmax >= bound`; pruning-quality check |
| R12 L: two P23 mutations survive every oracle | §11 Oracles, V8 | pruning-quality oracle: `CODE_EMPTY` on every reclaimable slot after reopen and a tick; prune count equals the never-restarted instance's |
| RV7 (open): device-level coupling under an optional seal | §3 Cost, V7 | closed at the gate; at the device measured, not claimed: commit p99 and gate wait during 30 s snapshots of a 12M-row table, ext4 and tmpfs, with a stated pass rule and remedy |
| RV10 (open): no `FILTER_DERIVE_VERSION` coverage enforcement | §8, V11 | exhaustive `DbType` match (18 fingerprinted, BOOL bounds-only, 29 excluded, by declared type) and `SargOp` match, each class's vectors required; constants pinned; `choose_f` and HLL excluded as pruning-only |

**Verification of the HIGH 1 revision** (19 problems, Q1-Q19, 2026-10-17;
Qn is that verification's number). All are applied. Q2 is modified: the
default stays `rowdescription`, not 0A000, because sqlx is the one driver shown
to need a mode and it cannot be identified at startup. Q4 is applied with a
stated fallback if the NULL decode cannot land in phase 0 (risk 12).

| Problem | Section | Fix |
|---|---|---|
| Q1 critical: a statement's CTE, derived-table, catalog-view and `drop_temps` sub-executions run under `FROZEN_TX` or a second `begin_autocommit` id, so one task deadlocks with itself and no edge shows it | §7 Owner, Granting, V10 (15), risk 11 | every sub-execution under the statement's owner; the `WITH` transaction is O; `LockOwner` newtype that cannot be built from `FROZEN_TX`; mutations: derived body under `FROZEN_TX`, `cte_tx` not aliased |
| Q2: never-0A000 removes what pgjdbc and npgsql heal from; the fallback misses statements described before the DDL | §7 shape bullets, driver gate, V10 (4), risk 10 | per-session `rdb.shape_change` (`rowdescription` default, `error` = 0A000); per-driver default where the startup packet names it; fallback scoped to Describes during the AE; gate and case 4 run in both modes |
| Q3: catalog builders read instance stats that `schema_view` did not expose | §7 Describe and catalog reads, V10 (6) | `schema_view` gains a lock-free stats accessor (provider lengths, `last_row_id`, `owns()` lengths), old figures during a rewrite; `pg_class` within 100 ms behind an idle reader's pending AE |
| Q4: shadow DDL as AE makes block document writers deadlock and SELECTs stall | §7 JSON shadow DDL, Modes, V10 (11), risk 12 | metadata-only nullable shadow ADD COLUMN under an internal per-shadow lock; AE only for widenings, retryable in autocommit; case 11 requires zero 40P01 and a non-waiting SELECT; "as PostgreSQL would" removed |
| Q5: O's liveness undefined; `live` filters ignore non-`InProgress` holders | §7 Owner, risk 11 | O is begun in `TransactionManager`, `InProgress` throughout, never forgotten while held, ended by a guard on every exit path (the reload task takes it over); mutations: O never begun, O not ended on cancel. **B8b:** O is the first attempt's id, so its transaction can end (and be settled or forgotten) while its scope holds locks; liveness is the scope's (`owner_outlives`), asked by the prune and the graph before the outcome (§7 "As built (B8b)", the audit table) |
| Q6: a capped reader can be the youngest victim against `LOCK TABLE` | §7 Victims, V10 (16) | preference: un-retired DDL, then any S/AE requester, then the youngest non-reader; every cycle through a reader holds an S/AE requester |
| Q7: a per-instance `shape_epoch` can repeat after DROP/CREATE | §7 `shape_epoch`, V10 (17) | drawn from one database-wide monotonic counter |
| Q8: DROP's shadow chain is locked after retirement, uncancellable | §7 step 1, V10 (18) | step 1 takes the complete lock set in name order (shadow chain, both names); no `table_for` wait after 2(a), asserted |
| Q9 critical: async backfill and builds write pre-compaction slots after VACUUM FULL | §2 BuildToken, Deferred work, §6, §11 | `BuildToken` records the epoch; each batch re-checks under `compaction_gate.read()` and abandons with no `clear_unindexed_prefix` or `set_ready`; `backfill_batch_after_compaction` |
| Q10 critical: vacuum publishes or matures pre-compaction free space, overwriting moved rows (today-bug (e)) | §2 Deferred work, §0, §6, §11, phase 0 | publish and quarantine re-check the epoch under the gate, the no-batch path included; `compact()` clears `quarantined`; no-batch and quarantine variants |
| Q11: TRUNCATE does not exist in the engine | §2, §6, §7 Modes, §11 | marked future work (an AE reload, protected by retirement's vacuum join); TRUNCATE variant and `truncate_after_first_effect` removed |
| Q12: the `Unknown` word's state after a successful rewrite and a failed `_flt.db` delete | §2 `Unknown` and layer 1, §5, §11 | leaves `Unknown` only after the delete returns `Ok`; EACCES-on-delete variant |
| Q13: failures after the keep-tail rename leave writer and sync handle on the old inode with a false `Ok` | §3 step 4, §11, phase 0 | any failure after `rename` returned `Ok` and before both are replaced poisons; handle installed before the writer lock is released; `keep_tail_after_rename_fails` |
| Q14: `commit_through_open_fails_after_marker` cannot happen under the eager handle | §11, V7, phase 0 | split into `keep_tail_after_rename_fails` and `lazy_open_fails_after_marker` (test hook); a counter kills "leaves the handle to a lazy open" |
| Q15: C10 part (2) checks only `pub`/`pub(crate)` inherent fns; descendants write private fields | §2 Pinned by, V3, §15 | every fn of every impl, any visibility, `ColumnFilter` added; part (3) bans `ExprField` on mutable private fields outside their impls |
| Q16: syn leaves macro bodies unparsed | §2 Pinned by, V3 | token scan of every invocation plus a parse attempt run through the visitor |
| Q17: aliases, renames and tuple-struct construction defeat name matching | §2 Pinned by, V3 | no `type` alias, `use … as` or renamed re-export of the tokens; both are braced named-field structs |
| Q18: enumerated duplication and leak lists miss forms | §2 Pinned by, V3 | no `unsafe` in `index_store`, token-naming fns or fns touching ticket fields; leak list by path or method |
| Q19: `truncate_locked` leaves `write_pos` stale after `set_len(0)` | §3 step 4, §11 | reset at once after `set_len(0)`; later failure poisons; variant of `keep_tail_after_rename_fails` |

**The lock-manager design check** (L1-L13, `.claude/reviews/lock-manager-design-check.md`).
Each closed by a named test (B8's merge condition).

| Finding | Slice | Test |
|---|---|---|
| L1 conflict retries outside the graph | B6 | `rql::conflict_wait_tests` (per-site waits and edges); `pgwire::block_error_tests::a_cycle_through_a_conflict_retry_and_a_ddl_fails_only_the_ddl`; compat `v10_reload::case_7_insert_select_against_a_blocks_create_index` |
| L2 replication apply leaks locks, skips lock losses | B2, B6 | `replication::server::tests::an_apply_that_loses_a_lock_is_retried_and_lands`, `an_apply_that_keeps_losing_its_lock_is_not_advanced_past` |
| L3 O minted only in pgwire | B2 | `mvcc::owner_tests::the_native_protocol_and_login_run_under_named_owners` |
| L4 release points | B2 | `mvcc::owner_tests::an_attempts_end_keeps_its_owners_table_locks`, `a_blocks_table_lock_survives_another_statements_retries` |
| L5 a block's DDL and the ticket | B5 | `pgwire::ddl_rewrite_tests::a_block_ddl_gives_its_access_exclusive_back` |
| L6 VACUUM's locks | B3b, B4 | `pgwire::ddl_lock_tests::plain_vacuum_runs_beside_a_writer_and_vacuum_full_waits`, `a_bare_vacuum_gives_each_table_back` |
| L7 Execute's shape check before the lock | B7 | `pgwire::shape_repair_tests::alter_while_execute_waits_for_its_lock_is_caught_after_the_build` |
| L8 the reader definition | B6 | `rql::conflict_wait_tests::an_autocommit_owner_that_wrote_is_no_reader` |
| L9 shadow DDL and a pending parent AE | B5 | `rql::shadow_lock::tests::shadow_ddl_does_not_queue_behind_a_pending_parent_access_exclusive`; `tests/shredded_shadow_ddl.rs::a_writers_shadow_ddl_does_not_queue_behind_a_pending_parent_alter` |
| L10 the shape-change mode by driver | B8 (input), B8b (Q1 decided: `auto` the default) | compat `driver_matrix::shape_change_mid_prepare_through_each_driver_in_both_modes` (all three modes), `wire_replay` (`…_under_the_default_answers_as_postgresql_17`), core `shape_repair_tests::auto_refuses_a_stale_statement_once_then_repairs_it` (§7 "As built (B8)", "As built (B8b)") |
| L11 FK DDL locks the parent | B4 | `pgwire::ddl_lock_tests::fk_ddl_locks_the_other_side` |
| L12 temporaries and the cost | B3b, B4 | `database::reload_tests::a_statement_private_temp_is_dropped_without_a_lock_or_retirement`; B3b's and B8's perf gates (§7 "As built (B3b)", below) |
| L13 RETURNING in the shape check | B7 | `pgwire::shape_repair_tests::returning_across_an_alter_is_repaired`; compat `prepared_shape_change::sqlx_cached_returning_decodes_the_new_shape_every_time` |

**Decision (B8, the owner's Q2 condition).** The W3 merge gate rests on
raw-wire replays of pgjdbc and npgsql validated against PostgreSQL 17,
which reproduce pgjdbc's `prepareThreshold` flip with its retry after
0A000 and npgsql's one-Sync batching with an error mid-batch (§13 "The
driver gate's sequences"). A real-driver run is a precondition for
advertising persistent indexes, not for merging.

**Decision (B8b, Q1, the owner's).** `rdb.shape_change` defaults to `auto`,
the behaviour-based switch finding L10 proposed: 0A000 (with
`R=RevalidateCachedQuery`) for a stale statement's first use, then the
fresh RowDescription when the same statement is executed again without a
new Parse. All four drivers of the matrix heal under it (§7 "As built
(B8b)"). Condition: it is not advertised until a real-driver run of pgjdbc
and Npgsql confirms the replays.
