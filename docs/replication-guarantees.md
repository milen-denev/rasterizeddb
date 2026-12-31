# Replication: what is guaranteed, and how it is tested

A reviewer's question, taken point by point: what happens under network
partitions, concurrent writes to the same rows, long disconnections, duplicate
delivery, and partial failures, and which consistency each mode promises. Each
answer names the code and the tests behind it, and says plainly where a test is
missing or a guarantee does not hold.

## 0. Three modes, three different promises

| Mode | How a write travels | What it promises |
|---|---|---|
| **Statement multi-primary** (`--replication-peers`, docs/replication.md) | Each node commits locally, then ships the transaction's statements to its peers, asynchronously by default | Every node eventually applies every other node's transactions, each once and in its origin's order. **Not** that concurrent writes on two nodes agree: they can diverge, and `REPLICATION CHECK` finds it (§2) |
| **Statement + strict** (`--replication-mode quorum:N --replication-strict`) | As above, but a commit waits for N peers and a node that sees fewer than N refuses writes | A commit the client was told succeeded reached N peers. The minority side of a clean partition cannot write. Still not conflict prevention |
| **Certified** (`--raft-mode certified`, docs/certified-replication.md) | Raft orders every transaction; each node certifies it against the transactions it ran concurrently with | Two transactions on different nodes that touch the same row cannot both commit: the later fails with `40001`. Every node applies the same transactions in the same order |

A fourth mode, Raft leader mode for shards (docs/sharding.md), has one writer
per shard and is linearizable. Logical replication (docs/logical-replication.md)
streams changes out to other systems and is not node-to-node.

Statement multi-primary is **eventually consistent, not serializable across
nodes**. Use it where nodes write disjoint data (per-region tenants,
append-mostly logs) or where an occasional conflict is found and repaired. Use
certified mode where two nodes may write the same rows.

## 1. Network partitions

**Statement mode.** Without `--replication-strict` both sides of a partition
keep accepting writes, and they are reconciled by the conflict policy when the
link returns (§2). With strict and `quorum:N`, `Replication::admit_write`
(`replication/manager.rs`) refuses a write with `25006` before it commits
while fewer than N peers are streaming, and a commit whose peers do not
acknowledge it within the timeout fails with `08007`.

Two honest limits. The peer count is read when the write starts, so a
partition that begins during a commit gives `08007` with the row committed
locally, not undone. And a non-transitive partition (A cannot reach C, both
reach B) leaves A and C each seeing a quorum, so both keep writing.

**Certified and Raft modes.** A node without a leader cannot commit (`40001`,
"no leader"); a minority cannot elect one.

| Tested by | Kind |
|---|---|
| `replication/strict_tests.rs`: `under_strict_majority_a_node_writes_through_one_lost_peer_and_refuses_when_isolated`, `a_strict_node_without_its_peers_refuses_writes_before_committing_them`, `a_strict_commit_its_peer_never_acknowledges_is_reported_08007_and_stands_locally` | two or three in-process nodes over real TLS sockets; the partition is a stopped peer |
| `rasterizeddb_raft/tests/sim.rs`: `raft_sim_three_nodes_many_seeds`, `raft_sim_five_nodes_many_seeds` | deterministic simulation over many seeds: random link cuts, crashes, message loss and reordering; checks one leader per term and identical applied prefixes |
| `replication/hardening_tests.rs`: the `partition` helper (both directions of the link paused) in the §2 tests | in-process |

**Not yet tested:** a real network cut between processes (the cluster script,
`tools/certified/cluster_test.py`, kills processes but does not cut links), and
the non-transitive partition above.

## 2. Concurrent writes to the same rows

**Statement mode** ships statements, ordered per origin. Two origins'
streams are ordered against each other only by hybrid logical clock (HLC). What
two nodes that update one row while apart end up holding depends on the
conflict policy, and each case is pinned by a test in
`replication/hardening_tests.rs`:

| Policy | Outcome | Test |
|---|---|---|
| `abort` (default) | Both UPDATEs apply cleanly on the other node, after its own, so **each node ends with the other's value**. Nothing stalls. `REPLICATION CHECK` reports the table as different | `one_row_updated_on_both_nodes_apart_diverges_and_the_check_finds_it` |
| `last-writer-wins` | Converges on the later write | `one_row_updated_on_both_nodes_apart_converges_under_last_writer_wins` |
| `last-writer-wins`, *different* rows of one table | The comparison is per **table** (the storage keeps no per-row commit stamp), so the earlier node's write to another row is dropped on the later node as superseded. **That write is lost on one node**, and the check reports it | `last_writer_wins_drops_an_earlier_write_to_another_row_of_the_table` |
| `skip` | A statement that fails on apply is skipped and the rest of its transaction applies: a transaction can land in part | `replication/server.rs` unit tests |

`abort` stalls a stream only when a statement *fails* on apply (a duplicate
key, a missing table). A statement that applies cleanly to different data,
such as an UPDATE of a row the other node also changed, does not fail, and
that is how two nodes come to hold different rows.

The HLC accepts any timestamp a peer sends (`replication/hlc.rs`,
`HybridClock::observe`): a node whose wall clock runs ahead pulls every node's
clock forward, and under `last-writer-wins` its writes win. There is no skew
bound yet; run NTP.

**Certified mode** detects the conflict before commit. `Certifier::certify`
(`core/shard/certify.rs`) compares the row, unique-key and foreign-key keys
each transaction wrote against those of every transaction committed since it
started (64-bit hashed keys, a window of 100,000 transactions), and the later
one fails with `40001` on every node alike. A local transaction a certified
one overlaps is doomed and fails at its COMMIT (`core/shard/certified.rs`).

| Tested by | Kind |
|---|---|
| the three tests in the table above | in-process, two nodes |
| `writers_racing_for_one_row_leave_both_nodes_with_the_same_value`, `concurrent_writers_on_both_nodes_converge_with_nothing_lost_or_doubled` (disjoint keys) | in-process |
| `manager.rs`: `last_writer_wins_keeps_the_later_write`, `a_timestamp_tie_is_broken_the_same_way_on_both_nodes` | unit |
| `core/shard/certify.rs` certifier tests | unit |
| `tools/certified/cluster_test.py`: `overlap`, `no-lost-update`, `doomed`, `parent-child` | three real processes; run by hand, **not in CI** |

## 3. Recovery after a long disconnection

A node's log keeps what its peers have not acknowledged, up to a budget.
When a peer reconnects, the sender reads from the position the peer reports
(`replication/peer.rs`) and streams the backlog. If that part of the log has
been removed, the link goes to `needs reseed` and sends nothing: the node must
be seeded again from a backup (docs/replication.md §8). It is never sent a
partial history. In Raft modes a follower too far behind receives a snapshot
in-band.

| Tested by | Kind |
|---|---|
| `tests.rs`: `a_peer_that_was_paused_catches_up_when_it_resumes`, `a_resync_pulls_every_batch_and_not_just_the_first` | in-process |
| `hardening_tests.rs`: `a_restarted_node_misses_nothing_and_repeats_nothing`, `a_peer_ahead_of_this_nodes_log_is_not_sent_to_until_an_operator_adopts_it`, `a_replicating_node_restores_with_its_whole_stream` | in-process, on disk |
| `log.rs`: `a_peer_asking_for_dropped_history_is_told_it_cannot_be_served`, `a_file_a_connected_peer_still_needs_outlives_the_budget_up_to_a_limit` | unit |
| `sim.rs`: `raft_sim_a_restarted_follower_catches_up_while_idle` | simulation |
| `cluster_test.py`: `restart`, `crash-under-load`, `leader-snapshot`, `certified-snapshot` | three processes, by hand |

**Not yet tested end to end:** a statement-mode disconnection long enough to
outlast the log budget, through to the reseed. The disconnections tested last
seconds.

## 4. Each transaction applied once

Each shipped transaction carries `(origin node, sequence number)`. The
receiver applies an origin's transactions one at a time, in sequence, refuses
a gap, and treats a sequence it has already applied (or its own origin) as a
duplicate (`replication/server.rs`, `apply_one`). The applied position is
written ahead in the same WAL as the transaction, and counts only if the
transaction committed, so a crash between applying and noting cannot replay it
(docs/replication.md §5.2).

| Tested by | Kind |
|---|---|
| `tests.rs`: `resending_the_same_transaction_changes_nothing`, `a_replicated_transaction_is_not_echoed_back` | in-process |
| `server.rs`: `the_same_record_twice_is_applied_once`, `a_record_that_skips_a_sequence_is_refused_as_a_gap` | unit |
| `hardening_tests.rs`: `a_record_arriving_twice_at_once_is_applied_once` | in-process |
| `core/power_loss/replication_crash_tests.rs`: `a_peer_cut_anywhere_has_applied_each_transaction_once` and its schema-change and mixed-block variants | the disk image cut at every sync point of an apply, then reopened |

**What it does not cover:** a *client* that retries a commit it was told
failed with `08007` commits it a second time. Nothing deduplicates at the
client level; make retried writes idempotent (an `ON CONFLICT` key).

## 5. Consistency, summarised

- **Per origin:** each node's transactions are applied everywhere in the order
  that node committed them, each once.
- **Across origins (statement mode):** ordered by HLC only. Concurrent
  transactions on two nodes are not serialized, and can leave nodes holding
  different rows (§2). `REPLICATION CHECK` compares every table's rows between
  two nodes and reports the differences; it does not repair them.
- **Strict mode** adds: a commit reported as successful reached N peers. `COMMIT
  PREPARED` is held to the same.
- **Certified mode:** every node applies one total order, and no two
  committed transactions overlap in what they wrote. Reads are local
  snapshots and can trail the latest commit by the apply delay.
- **Statements, not row images:** a non-deterministic function in a
  replicated write (`now()`, `random()`) gives each node its own value. It is
  warned about, not refused.

## 6. Partial failures

A transaction's replication record is written to the log before the commit and
released to peers only once the commit is durable. A transaction that fails
after its record was written is voided in place. A receiver that cannot sync
an apply batch halts that origin's stream and acknowledges nothing, so the
sender resends.

| Tested by | Kind |
|---|---|
| `manager.rs`: `a_prepared_record_is_not_released_until_it_is_settled`, `a_record_whose_transaction_aborted_is_voided_in_place` | unit |
| `tests.rs`: `committing_releases_nothing_until_the_outcome_is_durable` | in-process |
| `server.rs`: `a_failed_sync_halts_the_origin_and_acknowledges_nothing` | unit |
| `log.rs`: torn-tail and corrupt-record recovery tests | unit |
| `power_loss`: `an_origin_cut_anywhere_keeps_its_rows_and_its_records_the_same_set`; `raft_crash_tests.rs`: `a_cut_at_any_raft_store_sync_keeps_every_finished_step` | the disk image cut at every sync point, then reopened |

**Not yet tested:** a crash during a partition, and two nodes failing at once,
in statement mode. The power-cut suites cut one node at a time.

## 7. Open work, in the order it matters

1. Row-level `last-writer-wins` (§2): needs a commit stamp per row.
2. A real network-partition test between processes, including a
   non-transitive one, run in CI alongside `cluster_test.py`.
3. A bound on accepted HLC skew.
4. An end-to-end test of a disconnection that outlasts the log budget, through
   to the reseed.
