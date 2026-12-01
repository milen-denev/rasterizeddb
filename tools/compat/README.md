# Mixed-version checks

`mixed_version.py` runs an older release's server and the build under test
over the same data directory and the same replication link. It answers the
question an operator has before an upgrade: will the new binary read what the
old one wrote, and can the two run side by side for the length of a rolling
upgrade?

```bash
gh release download v1.1.1 -p 'rasterizeddb-server-*-linux-x86_64.tar.gz'
tar xzf rasterizeddb-server-1.1.1-linux-x86_64.tar.gz
cargo build --release -p rasterizeddb_core --bin rasterizeddb_core
python3 tools/compat/mixed_version.py \
    --old rasterizeddb-server-1.1.1-linux-x86_64/rasterizeddb \
    --new target/release/rasterizeddb_core \
    --work /var/tmp/rdb-compat          # kept on failure; --only NAME to pick
```

Needs `psql` and `pg_isready`. Each scenario has its own directory and its own
servers, which are killed when it ends, however it ends.

| Scenario | What passes |
|---|---|
| `upgrade` | old writes (every column kind, a unique and a plain index, a hash-partitioned table, a view, a sequence) and stops; new opens the directory and answers exactly as old did; new's own writes survive its restart; the sequence never hands out a value again |
| `crash-upgrade` | old is SIGKILLed after acknowledged commits; new recovers old's log and every acknowledged commit is there |
| `downgrade` | new writes with `--data-checksums on`; old either refuses to start (a loud failure, allowed) or answers exactly as new did, and new reopens what old then wrote |
| `replication` | a rolling upgrade of a two-node multi-primary cluster: both old, then one new, then both new; writes on both sides converge at every step |
| `fresh-cluster` | two empty nodes of the new build started together as a cluster replicate |

"Answers exactly" is byte for byte, over ordered probes (`PROBES`): whole rows,
an index lookup, JSON paths, a grouped aggregate over the partitioned table and
the view. A difference writes `<label>.expected` and `<label>.got` beside the
servers' log.

Writes made on two primaries at the same time touch disjoint rows. Statement-based
multi-primary does not serialise overlapping writes (docs/replication.md §9.4).
That is not a version question, and a check that relied on it would fail for
reasons unrelated to the upgrade.

The nightly `Correctness` workflow runs every scenario against the latest
release, and a failure fails the run.

## What it has found

- **A fresh multi-primary cluster stalled at its first transaction** (1.1.1 and
  earlier). Every node creates its privileges table, `__rdb_acl`, at its first
  start, and replicated that `CREATE TABLE`. Each peer then refused the other's
  as already existing, and the streams stopped. Now the table's create is
  `IF NOT EXISTS`, its rows are written by one upsert, and an apply that finds
  a peer's `__rdb_*` catalogue already in place takes it as done. That last
  part also lets the fixed build join a cluster with older nodes. The
  `replication` scenario starts each 1.1.1 node alone once first, so that its
  catalogues already exist before it joins.
