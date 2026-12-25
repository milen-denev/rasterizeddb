# High availability

What keeps a RasterizedDB deployment serving when a process, a machine or a site fails, which setup gives which guarantee, and where each is described in full. For planned work (an upgrade, a configuration change, a restart), see [Zero-downtime upgrades and restarts](zero-downtime.md).

## Choosing a setup

| You need | Use | What a failure costs |
|---|---|---|
| One server that loses nothing it acknowledged | One server with synchronous commit, or the [mission-critical profile](profiles.md) | The server is offline until it restarts. Every acknowledged commit is there when it does. |
| A warm second copy, or writes in two places, where a rare conflict is acceptable | [Replication](replication.md) (asynchronous, multi-primary) | The other nodes keep serving reads and writes. Clients of the failed node reconnect to another. Commits the failed node had not shipped yet arrive when it returns. |
| No acknowledged commit lost with a node | Replication with `--replication-mode majority` and `--replication-strict on` (the [high-availability profile](profiles.md)) | A commit is acknowledged once a majority of the cluster holds it. The majority side keeps writing; a node that cannot reach enough peers refuses writes (`25006`) instead of diverging. |
| Every node writable and never two conflicting commits | [Certified multi-primary replication](certified-replication.md) (Raft-ordered, three or more nodes) | The cluster keeps writing while a majority is up. A transaction that overlaps one committed on another node fails with `40001` before its client hears it committed. |
| More data or load than one machine | [The sharding gateway](gateway.md), two or more gateways behind a load balancer | A gateway down: its clients reconnect to another. A shard down: its keys are unavailable until it is back; other shards keep serving. See [High availability of a sharded cluster](gateway.md). |
| A copy that survives the loss of everything above | [S3 backups](s3-backup.md), with the log shipped continuously | Restore to a moment, on a new machine. |

Replication and certified replication keep a database available through a failure. Backups bring it back after a loss that took every node, or after a mistake that replicated. A production deployment wants both.

## What each layer does at a failure

**One server.** A crash of the server process loses nothing that was acknowledged; with synchronous commit on, neither does a power loss. At the next start the write-ahead log is replayed and index snapshots are loaded, so a clean stop restarts in seconds and a crash in the time the log takes to replay. The server refuses to open a log damaged in the middle instead of dropping committed history (unless told otherwise).

**A replicating cluster.** Every node takes reads and writes. A node that is down is caught up from its peers' replication logs when it returns, up to `--replication-retention-mb`; past that it needs a fresh base copy. There is no leader, so there is no election to wait for: clients move to another node, by a load balancer or by a list of addresses in the driver. To update the cluster, restart its nodes one at a time and wait for `/readyz` on each before the next; with strict replication the other nodes keep taking writes meanwhile.

**A majority cluster.** With `majority` mode a commit waits for acknowledgement from half the peers, rounded up, for at most `--replication-ack-timeout-ms` (2 s in the profiles). With strict replication a commit its peers missed fails with `08007` and an isolated node refuses writes. This is the setup where "acknowledged" means "on more than one machine".

**A certified cluster.** Commits are ordered by a Raft log among the nodes. The cluster elects a new leader for that log by itself when the leader fails; one that is stopped on purpose hands over first, and a commit that finds no leader waits for one (`--raft-leader-wait-ms`). Clients are not tied to the leader, since every node takes writes. A witness (a member that votes and keeps the log, with no data) lets two sites keep a majority with a third small machine.

**A sharded cluster.** Gateways hold no data, so any number of them serve the same cluster. Each shard is a server and is protected as one. Per-shard Raft replicas exist as a preview: the gateway does not yet follow a change of leader.

## What clients must do

High availability on the server side needs two things from the application:

- **Reconnect.** Use a connection pool that replaces a closed connection, with more than one address (or a load balancer's) where there is more than one node or gateway.
- **Retry what is safe to retry.** These certainly left nothing behind, so the work can be run again, on another node where there is one: `40001` (a certified or serialization conflict), `40P01` (a deadlock), `25006` on a node that lost its majority, a failure to connect, and `57P03` from a gateway that reports the parameter `rdb.refusals` as `exact` (1.2.10 and later). RasterizedDB's own clients say so themselves: `IsSafeToRetry` in .NET, `safeToRetry` in JavaScript, `is_safe_to_retry()` in Rust.
- **Do not repeat blindly** a statement that failed after it was sent: with `08007`, with a lost connection, with a timeout, or with `57P01` (the server or gateway is stopping), which may also reach a client whose statement has just run. Check first, or make it idempotent. Inside a transaction whose `COMMIT` had not been sent, all of these mean that it was rolled back, and the whole transaction can be run again.

A transaction that was open when its node stopped is rolled back and must be run again from its start.

## Checking that it works

- `/livez`, `/readyz` and `/metrics` on the operations port (`--ops-listen`) for a load balancer and a monitor. `/readyz` answers 503 with one line why while the server starts and from the moment it is told to stop. With `--stop-delay-secs` the node serves on for that long before it closes anything.
- `SHOW REPLICATION STATUS` and the replication metrics for each link's lag and state; `REPLICATION CHECK` to compare nodes.
- With S3 backups, `--s3-verify-hours` restores the backup and reads it back on a schedule, so a backup that cannot be restored is found before it is needed.
- Stop a node on purpose, in a test environment that mirrors production, and watch what clients see. The figures in this section are what the software does; the pause your users feel also depends on your load balancer's health checks and your drivers' timeouts.

## Limits

- Asynchronous replication is eventually consistent: two nodes changing the same rows at the same moment both commit, and the conflict policy decides afterwards. Use `majority` with strict replication, or certified mode, where that is not acceptable.
- No setup moves an open transaction to another node. It is rolled back, and the client runs it again.
- Per-shard Raft replicas are a preview; until the gateway follows a leader change, protect each shard as a single server.
- In a Raft group (a shard's replicas), an `UPDATE` or a `DELETE` reaches the followers by the row's key. A table with no primary key or unique constraint is addressed by every column instead, by the bytes each column is stored in. While a member of the group runs 1.2.9, a table with no key and a float, JSON, array or bytes column refuses `UPDATE` and `DELETE` (`0A000`). `ALTER COLUMN … SET EXPRESSION`, `DROP EXPRESSION`, `DROP IDENTITY` and `SET GENERATED`, which 1.2.9 does not know, are refused as well, and so are a `DEFAULT`, a `CHECK` or a generated column that calls a function made with `CREATE FUNCTION`, a `DEFAULT` that names the session (`current_user`), is a condition (`(1 = 1)`) or is a number outside the range of its column: finish the upgrade first. A column-only table needs none: its rows are named by what they held (see [columnar-tables.md](columnar-tables.md#replication)).
- Tables kept in memory are empty after a restart of their server.
