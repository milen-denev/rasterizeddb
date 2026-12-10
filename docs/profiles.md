# Server profiles

A profile is a named set of start-up settings that together make one trade.
Start the server with `--profile NAME[,NAME…]` (`--mission-critical` is
shorthand for `--profile mission-critical`). The registry lives in
`rasterizeddb_core/src/profiles.rs`; `--list-profiles` prints it,
`--list-profiles --json` prints it for tools (the hosted portal reads that),
and `SHOW PROFILES` returns it from a running server with an `active` column.

Rules:

- A profile fills only settings nothing else gave: an explicit flag, or a
  value saved with `SET CONFIG`, wins.
- Except a **required** setting: one the profile cannot keep its promise
  without (synchronous commit under `mission-critical`). A flag that
  contradicts it refuses to start, with a message saying which.
- Profiles combine with commas. Two limits on the same thing (a timeout)
  combine to the stricter one: `hosted,mission-critical` runs with a 30 s
  statement timeout. Otherwise two that set the same flag to different values
  refuse to start together (`mission-critical,throughput` disagree on
  synchronous commit; `analytics,hosted` on whether statements have a limit
  at all).
- The server prints one line at start naming the profiles and every setting
  they filled.

| Profile | For | What it costs |
|---|---|---|
| `mission-critical` | data whose loss or corruption is unacceptable: every best effort becomes a guarantee or a loud failure | an fsync per commit; with replication, an isolated node stops taking writes; 30 s statement and 60 s idle-transaction limits; a daily backup restore; writes stop under 1 GiB of free disk; statements are ended past 90% of memory |
| `high-availability` | a replicated cluster that keeps writing through the loss of a minority, every commit on a majority | a round trip to a majority per commit; the minority side of a partition stops writing; needs `--peer`s |
| `throughput` | the most writes per second, for data that can be rebuilt | an OS crash or power loss can lose the last 200 ms of acknowledged commits (never part of one, never corruption) |
| `analytics` | long reports and exploration | no statement deadline; a runaway query runs until cancelled |
| `hosted` | a server run for someone else | statement literals blanked in the log; idle sessions closed after 30 minutes |
| `development` | local and CI servers | verbose log that keeps statement values |

What each sets, exactly (`--list-profiles`):

```
mission-critical   --synchronous-commit on (required), --wal-truncate-damaged off (required),
                   --replication-strict on, --statement-timeout-ms 30000,
                   --idle-in-transaction-session-timeout 60000, --log-level warn,
                   --data-checksums on, --s3-verify-hours 24,
                   --data-checksums-verify on, --vacuum-precise-horizon on,
                   --scrub-interval-hours 24, --repair-from-peers on,
                   --storage-check refuse, --write-min-free 1GiB, --memory-limit 90%
high-availability  --replication-mode majority (quorum of half the peers, rounded up),
                   --replication-strict on, --replication-ack-timeout-ms 2000,
                   --synchronous-commit on (required)
throughput         --synchronous-commit off (required), --wal-writer-delay-ms 200,
                   --replication-mode async
analytics          --statement-timeout-ms 0, --idle-in-transaction-session-timeout 600000,
                   --query-stats on
hosted             --log-statement-values off, --statement-timeout-ms 60000,
                   --idle-in-transaction-session-timeout 60000,
                   --idle-session-timeout 1800000, --synchronous-commit on (required)
development        --log-level info, --query-stats on, --log-statement-values on
```

A common production choice is `--profile mission-critical,high-availability`
on every node of a three-node cluster, with `--ops-listen` for probes. See
`docs/mission-critical.md` for what those guarantees mean and what is still
not promised.
