# Correctness harnesses

Two ways to find queries that return a wrong answer without an error, the
bug class an engine's own tests miss because they compare it with itself.
`.github/workflows/correctness.yml` runs both nightly.

## Metamorphic oracles: the server against itself

```sh
python3 tools/pgdiff/oracle.py SEED 600 /tmp/or     # setup.sql + oracle.sql
tools/pgdiff/oracle_run.sh target/release/rasterizeddb_core /tmp/or
python3 tools/pgdiff/oracle_check.py /tmp/or        # exit 1 on any violation
```

Each case asks one question several ways (ternary logic partitioning,
NoREC, partitioned MIN/MAX, a repeated SELECT through the query cache and
learned paths) over `gen.py`'s tables with secondary indexes on them. No
PostgreSQL. A seed replays exactly. A `VIOLATION_*` (two answers differ) or
`MISSING` (a panic) fails the check; `ERR_MISMATCH` (one spelling refused,
another answered) is reported, and fails it too with `--strict`.

## PostgreSQL 17 differential

```sh
python3 tools/pgdiff/gen.py SEED 300 /tmp/d         # or gen2..gen5
tools/pgdiff/run.sh target/release/rasterizeddb_core /tmp/d   # docker postgres:17
python3 tools/pgdiff/cmp.py /tmp/d                  # report.txt: WRONG / OURS_REFUSES / ...
```

`tobind.py DIR OUT` turns WHERE literals into `$n` parameters with psql's
`\bind`, which exercises the extended protocol. `wdiff.py`, `cluster.py`,
`errq.py` and `errpair.py` triage a report; `up.sh BIN` and `pq.sh 'SQL'`
give a live side-by-side for probing one statement.

`builtin_rows.sh` writes PostgreSQL 18's built-in rows of `pg_proc` and
`pg_operator` into `rasterizeddb_core/src/pgwire/`, for the catalogues here.

Generators: `gen.py` (every common type, joins, CTEs, windows, set
operations, DML in rolled-back blocks), `gen2.py` (wider types), `gen3.py`
(function surface, DISTINCT ON, FILTER), `gen4.py` (writes under
constraints), `gen5.py` (window frames, date/time, jsonb, arrays).

Needs python3, psql, docker (differential only) and a built server.
