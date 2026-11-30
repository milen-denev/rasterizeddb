#!/usr/bin/env python3
"""Metamorphic query oracles: a server checked against itself, no PostgreSQL.

usage: oracle.py SEED NCASES OUTDIR
writes OUTDIR/setup.sql (gen.py's tables, plus secondary indexes so index
paths are taken) and OUTDIR/oracle.sql. Run it with oracle_run.sh, check
with oracle_check.py.

Each case is a group of statements whose answers must agree, whatever the
right answer is. That is what makes these useful here: a silent wrong answer
from a fast path (an index, the prefilter, a learned plan, the query cache)
shows up as two spellings of one question disagreeing.

- tlp:   COUNT(*) of t1 == COUNT where p + COUNT where NOT p + COUNT where
         p IS NULL (ternary logic partitioning, Rigger & Su 2020).
- norec: COUNT(*) WHERE p == SUM(CASE WHEN p THEN 1 ELSE 0 END), the second
         of which no index or filter can serve (Rigger & Su 2020).
- tlpagg: MAX/MIN/SUM over t1 == the same aggregate over the three
         partitions' UNION ALL.
- repeat: the same SELECT ... WHERE p three times; every answer the same
         (the query cache and learned paths kick in on repeats).

Each case is marked "\\echo ==C<n>.<k> <kind>" before statement k.
"""
import os
import sys

import gen

R = gen.R

INDEXES = [
    "CREATE INDEX t1_a_idx ON t1 (a)",
    "CREATE INDEX t1_s_idx ON t1 (s)",
    "CREATE INDEX t1_dt_idx ON t1 (dt)",
    "CREATE INDEX t1_c_idx ON t1 (c)",
]

AGG_COLS = ['a', 'b', 'sm', 'c', 'd', 's', 'dt', 'ts', 'id']


def case_tlp(p):
    return 'tlp', [
        "SELECT COUNT(*) FROM t1",
        f"SELECT COUNT(*) FROM t1 WHERE {p}",
        f"SELECT COUNT(*) FROM t1 WHERE NOT ({p})",
        f"SELECT COUNT(*) FROM t1 WHERE ({p}) IS NULL",
    ]


def case_norec(p):
    return 'norec', [
        f"SELECT COUNT(*) FROM t1 WHERE {p}",
        f"SELECT SUM(CASE WHEN {p} THEN 1 ELSE 0 END) FROM t1",
    ]


def case_tlpagg(p):
    agg = R.choice(['MAX', 'MIN'])
    col = R.choice(AGG_COLS)
    parts = " UNION ALL ".join(
        f"SELECT {col} AS v FROM t1 WHERE {w}" for w in (f"{p}", f"NOT ({p})", f"({p}) IS NULL")
    )
    return 'tlpagg', [
        f"SELECT {agg}({col}) FROM t1",
        f"SELECT {agg}(v) FROM ({parts}) AS u",
    ]


def case_repeat(p):
    cols = R.choice(['id', 'id, a', 'id, s', 'id, c, dt'])
    q = f"SELECT {cols} FROM t1 WHERE {p} ORDER BY id"
    return 'repeat', [q, q, q]


KINDS = [(case_tlp, 4), (case_norec, 4), (case_tlpagg, 2), (case_repeat, 2)]


def main():
    seed, n, out = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
    R.seed(seed)
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, 'setup.sql'), 'w') as fh:
        for line in gen.setup():
            fh.write(line + ';\n')
        for line in INDEXES:
            fh.write(line + ';\n')
    fns = [k for k, _ in KINDS]
    weights = [w for _, w in KINDS]
    with open(os.path.join(out, 'oracle.sql'), 'w') as fh:
        for c in range(1, n + 1):
            kind, stmts = R.choices(fns, weights)[0](gen.e_bool())
            for k, s in enumerate(stmts):
                fh.write(f"\\echo ==C{c}.{k} {kind}\n{s};\n")


if __name__ == '__main__':
    main()
