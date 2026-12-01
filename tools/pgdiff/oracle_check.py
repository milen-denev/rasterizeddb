#!/usr/bin/env python3
"""usage: oracle_check.py DIR -> DIR/oracle_report.txt.

Exit 1 on a VIOLATION_* (two spellings answered differently: a silent wrong
answer) or MISSING (statements unanswered: a panic closed the connection).
ERR_MISMATCH (one spelling refused, another answered) is reported and does
not fail the run; `--strict` makes it fail too.

Reads DIR/oracle.sql and DIR/ours.txt (from oracle_run.sh). A case whose
statements all failed is skipped (counted as `error`); one where only some
failed is a violation (ERR_MISMATCH): the same question answered by one
spelling and refused by another.
"""
import collections
import os
import re
import sys

D = sys.argv[1]


def parse(path):
    res, cur = {}, None
    for line in open(path, encoding='utf-8', errors='replace').read().split('\n'):
        m = re.match(r'^==C(\d+)\.(\d+) (\S+)$', line)
        if m:
            cur = (int(m.group(1)), int(m.group(2)))
            res[cur] = {'kind': m.group(3), 'rows': [], 'err': []}
            continue
        if cur is None:
            continue
        # psql prefixes an error with the file and line when it reads a file,
        # and prints it bare when it reads stdin (oracle_run.sh pipes it).
        m = re.match(r'^(?:psql:[^:]*:\d+: )?(ERROR|FATAL):\s+(.*)$', line)
        if m:
            res[cur]['err'].append(m.group(2))
            continue
        if re.match(r'^psql:[^:]*:\d+: (NOTICE|WARNING|INFO|DETAIL|HINT)', line):
            continue
        if line == '':
            continue
        res[cur]['rows'].append(line)
    return res


sql = collections.defaultdict(dict)
cur = None
for line in open(os.path.join(D, 'oracle.sql'), encoding='utf-8'):
    m = re.match(r'^\\echo ==C(\d+)\.(\d+) ', line)
    if m:
        cur = (int(m.group(1)), int(m.group(2)))
        continue
    if cur:
        sql[cur[0]][cur[1]] = line.rstrip('\n')

out = parse(os.path.join(D, 'ours.txt'))
cases = collections.defaultdict(dict)
for (c, k), v in out.items():
    cases[c][k] = v

cats = collections.defaultdict(list)


def num(rows):
    try:
        return int(rows[0]) if rows else None
    except ValueError:
        return None


for c in sorted(sql):
    parts = cases.get(c, {})
    if len(parts) != len(sql[c]):
        cats['MISSING'].append((c, f"{len(parts)} of {len(sql[c])} statements answered (a panic closes the connection)"))
        continue
    stmts = [parts[k] for k in sorted(parts)]
    kind = stmts[0]['kind']
    # tlp and tlpagg ask the whole table first, without p: an error from p
    # alone is the same refusal in every spelling that evaluates it, not a
    # disagreement. Those spellings must agree with each other.
    with_p = stmts[1:] if kind in ('tlp', 'tlpagg') else stmts
    if any(s['err'] for s in with_p) and stmts[0]['err'] and kind in ('tlp', 'tlpagg'):
        cats['error'].append((c, stmts[0]['err'][0]))
        continue
    errs = [bool(s['err']) for s in with_p]
    if all(errs):
        cats['error'].append((c, with_p[0]['err'][0]))
        continue
    if any(errs):
        cats['ERR_MISMATCH'].append((c, ' | '.join(s['err'][0] if s['err'] else 'ok: ' + ' '.join(s['rows'][:3]) for s in with_p)))
        continue
    rows = [s['rows'] for s in stmts]
    if kind == 'tlp':
        whole, parts3 = num(rows[0]), [num(r) for r in rows[1:]]
        ok = whole is not None and None not in parts3 and whole == sum(parts3)
        detail = f"COUNT(*)={whole} but p+NOT p+NULL = {parts3}"
    elif kind in ('norec', 'tlpagg', 'repeat'):
        ok = all(r == rows[0] for r in rows[1:])
        detail = ' vs '.join(repr(r[:6]) for r in rows)
    else:
        ok, detail = False, f"unknown kind {kind}"
    if ok:
        cats['same'].append((c, ''))
    else:
        cats['VIOLATION_' + kind].append((c, detail))

bad = {k: v for k, v in cats.items() if k.isupper() or k.startswith('VIOLATION')}
with open(os.path.join(D, 'oracle_report.txt'), 'w') as fh:
    fh.write(' '.join(f"{k}={len(v)}" for k, v in sorted(cats.items())) + '\n')
    for k in sorted(bad):
        for c, detail in bad[k]:
            fh.write(f"\n### {k} C{c}\n")
            for i in sorted(sql[c]):
                fh.write(sql[c][i] + '\n')
            fh.write(f"--- {detail}\n")
print(open(os.path.join(D, 'oracle_report.txt')).readline().strip())
gating = [k for k in bad if k.startswith('VIOLATION') or k == 'MISSING' or ('--strict' in sys.argv and k == 'ERR_MISMATCH')]
sys.exit(1 if gating else 0)
