#!/usr/bin/env python3
"""usage: errpair.py DIR : for queries where both sides error, the pairs of first errors (normalized), counted."""
import sys, re, os, collections
D = sys.argv[1]
def parse(path):
    res, cur = {}, None
    for line in open(path, encoding='utf-8', errors='replace'):
        m = re.match(r'^==Q(\d+) (\S+) (\S+)$', line.rstrip('\n'))
        if m: cur = (int(m.group(1)), m.group(2)); res[cur] = []; continue
        m = re.match(r'^psql:[^:]*:\d+: (ERROR|FATAL):\s+(.*)$', line.rstrip('\n'))
        if m and cur: res[cur].append(m.group(2))
    return res
pg, ours = parse(os.path.join(D, 'pg.txt')), parse(os.path.join(D, 'ours.txt'))
norm = lambda s: re.sub(r'\d+', 'N', re.sub(r'"[^"]*"', '"X"', s))[:90]
c = collections.Counter()
for k in pg:
    if pg[k] and ours.get(k):
        c[(k[1], norm(pg[k][0]), norm(ours[k][0]))] += 1
for (shape, a, b), n in c.most_common():
    print(f"{n:4} {shape:4} PG: {a}\n          US: {b}")
