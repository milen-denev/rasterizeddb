#!/usr/bin/env python3
"""usage: cmp.py DIR -> DIR/report.txt ; classifies each query."""
import sys, re, os, collections
D = sys.argv[1]
def parse(path):
    res, cur = {}, None
    for line in open(path, encoding='utf-8', errors='replace').read().split('\n'):
        m = re.match(r'^==Q(\d+) (\S+) (\S+)$', line)
        if m:
            cur = int(m.group(1)); res[cur] = {'shape': m.group(2), 'mode': m.group(3), 'rows': [], 'err': []}
            continue
        if cur is None: continue
        m = re.match(r'^psql:[^:]*:\d+: (ERROR|FATAL):\s+(.*)$', line)
        if m: res[cur]['err'].append(m.group(2)); continue
        if re.match(r'^psql:[^:]*:\d+: (NOTICE|WARNING|INFO)', line): continue
        res[cur]['rows'].append(line)
    # only the file's final newline leaves a stray '' (on the last block)
    if cur is not None and res[cur]['rows'] and res[cur]['rows'][-1] == '': res[cur]['rows'].pop()
    return res
qs = {}
cur = None
for line in open(os.path.join(D, 'queries.sql')):
    m = re.match(r'^\\echo ==Q(\d+) ', line)
    if m: cur = int(m.group(1)); continue
    if cur: qs[cur] = line.rstrip('\n')
pg, ours = parse(os.path.join(D, 'pg.txt')), parse(os.path.join(D, 'ours.txt'))
cats = collections.defaultdict(list)
for qid in sorted(qs):
    a, b = pg.get(qid), ours.get(qid)
    if b is None: cats['MISSING_OURS'].append((qid, '', '')); continue
    if a is None: cats['MISSING_PG'].append((qid, '', '')); continue
    pe, oe = a['err'], b['err']
    if a['mode'] == 'dml':
        # the tail and ROLLBACK run even after an error; compare first error + rows
        pass
    if pe and oe and a['mode'] != 'dml': cats['both_error'].append((qid, pe[0], oe[0])); continue
    if pe and not oe: cats['OURS_ACCEPTS'].append((qid, pe[0], '\n'.join(b['rows'][:6]))); continue
    if oe and not pe: cats['OURS_REFUSES'].append((qid, '\n'.join(a['rows'][:6]), oe[0])); continue
    if a['mode'] == 'dml' and (pe or oe):
        if bool(pe) != bool(oe): cats['DML_ERR_MISMATCH'].append((qid, '; '.join(pe), '; '.join(oe))); continue
        cats['both_error'].append((qid, pe[0], oe[0])); continue
    ra, rb = a['rows'], b['rows']
    if a['mode'] in ('sorted', 'dml'): ra, rb = sorted(ra), sorted(rb)
    if ra != rb:
        cats['WRONG'].append((qid, '\n'.join(ra[:12]), '\n'.join(rb[:12])))
    else:
        cats['same'].append((qid, '', ''))
with open(os.path.join(D, 'report.txt'), 'w') as out:
    out.write(' '.join(f"{k}={len(v)}" for k, v in sorted(cats.items())) + '\n')
    for k in ['WRONG', 'DML_ERR_MISMATCH', 'OURS_ACCEPTS', 'OURS_REFUSES', 'MISSING_OURS', 'MISSING_PG']:
        for qid, x, y in cats.get(k, []):
            out.write(f"\n### {k} Q{qid} [{pg.get(qid, ours.get(qid, {})).get('shape', '?')}]\n{qs[qid]}\n--- pg:\n{x}\n--- ours:\n{y}\n")
print(open(os.path.join(D, 'report.txt')).readline().strip())
