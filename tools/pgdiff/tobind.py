#!/usr/bin/env python3
"""usage: tobind.py IN_DIR OUT_DIR : rewrites SELECT queries so WHERE comparison literals are $n params with \\bind."""
import re,sys,os,shutil
src,dst=sys.argv[1],sys.argv[2]
os.makedirs(dst,exist_ok=True); shutil.copy(f'{src}/setup.sql',f'{dst}/setup.sql')
lit=re.compile(r"(?P<op><=|>=|<>|!=|=|<|>)\s*(?P<v>'(?:[^']|'')*'|-?\d+(?:\.\d+)?)(?![\w.:'])")
out=[]; lines=open(f'{src}/queries.sql').read().split('\n'); i=0; n=0
while i < len(lines)-1:
    echo, sql = lines[i], lines[i+1]; i+=2
    if not sql.startswith('SELECT') or ' WHERE ' not in sql or ';' in sql[:-1]:
        continue
    head, where = sql.split(' WHERE ', 1)
    tail = ''
    m2 = re.search(r' (GROUP BY|ORDER BY|LIMIT|OFFSET|HAVING|UNION|INTERSECT|EXCEPT) ', where)
    if m2: where, tail = where[:m2.start()], where[m2.start():]
    vals=[]
    def sub(m):
        v=m.group('v')
        if v.startswith("'"): v=v[1:-1].replace("''","'")
        if ' ' in v or v=='' or '\\' in v or '"' in v: return m.group(0)
        vals.append(v); return f"{m.group('op')} ${len(vals)}"
    # only outside quotes: crude but literals themselves are matched whole
    new_where=lit.sub(sub, where)
    if not vals: continue
    n+=1
    out.append(echo); out.append(f"{head} WHERE {new_where}{tail.rstrip(';')}".rstrip(';') + f" \\bind {' '.join(vals)} \\g")
open(f'{dst}/queries.sql','w').write('\n'.join(out)+'\n')
print(n,'queries')
