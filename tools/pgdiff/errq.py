import re,sys
pat=sys.argv[1]; n=int(sys.argv[2]) if len(sys.argv)>2 else 8
out=[]
for r in sys.argv[3:] or ['r4','r5','r6']:
    qs={};cur=None
    for l in open(f'{r}/queries.sql'):
        m=re.match(r'^\\echo ==Q(\d+) ',l)
        if m: cur=int(m.group(1)); continue
        qs[cur]=l.strip()
    cur=None; errs={}
    for l in open(f'{r}/ours.txt',errors='replace'):
        m=re.match(r'^==Q(\d+) ',l)
        if m: cur=int(m.group(1)); continue
        if 'ERROR' in l: errs.setdefault(cur,l.split('ERROR:  ')[-1].strip())
    out+=[(len(qs[q]),r,q,e,qs[q]) for q,e in errs.items() if re.search(pat,e)]
for _,r,q,e,s in sorted(out)[:n]: print(f'{r} Q{q}: [{e[:90]}]\n     {s[:260]}')
