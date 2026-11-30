import re,sys,difflib
D=sys.argv[1]
def parse(p):
    res,cur={},None
    for l in open(p,encoding='utf-8',errors='replace').read().split('\n'):
        m=re.match(r'^==Q(\d+) \S+ (\S+)',l)
        if m: cur=int(m.group(1)); res[cur]=(m.group(2),[]); continue
        if cur: res[cur][1].append(l)
    return res
qs={};cur=None
for l in open(f'{D}/queries.sql'):
    m=re.match(r'^\\echo ==Q(\d+) ',l)
    if m: cur=int(m.group(1)); continue
    qs[cur]=l.strip()
pg,o=parse(f'{D}/pg.txt'),parse(f'{D}/ours.txt')
for q in [int(x) for x in re.findall(r'### WRONG Q(\d+)',open(f'{D}/report.txt').read())]:
    mode,a=pg[q]; b=o[q][1]
    if mode in('sorted','dml'): a,b=sorted(a),sorted(b)
    print('=== Q',q,qs[q][:300])
    for d in list(difflib.unified_diff(a,b,lineterm='',n=0))[2:14]: print('   ',d)
