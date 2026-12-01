import re,sys,collections
txt=open(sys.argv[1]).read()
blocks=re.split(r'\n### ',txt)[1:]
for cat in sys.argv[2:]:
    c=collections.defaultdict(list)
    for b in blocks:
        h,rest=b.split('\n',1)
        if not h.startswith(cat+' '): continue
        sql=rest.split('\n',1)[0]
        pg=rest.split('--- pg:\n',1)[1].split('\n--- ours:\n')[0]
        ours=rest.split('--- ours:\n',1)[1]
        key=(ours if cat=='OURS_REFUSES' else pg).split('\n')[0]
        key=re.sub(r'"[^"]*"','"?"',key); key=re.sub(r"'[^']*'","'?'",key); key=re.sub(r'\d+','N',key)[:150]
        c[key].append((h.split()[1],sql))
    print(f'##### {cat}: {sum(len(v) for v in c.values())} in {len(c)} clusters')
    for k,v in sorted(c.items(),key=lambda x:-len(x[1])):
        print(f'[{len(v)}] {k}')
        for qid,s in v[:2]: print(f'      {qid}: {s[:230]}')
