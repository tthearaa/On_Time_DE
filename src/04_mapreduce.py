"""MapReduce by hand: late orders per customer state. Prints each stage."""
import pandas as pd, pathlib, json
from collections import defaultdict
ROOT = pathlib.Path(__file__).resolve().parents[1]
rows = pd.read_parquet(ROOT/'staging/delivered.parquet', columns=['customer_state','is_late']).values.tolist()
splits = [rows[i::4] for i in range(4)]; print('1 input', len(rows), 'orders'); print('2 split', [len(s) for s in splits])
mapped = [[(st, (int(l), 1)) for st, l in s] for s in splits]; print('3 map', mapped[0][:3])
combined = []                                         # combiner: shrink each split before the shuffle
for m in mapped:
    c = defaultdict(lambda: [0,0])
    for k,(l,n) in m: c[k][0]+=l; c[k][1]+=n
    combined.append(c)
sh = defaultdict(list)
for c in combined:
    for k,v in c.items(): sh[k].append(tuple(v))
print('4 shuffle SP ->', sh['SP'])
red = {k:(sum(a for a,_ in v), sum(b for _,b in v)) for k,v in sh.items()}; out = sorted(red.items(), key=lambda x:-x[1][0]); print('5 reduce', out[:5])
json.dump(dict(input=len(rows), splits=[len(s) for s in splits], pairs_before=len(rows), pairs_after=sum(len(c) for c in combined), sp_shuffle=sh['SP'], top=out[:6], total_late=sum(v[0] for v in red.values())), open(ROOT/'out/mapreduce.json','w'), indent=1)
