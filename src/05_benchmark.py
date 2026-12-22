"""Same job in pandas and PySpark: join orders+items+customers, late rate and mean delay by state and month. Sizes x1, x10, x50."""
import sys, time, json, pathlib, subprocess, shutil
ROOT = pathlib.Path(__file__).resolve().parents[1]; B = pathlib.Path('/tmp/bench')
def make(m):
    import pandas as pd, pyarrow as pa, pyarrow.parquet as pq
    p = B/f'x{m}'
    if (p/'ok').exists(): return
    p.mkdir(parents=True, exist_ok=True)
    e = pd.read_parquet(ROOT/'staging/delivered.parquet', columns=['order_id','customer_id','order_purchase_timestamp','delay_days','is_late']); e['ym'] = e.order_purchase_timestamp.dt.strftime('%Y-%m'); e = e.drop(columns='order_purchase_timestamp')
    i = pd.read_parquet(ROOT/'staging/items.parquet', columns=['order_id','price']); c = pd.read_parquet(ROOT/'staging/customers.parquet', columns=['customer_id','customer_state'])
    for n, d in dict(orders=e, items=i, customers=c).items():
        (p/n).mkdir(exist_ok=True)
        for r in range(m):
            x = d.copy()
            for col in ['order_id','customer_id']:
                if col in x: x[col] = x[col].astype(str) + f'_{r}'
            x.to_parquet(p/n/f'{r:03}.parquet', index=False)
    (p/'ok').touch()
def run_pandas(m):
    import pandas as pd; p = B/f'x{m}'; t = time.time()
    o, i, c = [pd.read_parquet(p/n) for n in ['orders','items','customers']]
    x = o.merge(i, on='order_id').merge(c, on='customer_id'); r = x.groupby(['customer_state','ym']).agg(late=('is_late','mean'), delay=('delay_days','mean'), items=('price','size')); return time.time()-t, len(r), float(r['items'].sum())
def run_spark(m, cores):
    from pyspark.sql import SparkSession, functions as F; p = str(B/f'x{m}')
    s = SparkSession.builder.master(f'local[{cores}]').config('spark.driver.memory','3g').config('spark.sql.shuffle.partitions','8').config('spark.ui.enabled','false').getOrCreate(); s.sparkContext.setLogLevel('ERROR'); s.range(10).count()
    t = time.time(); o, i, c = [s.read.parquet(f'{p}/{n}') for n in ['orders','items','customers']]
    r = o.join(i,'order_id').join(c,'customer_id').groupBy('customer_state','ym').agg(F.avg('is_late').alias('late'), F.avg('delay_days').alias('delay'), F.count('price').alias('items')).collect(); return time.time()-t, len(r), float(sum(x['items'] for x in r))
if len(sys.argv) > 1:
    eng, m = sys.argv[1], int(sys.argv[2]); print('RESULT', json.dumps(run_pandas(m) if eng=='pandas' else run_spark(m, int(sys.argv[3])))); sys.exit()
res = []
for m in [1,10,50]:
    make(m)
    for eng, cores in [('pandas',1),('spark',1),('spark',2)]:
        ts = []
        for _ in range(3 if m<50 else 2):
            o = subprocess.run([sys.executable, __file__, eng, str(m), str(cores)], capture_output=True, text=True); l = [x for x in o.stdout.splitlines() if x.startswith('RESULT')]
            if not l: print(eng, m, 'FAILED', o.returncode, o.stderr[-300:]); break
            ts.append(json.loads(l[0][7:]))
        res.append(dict(scale=m, engine=eng, cores=cores, seconds=round(min(t[0] for t in ts),2) if ts else None, groups=ts[0][1] if ts else None, items=ts[0][2] if ts else None)); print(res[-1], flush=True)
json.dump(res, open(ROOT/'out/benchmark.json','w'), indent=1); shutil.rmtree(B)
