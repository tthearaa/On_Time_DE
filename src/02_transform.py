"""Clean landing -> staging. Every step logged with rows in / rows out; broken rows go to rejects/ with a reason."""
import pandas as pd, numpy as np, pathlib, json
ROOT = pathlib.Path(__file__).resolve().parents[1]; L, S, R = ROOT/'landing', ROOT/'staging', ROOT/'rejects'
log = []
def note(step, a, b, why): log.append(dict(step=step, rows_in=int(a), rows_out=int(b), changed=int(a-b), reason=why))
rd = lambda n: pd.read_parquet(L/(n if n=='orders' else n+'.parquet')).drop(columns=['ingested_at','source_file'])

o = rd('orders')
for c in [c for c in o if c.endswith(('timestamp','_at','_date'))]: o[c] = pd.to_datetime(o[c])
n = len(o); o = o.drop_duplicates('order_id'); note('orders: one row per order', n, len(o), 'duplicate order_id')
it = rd('order_items'); it[['price','freight_value']] = it[['price','freight_value']].astype(float)
bad = it.price <= 0; it[bad].assign(reason='price<=0').to_csv(R/'items.csv', index=False)
note('items: price must be above 0', len(it), (~bad).sum(), 'price<=0'); it = it[~bad]
rv = rd('order_reviews'); rv['review_score'] = rv.review_score.astype(int)
n = len(rv); rv = rv.sort_values('review_answer_timestamp').drop_duplicates('order_id', keep='last'); note('reviews: keep latest per order', n, len(rv), 'more than one review for the order')
g = rd('geolocation'); raw_zip = set(g.geolocation_zip_code_prefix); z5 = lambda v: v.astype(str).str.zfill(5)   # files disagree on the leading zero
g['geolocation_zip_code_prefix'] = z5(g.geolocation_zip_code_prefix); g[['geolocation_lat','geolocation_lng']] = g[['geolocation_lat','geolocation_lng']].astype(float)
n = len(g); ok = g.geolocation_lat.between(-34,5.5) & g.geolocation_lng.between(-74,-34); g[~ok].assign(reason='outside Brazil').to_csv(R/'geolocation.csv', index=False)
note('geolocation: inside Brazil', n, ok.sum(), 'coordinates outside Brazil'); g = g[ok]; n = len(g)
g = g.groupby('geolocation_zip_code_prefix')[['geolocation_lat','geolocation_lng']].mean(); note('geolocation: one row per zip', n, len(g), 'averaged coordinates per zip prefix')
p = rd('products'); tr = rd('category_translation').set_index('product_category_name').iloc[:,0]
for c in ['product_weight_g','product_length_cm','product_height_cm','product_width_cm']: p[c] = p[c].astype(float)
miss = p.product_category_name.isna().sum()
p['category'] = p.product_category_name.map(tr).fillna(p.product_category_name).fillna('unknown')
note('products: missing category to "unknown"', len(p), len(p), f'{miss} filled')
mw = int(p.product_weight_g.isna().sum())
p['product_weight_g'] = p.product_weight_g.fillna(p.groupby('category').product_weight_g.transform('median'))
note('products: missing weight to category median', len(p), len(p), f'{mw} filled')
c = rd('customers'); s = rd('sellers'); pay = rd('order_payments'); pay['payment_value'] = pay.payment_value.astype(float); pay['payment_installments']=pay.payment_installments.astype(int)
REG = {**dict.fromkeys('AC AP AM PA RO RR TO'.split(),'North'), **dict.fromkeys('AL BA CE MA PB PE PI RN SE'.split(),'Northeast'),
       **dict.fromkeys('DF GO MT MS'.split(),'Central-West'), **dict.fromkeys('ES MG RJ SP'.split(),'Southeast'), **dict.fromkeys('PR RS SC'.split(),'South')}
unm = int((~c.customer_zip_code_prefix.isin(raw_zip)).sum()); c['customer_zip_code_prefix'] = z5(c.customer_zip_code_prefix); s['seller_zip_code_prefix'] = z5(s.seller_zip_code_prefix)
still = int((~c.customer_zip_code_prefix.isin(g.index)).sum()); note('zip prefixes: pad to 5 digits', len(c), len(c), f'customers without a geolocation match: {unm} before, {still} after')
c['customer_region'] = c.customer_state.map(REG)

# business fields: the one place where "late" is defined (calendar days, so arriving on the promised day is on time)
o['delivery_days'] = (o.order_delivered_customer_date - o.order_purchase_timestamp).dt.total_seconds()/86400
o['delay_days'] = (o.order_delivered_customer_date.dt.normalize() - o.order_estimated_delivery_date.dt.normalize()).dt.days
o['is_late'] = np.where(o.delay_days.isna(), np.nan, (o.delay_days > 0).astype(float))
o['late_by_timestamp'] = (o.order_delivered_customer_date > o.order_estimated_delivery_date)
o['estimated_days'] = (o.order_estimated_delivery_date - o.order_purchase_timestamp).dt.total_seconds()/86400

# order-level table
x = it.merge(p[['product_id','category','product_weight_g']], on='product_id').merge(s, on='seller_id')
first = x.sort_values('price', ascending=False).drop_duplicates('order_id').set_index('order_id')[['category','seller_id','seller_state','seller_zip_code_prefix']]
a = x.groupby('order_id').agg(n_items=('price','size'), price=('price','sum'), freight_value=('freight_value','sum'), weight_g=('product_weight_g','sum')).join(first)
pm = pay.sort_values('payment_value', ascending=False).drop_duplicates('order_id').set_index('order_id')[['payment_type']]
t = o.merge(a, on='order_id', how='left').merge(pm, on='order_id', how='left').merge(c, on='customer_id', how='left').merge(rv[['order_id','review_score']], on='order_id', how='left')
t['same_state'] = t.customer_state.eq(t.seller_state)
la1,lo1 = [np.radians(t.customer_zip_code_prefix.map(g[k])) for k in g]; la2,lo2 = [np.radians(t.seller_zip_code_prefix.map(g[k])) for k in g]
t['distance_km'] = 6371*2*np.arcsin(np.sqrt(np.sin((la2-la1)/2)**2 + np.cos(la1)*np.cos(la2)*np.sin((lo2-lo1)/2)**2))
d = t[(t.order_status=='delivered')]; note('analysis set: delivered orders only', len(t), len(d), 'not delivered (shipped, canceled, ...)')
n = len(d); d2 = d[d.delivery_days.notna()]; d[d.delivery_days.isna()].assign(reason='delivered without date').to_csv(R/'orders_no_date.csv', index=False)
note('analysis set: has a delivery date', n, len(d2), 'status delivered but date missing')
n = len(d2); d3 = d2[d2.price.notna()]; note('analysis set: has items', n, len(d3), 'no item rows')
for col in ['delivery_days','freight_value']:
    q1,q3 = d3[col].quantile([.25,.75]); iq = (d3[col]>q3+1.5*(q3-q1))|(d3[col]<q1-1.5*(q3-q1)); z = ((d3[col]-d3[col].mean())/d3[col].std()).abs()>3
    note(f'outliers: {col}', len(d3), len(d3), f'kept; IQR flags {iq.sum()}, |z|>3 flags {z.sum()}')
keep = ['order_id','order_purchase_timestamp','order_status','delivery_days','delay_days','is_late','late_by_timestamp','estimated_days','n_items','price','freight_value','weight_g','category','payment_type','customer_state','customer_region','seller_id','seller_state','same_state','distance_km','review_score','customer_id']
t[keep].to_parquet(S/'orders_enriched.parquet', index=False); d3[keep].to_parquet(S/'delivered.parquet', index=False)
d3[[k for k in keep if k not in('customer_id','seller_id')]].to_csv(ROOT/'out/olist_delivered_clean.csv', index=False)
for nme, df in dict(orders=o, items=it, reviews=rv, products=p, customers=c, sellers=s, payments=pay, geo=g.reset_index()).items(): df.to_parquet(S/f'{nme}.parquet', index=False)
pd.DataFrame(log).to_csv(ROOT/'out/cleaning_log.csv', index=False); print(pd.DataFrame(log).to_string()); print(d3.describe().T.to_string()); print(d3.isna().sum()[lambda s:s>0])
