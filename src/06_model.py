"""BQ3: predict late orders at purchase time. Time-based split, purchase-time features only, class weights."""
import pandas as pd, numpy as np, json, pathlib
from sklearn.pipeline import make_pipeline; from sklearn.compose import make_column_transformer; from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.linear_model import LogisticRegression; from sklearn.ensemble import RandomForestClassifier; from sklearn.impute import SimpleImputer
from sklearn.metrics import roc_auc_score, precision_recall_fscore_support, average_precision_score, confusion_matrix, roc_curve
ROOT = pathlib.Path(__file__).resolve().parents[1]; CUT = pd.Timestamp('2018-05-01')
d = pd.read_parquet(ROOT/'staging/delivered.parquet'); d['month'] = d.order_purchase_timestamp.dt.month.astype(str); d['same_state'] = d.same_state.astype(int)
for c in ['price','freight_value','weight_g']: d['log_'+c] = np.log1p(d[c])
num = ['distance_km','estimated_days','log_price','log_freight_value','log_weight_g','n_items','same_state']; cat = ['customer_state','seller_state','category','month']
tr, te = d[d.order_purchase_timestamp < CUT], d[d.order_purchase_timestamp >= CUT]
fit, val = tr[tr.order_purchase_timestamp < '2018-03-01'], tr[tr.order_purchase_timestamp >= '2018-03-01']
prep = lambda: make_column_transformer((make_pipeline(SimpleImputer(strategy='median'), StandardScaler()), num), (OneHotEncoder(handle_unknown='ignore', min_frequency=50), cat))
M = {'Logistic regression': lambda: make_pipeline(prep(), LogisticRegression(class_weight='balanced', max_iter=2000, C=.5)), 'Random forest': lambda: make_pipeline(prep(), RandomForestClassifier(300, min_samples_leaf=20, class_weight='balanced_subsample', n_jobs=2, random_state=42))}
R = dict(cut=str(CUT.date()), train=len(tr), test=len(te), train_late=tr.is_late.mean(), test_late=te.is_late.mean(), models={})
for n, mk in M.items():
    v = mk().fit(fit[num+cat], fit.is_late).predict_proba(val[num+cat])[:,1]   # threshold picked on the last 2 training months, never on test
    ths = np.quantile(v, np.linspace(.5,.99,50)); th = max(ths, key=lambda t: precision_recall_fscore_support(val.is_late, v>=t, average='binary', zero_division=0)[2])
    m = mk().fit(tr[num+cat], tr.is_late); p = m.predict_proba(te[num+cat])[:,1]; o = {}
    for lab, t in [('t50',.5),('tuned',th)]:
        pr, rc, f1, _ = precision_recall_fscore_support(te.is_late, p>=t, average='binary', zero_division=0); o[lab] = dict(th=float(t), precision=pr, recall=rc, f1=f1, cm=confusion_matrix(te.is_late, p>=t).tolist(), accuracy=float(((p>=t)==te.is_late).mean()))
    top = np.argsort(-p)[:len(p)//10]; o.update(auc=roc_auc_score(te.is_late,p), ap=average_precision_score(te.is_late,p), top10_share=float(te.is_late.values[top].sum()/te.is_late.sum()), top10_rate=float(te.is_late.values[top].mean()))
    fpr,tpr,_ = roc_curve(te.is_late,p); g = np.linspace(0,1,41); o['roc'] = np.interp(g,fpr,tpr).round(4).tolist(); R['models'][n] = o
    if n.startswith('Log'):
        ct = m[0]; imp, sc = ct.transformers_[0][1][0], ct.transformers_[0][1][1]; names = ct.transformers_[1][1].get_feature_names_out(cat); w = m[-1].coef_[0]
        R['logit'] = dict(intercept=float(m[-1].intercept_[0]), num={k: dict(w=float(w[i]), mean=float(sc.mean_[i]), sd=float(sc.scale_[i]), median=float(imp.statistics_[i])) for i,k in enumerate(num)}, cat={k: float(x) for k,x in zip(names, w[len(num):])})
        sv = np.sort(p); R['logit']['quantiles'] = [float(np.quantile(sv,q)) for q in np.linspace(0,1,21)]
        R['logit']['decile_rate'] = [float(x) for x in te.assign(b=pd.qcut(p,10,labels=False)).groupby('b').is_late.mean()]
    else:
        fi = m[-1].feature_importances_; nm = list(num)+list(m[0].transformers_[1][1].get_feature_names_out(cat)); agg = {}
        for a,b in zip(nm,fi): kk = next((c for c in cat if a.startswith(c+'_')), a); agg[kk] = agg.get(kk,0)+float(b)
        R['importance'] = dict(sorted(agg.items(), key=lambda x:-x[1]))
R['baseline_accuracy_all_on_time'] = 1-R['test_late']
json.dump(R, open(ROOT/'out/model.json','w'), indent=1, default=float)
print(json.dumps({k:v for k,v in R.items() if k not in('logit',)}, default=float)[:3500]); print(R['logit']['num'], R['logit']['decile_rate'])
