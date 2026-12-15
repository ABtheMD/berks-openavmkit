import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import pandas as pd, numpy as np, sys
import lycd_core as lc
v=pd.read_parquet("notebooks/pipeline/data/us-pa-berks2/out/land/vac_sales_dense.parquet")
v=v[(v.P>0)&(v.lot>0)].reset_index(drop=True); v['price']=v.P
v['band']=pd.cut(v.n_250,[0,5,15,40,1e9],labels=['<=5','6-15','16-40','>40'])
def fit2(d, dense_col):
    y=np.log(d.price/d['T']); z=np.log(d.lot/d.L); D=d[dense_col].astype(float)
    A=np.c_[np.ones(len(d)),D,z]; a,ad,b=np.linalg.lstsq(A,y,rcond=None)[0]
    return np.exp(a),np.exp(a+ad),b
def oof(d, model, dense_col='dense'):
    fold=lc.fold_of(d.key.values); out=pd.Series(np.nan,index=d.index)
    for f in range(5):
        tr,te=d[fold!=f],d[fold==f]
        if model=='one':
            s,b=lc.fit_size_curve(tr.price,tr['T'],tr.L,tr.lot); sh=np.full(len(te),s)
        else:
            s0,s1,b=fit2(tr,dense_col); sh=np.where(te[dense_col],s1,s0)
        out[te.index]=sh*te['T']*(te.lot/te.L)**b
    return out
for thr in [25,40,60]:
    v['dense']=v.n_250>thr
    s0,s1,b=fit2(v,'dense')
    o2=oof(v,'two'); 
    print(f'thr>{thr}: s_other={s0:.4f} s_dense={s1:.4f} b={b:.3f} n_dense={v.dense.sum()}', {k:round(x,2) for k,x in lc.ladder_metrics(o2,v.price).items()})
v['dense']=v.n_250>40
o1=oof(v,'one'); o2=oof(v,'two')
print('one share', {k:round(x,2) for k,x in lc.ladder_metrics(o1,v.price).items()})
for bnd,g in v.groupby('band',observed=True):
    print(' band',bnd,'one',round(lc.ladder_metrics(o1[g.index],g.price)['med_ratio'],2),round(lc.ladder_metrics(o1[g.index],g.price)['medape'],1),' two',round(lc.ladder_metrics(o2[g.index],g.price)['med_ratio'],2),round(lc.ladder_metrics(o2[g.index],g.price)['medape'],1))
v['reading']=v.city.eq('READING')
o3=oof(v,'two','reading'); print('reading-only split', {k:round(x,2) for k,x in lc.ladder_metrics(o3,v.price).items()}, 'shares', [round(x,4) for x in fit2(v,'reading')])
w=v[~v.side_lot.astype(bool)].reset_index(drop=True)
print('excl side lots, one share', {k:round(x,2) for k,x in lc.ladder_metrics(oof(w,'one'),w.price).items()}, 's',round(lc.fit_size_curve(w.price,w['T'],w.L,w.lot)[0],4))

# b held at the production value; only the two vacant shares are fitted
B0=0.49560416986620026
def fitfix(d,col):
    y=np.log(d.price/d['T'])-B0*np.log(d.lot/d.L)
    return float(np.exp(y[~d[col]].mean())), float(np.exp(y[d[col]].mean()))
fold=lc.fold_of(v.key.values); o4=pd.Series(np.nan,index=v.index)
for f in range(5):
    tr,te=v[fold!=f],v[fold==f]; s0,s1=fitfix(tr,'dense')
    o4[te.index]=np.where(te.dense,s1,s0)*te['T']*(te.lot/te.L)**B0
print('b fixed two shares', [round(x,4) for x in fitfix(v,'dense')], {k:round(x,2) for k,x in lc.ladder_metrics(o4,v.price).items()})
for bnd,g in v.groupby('band',observed=True): print(' band',bnd,round(lc.ladder_metrics(o4[g.index],g.price)['med_ratio'],2),round(lc.ladder_metrics(o4[g.index],g.price)['medape'],1))
