import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import pandas as pd, numpy as np, json, re
from scipy.spatial import cKDTree
B="notebooks/pipeline/data/us-pa-berks2"
rng=np.random.default_rng(0)
def ci(x):
    x=np.asarray(x,float); x=x[~np.isnan(x)]
    if len(x)<3: return f"n={len(x)}"
    bs=[np.median(rng.choice(x,len(x))) for _ in range(2000)]
    return f"{np.median(x):.2f} ({np.percentile(bs,2.5):.2f}-{np.percentile(bs,97.5):.2f}) n={len(x)}"
u=pd.read_parquet(f"{B}/out/look/1-assemble-universe.parquet")
r=u[u.model_group=='residential'].dropna(subset=['latitude','longitude']).copy().reset_index(drop=True)
X=np.c_[r.longitude*np.cos(np.radians(40.4))*111320, r.latitude*110540]
tree=cKDTree(X); r['n_250']=[len(i) for i in tree.query_ball_point(X,250)]
def norm(a): return a.astype(str).str.upper().str.replace(r'[^A-Z0-9 ]','',regex=True).str.replace(r'\s+',' ',regex=True).str.strip()
r['addr_n']=norm(r.address); r['mail_n']=norm(r.mail_address)
# neighbour owner: vacant parcel's mailing address equals the site address of an improved parcel within 150 m
nb150=tree.query_ball_point(X,150)
imp=(~r.is_vacant.eq(True)).values; addr=r.addr_n.values
r['side_lot']=[ (m!='' and m!='NAN' and any(imp[j] and addr[j]!='' and m.startswith(addr[j]) for j in nb if j!=i)) for i,(m,nb) in enumerate(zip(r.mail_n.values,nb150))]
s=pd.read_parquet(f"{B}/out/look/2-clean-sales-hydrated.parquet")
s=s[s.model_group.eq('residential')&s.valid_sale.eq(True)&s.vacant_sale.eq(True)]
nd=s.groupby('deed_book_and_page').key.transform('size')
s['multi_deed']=nd.gt(1)&s.deed_book_and_page.notna()
l=pd.read_parquet(f"{B}/out/land/lycd-land.parquet")[['key','T','L','lot','level','area']]
p=json.load(open(f"{B}/out/land/lycd-params.json"))['residential']
v=s[['key','sale_price','sale_price_time_adj','sale_date','land_use_code','multi_deed','steb_code','deed_book_and_page']].merge(l,on='key').merge(r[['key','n_250','side_lot','city','geom_rectangularity_num','zone_category','within_brownfields','mail_address','address']],on='key',how='left')
v['P']=v.sale_price_time_adj; v['base']=v['T']*(v.lot/v.L)**p['b']; v['rv']=p['s_vac']*v.base/v.P; v['pt']=v.P/v['T']; v['rel']=v.lot/v.L
v['dense']=v.n_250>40
print('dense vacant sales',v.dense.sum(),' other',(~v.dense).sum())
for nm,m in [('dense',v.dense),('other',~v.dense)]:
    x=v[m]; print(nm,' price med',x.sale_price.median(),' lot med',x.lot.median(),' lot/L med',round(x.rel.median(),3),' rect med',round(x.geom_rectangularity_num.median(),2), ' side_lot',round(x.side_lot.mean(),2),' multi_deed',round(x.multi_deed.mean(),2),' Reading',round((x.city=='READING').mean(),2))
d=v[v.dense]
for col in ['side_lot','multi_deed']:
    for val in [True,False]:
        x=d[d[col]==val]; print(' dense',col,val,' P/T',ci(x.pt),' vac-share/P',ci(x.rv))
d2=d.assign(city2=np.where(d.city=='READING','READING','suburb'))
for c2,x in d2.groupby('city2'): print(' dense',c2,' P/T',ci(x.pt),' vac/P',ci(x.rv))
d['relband']=pd.cut(d.rel,[0,0.25,0.5,1,1e9])
for bnd,x in d.groupby('relband',observed=True): print(' dense lot/L',bnd,' P/T',ci(x.pt),' vac/P',ci(x.rv))
print(d.land_use_code.value_counts().head(6).to_dict(), ' steb', d.steb_code.value_counts().head(5).to_dict())
print(d.sort_values('pt')[['sale_price','lot','rel','city','land_use_code','side_lot','multi_deed','geom_rectangularity_num']].head(25).to_string())
# size curve check: elasticity of vacant price on lot in dense vs other, within town
import numpy.linalg as la
for nm,x in [('dense',v[v.dense]),('other',v[~v.dense])]:
    y=np.log(x.P/x['T']); z=np.log(x.lot/x.L); A=np.c_[np.ones(len(z)),z]; co=la.lstsq(A,y,rcond=None)[0]; print(nm,'elasticity',round(co[1],3),'level',round(np.exp(co[0]),3))
v.to_parquet("notebooks/pipeline/data/us-pa-berks2/out/land/vac_sales_dense.parquet")
