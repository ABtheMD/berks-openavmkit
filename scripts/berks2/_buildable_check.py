import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import pandas as pd, numpy as np, json
B="notebooks/pipeline/data/us-pa-berks2"
rng=np.random.default_rng(0)
def ci(x):
    x=np.asarray(x,float); bs=[np.median(rng.choice(x,len(x))) for _ in range(3000)]
    return f"{np.median(x):.2f} ({np.percentile(bs,2.5):.2f}-{np.percentile(bs,97.5):.2f}) n={len(x)}"
u=pd.read_parquet(f"{B}/out/look/1-assemble-universe.parquet")
r=u[u.model_group=='residential'].copy()
imp=r[~r.is_vacant.eq(True)&r.land_area_sqft.gt(0)]
d=imp.groupby('zoning_district').land_area_sqft.agg(n='size',p05=lambda x:x.quantile(.05))
c=imp.groupby('zone_category').land_area_sqft.quantile(.05)
r['minlot']=r.zoning_district.map(d.p05.where(d.n>=20)).fillna(r.zone_category.map(c))
sl95=imp.slope_mean_deg.quantile(.95); rc05=imp.geom_rectangularity_num.quantile(.05)
fl=imp.FLD_ZONE.isin(['A','AE']).mean()
print('slope p95',round(sl95,1),'rect p05',round(rc05,2),'improved in SFHA',round(fl,3), 'vacant in SFHA', round(r[r.is_vacant.eq(True)].FLD_ZONE.isin(['A','AE']).mean(),3))
r['ok_lot']=r.land_area_sqft>=r.minlot
r['ok_slope']=r.slope_mean_deg<=sl95
r['ok_shape']=r.geom_rectangularity_num>=rc05
r['ok_flood']=~r.FLD_ZONE.isin(['A','AE'])
r['ok_zone']=r.zone_category.isin(['R','AG','MU'])
flags=['ok_lot','ok_slope','ok_shape','ok_flood','ok_zone']
r['buildable']=r[flags].all(axis=1)
v=r[r.is_vacant.eq(True)]
print('vacant lots buildable share',round(v.buildable.mean(),3)); print(v[flags].mean().round(3).to_dict())
s=pd.read_parquet(f"{B}/out/look/2-clean-sales-hydrated.parquet",columns=['key','sale_year','sale_price_time_adj','vacant_sale','valid_sale','model_group','bldg_year_built'])
l=pd.read_parquet(f"{B}/out/land/lycd-land.parquet")[['key','T','L','lot']]
p=json.load(open(f"{B}/out/land/lycd-params.json"))['residential']
s=s[s.model_group.eq('residential')&s.valid_sale.eq(True)].merge(l,on='key').merge(r[['key','buildable']+flags],on='key')
s['base']=s['T']*(s.lot/s.L)**p['b']; s['P']=s.sale_price_time_adj
vs=s[s.vacant_sale.eq(True)]
for nm,m in [('buildable',vs.buildable),('not buildable',~vs.buildable)]:
    x=vs[m]; print('vacant sales',nm,' P/T',ci(x.P/x['T']),' vac-share/P',ci(p['s_vac']*x.base/x.P),' imp-share/P',ci(p['s_imp']*x.base/x.P))
for f in flags:
    x=vs[~vs[f]]; 
    if len(x)>=5: print('  failing',f,' P/T',ci(x.P/x['T']))
ba=s[(s.sale_year<s.bldg_year_built)&(s.P<s['T'])]
print('built-after lots buildable share',round(ba.buildable.mean(),2),ba[flags].mean().round(2).to_dict())

# infill proxy: share of residential parcels within 250 m that are improved
from scipy.spatial import cKDTree
xy=[c for c in u.columns if c.lower() in ('latitude','longitude','lat','lon')]
print('coord cols',xy)
lat=r['latitude'].values; lon=r['longitude'].values
X=np.c_[lon*np.cos(np.radians(40.4))*111320, lat*110540]
ok=~np.isnan(X).any(1); tree=cKDTree(X[ok]); impv=(~r.is_vacant.eq(True)).values[ok]
nb=tree.query_ball_point(X[ok],250)
share=np.array([impv[i].mean() if len(i)>1 else np.nan for i in nb]); cnt=np.array([len(i) for i in nb])
r.loc[r.index[ok],'imp_share_250']=share; r.loc[r.index[ok],'n_250']=cnt
vs2=vs.merge(r[['key','imp_share_250','n_250']],on='key')
vs2['band']=pd.cut(vs2.n_250,[0,5,15,40,1e9],labels=['<=5','6-15','16-40','>40'])
for bnd,x in vs2.groupby('band',observed=True):
    print('vacant sales, parcels within 250m',bnd,' P/T',ci(x.P/x['T']),' vac-share/P',ci(p['s_vac']*x.base/x.P))
ba2=ba.merge(r[['key','n_250']],on='key'); print('built-after lots n_250 median',ba2.n_250.median(),' vacant sales median',vs2.n_250.median())
