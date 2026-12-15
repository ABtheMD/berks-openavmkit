"""Compare LYCD variants on boundary smoothness and vacant-sale accuracy (residential).

V0 town T, town L (current)       V1 town T, county L
V2 town T, local L (k nearest improved parcels' median lot)
V3 local T and L (k nearest valid improved sales: median price, median lot)
V4 local T (k nearest sales), county L
Each variant refits (s, b) + density shares out of fold on vacant sales, then anchors the
improved share at 25% and measures land-share jumps across town boundaries (300 m band).
Run from repo root. Writes out/land/lycd-smooth-variants.json.
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import json, sys
import numpy as np, pandas as pd
from scipy.spatial import cKDTree
import lycd_core as lc
import _lycd_land as dr

BASE = dr.BASE
import os
K_LOT, K_SALE = 200, int(os.environ.get("K_SALE", 50))
ONLY = os.environ.get("ONLY")
BAND, MIN_SIDE, FLAG = 300.0, 20, np.log(1.25)

uni = dr.load_universe()
sales = dr.load_sales(uni)
imp = dr.filter_improved(sales, "residential")
vac = dr.filter_vacant(sales, "residential")
cells = lc.build_cells(imp)
cells = cells[cells["model_group"].eq("residential")]
lat0 = np.deg2rad(uni.latitude.mean())
def xy(df):
    return np.c_[df.longitude.values * 111320 * np.cos(lat0), df.latitude.values * 110540]
geo = uni.set_index("key")[["latitude", "longitude"]]
imp = imp.join(geo, on="key").dropna(subset=["latitude"])
res = uni[uni.model_group.eq("residential")]
impp = res[~res.is_vacant.astype(bool) & res.land_area_sqft.gt(0) & res.latitude.notna()]
lot_tree, sale_tree = cKDTree(xy(impp)), cKDTree(xy(imp))
lots, prices, slots = impp.land_area_sqft.values, imp.sale_price_time_adj.values, imp.land_area_sqft.values
L_county = float(imp.land_area_sqft.median())

def local(df):
    P = xy(df)
    _, i1 = lot_tree.query(P, k=K_LOT)
    _, i2 = sale_tree.query(P, k=K_SALE)
    return np.median(lots[i1], axis=1), np.median(prices[i2], axis=1), np.median(slots[i2], axis=1)

def attach(df, variant):
    d = dr._with_cells(df, cells)
    if variant == "V1":
        d["L"] = L_county
    elif variant in ("V2", "V3", "V4"):
        ok = d.latitude.notna()
        Ll, Tl, Ls = local(d[ok])
        if variant == "V2":
            d.loc[ok, "L"] = Ll
        elif variant == "V3":
            d.loc[ok, "T"], d.loc[ok, "L"] = Tl, Ls
        else:
            d.loc[ok, "T"], d.loc[ok, "L"] = Tl, L_county
    return d

main_pred = pd.read_parquet(f"{BASE}/out/models/residential/main/ensemble/pred_universe.parquet",
                            columns=["key", "prediction"]).set_index("key")["prediction"]
assr = uni.set_index("key")[["assr_land_value", "assr_market_value"]]

def smooth(p):
    r = p[p.land_value.gt(0) & p.mv.gt(0) & p.latitude.notna()].reset_index(drop=True)
    P = xy(r); area = r.city.values
    r["sh"] = np.log(r.land_value / r.mv)
    side = {}
    for i, nb in enumerate(cKDTree(P).query_ball_point(P, BAND)):
        for o in set(area[nb]) - {area[i]}:
            side.setdefault((area[i], o), []).append(i)
    j, w = [], []
    for (a, b), ia in side.items():
        if a < b and (b, a) in side and len(ia) >= MIN_SIDE and len(side[(b, a)]) >= MIN_SIDE:
            j.append(r.sh[ia].median() - r.sh[side[(b, a)]].median()); w.append(len(ia) + len(side[(b, a)]))
    j = np.abs(np.array(j))
    return dict(pairs=len(j), flagged=int((j > FLAG).sum()),
                abs_jump_median=round(float(np.median(j)), 3),
                abs_jump_wmean=round(float(np.average(j, weights=w)), 3))

out = {}
for V in ([ONLY] if ONLY else ["V0", "V1", "V2", "V3", "V4"]):
    v = attach(vac.join(geo, on="key"), V).rename(columns={"sale_price_time_adj": "price", "land_area_sqft": "lot"})
    v = v[v.lot.gt(0) & v["T"].gt(0) & v.L.gt(0)].reset_index(drop=True)
    v["dense"] = v["dense"].fillna(False).astype(bool)
    v["oof"] = lc.fit_oof(v, group_col="dense")
    s, b = lc.fit_size_curve(v.price, v["T"], v.L, v.lot)
    m_all = lc.ladder_metrics(v.oof, v.price)
    bias = {k: round(float((g.oof / g.price).median()), 2) for k, g in v.groupby("dense")}
    p = attach(res.copy(), V)
    p["lot"], p["mv"] = p.land_area_sqft, p.key.map(main_pred)
    q = p[~p.is_vacant.astype(bool) & p.mv.gt(0)]
    s_imp = lc.anchor_share(q["T"], q.L, q.lot, q.mv, b, 0.25)
    q = q.assign(land_value=lc.lycd_land(q.lot, q["T"], q.L, s_imp, b).values)
    sm = smooth(q)
    # assessor benchmark on the same parcels
    if V == "V0":
        qa = q.assign(land_value=q.key.map(assr.assr_land_value).values,
                      mv=q.key.map(assr.assr_market_value).values)
        out["assessor"] = {"smooth": smooth(qa)}
    out[V] = dict(b=round(b, 3), s_imp=round(s_imp, 4), n_vac=len(v),
                  vac_oof={k: m_all[k] for k in ("medape", "cod", "med_ratio", "logcorr")},
                  vac_ratio_by_dense=bias, smooth=sm)
    print(V, json.dumps(out[V]))
print("assessor", out.get("assessor"))
if not ONLY: json.dump(out, open(f"{BASE}/out/land/lycd-smooth-variants.json", "w"), indent=1, default=float)
