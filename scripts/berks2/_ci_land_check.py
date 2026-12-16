"""Commercial/industrial land: what the vacant sales can tell us, and how much the LVT
result depends on it (report section 5a).

Part 1 scores land methods on the valid vacant commercial + industrial sales (latest per
parcel). Part 2 re-solves pure LVT (S4L land, county + school + municipal, Clean & Green
held out) with improved commercial / industrial / apartment land scaled by 0.5-1.5x,
clipped at the parcel's modeled value, and reports the median % bill change per lens.
Homestead relief is credited as in _lvt_shift.py (run that first).

Outputs: out/land/ci-vacant-sales.parquet, out/land/ci-land-check.json
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)

import json
import numpy as np
import pandas as pd
import _lycd_land as L
import lycd_core as lc

B = L.BASE
COUNTY_MILLS = 9.0130
SCALES = [0.5, 0.75, 1.0, 1.25, 1.5]
out = {}

# ------------------------------------------------------------ part 1: vacant C/I sales
s = pd.read_parquet(f"{B}/out/look/2-clean-sales-hydrated.parquet",
                    columns=["key", "sale_date", "sale_price_time_adj", "valid_sale",
                             "vacant_sale", "land_area_sqft"])
u = pd.read_parquet(f"{B}/out/look/1-assemble-universe.parquet",
                    columns=["key", "model_group", "zone_category", "assr_land_value",
                             "latitude", "longitude"])
s = s.merge(u, on="key", how="left")
v = s[s.vacant_sale.eq(True) & s.valid_sale.eq(True) & s.sale_price_time_adj.gt(0)]
c = (v[v.model_group.isin(["commercial", "industrial"])]
     .sort_values("sale_date").drop_duplicates("key", keep="last"))
c = c[c.land_area_sqft.gt(0) & c.latitude.notna()].reset_index(drop=True)
out["sales"] = {"n": int(len(c)), "by_group": c.groupby("model_group").size().to_dict(),
                "median_price": float(c.sale_price_time_adj.median()),
                "median_acres": float((c.land_area_sqft / 43560).median())}

uni = L.load_universe()
imp = L.filter_improved(L.load_sales(uni), "residential").merge(
    uni[["key", "latitude", "longitude"]], on="key")
imp = imp[imp.latitude.notna()]
c["T_res"] = lc.local_price(c.latitude, c.longitude, imp.latitude, imp.longitude,
                            imp.sale_price_time_adj, 50)
L_c = float(imp.land_area_sqft.median())
p = c.sale_price_time_adj

ky = pd.read_parquet(f"{B}/out/land/ky-commercial-cal.parquet").set_index("key")["land_value"]
ens = pd.read_parquet(f"{B}/out/models/commercial/vacant/ensemble/pred_universe.parquet",
                      columns=["key", "prediction"]).set_index("key")["prediction"]
b_res = float(json.load(open(f"{B}/out/land/lycd-params.json"))["residential"]["b"])
y = np.log(p / c.T_res) - b_res * np.log(c.land_area_sqft / L_c)
fold = lc.fold_of(c.key)
share_only = np.empty(len(c))
for k in np.unique(fold):
    tr = fold != k
    share_only[~tr] = (np.exp(y[tr].mean()) * c.T_res[~tr]
                       * (c.land_area_sqft[~tr] / L_c) ** b_res)
df = pd.DataFrame({"key": c.key, "price": p, "T": c.T_res, "L": L_c,
                   "lot": c.land_area_sqft})
methods = {
    "assessor land / CLR": c.assr_land_value / L.CLR,
    "commercial vacant-sale model (in-sample)": c.key.map(ens).where(
        c.model_group.eq("commercial")),
    "LYCD-style, neighbourhood home price, share+b OOF": lc.fit_oof(df).values,
    "LYCD-style, residential b, share OOF": share_only,
    "county price, no location, share+b OOF": lc.fit_oof(
        df.assign(T=float(imp.sale_price_time_adj.median()))).values,
    "Kolbe-Yatchew commercial (calibrated in-sample)": c.key.map(ky),
}
out["scores"] = {}
for name, est in methods.items():
    m = lc.ladder_metrics(pd.Series(np.asarray(est, dtype=float)), p.reset_index(drop=True))
    out["scores"][name] = {k: (round(float(x), 3) if isinstance(x, (float, np.floating))
                               else int(x)) for k, x in m.items()}
    print(f"{name:52s} " + "  ".join(f"{k}={x}" for k, x in out["scores"][name].items()))
c.to_parquet(f"{B}/out/land/ci-vacant-sales.parquet", index=False)

# ------------------------------------------------------------ part 2: LVT sensitivity
b = pd.read_parquet(f"{B}/out/lvt/parcel-bills.parquet")
b = b[b.model_group.ne("exempt")].copy()
b["cg"] = b.cg_lens.eq("clean&green")


def pure_lvt(land):
    """Revenue-neutral land-only bills per jurisdiction; C&G parcels keep today's bill.
    Homestead relief (hs_relief, from _lvt_shift) is credited against the school part."""
    parts = {}
    for name, grp, mills in [("county", pd.Series("county", index=b.index),
                              pd.Series(COUNTY_MILLS, index=b.index)),
                             ("school", b.school_district, b.school_mills),
                             ("muni", b.muni, b.muni_mills)]:
        bill = pd.Series(0.0, index=b.index)
        cur = b.assr_market_value * mills / 1000
        for _, idx in grp.groupby(grp).groups.items():
            ex = b.loc[idx, "cg"]
            l = land[idx].where(~ex, 0.0)
            R = cur[idx][~ex].sum()
            bill[idx] += np.where(ex, cur[idx], R * l / l.sum() if l.sum() > 0 else 0.0)
        parts[name] = bill
    credit = np.minimum(b.hs_relief, parts["school"])
    return parts["county"] + parts["school"] + parts["muni"] - credit


base = pure_lvt(b.land_L)
gap = float((base - b.bill_S4L).abs().max())
assert gap < 0.01, f"re-solve does not reproduce S4L (max gap ${gap:.2f})"
ci = b.model_group.isin(["commercial", "industrial", "apartment"]) & b.vac.eq("improved")
out["ci_land_share_now"] = round(float(b.loc[ci, "land_L"].sum() / b.loc[ci, "mv"].sum()), 3)
lenses = {"SVI Q5": b.svi_q.eq("Q5 most vuln"), "Reading SD": b.reading.eq("Reading SD"),
          "homestead": b.hs.eq("homestead"), "residential": b.model_group.eq("residential"),
          "commercial": b.model_group.eq("commercial"),
          "industrial": b.model_group.eq("industrial")}
ok = b.bill_S0 > 0
out["sensitivity"] = {}
for k in SCALES:
    land = b.land_L.where(~ci, (b.land_L * k).clip(upper=b.mv))
    pct = (pure_lvt(land) - b.bill_S0) / b.bill_S0 * 100
    out["sensitivity"][str(k)] = {lab: round(float(pct[ok & m].median()), 1)
                                  for lab, m in lenses.items()}
print(f"\nimproved C/I/apt land share now {out['ci_land_share_now']}")
print(pd.DataFrame(out["sensitivity"]).T.to_string())
json.dump(out, open(f"{B}/out/land/ci-land-check.json", "w"), indent=1)
print(f"wrote {B}/out/land/ci-land-check.json")
