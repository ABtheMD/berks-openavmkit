"""Commercial / industrial / apartment land by land residual (report section 5b).

Prices every commercial building section in the Berks CAMA commercial file with Tyler's
2022 Beaver County cost tables (in/beaver-county-reassessment-response/), depreciates it
by age, then splits value into land + buildings two ways:

1. **Calibrated cost + land curve.** On valid improved C/I/apt sales,
       price = M * RCNLD + a * T * (lot / L) ^ b
   where RCNLD is the depreciated Tyler cost, M a market multiplier (Berks location,
   2022 -> sale-date cost trend and market adjustment), T the median time-adjusted price
   of the 50 nearest valid improved residential sales (local price level), L the median
   lot. Fitted on log residuals with a robust loss; scored out of fold.
2. **Residual on the modeled value.** land = modeled value - M * RCNLD, floored at 0.

Both are compared with the 30% land share the LVT scenarios use today (the 1994 split).

The costing itself and its simplifications live in tyler_cost.py, shared with the
exempt values (_exempt_cost.py, section 5c).

Outputs: out/land/ci-land-residual.parquet, out/land/ci-land-residual.json
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)

import json
import numpy as np
import pandas as pd
from scipy.optimize import least_squares
import _lycd_land as L
import _lvt_resolve as R
import lycd_core as lc
import tyler_cost as tc

B = L.BASE
CHART = _os.environ.get("CHART", "4035")  # AVCDU percent-good column: life x floor
GROUPS = ["commercial", "industrial", "apartment"]
out = {"chart": CHART}

cost, _stats = tc.building_costs(CHART)
out.update(_stats)

# ------------------------------------------------------------- parcels + sales
uni = L.load_universe()
p = pd.read_parquet(f"{B}/out/lvt/parcel-bills.parquet",
                    columns=["key", "model_group", "vac", "mv", "land_L", "land_frac"])
p = p[p.model_group.isin(GROUPS) & p.vac.eq("improved") & p.mv.gt(0)]
p = p.merge(uni[["key", "latitude", "longitude", "land_area_sqft"]], on="key", how="left")
p = p.join(cost, on="key")
out["parcels"] = int(len(p))
out["parcels_with_cost"] = int(p["rcnld_all"].gt(0).sum())
p = p[p["rcnld_all"].gt(0) & p["land_area_sqft"].gt(0) & p["latitude"].notna()].copy()

res = L.filter_improved(L.load_sales(uni), "residential").merge(
    uni[["key", "latitude", "longitude"]], on="key")
res = res[res.latitude.notna()]
p["T"] = lc.local_price(p.latitude, p.longitude, res.latitude, res.longitude,
                        res.sale_price_time_adj, 50)

s = pd.read_parquet(f"{B}/out/look/2-clean-sales-hydrated.parquet",
                    columns=["key", "sale_date", "sale_price_time_adj", "valid_sale",
                             "vacant_sale"])
s = s[s.valid_sale.eq(True) & ~s.vacant_sale.astype(bool) & s.sale_price_time_adj.gt(0)]
s = (s.sort_values("sale_date").drop_duplicates("key", keep="last")
     .merge(p[["key", "model_group", "mv", "rcnld_all", "land_area_sqft", "T"]], on="key"))
LOT_REF = float(p["land_area_sqft"].median())
out["sales"] = {"n": int(len(s)), "by_group": s.groupby("model_group").size().to_dict()}


def predict(theta, df):
    m, a, b = np.exp(theta[0]), np.exp(theta[1]), theta[2]
    land = a * df["T"].values * (df["land_area_sqft"].values / LOT_REF) ** b
    return m * df["rcnld_all"].values, land


def fit(df):
    def resid(theta):
        bl, ld = predict(theta, df)
        return np.log((bl + ld) / df["sale_price_time_adj"].values)
    r = least_squares(resid, x0=[0.0, np.log(0.5), 0.5], loss="soft_l1", f_scale=0.3,
                      bounds=([-3, -8, 0.05], [3, 3, 1.5]))
    return r.x


theta = fit(s)
M, A, Bexp = float(np.exp(theta[0])), float(np.exp(theta[1])), float(theta[2])
out["fit"] = {"M": round(M, 3), "a": round(A, 4), "b": round(Bexp, 3), "lot_ref": LOT_REF}
print(f"fit on {len(s)} sales: M={M:.3f} (cost multiplier), a={A:.4f}, b={Bexp:.3f}")

# out-of-fold accuracy on the sales, against the modeled value the LVT uses
fold = lc.fold_of(s.key)
oof = np.empty(len(s))
for k in np.unique(fold):
    tr = fold != k
    bl, ld = predict(fit(s[tr]), s[~tr])
    oof[~tr] = bl + ld
out["oof"] = {}
for name, est in [("cost + land curve, out of fold", oof), ("modeled value (LVT mv)", s["mv"])]:
    m_ = lc.ladder_metrics(pd.Series(np.asarray(est, float)),
                           s["sale_price_time_adj"].reset_index(drop=True))
    out["oof"][name] = {k: (round(float(v), 3) if isinstance(v, (float, np.floating)) else int(v))
                        for k, v in m_.items()}
    print(f"  {name:32s} " + "  ".join(f"{k}={v}" for k, v in out["oof"][name].items()))

# ------------------------------------------------------------- land on parcels
bl, ld = predict(theta, p)
p["land_curve"] = np.minimum(ld, p["mv"])                         # method 1
p["land_resid"] = (p["mv"] - bl).clip(lower=0.0)                  # method 2
p["share_curve"] = p["land_curve"] / p["mv"]
p["share_resid"] = p["land_resid"] / p["mv"]
p["share_now"] = p["land_L"] / p["mv"]
summ = {}
for g, x in list(p.groupby("model_group")) + [("all", p)]:
    summ[g] = {"parcels": int(len(x)),
               "now_aggregate": round(float(x.land_L.sum() / x.mv.sum()), 3),
               "curve_aggregate": round(float(x.land_curve.sum() / x.mv.sum()), 3),
               "resid_aggregate": round(float(x.land_resid.sum() / x.mv.sum()), 3),
               "now_median": round(float(x.share_now.median()), 3),
               "curve_median": round(float(x.share_curve.median()), 3),
               "resid_median": round(float(x.share_resid.median()), 3),
               "resid_zero_share": round(float(x.land_resid.eq(0).mean()), 3)}
out["land_share"] = summ
print(pd.DataFrame(summ).T.to_string())
# --------------------------------------------- LVT on each commercial land estimate
bills = R.load_bills(B)
base = R.pure_lvt(bills, bills.land_L)
gap = float((base - bills.bill_S4L).abs().max())
assert gap < 0.01, f"re-solve does not reproduce S4L (max gap ${gap:.2f})"
lv = {"today (1994 split)": R.lens_medians(bills, base)}
for name, col in [("land curve", "land_curve"), ("value minus cost", "land_resid")]:
    alt = bills.land_L.copy()
    m = bills.key.map(p.set_index("key")[col])
    alt = alt.where(m.isna(), m)
    lv[name] = R.lens_medians(bills, R.pure_lvt(bills, alt))
out["lvt"] = lv
print(pd.DataFrame(lv).T.to_string())

p[["key", "model_group", "mv", "land_L", "rcnld_all", "T", "land_curve", "land_resid"]].to_parquet(
    f"{B}/out/land/ci-land-residual.parquet", index=False)
json.dump(out, open(f"{B}/out/land/ci-land-residual.json", "w"), indent=1)
print(f"wrote {B}/out/land/ci-land-residual.json")
