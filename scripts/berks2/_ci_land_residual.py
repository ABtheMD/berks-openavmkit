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

Simplifications (see the report): one frame class (CONSTR 2, average of the frame types)
because Berks structure codes don't map to Tyler's; exterior wall priced by wall area per
floor area against a 10,000 sq ft, 14 ft reference; interior component adjustments
ignored; percent good from Tyler's AVCDU chart by actual age (no effective age); yard
items priced where their code is in Tyler's table (about 70% of items).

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

B = L.BASE
TY = f"{B}/in/beaver-county-reassessment-response/Cost_analysis_setup"
YEAR = 2026
CHART = _os.environ.get("CHART", "4035")  # AVCDU percent-good column: life x floor
GROUPS = ["commercial", "industrial", "apartment"]
out = {"chart": CHART}

# ------------------------------------------------------------------ cost tables
ci = pd.read_excel(f"{TY}/Beaver_cost_tables.xlsx", "CINTEXT", dtype={"USE": str})
BASE_RATE = ci.set_index(ci["USE"].str.zfill(3))["BASE"].astype(float)
cb = pd.read_excel(f"{TY}/Beaver_cost_tables.xlsx", "CIBASE", dtype={"BASIC": str, "CONSTR": str})
cb = cb[cb.BASIC.isin([f"{i:02d}" for i in range(1, 9)]) & cb.CONSTR.eq("2") & cb.RATE.gt(0)]
FRAME = cb.groupby("LVL")["RATE"].mean()                       # B / F / U
ce = pd.read_excel(f"{TY}/Beaver_cost_tables.xlsx", "CIEXT", dtype={"EXTWALL": str, "BASIC": str})
EXT = ce[ce.RATE.gt(0)].groupby("EXTWALL")["RATE"].mean()
ob = pd.read_excel(f"{TY}/Beaver_cost_tables.xlsx", "RCOBY", dtype={"CODE": str})
ob = ob.set_index("CODE")
dep = pd.read_excel(f"{TY}/DEPRT_(OBY).xlsx", "Chart_OBY_(AVCDU)")
dep.columns = [str(c) for c in dep.columns]
dep = dep[dep.AGE.lt(999)].set_index("AGE")


def pct_good(age, chart):
    a = np.clip(np.nan_to_num(np.asarray(age, dtype=float), nan=50.0), 0, dep.index.max())
    col = dep[str(chart)] if str(chart) in dep.columns else dep[CHART]
    return np.interp(a, col.index.values, col.values) / 100.0


# ------------------------------------------------------------ building sections
cols = (["JOINPIN", "CARD", "CLASS", "YRBLT"]
        + [f"{p}{i}" for p in ["FLRFROM", "FLRTO", "AREA", "USETYPE", "WALLHGT", "EXTWALL"]
           for i in range(1, 9)]
        + [f"{p}{i}" for p in ["CODE", "UNITS", "MEASW", "MEASL", "YRBLT"] for i in range(1, 7)])
cama = pd.read_csv(f"{B}/in/berks-assessment-cama-commercial-file.csv", dtype=str, usecols=cols)
cama = cama[cama["USETYPE1"].notna() | cama["CODE1"].notna()].copy()
cama["key"] = cama["JOINPIN"]
cama["age"] = YEAR - pd.to_numeric(cama["YRBLT"], errors="coerce")

sec = pd.concat([cama[["key", "CARD", "age", f"FLRFROM{i}", f"FLRTO{i}", f"AREA{i}",
                       f"USETYPE{i}", f"WALLHGT{i}", f"EXTWALL{i}"]]
                 .set_axis(["key", "card", "age", "ffrom", "fto", "area", "use", "wall_h",
                            "ext"], axis=1) for i in range(1, 9)])
sec = sec.dropna(subset=["use"])
sec["area"] = pd.to_numeric(sec["area"], errors="coerce")
sec = sec[sec["area"].gt(0)].copy()


def floor_no(s):
    s = s.astype(str).str.strip().str.upper()
    n = pd.to_numeric(s.str.replace("B", "", regex=False), errors="coerce")
    return np.where(s.str.startswith("B"), 1 - n, n)  # B1 -> 0, B2 -> -1, 1 -> 1


sec["f0"] = floor_no(sec["ffrom"])
sec["f1"] = floor_no(sec["fto"])
sec["f1"] = np.where(np.isnan(sec["f1"]), sec["f0"], sec["f1"])
sec["f0"] = np.nan_to_num(sec["f0"], nan=1.0)
sec["f1"] = np.maximum(np.nan_to_num(sec["f1"], nan=1.0), sec["f0"])
sec["n_b"] = np.clip(np.minimum(sec.f1, 0) - sec.f0 + 1, 0, None).where(sec.f0 <= 0, 0)
sec["n_f"] = ((sec.f0 <= 1) & (sec.f1 >= 1)).astype(float)
sec["n_u"] = np.clip(sec.f1 - np.maximum(sec.f0, 2) + 1, 0, None)
use = sec["use"].astype(str).str.zfill(3)
sec["base"] = use.map(BASE_RATE)
out["section_use_coverage"] = round(float(sec["base"].notna().mean()), 3)
sec["base"] = sec["base"].fillna(BASE_RATE.median())
h = pd.to_numeric(sec["wall_h"], errors="coerce").fillna(12).clip(6, 40)
wall_factor = np.clip((4 * h / np.sqrt(sec["area"])) / (4 * 14 / np.sqrt(10_000)), 0.3, 3.0)
ext = sec["ext"].astype(str).str.zfill(2).map(EXT).fillna(0.0) * wall_factor
sec["rcn"] = sec["area"] * (
    sec.n_b * (sec.base + FRAME["B"])
    + sec.n_f * (sec.base + FRAME["F"] + ext)
    + sec.n_u * (sec.base + FRAME["U"] + ext))
sec["rcnld"] = sec["rcn"] * pct_good(sec["age"], CHART)
bldg = sec.groupby("key")[["rcn", "rcnld"]].sum()

# ------------------------------------------------------------------- yard items
oby = pd.concat([cama[["key", f"CODE{i}", f"UNITS{i}", f"MEASW{i}", f"MEASL{i}", f"YRBLT{i}"]]
                 .set_axis(["key", "code", "units", "w", "l", "yr"], axis=1) for i in range(1, 7)])
oby = oby.dropna(subset=["code"])
oby = oby.join(ob[["UNITS", "R1", "R2", "R3", "DEPRT"]], on="code", rsuffix="_t")
out["yard_item_coverage"] = round(float(oby["R3"].notna().mean()), 3)
n = pd.to_numeric(oby["units"], errors="coerce").fillna(1)
size = (pd.to_numeric(oby["w"], errors="coerce").fillna(1)
        * pd.to_numeric(oby["l"], errors="coerce").fillna(0))
r1, r2, r3 = (pd.to_numeric(oby[c], errors="coerce").fillna(0) for c in ["R1", "R2", "R3"])
per_unit = pd.to_numeric(oby["UNITS"], errors="coerce").eq(4)  # priced per item
oby["rcn"] = np.where(per_unit, r3 * size.clip(lower=1),
                      n * (r1 + r2 * np.sqrt(size) + r3 * size)).astype(float)
oby.loc[oby["R3"].isna(), "rcn"] = 0.0
oby_age = YEAR - pd.to_numeric(oby["yr"], errors="coerce")
oby["rcnld"] = [r * pct_good([a], c if pd.notna(c) else CHART)[0]
                for r, a, c in zip(oby["rcn"], oby_age, oby["DEPRT"])]
yard = oby.groupby("key")[["rcn", "rcnld"]].sum().add_prefix("yard_")
cost = bldg.join(yard, how="outer").fillna(0.0)
cost["rcnld_all"] = cost["rcnld"] + cost["yard_rcnld"]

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
