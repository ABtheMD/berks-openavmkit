"""Exempt parcels by cost plus alternative-use land (report section 5c).

Sales models can't value schools, churches, hospitals or campuses: almost nothing like
them sells. This values exempt parcels the way an assessor would (rules in
exempt_rules.py):

- Buildings: Tyler's depreciated cost (tyler_cost.py, the same pricing as section 5b),
  times the market multiplier M that section 5b fits on commercial sales.
- Land: the larger of the parcel as a residential lot (LYCD residential vacant curve,
  50-nearest-sales price) and as farmland (LYCD farm curve at its town's rate).
- Parcels with no priced commercial building keep the sales model if improved (house-type
  buildings) and get their land if vacant.

Lots larger than every vacant farm sale are flagged: their land rests on the farm curve
past its evidence. Exempt parcels pay no tax, so no bill changes.

Run after _lycd_land.py, _lvt_shift.py and _ci_land_residual.py (it reads M from
out/land/ci-land-residual.json). Outputs: out/land/exempt-cost.parquet, .json
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)

import json
import numpy as np
import pandas as pd
import _lycd_land as L
import exempt_rules as er
import lycd_core as lc
import tyler_cost as tc

B = L.BASE
CHART = "4035"  # same percent-good chart as section 5b's headline
out = {"chart": CHART}

ci = json.load(open(f"{B}/out/land/ci-land-residual.json"))
assert ci["chart"] == CHART, "section 5b was last run with another chart: re-run it with CHART=4035"
M = float(ci["fit"]["M"])
out["M"] = M

cost, stats = tc.building_costs(CHART)
out.update(stats)

# ------------------------------------------------------------------- exempt parcels
uni = L.load_universe()
p = pd.read_parquet(f"{B}/out/lvt/parcel-bills.parquet", columns=["key", "model_group", "vac", "mv"])
e = (p[p.model_group.eq("exempt")]
     .merge(uni[["key", "city", "school_district", "latitude", "longitude", "land_area_sqft"]],
            on="key", how="left")
     .join(cost, on="key"))
e["rcnld_all"] = e["rcnld_all"].fillna(0.0)
e["rcn_all"] = e["rcn"].fillna(0.0) + e["yard_rcn"].fillna(0.0)
e["bldg"] = M * e["rcnld_all"]

# land as a residential lot: s_vac * T * (lot / L) ^ b, T from the 50 nearest home sales
prm = json.load(open(f"{B}/out/land/lycd-params.json"))
rp, fp = prm["residential"], prm["farm"]
res = L.filter_improved(L.load_sales(uni), "residential").merge(
    uni[["key", "latitude", "longitude"]], on="key")
res = res[res.latitude.notna()]
ok = e.latitude.notna()
e["T_res"] = np.nan
e.loc[ok, "T_res"] = lc.local_price(e.loc[ok, "latitude"], e.loc[ok, "longitude"],
                                    res.latitude, res.longitude, res.sale_price_time_adj, 50)
e["land_res"] = lc.lycd_land(e.land_area_sqft, e.T_res, pd.Series(rp["L_county"], index=e.index),
                             rp["s_vac"], rp["b"]).values

# land as farmland: the farm curve at the town's rate (else school district, else county)
rt = pd.read_csv(f"{B}/out/land/lycd-rate-table.csv")
farm_cells = rt[rt.model_group.eq("farm")][["level", "area", "model_group", "T", "L", "n"]]
r = lc.resolve_cells(e.assign(model_group="farm"), farm_cells, L.MIN_N)
e["land_farm"] = lc.lycd_land(e.land_area_sqft, r["T"], r["L"], fp["s_vac"], fp["b"]).values
e["land"] = er.alt_use_land(e.land_res, e.land_farm)

farm_vac = L.filter_vacant(L.load_sales(uni), "farm")
max_farm_sale = float(farm_vac["land_area_sqft"].max())
e["beyond_evidence"] = er.beyond_evidence(e.land_area_sqft, max_farm_sale)
out["max_vacant_farm_sale_acres"] = round(max_farm_sale / 43560, 1)

e["value"], e["method"] = er.exempt_value(e.bldg, e.land, e.mv, e.vac.eq("vacant"))

# ------------------------------------------------------------------------ summary
summ = {}
for g, x in list(e.groupby("method")) + [("all", e)]:
    summ[g] = {"parcels": int(len(x)),
               "sales_model_M": round(float(x.mv.sum() / 1e6), 1),
               "value_M": round(float(x.value.sum() / 1e6), 1),
               "land_M": round(float(x.land.where(x.method.ne("sales model")).sum() / 1e6), 1),
               "bldg_M": round(float(x.bldg.where(x.method.eq("cost")).sum() / 1e6), 1)}
out["by_method"] = summ
fl = e.beyond_evidence
out["beyond_evidence"] = {"parcels": int(fl.sum()),
                          "acres": round(float(e.land_area_sqft[fl].sum() / 43560), 0),
                          "land_M": round(float(e.land[fl & e.method.ne("sales model")].sum() / 1e6), 1),
                          "value_M": round(float(e.value[fl].sum() / 1e6), 1),
                          "total_without_their_land_M": round(float(
                              (e.value.sum() - e.land[fl & e.method.ne("sales model")].sum()) / 1e6), 1)}
out["farm_land_wins"] = int((e.land_farm > e.land_res).sum())
print(pd.DataFrame(summ).T.to_string())
print("beyond the farm-sale evidence:", out["beyond_evidence"])

# ------------------------------------------------------------------ against sales
sales = pd.read_parquet(f"{B}/out/look/2-clean-sales-hydrated.parquet",
                        columns=["key", "sale_date", "sale_price_time_adj", "valid_sale", "vacant_sale"])
sales = sales[sales.valid_sale.eq(True) & sales.sale_price_time_adj.gt(0)]
sales = sales.sort_values("sale_date").drop_duplicates("key", keep="last")
out["sales"] = {}
for name, m in [("improved", ~sales.vacant_sale.astype(bool)), ("vacant", sales.vacant_sale.astype(bool))]:
    s = sales[m].merge(e[["key", "method", "mv", "value"]], on="key")
    for sub, x in [("all", s)] + list(s.groupby("method")):
        if len(x) == 0:
            continue
        price = x.sale_price_time_adj.reset_index(drop=True)
        row = {}
        for est in ["value", "mv"]:
            mm = lc.ladder_metrics(x[est].reset_index(drop=True), price)
            row[est] = {k: (round(float(v), 3) if isinstance(v, (float, np.floating)) else int(v))
                        for k, v in mm.items()}
        out["sales"][f"{name} / {sub}"] = row
        print(f"{name:8s} {sub:12s} n={len(x):4d}  this: ratio {row['value']['med_ratio']:.2f} "
              f"COD {row['value']['cod']:.1f} | sales model: ratio {row['mv']['med_ratio']:.2f} "
              f"COD {row['mv']['cod']:.1f}")

top = e.sort_values("value", ascending=False).head(10)
out["top10"] = [{"acres": round(float(a) / 43560, 1), "rcn_M": round(float(rc) / 1e6, 1),
                 "value_M": round(float(v) / 1e6, 1), "sales_model_M": round(float(m) / 1e6, 1),
                 "method": h, "beyond_evidence": bool(f)}
                for a, rc, v, m, h, f in zip(top.land_area_sqft, top.rcn_all, top.value, top.mv,
                                             top.method, top.beyond_evidence)]
print(pd.DataFrame(out["top10"]).to_string())

e[["key", "vac", "method", "mv", "value", "bldg", "rcnld_all", "rcn_all", "land", "land_res",
   "land_farm", "land_area_sqft", "beyond_evidence"]].to_parquet(f"{B}/out/land/exempt-cost.parquet",
                                                                  index=False)
json.dump(out, open(f"{B}/out/land/exempt-cost.json", "w"), indent=1)
print(f"wrote {B}/out/land/exempt-cost.json")
