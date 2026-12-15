"""Comp support for LYCD land: the 5 nearest valid vacant sales of the same class, each
adjusted to the subject (location x size x developed-site), against the LYCD value.

Run from the repo root. Writes out/land/lycd-comp-support.parquet (one row per parcel)
and out/land/lycd-comp-support.json (summary)."""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import json
import sys

import numpy as np
import pandas as pd

import _lycd_land as L  # noqa: E402
import lycd_core as lc  # noqa: E402

K = 5


def comp_inputs(land: pd.DataFrame, geo: pd.DataFrame, sales: pd.DataFrame, cls: str):
    """Vacant comps for one class, sorted by key (the workbook's row order)."""
    v = L.filter_vacant(sales, cls)
    v = v[v["land_area_sqft"].gt(0)].sort_values("key").reset_index(drop=True)
    v = v.merge(geo, on="key", how="left")
    v["T"] = v["key"].map(land.set_index("key")["T"])
    return v


def main():
    uni = L.load_universe()
    sales = L.load_sales(uni)
    params = json.load(open(f"{L.BASE}/out/land/lycd-params.json"))
    land = pd.read_parquet(f"{L.BASE}/out/land/lycd-land.parquet")
    geo = uni[["key", "latitude", "longitude"]]
    assr = uni.set_index("key")["assr_land_value"] / L.CLR
    rows, summary = [], {}
    for cls in L.CLASSES:
        p = params[cls]
        v = comp_inputs(land, geo, sales, cls)
        q = land[land["model_group"].eq(cls) & land["lot_valid"]].merge(geo, on="key")
        dev = np.where(q["is_vacant"], 1.0, p["s_imp"] / p["s_vac"])
        r = lc.adjusted_comps(q["latitude"], q["longitude"], q["lot"], q["T"], dev, q["key"],
                              v["latitude"], v["longitude"], v["sale_price_time_adj"],
                              v["land_area_sqft"], v["T"], v["key"], b=p["b"], k=K)
        out = q[["key", "model_group", "city", "is_vacant", "land_value"]].copy()
        out["comp_median"] = np.nanmedian(r["adjusted"], axis=1)
        out["comp_min"] = np.nanmin(r["adjusted"], axis=1)
        out["comp_max"] = np.nanmax(r["adjusted"], axis=1)
        out["comp_dist_median_m"] = np.nanmedian(r["dist"], axis=1)
        out["comp_dist_max_m"] = np.nanmax(r["dist"], axis=1)
        out["assessor_land_mkt"] = out["key"].map(assr)
        out["lycd_vs_comps"] = out["land_value"] / out["comp_median"]
        out["inside_comp_range"] = out["land_value"].between(out["comp_min"], out["comp_max"])
        rows.append(out)
        for vac, g in out.groupby("is_vacant"):
            lr = np.log(g["lycd_vs_comps"])
            summary[f"{cls}|{'vacant' if vac else 'improved'}"] = {
                "parcels": int(len(g)),
                "median_lycd_vs_comps": round(float(np.exp(lr.median())), 3),
                "share_within_0.67_1.5x": round(float(lr.abs().le(np.log(1.5)).mean()), 3),
                "share_inside_comp_range": round(float(g["inside_comp_range"].mean()), 3),
                "median_comp_distance_m": round(float(g["comp_dist_median_m"].median())),
                "p90_farthest_comp_m": round(float(g["comp_dist_max_m"].quantile(0.9))),
                "median_comp_spread_max_over_min": round(float(
                    (g["comp_max"] / g["comp_min"]).median()), 2),
            }
    res = pd.concat(rows, ignore_index=True)
    res.to_parquet(f"{L.BASE}/out/land/lycd-comp-support.parquet", index=False)
    json.dump(summary, open(f"{L.BASE}/out/land/lycd-comp-support.json", "w"), indent=1)
    for k_, s in summary.items():
        print(k_, s)
    rd = res[res["model_group"].eq("residential")].copy()
    rd["area"] = np.where(rd["city"].str.upper().str.contains("READING"), "Reading", "Other")
    print(rd.groupby(["area", "is_vacant"])["lycd_vs_comps"].median().round(2).to_string())


if __name__ == "__main__":
    main()
