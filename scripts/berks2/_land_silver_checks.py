"""Independent land checks for the Berks residential LYCD shares (2026-12-15).

1. Built-after-sale lots: residential sales whose current building was built in a
   year AFTER the sale year. At sale the lot was vacant (or about to be cleared),
   so the price is a land price for a lot that demonstrably got built on.
   Sales priced above the town median house (P >= T) are dropped as probable
   sales of homes under construction.
2. New construction: valid ratio-study sales of homes built in the sale year or
   the year before. Land = price - building cost x finished sqft is reported over
   a range of building costs, and the building cost each LYCD share implies.

Benchmark: NAHB Cost of Constructing a Home 2024 (national): finished lot 13.7% of
sales price; construction cost $428,215 for 2,647 sqft (~$162/sqft, construction
only, excluding overhead, financing, commission and profit).

Teardowns proper (old house sold, demolished, rebuilt) cannot be separated from
lot sales: there is only one assessment snapshot, so they fall in check 1.
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import json

import numpy as np
import pandas as pd

BASE = "notebooks/pipeline/data/us-pa-berks2"
rng = np.random.default_rng(0)


def med_ci(x, n=4000):
    x = np.asarray(x, dtype=float)
    bs = [np.median(rng.choice(x, len(x))) for _ in range(n)]
    lo, hi = np.percentile(bs, [2.5, 97.5])
    return {"median": round(float(np.median(x)), 3), "ci95": [round(float(lo), 3), round(float(hi), 3)]}


def main():
    p = json.load(open(f"{BASE}/out/land/lycd-params.json"))["residential"]
    s_vac, s_imp, b = p["s_vac"], p["s_imp"], p["b"]
    s = pd.read_parquet(f"{BASE}/out/look/2-clean-sales-hydrated.parquet")
    l = pd.read_parquet(f"{BASE}/out/land/lycd-land.parquet")[["key", "T", "L", "lot"]]
    r = s[s["model_group"].eq("residential") & s["valid_sale"].eq(True)].merge(l, on="key", how="left")
    r["gap"] = r["sale_year"] - r["bldg_year_built"]
    r["P"] = r["sale_price_time_adj"]
    r["base"] = r["T"] * (r["lot"] / r["L"]) ** b
    out = {"params": {"s_vac": s_vac, "s_imp": s_imp, "b": b}}

    built = r[(r["gap"] < 0) & (r["P"] < r["T"])]
    vac = r[r["vacant_sale"].eq(True)]
    out["built_after_sale"] = {
        "n": int(len(built)), "dropped_P_ge_T": int(((r["gap"] < 0) & (r["P"] >= r["T"])).sum()),
        "price_over_town_median": med_ci(built["P"] / built["T"]),
        "lycd_vacant_share_over_price": med_ci(s_vac * built["base"] / built["P"]),
        "lycd_improved_share_over_price": med_ci(s_imp * built["base"] / built["P"]),
        "lot_sqft_median": float(built["lot"].median()),
    }
    out["still_vacant_lots"] = {
        "n": int(len(vac)), "price_over_town_median": med_ci(vac["P"] / vac["T"]),
        "lycd_vacant_share_over_price": med_ci(s_vac * vac["base"] / vac["P"]),
        "lot_sqft_median": float(vac["lot"].median()),
    }

    n = r[r["gap"].isin([0, 1]) & r["bldg_area_finished_sqft"].gt(0) & r["valid_for_ratio_study"].eq(True)]
    sq = n["bldg_area_finished_sqft"]
    nc = {"n": int(len(n)), "price_median": float(n["P"].median()), "sqft_median": float(sq.median())}
    for name, sh in [("vacant_share", s_vac), ("improved_share", s_imp)]:
        nc[name] = {"land_over_price": med_ci(sh * n["base"] / n["P"]),
                    "implied_building_cost_per_sqft": med_ci((n["P"] - sh * n["base"]) / sq)}
    nc["by_building_cost"] = {}
    for c in [150, 162, 180, 200]:
        land = n["P"] - c * sq
        nc["by_building_cost"][str(c)] = {"land_over_price": med_ci(land / n["P"]),
                                          "land_over_lycd_improved": med_ci(land / (s_imp * n["base"])),
                                          "share_negative_land": round(float((land < 0).mean()), 3)}
    out["new_construction"] = nc
    out["benchmark"] = {"nahb_2024_lot_share_of_price": 0.137, "nahb_2024_construction_cost_per_sqft": 162}
    json.dump(out, open(f"{BASE}/out/land/land-silver-checks.json", "w"), indent=2)
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
