"""Whole-county assessment scorecard + per-type discrepancy extract.

PART 1 (scorecard): assembles one model value per parcel across all model groups and runs an
IAAO ratio study (median ratio, COD, PRD, PRB) BY GROUP, comparing our model to the assessor on
valid arm's-length sales. Uses the vacant-land-guarded, income-blended values built earlier.

  model value per parcel:
    commercial / industrial / apartment -> roll final_value (income blend + vacant-land guard)
    residential / farm / exempt         -> pred_universe_guarded (vacant-land guard; farm floored)

PART 2 (discrepancies): flags the most inaccurately ASSESSED properties per type. Truth = the
arm's-length sale where one exists, else our (sales-validated) model value. Ranks each group by
|assessor_market / truth - 1| over material parcels (truth >= $50k) and writes the top N per type
to a geoparquet (with geometry + lat/long) so the discrepancies can be mapped/visualized.

Run: python scripts/berks2/_assessment_scorecard.py
Outputs: out/analysis/assessment-scorecard.csv, out/analysis/assessment-discrepancies.parquet
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import json
import os

import numpy as np
import pandas as pd

BASE = "notebooks/pipeline/data/us-pa-berks2"
CLR = 0.321
TOP_N = 50          # most inaccurate per type (user wants 25-50; keep 50, filter in the viz)
MATERIAL = 50_000   # min truth market value to flag (excludes tiny-parcel % noise)
ROLL_GROUPS = {"commercial", "industrial", "apartment"}
os.makedirs(f"{BASE}/out/analysis", exist_ok=True)


# ----------------------------------------------------------------- IAAO metrics
def cod(ratio):
    r = ratio[(ratio > 0) & np.isfinite(ratio)]
    if len(r) < 3:
        return np.nan
    m = r.median()
    return 100 * (r - m).abs().mean() / m


def prd(appr, sale):
    m = (appr / sale)
    ok = (m > 0) & np.isfinite(m) & (sale > 0)
    m, appr, sale = m[ok], appr[ok], sale[ok]
    if len(m) < 3:
        return np.nan
    return m.mean() / (appr.sum() / sale.sum())


def prb(appr, sale):
    ratio = appr / sale
    ok = (ratio > 0) & np.isfinite(ratio) & (sale > 0)
    ratio, appr, sale = ratio[ok], appr[ok], sale[ok]
    if len(ratio) < 5:
        return np.nan
    med = ratio.median()
    y = (ratio - med) / med
    value = (appr / med + sale) / 2.0
    x = np.log(value) / np.log(2)
    b = np.polyfit(x, y, 1)[0]
    return b


def main():
    LUC = json.load(open(f"{BASE}/in/ref/luc-decode.json"))
    u = pd.read_parquet(f"{BASE}/out/look/1-assemble-universe.parquet",
                        columns=["key", "model_group", "land_use_code", "is_vacant", "address",
                                 "city", "latitude", "longitude", "geometry", "assr_market_value"])
    u["luc_desc"] = u.land_use_code.astype(str).map(lambda k: (LUC.get(k) or {}).get("desc", str(k)))

    # ---- unified model value
    roll = pd.read_parquet(f"{BASE}/out/income/final-thin-sale-values.parquet",
                           columns=["key", "final_value"])
    roll_val = dict(zip(roll.key.astype(str), roll.final_value))
    guard = {}
    for grp in ["residential", "farm", "exempt", "commercial", "industrial", "apartment"]:
        p = f"{BASE}/out/models/{grp}/main/ensemble/pred_universe_guarded.parquet"
        if os.path.exists(p):
            g = pd.read_parquet(p, columns=["key", "prediction_guarded"])
            guard.update(zip(g.key.astype(str), g.prediction_guarded))

    def model_value(row):
        k = str(row.key)
        if row.model_group in ROLL_GROUPS and k in roll_val and roll_val[k] == roll_val[k]:
            return roll_val[k]
        return guard.get(k, np.nan)

    u["model_value"] = u.apply(model_value, axis=1)
    u["assr_market"] = u.assr_market_value / CLR   # assessor implied market (assessed / CLR)

    # ---- PART 1: scorecard on valid sales
    s = pd.read_parquet(f"{BASE}/out/look/2-clean-sales-hydrated.parquet",
                        columns=["key", "valid_sale", "sale_price_time_adj", "sale_date"])
    s = s[(s.valid_sale.fillna(False) == True) & (s.sale_price_time_adj > 0)]
    # Leave out land sales recorded as improved sales (C/I/A building finished after the sale
    # year; built_after_sale.py). They pair a lot's price with today's building. 2026-12-16.
    from built_after_sale import land_sale_mask
    _land = land_sale_mask(s)
    print(f"scorecard: leaving out {int(_land.sum())} C/I/A land sales recorded as improved sales")
    s = s[~_land].drop_duplicates("key")
    d = u.merge(s, on="key", how="inner")
    rows = []
    for grp, g in d.groupby("model_group"):
        g = g[g.model_value.notna() & (g.model_value > 0)]
        if len(g) < 3:
            continue
        rows.append({
            "group": grp, "n_sales": len(g),
            "model_med": (g.model_value / g.sale_price_time_adj).median(),
            "model_COD": cod(g.model_value / g.sale_price_time_adj),
            "model_PRD": prd(g.model_value, g.sale_price_time_adj),
            "model_PRB": prb(g.model_value, g.sale_price_time_adj),
            "assr_med": (g.assr_market_value / g.sale_price_time_adj).median(),
            "assr_COD": cod(g.assr_market_value / g.sale_price_time_adj),
            "assr_PRD": prd(g.assr_market_value, g.sale_price_time_adj),
            "assr_PRB": prb(g.assr_market_value, g.sale_price_time_adj),
        })
    sc = pd.DataFrame(rows).set_index("group")
    sc.to_csv(f"{BASE}/out/analysis/assessment-scorecard.csv")
    pd.options.display.width = 220
    pd.options.display.float_format = lambda v: f"{v:,.3f}"
    print("=" * 90)
    print("WHOLE-COUNTY ASSESSMENT SCORECARD — IAAO ratio study on valid sales")
    print("(COD<15 resi/<20 income good; PRD 0.98-1.03; |PRB|<0.05; median = level, model target 1.0)")
    print("=" * 90)
    print(sc[["n_sales", "model_med", "model_COD", "model_PRD", "model_PRB",
              "assr_med", "assr_COD", "assr_PRD", "assr_PRB"]].to_string())

    # ---- PART 2: per-type discrepancies (most inaccurately assessed)
    u = u.merge(s, on="key", how="left")
    u["has_sale"] = u.sale_price_time_adj.notna()
    # TRUTH = an actual arm's-length SALE. Only a real transaction proves the assessment is wrong;
    # a model-vs-assessor gap on an unsold parcel can't tell OUR model's error from the assessor's
    # (fatal for the high-COD C/I models). So we flag only sold parcels -> provable assessment error.
    # model_value is kept as a column for context. farm (Clean & Green ag-use) / exempt ($0) excluded.
    MARKET_TYPES = {"residential", "commercial", "industrial", "apartment"}
    u["truth_market"] = u.sale_price_time_adj
    u["truth_source"] = "sale"
    v = u[u.model_group.isin(MARKET_TYPES) & u.has_sale & (u.truth_market >= MATERIAL)
          & (u.assr_market >= 10_000)].copy()
    v["error_abs"] = v.assr_market - v.truth_market          # + = over-assessed, - = under
    v["error_pct"] = v.error_abs / v.truth_market
    # SYMMETRIC inaccuracy: |ln(assessor_market / truth)| ranks a 3x over and a 3x under equally
    # (ranking by |%error| is biased: over-assessment is unbounded, under caps at -100%).
    v["log_ratio"] = np.log(v.assr_market / v.truth_market)
    v["abs_log_ratio"] = v.log_ratio.abs()
    v["direction"] = np.where(v.error_pct > 0, "over-assessed", "under-assessed")
    v["assr_ratio_of_truth"] = v.assr_market_value / v.truth_market   # vs CLR 0.321
    # confidence: our (independent) model corroborating the sale while the assessor is far off ->
    # high-confidence ASSESSOR error. If the model ALSO disagrees with the sale, the sale may be
    # bad / the property unusual -> "review".
    v["model_ratio_of_sale"] = v.model_value / v.truth_market
    v["confidence"] = np.where(v.model_ratio_of_sale.between(0.67, 1.5), "high", "review")

    flagged = (v.sort_values("abs_log_ratio", ascending=False)
               .groupby("model_group", group_keys=False).head(TOP_N).copy())
    flagged["rank_in_type"] = flagged.groupby("model_group").abs_log_ratio.rank(ascending=False, method="first").astype(int)
    # self-documenting output names (internal working names kept above to avoid touching formulas):
    #   assr_roll_value            = assessor's on-roll value (assessed level, ~CLR x market)
    #   assr_implied_market        = that value grossed up to today's market (/ CLR)
    #   actual_market_time_adjusted= the arm's-length sale price, adjusted to today (ground truth)
    RENAME = {"assr_market_value": "assr_roll_value", "assr_market": "assr_implied_market",
              "truth_market": "actual_market_time_adjusted", "truth_source": "actual_source",
              "assr_ratio_of_truth": "assr_ratio_of_actual"}
    flagged = flagged.rename(columns=RENAME)
    cols = ["key", "model_group", "luc_desc", "land_use_code", "is_vacant", "address", "city",
            "latitude", "longitude", "assr_roll_value", "assr_implied_market", "model_value",
            "actual_market_time_adjusted", "actual_source", "has_sale", "error_abs", "error_pct",
            "log_ratio", "abs_log_ratio", "direction", "assr_ratio_of_actual",
            "model_ratio_of_sale", "confidence", "rank_in_type", "geometry"]
    out = flagged[[c for c in cols if c != "geometry"]].copy()
    try:
        import geopandas as gpd
        geo = gpd.read_parquet(f"{BASE}/out/look/1-assemble-universe.parquet", columns=["key", "geometry"])
        geo = geo[geo.key.astype(str).isin(out.key.astype(str))]
        out = gpd.GeoDataFrame(out.merge(geo, on="key", how="left"), geometry="geometry", crs=geo.crs)
        out.to_parquet(f"{BASE}/out/analysis/assessment-discrepancies.parquet")
    except Exception as e:
        print(f"  (geometry export skipped: {e}; lat/long columns still present)")
        out.to_parquet(f"{BASE}/out/analysis/assessment-discrepancies.parquet")
    print("\n" + "=" * 90)
    print(f"TOP {TOP_N} MOST INACCURATELY ASSESSED PER TYPE (truth = arm's-length sale; material >= ${MATERIAL:,})")
    print("=" * 90)
    for grp, g in flagged.groupby("model_group"):
        over = (g.direction == "over-assessed").sum()
        hi = (g.confidence == "high").sum()
        print(f"  {grp:11s} n={len(g):3d}  over={over:3d} under={len(g)-over:3d}  "
              f"median {np.exp(g.abs_log_ratio.median()):.1f}x off  worst {np.exp(g.abs_log_ratio.max()):.0f}x  "
              f"high-confidence(model corroborates sale) {hi}")
    print(f"\nsaved scorecard -> out/analysis/assessment-scorecard.csv")
    print(f"saved {len(out)} flagged parcels -> out/analysis/assessment-discrepancies.parquet")


if __name__ == "__main__":
    main()
