"""Boundary smoothness check for LYCD land (residential, improved parcels).

LYCD land = share * T_area * (lot / L_area)^b, so land per size-adjusted lot jumps
wherever the rate cell (town / school-district fallback / county) changes. A fair
rate table should not make the land SHARE of value jump at a boundary more than
the market does. For every pair of neighbouring rate cells we take parcels within
BAND m of the other cell and compare, side A minus side B (medians of logs):
  - LYCD land share jump    log(LYCD land / model value)
  - assessor share jump     log(assr land / assr market)   (benchmark)
  - land level jump vs value level jump.
Also counts vacant lots near the density threshold (step 0.062 -> 0.107).
Writes out/land/lycd-smoothness.json and out/land/lycd-smoothness-pairs.csv.
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import json
import numpy as np
import pandas as pd
from scipy.spatial import cKDTree

BAND = 300.0          # metres
MIN_SIDE = 20         # parcels each side
FLAG = np.log(1.25)   # 25% jump in land share

l = pd.read_parquet("notebooks/pipeline/data/us-pa-berks2/out/land/lycd-land.parquet")
u = pd.read_parquet("notebooks/pipeline/data/us-pa-berks2/out/look/1-assemble-universe.parquet",
                    columns=["key", "latitude", "longitude"])
g = pd.read_parquet("notebooks/pipeline/data/us-pa-berks2/out/models/residential/main/ensemble/pred_universe_guarded.parquet",
                    columns=["key", "prediction_guarded", "assr_land_value", "assr_market_value"])
d = l.merge(u, on="key").merge(g, on="key", how="left")
r = d[(d.model_group == "residential") & ~d.is_vacant & d.lot_valid
      & d.prediction_guarded.gt(0) & d.land_value.gt(0)
      & d.assr_land_value.gt(0) & d.assr_market_value.gt(0)
      & d.latitude.notna()].reset_index(drop=True)

lat0 = np.deg2rad(r.latitude.mean())
xy = np.c_[r.longitude.values * 111320 * np.cos(lat0), r.latitude.values * 110540]
tree = cKDTree(xy)
area = r.city.values   # town borders (rate cells are no longer towns for residential)
r["ly_share"] = np.log(r.land_value / r.prediction_guarded)
r["as_share"] = np.log(r.assr_land_value / r.assr_market_value)
r["ly_land"] = np.log(r.land_value)
r["val"] = np.log(r.prediction_guarded)

# side membership: parcel i is on the A-side of pair (A,B) if a B parcel is within BAND
side = {}
for i, nb in enumerate(tree.query_ball_point(xy, BAND)):
    for o in set(area[nb]) - {area[i]}:
        side.setdefault((area[i], o), []).append(i)

rows = []
for (a, b), ia in side.items():
    if a > b or (b, a) not in side:
        continue
    ib = side[(b, a)]
    A, B = r.loc[ia], r.loc[ib]
    m = lambda c: float(A[c].median() - B[c].median())
    rows.append(dict(a=a, b=b, n_a=len(A), n_b=len(B),
                     ly_share_jump=m("ly_share"), as_share_jump=m("as_share"),
                     ly_land_jump=m("ly_land"), value_jump=m("val"),
                     level_a=A.level.iloc[0], level_b=B.level.iloc[0]))
p = pd.DataFrame(rows)
p["excess"] = p.ly_land_jump - p.value_jump          # land moves more than value
big = p[(p.n_a >= MIN_SIDE) & (p.n_b >= MIN_SIDE)].copy()
big["flag"] = big.ly_share_jump.abs() > FLAG
big["as_flag"] = big.as_share_jump.abs() > FLAG
big["w"] = big.n_a + big.n_b
fb = big[big.level_a.ne("town") | big.level_b.ne("town")]

# vacant density step
v = d[(d.model_group == "residential") & d.is_vacant]
near = v.n_nearby.between(30, 50)

out = dict(
    band_m=BAND, min_side=MIN_SIDE, flag_ratio=1.25,
    parcels_tested=int(len(r)),
    boundary_pairs=int(len(p)), pairs_with_min_side=int(len(big)),
    lycd_flagged=int(big.flag.sum()), assessor_flagged=int(big.as_flag.sum()),
    lycd_abs_share_jump_wmedian=float(np.average(big.ly_share_jump.abs(), weights=big.w)),
    assessor_abs_share_jump_wmedian=float(np.average(big.as_share_jump.abs(), weights=big.w)),
    lycd_abs_share_jump_median=float(big.ly_share_jump.abs().median()),
    assessor_abs_share_jump_median=float(big.as_share_jump.abs().median()),
    fallback_pairs=int(len(fb)), fallback_flagged=int(fb.flag.sum()),
    corr_land_jump_vs_value_jump=float(np.corrcoef(big.ly_land_jump, big.value_jump)[0, 1]),
    vacant_res=int(len(v)), vacant_near_density_step_30_50=int(near.sum()),
)
json.dump(out, open("notebooks/pipeline/data/us-pa-berks2/out/land/lycd-smoothness.json", "w"), indent=1)
big.sort_values("ly_share_jump", key=abs, ascending=False).to_csv(
    "notebooks/pipeline/data/us-pa-berks2/out/land/lycd-smoothness-pairs.csv", index=False)
print(json.dumps(out, indent=1))
cols = ["a", "b", "n_a", "n_b", "ly_share_jump", "as_share_jump", "ly_land_jump", "value_jump", "level_a", "level_b"]
print(big.sort_values("ly_share_jump", key=abs, ascending=False)[cols].head(15).round(2).to_string(index=False))
