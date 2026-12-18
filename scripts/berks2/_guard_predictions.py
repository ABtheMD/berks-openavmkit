"""Positivity + vacant-land guard + assessor cap for model outputs (v12). For every group's ensemble
pred_universe it writes pred_universe_guarded.parquet, applying two principled corrections
anchored on the assessor's own land value (at market level via CLR):

  FLOOR  (v9): a market value BELOW the assessor's land value is never defensible -> floor
               missing/below-land predictions at max(assr_land_value / CLR, 1).
  VACANT (v10): a parcel with NO building (is_vacant) has value = land value, so a building
               model prediction ABOVE the land value is a hallucination -> SET vacant parcels
               to assr_land_value / CLR. Validated on 66 vacant C/I sales: the assessor land
               schedule scores COD 82.6 vs the improved building model's 195.7 (_ci_vacant_land.py);
               C/I ratio study improves COD (comm 64.9->56.8, ind 70.3->56.8) and regressivity
               (PRD comm 1.62->1.49, ind 1.54->1.17). FARM is EXCLUDED: its assr_land_value is the
               Clean & Green ag-use value (preferential, below-market), not a market anchor, so
               capping farmland to it would under-value it at market. Applies to commercial,
               industrial, residential, apartment, exempt.
  LYCD   (v11, 2026-12-14): residential + farm VACANT parcels are SET to their LYCD land value
               (out/land/lycd-land.parquet, vacant-lot share s_vac; _lycd_land.py) instead of the
               1994 assessor land. Farm is now covered: LYCD is MARKET land, not C&G use value.
               Parcels without an LYCD value keep the v10 rule. The improved-parcel FLOOR is
               unchanged (assessor land / CLR). Spec: docs/superpowers/specs/
               2026-12-14-berks2-lycd-land-design.md

Run from repo root after a pipeline run:
  python scripts/berks2/_guard_predictions.py [OUT_DIR]
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import glob
import sys

from guard_rules import cap_to_assessor

import numpy as np
import pandas as pd

CLR = 0.321
# CAP (v12, 2026-12-17): commercial/industrial/apartment building models are capped at
# CAP_K x the assessor's value at market level. On held-out commercial test sales the
# ensemble is badly over where it exceeds 3x the assessor (26 of 175; median value/price
# 2.74 vs assessor 0.81); COD 79.2 -> 67.2. Only 3.3% of valid commercial sale prices (0%
# industrial/apartment) run above 3x the assessor. Residential/farm/exempt are not capped.
CAP_K = 3.0
CAP_GROUPS = {"commercial", "industrial", "apartment"}
OUT = sys.argv[1] if len(sys.argv) > 1 else "notebooks/pipeline/data/us-pa-berks2/out"

# is_vacant lives in the assembled universe, not the ensemble prediction file
_uni = pd.read_parquet(f"{OUT}/look/1-assemble-universe.parquet", columns=["key", "is_vacant"])
VAC = set(_uni.loc[_uni.is_vacant == True, "key"].astype(str))

# LYCD market land for residential + farm (vacant parcels valued at the vacant-lot share)
LYCD_GROUPS = {"residential", "farm"}
_ly = pd.read_parquet(f"{OUT}/land/lycd-land.parquet", columns=["key", "land_value", "is_vacant"])
_ly["key"] = _ly.key.astype(str)
# lycd-land.parquet priced vacant parcels at s_vac and improved at s_imp, so its vacancy
# flags must match today's universe -- a stale file would price a newly vacant parcel at
# the improved-lot share (~2.5x). Stop rather than guess: re-run _lycd_land.py.
_stale = (_ly.is_vacant.astype(bool) != _ly.key.isin(VAC)).sum()
if _stale:
    raise SystemExit(f"lycd-land.parquet disagrees with the universe on vacancy for "
                     f"{_stale} parcels: re-run _lycd_land.py first")
LYCD = dict(zip(_ly.key, _ly.land_value.astype(float)))

for f in sorted(glob.glob(f"{OUT}/models/*/main/ensemble/pred_universe.parquet")):
    grp = f.replace("\\", "/").split("/models/")[1].split("/")[0]
    d = pd.read_parquet(f, columns=["key", "prediction", "assr_land_value", "assr_market_value"])
    land = d.assr_land_value.fillna(0).astype(float) / CLR
    floor = np.maximum(land, 1.0)
    pred = d.prediction.astype(float)
    lycd = d.key.astype(str).map(LYCD).astype(float) if grp in LYCD_GROUPS else \
        pd.Series(np.nan, index=d.index)
    is_lycd = d.key.astype(str).isin(VAC) & (lycd > 0)
    # assessor-land rule for vacant parcels without LYCD; farm assessor land is the
    # Clean & Green ag-use value (preferential), not a market anchor -> farm excluded
    is_vac = d.key.astype(str).isin(VAC) & (land > 0) & (grp != "farm") & ~is_lycd
    below = pred.isna() | (pred < floor)
    # vacant -> LYCD land, else assessor land; improved -> floor at assessor land
    guarded = np.where(is_lycd, lycd,
                       np.where(is_vac, land, np.where(below, floor, pred)))
    guarded = pd.Series(guarded, index=d.index)
    capped = pd.Series(False, index=d.index)
    if grp in CAP_GROUPS:
        c = cap_to_assessor(guarded, d.assr_market_value, CAP_K, CLR)
        capped = (c < guarded) & ~is_vac
        guarded = guarded.where(~capped, c)
    d["prediction_guarded"] = guarded
    d["was_capped"] = capped
    d["was_floored"] = below & ~is_vac & ~is_lycd
    d["was_vacant_landed"] = is_vac
    d["was_lycd_landed"] = is_lycd
    d.to_parquet(f.replace("pred_universe.parquet", "pred_universe_guarded.parquet"), index=False)
    print(f"{grp:12s} floored {int(d.was_floored.sum()):6,} | vacant->land {int(is_vac.sum()):6,} "
          f"| vacant->LYCD {int(is_lycd.sum()):6,} of {len(d):7,} "
          f"(vacant capped ${(pred[is_vac] - land[is_vac]).clip(lower=0).sum():,.0f} of over-value)"
          + (f" | capped at {CAP_K:g}x assessor {int(capped.sum()):,}" if grp in CAP_GROUPS else ""))
