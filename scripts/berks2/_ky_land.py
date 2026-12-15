"""Kolbe-Yatchew land values for us-pa-berks2 (residential + commercial).

Runs openavmkit's run_kolbe_yatchew_land_analysis (semiparametric differencing
on ALL improved sales -- no vacant sales needed) per model group, in both level
and log modes, then validates each land basis against the sales the estimator
never saw: VACANT sale prices. Compares against the vacant-sale ensemble models
(residential only; commercial's failed validation) and the assessor fraction.

Run from repo root:
  python scripts/berks2/_ky_land.py
Outputs: out/land/ky-<group>-<mode>.parquet + printed validation table.
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import os
import sys

import numpy as np
import pandas as pd

# import openavmkit from THIS repo, not the installed berks-openavmkit copy
sys.path.insert(0, os.getcwd())
from openavmkit.modeling import run_kolbe_yatchew_land_analysis

BASE = "notebooks/pipeline/data/us-pa-berks2"
GROUPS = ["residential", "commercial"]

os.makedirs(f"{BASE}/out/land", exist_ok=True)

uni = pd.read_parquet(
    f"{BASE}/out/look/1-assemble-universe.parquet",
    columns=["key", "model_group", "latitude", "longitude", "land_area_sqft",
             "bldg_area_finished_sqft", "assr_land_value", "assr_market_value",
             "is_vacant"])
sales = pd.read_parquet(
    f"{BASE}/out/look/3-spatial-lag-sales.parquet",
    columns=["key", "key_sale", "sale_price_time_adj", "valid_sale",
             "vacant_sale", "valid_for_ratio_study", "sale_year",
             "bldg_area_finished_sqft"])
sales = sales.merge(
    uni[["key", "model_group", "latitude", "longitude", "land_area_sqft"]],
    on="key", how="left")
sales["bldg_area_finished_sqft"] = sales["bldg_area_finished_sqft"].fillna(
    sales["key"].map(uni.set_index("key")["bldg_area_finished_sqft"]))

for group in GROUPS:
    g = sales[sales["model_group"].eq(group)
              & sales["sale_price_time_adj"].gt(0)
              & sales["latitude"].notna() & sales["land_area_sqft"].gt(0)]
    imp = g[g["valid_for_ratio_study"].eq(True) & ~g["vacant_sale"].eq(True)]
    # most recent valid sale per parcel
    imp = imp.sort_values("sale_year").drop_duplicates("key", keep="last")
    vac = g[g["vacant_sale"].eq(True) & g["valid_sale"].eq(True)]
    vac = vac.sort_values("sale_year").drop_duplicates("key", keep="last")

    split = pd.util.hash_pandas_object(imp["key"], index=False) % 5
    train, test = imp[split.ne(0)].copy(), imp[split.eq(0)].copy()
    g_univ = uni[uni["model_group"].eq(group)
                 & uni["latitude"].notna() & uni["land_area_sqft"].gt(0)].copy()
    print(f"\n===== {group}: {len(train)} train / {len(test)} test improved "
          f"sales, {len(vac)} vacant sales for validation, "
          f"{len(g_univ)} universe parcels")

    bases = {}
    for mode, log in [("level", False), ("log", True)]:
        df_land, metrics = run_kolbe_yatchew_land_analysis(
            df_sales_train=train, df_sales_test=test, df_universe=g_univ,
            settings={}, bldg_fields=["bldg_area_finished_sqft"],
            log=log, plot=False, verbose=False,
            out_path=f"{BASE}/out/land/ky-{group}-{mode}.parquet")
        beta = metrics["params"][0]
        print(f"  KY-{mode:5s}: beta={beta:,.2f}  train R2={metrics['train_r2']:.3f} "
              f"slope={metrics['train_slope']:.2f} | test R2={metrics['test_r2']:.3f} "
              f"slope={metrics['test_slope']:.2f}")
        bases[f"ky_{mode}"] = df_land.set_index("key")["land_value"]

    # competing land bases on the same vacant sales
    if group == "residential":
        v_ens = pd.read_parquet(
            f"{BASE}/out/models/{group}/vacant/ensemble/pred_universe.parquet",
            columns=["key", "prediction"]).set_index("key")["prediction"]
        bases["vacant_model"] = v_ens
    au = uni.set_index("key")
    bases["assessor/CLR"] = au["assr_land_value"] / 0.321

    # KY-calibrated: keep the KY spatial pattern, fix scale + size elasticity
    # by regressing ln(vacant price) on ln(KY land value), out-of-fold (the
    # same calibrate-on-market trick as the income-approach location factors)
    ky = bases["ky_level"]
    v = vac.set_index("key").join(ky.rename("ky"), how="inner")
    v = v[v["ky"].gt(0)]
    if len(v) >= 30:
        fold = pd.util.hash_pandas_object(v.index.to_series(), index=False) % 5
        oof = pd.Series(np.nan, index=v.index)
        for f in range(5):
            tr = v[fold.ne(f).values]
            b_, a_ = np.polyfit(np.log(tr["ky"]), np.log(tr["sale_price_time_adj"]), 1)
            oof[fold.eq(f).values] = np.exp(a_) * v.loc[fold.eq(f).values, "ky"] ** b_
        bases["ky_calibrated"] = oof  # OOF values on vacant sales only (honest eval)
        b_all, a_all = np.polyfit(np.log(v["ky"]), np.log(v["sale_price_time_adj"]), 1)
        cal_univ = np.exp(a_all) * ky[ky.gt(0)] ** b_all
        cal_univ.rename("land_value").reset_index().to_parquet(
            f"{BASE}/out/land/ky-{group}-cal.parquet")
        print(f"  calibration: elasticity b={b_all:.3f}, scale a={np.exp(a_all):.3g} "
              f"(fit on {len(v)} vacant sales)")

    print(f"  --- validation on {len(vac)} vacant sale prices (never trained on):")
    for name, lv in bases.items():
        v = vac.set_index("key").join(lv.rename("land_est"), how="inner")
        v = v[v["land_est"].gt(0)]
        if len(v) < 10:
            print(f"    {name:13s}: <10 usable, skipped")
            continue
        ratio = v["land_est"] / v["sale_price_time_adj"]
        mape = ((v["land_est"] - v["sale_price_time_adj"]).abs()
                / v["sale_price_time_adj"]).median()
        cod = (ratio / ratio.median() - 1).abs().median() * 100
        print(f"    {name:13s}: n={len(v):4d} med ratio={ratio.median():5.2f} "
              f"medAPE={mape*100:5.1f}% COD~{cod:4.1f} "
              f"corr={np.corrcoef(np.log(v.land_est), np.log(v.sale_price_time_adj))[0,1]:.3f}")
