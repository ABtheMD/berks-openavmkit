"""LYCD ("Least You Can Do") land values for us-pa-berks2: residential + farm.

land = s_c * T * (lot / L) ** b_c   (see lycd_core.py)

Residential (LOCAL_T): T = median time-adjusted price of the LOCAL_T nearest valid
improved sales, L = county median lot of those sales (user decision 2026-12-15:
the town table made land jump at town borders; report section 2c). Farm keeps the
town table: T, L per town -> school district -> county cell.

Builds the town x class rate table from valid improved sales, calibrates the
county land share s and size exponent b per class on vacant sales, values every
residential/farm parcel, and scores the validation ladder against held-out
vacant sale prices. The gate set is the vacant-sale ensemble's own test sales.

Run from repo root:
  PYTHONIOENCODING=utf-8 python scripts/berks2/_lycd_land.py
Outputs (out/land/): lycd-rate-table.csv, lycd-params.json, lycd-land.parquet,
lycd-validation.json.
Spec: docs/superpowers/specs/2026-12-14-berks2-lycd-land-design.md
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import json
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lycd_core as lc  # noqa: E402

BASE = "notebooks/pipeline/data/us-pa-berks2"
CLASSES = ["residential", "farm"]
CLR = 0.321
MIN_N = 10
GATE_RES_MAX = 55.0      # residential medAPE must be <= this (assessor 65.4)
GATE_MARGIN = 5.0        # and within this many points of the vacant ensemble
# land under IMPROVED parcels anchored to this aggregate share of modeled value
# (user decision 2026-12-14: vacant lots sell ~9% of the town median house, but
# the vacant ensemble puts land under homes at 25%, built-on lots ~20%; the K-Y "25.2%"
# once cited here was an all-class aggregate -- K-Y on homes is 10-12%, see report s1)
IMP_SHARE = {"residential": 0.25}
# A parcel is "built-up" when more than DENSE_MIN residential parcels (itself
# included) lie within DENSE_RADIUS_M metres (DENSE_FLAG classes; reported).
# DENSE_SPLIT classes fit a separate vacant share for built-up lots. The split was
# added 2026-12-15 for the town table (built-up vacant lots 1.36x over); with the
# nearest-sales price the single share is better (OOF 44.6% vs 45.5%) and less
# biased (0.89/0.97 vs 0.83/1.09), so it is off (report section 2c).
DENSE_FLAG = {"residential"}
DENSE_SPLIT: set = set()
# T from the k nearest valid improved sales, L = county median lot (per class)
LOCAL_T = {"residential": 50}
DENSE_RADIUS_M = 250.0
DENSE_MIN = 40

UNI_COLS = ["key", "model_group", "city", "school_district", "land_area_sqft",
            "assr_land_value", "assr_market_value", "is_vacant", "latitude", "longitude"]


def load_universe() -> pd.DataFrame:
    u = pd.read_parquet(f"{BASE}/out/look/1-assemble-universe.parquet", columns=UNI_COLS)
    u["school_district"] = u["school_district"].astype(str)
    u["city"] = u["city"].astype(str)
    # residential parcels within DENSE_RADIUS_M (counted among residential parcels only)
    res = u["model_group"].eq("residential").values
    n = np.full(len(u), np.nan)
    n[res] = lc.count_within(u["latitude"].values[res], u["longitude"].values[res],
                             DENSE_RADIUS_M)
    u["n_nearby"] = n
    u["dense"] = u["model_group"].isin(DENSE_FLAG) & (u["n_nearby"] > DENSE_MIN)
    return u


def load_sales(uni: pd.DataFrame) -> pd.DataFrame:
    """Sales with city/district/class/lot taken from the universe by key."""
    s = pd.read_parquet(
        f"{BASE}/out/look/3-spatial-lag-sales.parquet",
        columns=["key", "key_sale", "sale_date", "sale_price_time_adj", "valid_sale",
                 "vacant_sale", "valid_for_ratio_study"])
    return s.merge(uni[["key", "model_group", "city", "school_district",
                        "land_area_sqft", "dense"]], on="key", how="left")


def _latest(s: pd.DataFrame) -> pd.DataFrame:
    return lc.latest_sale_per_key(s)


def filter_improved(s: pd.DataFrame, cls: str) -> pd.DataFrame:
    m = (s["model_group"].eq(cls) & s["valid_for_ratio_study"].eq(True)
         & ~s["vacant_sale"].eq(True) & s["sale_price_time_adj"].gt(0)
         & s["land_area_sqft"].gt(0))
    return _latest(s[m])


def filter_vacant(s: pd.DataFrame, cls: str) -> pd.DataFrame:
    m = (s["model_group"].eq(cls) & s["vacant_sale"].eq(True)
         & s["valid_sale"].eq(True) & s["sale_price_time_adj"].gt(0))
    return _latest(s[m])


def _with_cells(df: pd.DataFrame, cells: pd.DataFrame) -> pd.DataFrame:
    r = lc.resolve_cells(df, cells, MIN_N)
    out = df.copy()
    out[["T", "L", "n", "level", "area"]] = r[["T", "L", "n", "level", "area"]]
    return out


def _localize(df: pd.DataFrame, imp: pd.DataFrame, geo: pd.DataFrame,
              k: int, L_c: float) -> pd.DataFrame:
    """T = median price of the k nearest valid improved sales (town cell T where the
    parcel has no coordinates); L = county median lot for every row."""
    out = df.copy()
    q = geo.reindex(out["key"].values)
    s = geo.reindex(imp["key"].values)
    T = lc.local_price(q["latitude"].values, q["longitude"].values,
                       s["latitude"].values, s["longitude"].values,
                       imp["sale_price_time_adj"].values, k)
    ok = np.isfinite(T)
    out.loc[ok, "T"] = T[ok]
    out.loc[ok, "level"] = "local"
    out.loc[ok, "area"] = f"nearest {k} sales"
    out["L"] = L_c
    return out


def _row(name, m):
    return {"basis": name, **{k: (round(v, 3) if isinstance(v, float) else v)
                              for k, v in m.items()}}


def _print_ladder(title, rows):
    print(f"  --- {title}")
    for r in rows:
        print(f"    {r['basis']:28s} n={r['n']:4d} med ratio={r['med_ratio']:5.2f} "
              f"medAPE={r['medape']:5.1f}% COD~{r['cod']:5.1f} corr={r['logcorr']:.3f}")


def main():
    os.makedirs(f"{BASE}/out/land", exist_ok=True)
    uni = load_universe()
    sales = load_sales(uni)
    au = uni.set_index("key")
    geo = au[["latitude", "longitude"]]

    tables, params, lands, validation = [], {}, [], {}
    for cls in CLASSES:
        imp = filter_improved(sales, cls)
        vac = filter_vacant(sales, cls)
        cells = lc.build_cells(imp)
        cells = cells[cells["model_group"].eq(cls)]
        tables.append(cells)

        local = cls in LOCAL_T
        L_c = float(imp["land_area_sqft"].median())
        cellify = ((lambda d: _localize(_with_cells(d, cells), imp, geo, LOCAL_T[cls], L_c))
                   if local else (lambda d: _with_cells(d, cells)))
        v = cellify(vac).rename(columns={"sale_price_time_adj": "price",
                                         "land_area_sqft": "lot"})
        v = v[v["lot"].gt(0)].reset_index(drop=True)
        s_c, b_c = lc.fit_size_curve(v["price"], v["T"], v["L"], v["lot"])
        split = cls in DENSE_SPLIT
        v["dense"] = v["dense"].fillna(False).astype(bool)
        if split:
            s_c, s_dense = lc.fit_group_shares(v["price"], v["T"], v["L"], v["lot"],
                                               v["dense"], b_c)
        else:
            s_dense = s_c
        # universe values: vacant parcels at the vacant-sale share s_vac; land
        # under improved parcels at s_imp (residential anchored to IMP_SHARE)
        main_pred = pd.read_parquet(
            f"{BASE}/out/models/{cls}/main/ensemble/pred_universe.parquet",
            columns=["key", "prediction"]).set_index("key")["prediction"]
        p = uni[uni["model_group"].eq(cls)].copy()
        p = cellify(p)
        p["lot"] = p["land_area_sqft"]
        p["mv"] = p["key"].map(main_pred)
        is_vac = p["is_vacant"].astype(bool)
        impd_mask = ~is_vac & p["mv"].gt(0)
        if cls in IMP_SHARE:
            q = p[impd_mask]
            s_imp = lc.anchor_share(q["T"], q["L"], q["lot"], q["mv"], b_c,
                                    IMP_SHARE[cls])
        else:
            s_imp = s_c
        params[cls] = {"s_vac": s_c, "s_vac_dense": s_dense, "s_imp": s_imp, "b": b_c,
                       "T_rule": (f"median price of {LOCAL_T[cls]} nearest valid improved "
                                  f"sales" if local else "town table"),
                       "L_county": L_c if local else None,
                       "dense_rule": (f">{DENSE_MIN} residential parcels within "
                                      f"{DENSE_RADIUS_M:.0f} m" if split else None),
                       "n_vac_dense": int(v["dense"].sum()) if split else 0,
                       "imp_share_target": IMP_SHARE.get(cls),
                       "n_vac": int(len(v)), "n_imp": int(len(imp))}
        print(f"\n===== {cls}: {len(imp)} improved sales -> {len(cells)} cells | "
              f"{len(v)} vacant sales | s_vac={s_c:.4f} s_vac_dense={s_dense:.4f} "
              f"s_imp={s_imp:.4f} b={b_c:.3f}")
        p["dense"] = p["dense"].fillna(False).astype(bool)
        p["share_used"] = np.where(is_vac, np.where(p["dense"], s_dense, s_c), s_imp)
        p["land_value"] = (lc.lycd_land(p["lot"], p["T"], p["L"], 1.0, b_c).values
                           * p["share_used"].values)
        p["lot_valid"] = p["land_value"].notna()  # False -> callers keep assessor land
        p["lot_band"] = pd.qcut(p["lot"].rank(method="first"), 5,
                                labels=["Q1 small", "Q2", "Q3", "Q4", "Q5 large"])
        lands.append(p[["key", "model_group", "city", "school_district", "level",
                        "area", "T", "L", "lot", "lot_valid", "is_vacant", "n_nearby", "dense",
                        "share_used", "land_value", "lot_band"]])
        print(f"  universe: {len(p)} parcels, fallback levels "
              f"{p['level'].value_counts().to_dict()}, "
              f"invalid lot {int(p['land_value'].isna().sum())}")

        # ---- (a) all vacant sales, LYCD out-of-fold
        v["oof"] = lc.fit_oof(v, group_col="dense" if split else None)
        bases_a = [_row("LYCD (out-of-fold)", lc.ladder_metrics(v["oof"], v["price"]))]
        asr = v["key"].map(au["assr_land_value"]) / CLR
        bases_a.append(_row("assessor/CLR" + (" [C&G use value]" if cls == "farm" else ""),
                            lc.ladder_metrics(asr, v["price"])))
        if cls == "residential":
            ky = pd.read_parquet(f"{BASE}/out/land/ky-residential-cal.parquet") \
                .set_index("key")["land_value"]
            bases_a.append(_row("KY-calibrated [in-sample]",
                                lc.ladder_metrics(v["key"].map(ky), v["price"])))
        if cls == "residential" and not local:
            # KY summarized into the same town table: median KY / lot^b per cell
            pk = p.assign(ky=p["key"].map(ky))
            pk = pk[pk["ky"].gt(0) & pk["lot"].gt(0)]
            pk["ky_rate"] = pk["ky"] / pk["lot"] ** b_c
            rate = pk.groupby(["level", "area"])["ky_rate"].median()
            kyt = [rate.get((lv, ar), np.nan) * lot ** b_c
                   for lv, ar, lot in zip(v["level"], v["area"], v["lot"])]
            bases_a.append(_row("KY town-table [in-sample]",
                                lc.ladder_metrics(pd.Series(kyt), v["price"])))
        _print_ladder(f"(a) all {len(v)} valid vacant sales", bases_a)

        by_level = {lv: lc.ladder_metrics(g["oof"], g["price"])
                    for lv, g in v.groupby("level")}
        band_edges = p["lot"].quantile([0.2, 0.4, 0.6, 0.8]).values
        v["lot_band"] = np.digitize(v["lot"], band_edges)
        by_band = {f"Q{int(b) + 1}": lc.ladder_metrics(g["oof"], g["price"])
                   for b, g in v.groupby("lot_band")}
        if cls in DENSE_FLAG:
            by_density = {("built-up" if k else "other"): lc.ladder_metrics(g["oof"], g["price"])
                          for k, g in v.groupby("dense")}
            print("  LYCD by density: " + " | ".join(
                f"{k} n={m['n']} medAPE={m['medape']:.1f}% ratio={m['med_ratio']:.2f}"
                for k, m in by_density.items()))
        else:
            by_density = {}
        print("  LYCD by fallback level: " + " | ".join(
            f"{k} n={m['n']} medAPE={m['medape']:.1f}%" for k, m in by_level.items()))
        print("  LYCD by universe lot quintile: " + " | ".join(
            f"{k} n={m['n']} medAPE={m['medape']:.1f}% ratio={m['med_ratio']:.2f}"
            for k, m in by_band.items()))

        # ---- (b) gate set: the vacant ensemble's held-out test sales
        t = pd.read_parquet(f"{BASE}/out/models/{cls}/vacant/ensemble/pred_test.parquet",
                            columns=["key_sale", "key", "prediction",
                                     "sale_price_time_adj"])
        t = t.merge(uni[["key", "city", "school_district", "model_group",
                         "land_area_sqft", "dense"]], on="key", how="left")
        t = cellify(t).rename(columns={"land_area_sqft": "lot"})
        t["dense"] = t["dense"].fillna(False).astype(bool)
        mode = lc.gate_mode(v["key_sale"], t["key_sale"])
        if mode == "oof":
            # openavmkit CV mode: its test predictions are out of fold for every sale,
            # so compare them with LYCD's own out-of-fold estimates on the same sales
            t["lycd"] = t["key_sale"].astype(str).map(
                v.assign(ks=v["key_sale"].astype(str)).drop_duplicates("ks")
                 .set_index("ks")["oof"])
            ly_label = "LYCD (out-of-fold)"
        else:
            train = v[~v["key"].isin(t["key"])]
            s_t, b_t = lc.fit_size_curve(train["price"], train["T"], train["L"], train["lot"])
            if split:
                s_t0, s_t1 = lc.fit_group_shares(train["price"], train["T"], train["L"],
                                                 train["lot"], train["dense"], b_t)
                sh_t = np.where(t["dense"].values, s_t1, s_t0)
            else:
                sh_t = s_t
            t["lycd"] = lc.lycd_land(t["lot"], t["T"], t["L"], 1.0, b_t).values * sh_t
            ly_label = "LYCD (fit excl. test)"
        both = t[t["prediction"].gt(0) & t["lycd"].gt(0)]
        bases_b = [
            _row(ly_label, lc.ladder_metrics(both["lycd"],
                                                            both["sale_price_time_adj"])),
            _row("vacant-sale ensemble", lc.ladder_metrics(both["prediction"],
                                                           both["sale_price_time_adj"])),
            _row("assessor/CLR", lc.ladder_metrics(
                both["key"].map(au["assr_land_value"]) / CLR, both["sale_price_time_adj"])),
        ]
        _print_ladder(f"(b) GATE SET [{mode}]: vacant-ensemble test sales, both > 0 "
                      f"(of {len(t)})", bases_b)

        ly, ens = bases_b[0]["medape"], bases_b[1]["medape"]
        reasons = []
        if cls == "residential" and ly > GATE_RES_MAX:
            reasons.append(f"medAPE {ly:.1f} > {GATE_RES_MAX}")
        if ly > ens + GATE_MARGIN:
            reasons.append(f"medAPE {ly:.1f} > ensemble {ens:.1f} + {GATE_MARGIN}")
        validation[cls] = {"params": params[cls], "all_vacant": bases_a,
                           "gate_set": bases_b, "by_level": by_level,
                           "by_lot_quintile": by_band, "by_density": by_density,
                           "gate": "fail" if reasons else "pass",
                           "reasons": reasons}

        # ---- diagnostics
        impd = p[impd_mask]
        over = (impd["land_value"] > impd["mv"]).sum()
        _ok = impd["land_value"].notna()  # same population anchor_share solves on
        share = (impd.loc[_ok, "land_value"].clip(upper=impd.loc[_ok, "mv"]).sum()
                 / impd.loc[_ok, "mv"].sum())
        assr_share = (impd["key"].map(au["assr_land_value"]).sum()
                      / impd["key"].map(au["assr_market_value"]).sum())
        print(f"  improved parcels with LYCD land > modeled total: {over} of {len(impd)}"
              f" | aggregate LYCD land share {share:.3f} vs assessor {assr_share:.3f}")
        validation[cls]["diagnostics"] = {"improved_land_gt_total": int(over),
                                          "n_improved": int(len(impd)),
                                          "lycd_land_share": float(share),
                                          "assessor_land_share": float(assr_share)}
        if cls == "residential":
            z = impd[impd["key"].map(au["assr_land_value"]).fillna(0).le(0)]
            print(f"  assessor land<=0 improved parcels: {len(z)}, LYCD land>0 "
                  f"{int(z['land_value'].gt(0).sum())}, median ${z['land_value'].median():,.0f}")
            validation[cls]["diagnostics"]["assr_zero_land"] = {
                "n": int(len(z)), "lycd_positive": int(z["land_value"].gt(0).sum()),
                "median_lycd": float(z["land_value"].median())}

    pd.concat(tables).assign(
        s_vac=lambda d: d["model_group"].map({k: v["s_vac"] for k, v in params.items()}),
        s_vac_dense=lambda d: d["model_group"].map(
            {k: v["s_vac_dense"] for k, v in params.items()}),
        s_imp=lambda d: d["model_group"].map({k: v["s_imp"] for k, v in params.items()}),
        b=lambda d: d["model_group"].map({k: v["b"] for k, v in params.items()}),
        # a town / district row sets its own parcels' rate only at >= MIN_N sales;
        # the county row is the unconditional last resort
        used_for_its_parcels=lambda d: d["level"].eq("county") | d["n"].ge(MIN_N),
    ).to_csv(f"{BASE}/out/land/lycd-rate-table.csv", index=False)
    json.dump(params, open(f"{BASE}/out/land/lycd-params.json", "w"), indent=2)
    out = pd.concat(lands, ignore_index=True)
    out["lot_band"] = out["lot_band"].astype(str)
    out["is_vacant"] = out["is_vacant"].astype(bool)
    out.to_parquet(f"{BASE}/out/land/lycd-land.parquet", index=False)
    json.dump(validation, open(f"{BASE}/out/land/lycd-validation.json", "w"),
              indent=2, default=float)
    print("\nwrote out/land/lycd-{rate-table.csv,params.json,land.parquet,validation.json}")
    print("GATE " + " | ".join(
        f"{c}: {validation[c]['gate']} {'; '.join(validation[c]['reasons'])}".strip()
        for c in CLASSES))


if __name__ == "__main__":
    main()
