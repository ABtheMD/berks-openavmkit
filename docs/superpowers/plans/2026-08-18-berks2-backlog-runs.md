# Berks2 Backlog Runs v8 → v10 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deliver three attributable pipeline runs on `us-pa-berks2` — v8 (real commercial/industrial/apartment characteristics + tenant flag + idle layers, frozen hyperparameters), v9 (sales-side: STEB-instrument deed IDs, scrutiny review, positivity guard), v10 (seeded re-tune) — each verified on the strict holdout against its predecessor, plus a no-run time-adjustment cross-check.

**Architecture:** All changes are data-prep scripts and `settings.json` edits under `notebooks/pipeline/data/us-pa-berks2/`, run through the existing headless runner (`notebooks/pipeline/_run_all_berks2.py`, scheduled task `berks2-full`); one small library change seeds Optuna in `openavmkit/tuning.py`. Comparison is a parameterized strict-holdout script. Runs are archived by copy with verified counts before each launch and checked for fresh sales parquets after.

**Tech Stack:** Python 3.14, pandas/geopandas/pyarrow, openavmkit (this repo), Optuna, LightGBM, Windows Task Scheduler (`schtasks`), pytest for the one library test.

## Global Constraints

- Free data sources only (RealtyRates purchase parked).
- Frozen hyperparameters for v8 and v9 (`use_saved_params=True`); v10 re-tunes with residential `n_trials` 25 → 40, others unchanged.
- Every geometry layer added to settings carries `"dupes": "allow"`; point/line distance layers are buffered to polygons; distance sources need a `name` column.
- Numerics from geo/commercial sources use `fill.median` (not `median_impr`); categoricals with long tails go through `collapse_sparse_categories`.
- Commercial-file fields carry a `com_` prefix; `bldg_year_built` from the commercial file requires `data.process.reconcile = {"bldg_year_built": ["cama_residential"]}`.
- Archive `out/` by copy + verify counts before each launch; verify `out/look/*sales*.parquet` mtimes are fresh after each run before comparing.
- Success criteria: v8 commercial holdout COD ≤ 45 (from 61), industrial/apartment not worse, residential ≤ 12.4 with |PRB| ≤ 0.05; v9 no regression, ~700 fallback parcels → toward 0, non-synthetic deed IDs ≥ 90% (2021+); v10 not worse than v9 and reproducible.
- Repo root for all `python` commands: `c:\Users\Andre\openavmkit`. Locality dir: `notebooks/pipeline/data/us-pa-berks2` (abbreviated `$L` below).

---

### Task 1: Generalize the holdout comparison script

**Files:**
- Create: `$L/_compare_runs.py`
- Reference: `$L/_compare_v6_v7_steb.py` (the v6-vs-v7 version; keep it)

**Interfaces:**
- Produces: CLI `python $L/_compare_runs.py <baseline_out_dir> <candidate_out_dir> [--label-a A --label-b B]` printing per-group strict-holdout metrics (median, COD, PRD, PRB) for baseline ensemble, candidate ensemble and assessor, plus a summary table; exit code 0.

- [ ] **Step 1: Write the script**

```python
"""Strict-holdout comparison of two Berks2 runs.

Usage (repo root):
  python notebooks/pipeline/data/us-pa-berks2/_compare_runs.py OUT_A OUT_B [--label-a v7 --label-b v8]

For each model group: sales present in BOTH runs' pred_test (held out by both) are
scored with the candidate's time-adjusted price. IQR-trimmed ratios; median, COD, PRD, PRB.
"""
import argparse
import numpy as np
import pandas as pd

GROUPS = ["residential", "commercial", "industrial", "apartment"]


def trim_iqr(r):
    q1, q3 = r.quantile(0.25), r.quantile(0.75)
    return r[(r >= q1 - 1.5 * (q3 - q1)) & (r <= q3 + 1.5 * (q3 - q1))]


def iaao(v, p):
    v, p = pd.Series(v).astype(float), pd.Series(p).astype(float)
    ok = v.notna() & p.notna() & (p > 0) & (v > 0)
    v, p = v[ok], p[ok]
    r = v / p
    keep = trim_iqr(r).index
    v, p, r = v.loc[keep], p.loc[keep], r.loc[keep]
    med = r.median()
    if len(r) < 5:
        return dict(n=len(r), med=np.nan, cod=np.nan, prd=np.nan, prb=np.nan)
    cod = 100 * (r - med).abs().mean() / med
    prd = r.mean() / (v.sum() / p.sum())
    try:
        prb = float(np.polyfit(np.log(0.5 * (p + v / med)) / np.log(2), (r / med) - 1, 1)[0])
    except Exception:
        prb = np.nan
    return dict(n=len(r), med=med, cod=cod, prd=prd, prb=prb)


def fmt(label, t):
    if np.isnan(t["cod"]):
        return f"    {label:28s} n={t['n']:5d}   (too few)"
    return (f"    {label:28s} n={t['n']:5d} med={t['med']:.3f} COD={t['cod']:5.1f} "
            f"PRD={t['prd']:.3f} PRB={t['prb']:+.3f}")


def load_test(root, grp):
    return pd.read_parquet(f"{root}/models/{grp}/main/ensemble/pred_test.parquet",
                           columns=["key", "key_sale", "prediction", "assr_market_value",
                                    "sale_price_time_adj"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out_a"); ap.add_argument("out_b")
    ap.add_argument("--label-a", default="baseline"); ap.add_argument("--label-b", default="candidate")
    a = ap.parse_args()
    rows = []
    for grp in GROUPS:
        try:
            ta, tb = load_test(a.out_a, grp), load_test(a.out_b, grp)
        except Exception as e:
            print(f"{grp}: skipped ({e})"); continue
        ta = ta[ta.sale_price_time_adj > 0]; tb = tb[tb.sale_price_time_adj > 0]
        both = tb.merge(ta[["key_sale", "prediction"]].rename(columns={"prediction": "pred_a"}), on="key_sale")
        ma = iaao(both.pred_a, both.sale_price_time_adj)
        mb = iaao(both.prediction, both.sale_price_time_adj)
        ms = iaao(both.assr_market_value, both.sale_price_time_adj)
        print("=" * 80); print(f"{grp.upper()}  strict both-holdout n={len(both)}")
        print(fmt(a.label_a, ma)); print(fmt(a.label_b, mb)); print(fmt("assessor", ms))
        rows.append(dict(group=grp, n=len(both), **{f"{a.label_a}_cod": ma["cod"], f"{a.label_b}_cod": mb["cod"],
                    "assr_cod": ms["cod"], f"{a.label_a}_prb": ma["prb"], f"{a.label_b}_prb": mb["prb"]}))
    print("\nSUMMARY (COD lower is better)")
    print(pd.DataFrame(rows).round(3).to_string(index=False))


if __name__ == "__main__":
    main()
```

- [ ] **Step 2: Verify it reproduces the known v6→v7 numbers**

Run: `python notebooks/pipeline/data/us-pa-berks2/_compare_runs.py notebooks/pipeline/data/us-pa-berks2/out_v6_archive notebooks/pipeline/data/us-pa-berks2/out --label-a v6 --label-b v7`
Expected: residential n=1675, v6 COD ≈ 12.5, v7 ≈ 12.4, assessor ≈ 19.0; commercial v6 ≈ 83.9, v7 ≈ 61.2 (matches the earlier v6-vs-v7 STRICT read).

- [ ] **Step 3: Commit** — `git add notebooks/pipeline/data/us-pa-berks2/_compare_runs.py && git commit -m "feat(berks2): parameterized strict-holdout run comparison"` (note: `notebooks/pipeline/data/` may be gitignored — if `git add` reports ignored, skip the commit; the script lives with the locality data.)

---

### Task 2: Seed Optuna in `_tune_lightgbm` (and siblings) with a reproducibility test

**Files:**
- Modify: `openavmkit/tuning.py:194-199` (`_tune_lightgbm` study creation), and the other `optuna.create_study(...)` sites at ~102, ~278, ~371 that belong to functions accepting `random_state`
- Test: `tests/test_tuning_seed.py`

**Interfaces:**
- Consumes: `openavmkit.tuning._tune_lightgbm(X, y, sizes, he_ids, n_trials, n_splits, random_state, cat_vars, verbose)`
- Produces: identical `best_params` for two calls with the same `random_state`.

- [ ] **Step 1: Write the failing test**

```python
# tests/test_tuning_seed.py
import numpy as np
import pandas as pd
from openavmkit.tuning import _tune_lightgbm


def _toy():
    rng = np.random.default_rng(0)
    n = 400
    X = pd.DataFrame({"a": rng.normal(size=n), "b": rng.normal(size=n), "c": rng.integers(0, 5, n)})
    y = 100 + 30 * X["a"] - 20 * X["b"] + 5 * X["c"] + rng.normal(scale=3, size=n)
    sizes = np.ones(n)
    he_ids = np.repeat(np.arange(n // 20), 20)
    return X, y.values, sizes, he_ids


def test_seeded_lightgbm_tuning_is_reproducible():
    X, y, sizes, he_ids = _toy()
    p1 = _tune_lightgbm(X, y, sizes, he_ids, n_trials=4, n_splits=3, random_state=7)
    p2 = _tune_lightgbm(X, y, sizes, he_ids, n_trials=4, n_splits=3, random_state=7)
    assert p1 == p2
```

- [ ] **Step 2: Run it to verify it fails** — `python -m pytest tests/test_tuning_seed.py -q` → expected FAIL (params differ between runs) or flaky; if it passes by chance, run twice.

- [ ] **Step 3: Implement** — in `_tune_lightgbm` replace the study creation/optimize with:

```python
    study = optuna.create_study(
        direction="minimize",
        pruner=optuna.pruners.MedianPruner(),
        sampler=optuna.samplers.TPESampler(seed=random_state),
    )
    # n_jobs=1: LightGBM already parallelizes each trial; serial trials keep the seeded
    # sampler reproducible (Optuna is not reproducible with n_jobs>1).
    study.optimize(objective, n_trials=n_trials, n_jobs=1, callbacks=[_plateau_callback])
```

Apply the same `sampler=optuna.samplers.TPESampler(seed=random_state)` (and `n_jobs=1` where it was `-1`) to the other `create_study` calls in functions that take `random_state`; leave functions without a `random_state` parameter untouched.

- [ ] **Step 4: Run test to verify it passes** — `python -m pytest tests/test_tuning_seed.py -q` → PASS. Also run the existing suite quickly: `python -m pytest tests -q -x --timeout=600` (or the subset touching tuning) → no new failures.

- [ ] **Step 5: Commit** — `git add openavmkit/tuning.py tests/test_tuning_seed.py && git commit -m "fix(tuning): seed Optuna samplers with random_state and run trials serially for reproducible re-tunes"`

---

### Task 3: Commercial characteristics + tenant flag onto the master (prep)

**Files:**
- Modify: `$L/_prep_derived.py` (append a section after the STEB join)
- Reference: `$L/in/berks-assessment-cama-commercial-file.csv` columns `PARID, CARD, YRBLT, STRUCTURE, USETYPE1, WALLHGT1, EXTWALL1, FLRTO1, IDUNITS, TOTCARDS, TOPO1, UTIL1, LOCATION, FRONT`

**Interfaces:**
- Produces on the master CSV: `COM_YRBLT` (float), `COM_STRUCTURE`, `COM_USETYPE`, `COM_EXTWALL`, `COM_TOPO`, `COM_UTIL`, `COM_LOCATION`, `COM_FRONT` (str codes), `COM_WALLHGT`, `COM_IDUNITS`, `COM_TOTCARDS`, `COM_STORIES` (float), `TENANT_FLAG` (0/1).

- [ ] **Step 1: Append to `_prep_derived.py`**

```python
# ---------------------------------------------------------------------------
# Commercial building characteristics (added 2026-08-18): first card of the lowest
# PARID per JOINPIN from the commercial file, written onto the master as COM_*.
# Rationale: bldg_age_years was 0 for 99.8% of C/I/A parcels because YRBLT was
# never loaded from the commercial file. Always refreshed.
# ---------------------------------------------------------------------------
ccols = ["PARID", "CARD", "JOINPIN", "YRBLT", "STRUCTURE", "USETYPE1", "WALLHGT1", "EXTWALL1",
         "FLRTO1", "IDUNITS", "TOTCARDS", "TOPO1", "UTIL1", "LOCATION", "FRONT"]
com = pd.read_csv(FILES["commercial"], dtype=str, keep_default_na=False, usecols=ccols)
com["_card"] = pd.to_numeric(com["CARD"], errors="coerce").fillna(99)
com = com.sort_values(["JOINPIN", "PARID", "_card"]).drop_duplicates("JOINPIN")
com = com.set_index("JOINPIN")


def _num(s):
    return pd.to_numeric(s.str.strip(), errors="coerce")


def _stories(s):
    s = s.str.strip().str.upper()
    return pd.to_numeric(s.str.replace(r"^B\d+$", "1", regex=True), errors="coerce")


com_out = pd.DataFrame({
    "COM_YRBLT": _num(com["YRBLT"]).where(lambda v: v.between(1650, 2027)),
    "COM_STRUCTURE": com["STRUCTURE"].str.strip(),
    "COM_USETYPE": com["USETYPE1"].str.strip(),
    "COM_EXTWALL": com["EXTWALL1"].str.strip(),
    "COM_TOPO": com["TOPO1"].str.strip(),
    "COM_UTIL": com["UTIL1"].str.strip(),
    "COM_LOCATION": com["LOCATION"].str.strip(),
    "COM_FRONT": com["FRONT"].str.strip(),
    "COM_WALLHGT": _num(com["WALLHGT1"]),
    "COM_IDUNITS": _num(com["IDUNITS"]),
    "COM_TOTCARDS": _num(com["TOTCARDS"]),
    "COM_STORIES": _stories(com["FLRTO1"]),
})

df = pd.read_csv(FILES["master"], dtype=str, keep_default_na=False)
for c in com_out.columns:
    vals = df["JOINPIN"].map(com_out[c])
    df[c] = vals.fillna("").astype(str).str.replace(r"\.0$", "", regex=True) if c.startswith("COM_") and c in (
        "COM_STRUCTURE", "COM_USETYPE", "COM_EXTWALL", "COM_TOPO", "COM_UTIL", "COM_LOCATION", "COM_FRONT") \
        else vals.map(lambda v: "" if pd.isna(v) else str(v))

# Tenant flag: owner mailing address does not start with the site address (same rule as
# _income_approach.py). Uses the master's MAILING vs the parcel layer's FULLSITEADDRESS.
site = g.set_index("JOINPIN")["FULLSITEADDRESS"] if "FULLSITEADDRESS" in g.columns else None
mail = df["MAILING"].fillna("").str.upper().str.replace(r"\s+", " ", regex=True).str.strip()
site_s = df["JOINPIN"].map(site).fillna("").str.upper().str.replace(r"\s+", " ", regex=True).str.strip()
df["TENANT_FLAG"] = [("1" if (s2 != "" and m2 != "" and not m2.startswith(s2[:18])) else "0")
                     for s2, m2 in zip(site_s, mail)]
df.to_csv(FILES["master"], index=False)
ci = df["CLASS"].str.strip().isin(["C", "I", "A"])
print(f"master: COM_YRBLT populated for {(df.loc[ci, 'COM_YRBLT'] != '').mean():.1%} of C/I/A rows; "
      f"TENANT_FLAG=1 for {(df['TENANT_FLAG'] == '1').mean():.1%} of rows")
print(f"WROTE {FILES['master']} with COM_* and TENANT_FLAG")
```

(`g` is the parcels GeoDataFrame already loaded earlier in the script; if `FULLSITEADDRESS` is absent, load `in/geo/parcels.geoparquet` columns `JOINPIN, FULLSITEADDRESS` explicitly.)

- [ ] **Step 2: Run** — `python notebooks/pipeline/data/us-pa-berks2/_prep_derived.py`
Expected: `COM_YRBLT populated for ~83% of C/I/A rows`; `TENANT_FLAG=1 for ~33–35%`.

- [ ] **Step 3: Verify idempotence** — run it again; same numbers, no growth in columns (`python -c "import pandas as pd; print(len(pd.read_csv('notebooks/pipeline/data/us-pa-berks2/in/berks-assessment-cama-master.csv', nrows=1).columns))"` unchanged between runs).

---

### Task 4: Buffered / filtered geoparquets for the idle layers

**Files:**
- Create: `$L/_prep_geo_layers.py`
- Produces: `in/geo/traffic-aadt-10k-poly.geoparquet`, `in/geo/epa-facilities-berks-poly.geoparquet`, `in/geo/airports-public-poly.geoparquet`, `in/geo/lihtc-properties-berks-poly.geoparquet`, `in/geo/superfund-sites-pa.geoparquet` (already polygon; ensure `name`), `in/geo/nwi-wetlands-berks-named.geoparquet` (adds `name`, `wetland_type`), `in/geo/ag-conservation-easements-named.geoparquet` (adds `name`, `ace_flag`).

- [ ] **Step 1: Write the script**

```python
"""Prepare the idle enrichment layers for openavmkit (2026-08-18).

Point/line distance sources are buffered to polygons (the loader drops non-polygons),
filtered where a threshold makes the feature meaningful, and given a `name` column.
Idempotent; run from repo root:
  python notebooks/pipeline/data/us-pa-berks2/_prep_geo_layers.py
"""
import geopandas as gpd

G = "notebooks/pipeline/data/us-pa-berks2/in/geo"
FT = 0.3048


def buffer_ft(gdf, ft):
    proj = gdf.to_crs(2272)                    # PA South (ft) is native; buffer in feet
    proj["geometry"] = proj.geometry.buffer(ft)
    return proj.to_crs(4326)


# 1. traffic: only busy segments (AADT >= 10,000), 50 ft buffer
t = gpd.read_parquet(f"{G}/traffic-aadt-berks.geoparquet")
t = t[t["CUR_AADT"].fillna(0) >= 10000].copy()
t["name"] = t["ST_RT_NO"].astype(str) + "-" + t["SEG_BGN"].astype(str)
buffer_ft(t[["name", "CUR_AADT", "geometry"]], 50).to_parquet(f"{G}/traffic-aadt-10k-poly.geoparquet")
print("traffic >=10k AADT segments:", len(t))

# 2. EPA FRS facilities: points -> 50 ft
e = gpd.read_parquet(f"{G}/epa-facilities-berks.geoparquet")
e["name"] = e["PRIMARY_NAME"].astype(str)
buffer_ft(e[["name", "geometry"]], 50).to_parquet(f"{G}/epa-facilities-berks-poly.geoparquet")

# 3. airports: public-use aerodromes only, 100 ft
a = gpd.read_parquet(f"{G}/airports-berks-region.geoparquet")
a = a[(a["TYPE_CODE"] == "AD") & (a["PRIVATEUSE"].astype(str) != "1")].copy()
a["name"] = a["NAME"].astype(str)
buffer_ft(a[["name", "geometry"]], 100).to_parquet(f"{G}/airports-public-poly.geoparquet")
print("public airports:", len(a))

# 4. LIHTC: points -> 50 ft
l = gpd.read_parquet(f"{G}/lihtc-properties-berks.geoparquet")
l["name"] = l["project"].astype(str)
buffer_ft(l[["name", "geometry"]], 50).to_parquet(f"{G}/lihtc-properties-berks-poly.geoparquet")

# 5. superfund: polygons already; ensure name
s = gpd.read_parquet(f"{G}/superfund-sites-pa.geoparquet")
if "name" not in s.columns:
    s["name"] = s["SITE_NAME"].astype(str)
    s.to_parquet(f"{G}/superfund-sites-pa.geoparquet")

# 6. wetlands: spatial-join layer; add name + wetland_type
w = gpd.read_parquet(f"{G}/nwi-wetlands-berks.geoparquet")
w["name"] = w["NWI_ID"].astype(str)
w["wetland_type"] = w["WETLAND_TYPE"].astype(str)
w[["name", "wetland_type", "geometry"]].to_parquet(f"{G}/nwi-wetlands-berks-named.geoparquet")

# 7. ag conservation easements: spatial-join flag
c = gpd.read_parquet(f"{G}/ag-conservation-easements.geoparquet")
c["name"] = c["OBJECTID"].astype(str)
c["ace_flag"] = "Y"
c[["name", "ace_flag", "geometry"]].to_parquet(f"{G}/ag-conservation-easements-named.geoparquet")
print("done")
```

- [ ] **Step 2: Run** — `python notebooks/pipeline/data/us-pa-berks2/_prep_geo_layers.py` → prints counts; check `traffic >=10k` is in the hundreds–low thousands and `public airports` ≥ 1 (Reading Regional).

- [ ] **Step 3: Sanity-read one output** — `python -c "import geopandas as g; d=g.read_parquet('notebooks/pipeline/data/us-pa-berks2/in/geo/traffic-aadt-10k-poly.geoparquet'); print(len(d), d.geom_type.unique(), 'name' in d)"` → polygons only, `name` present.

---

### Task 5: v8 settings and runner edits

**Files:**
- Modify: `$L/in/settings.json` (backup first to `in/settings.json.bak_prev8`)
- Modify: `notebooks/pipeline/_run_all_berks2.py:84` (`try_models` call — add explicit `use_saved_params=True`)

**Interfaces:**
- Consumes: master columns from Task 3, geoparquets from Task 4.

- [ ] **Step 1: Apply settings edits with a script** (keeps provenance comments):

```python
import json
p = "notebooks/pipeline/data/us-pa-berks2/in/settings.json"
s = json.load(open(p))
d = s["data"]
# C/I/A characteristics via the master (merges first; reconcile keeps residential year built)
ml = d["load"]["cama_master"]["load"]
ml.update({
    "bldg_year_built": ["COM_YRBLT", "float"],
    "com_structure_code": "COM_STRUCTURE", "com_use_type": "COM_USETYPE",
    "com_exterior_code": "COM_EXTWALL", "com_topo_grade": "COM_TOPO", "com_util_grade": "COM_UTIL",
    "com_location_grade": "COM_LOCATION", "com_frontage_grade": "COM_FRONT",
    "com_wall_height_ft": ["COM_WALLHGT", "float"], "com_ident_units": ["COM_IDUNITS", "float"],
    "com_cards": ["COM_TOTCARDS", "float"], "com_stories": ["COM_STORIES", "float"],
    "tenant_flag": ["TENANT_FLAG", "float"],
})
d["process"]["reconcile"] = {"bldg_year_built": ["cama_residential"]}
# new layers
d["load"].update({
    "traffic": {"filename": "geo/traffic-aadt-10k-poly.geoparquet", "load": {"name": "name"}, "dupes": "allow"},
    "epa_facilities": {"filename": "geo/epa-facilities-berks-poly.geoparquet", "load": {"name": "name"}, "dupes": "allow"},
    "airports": {"filename": "geo/airports-public-poly.geoparquet", "load": {"name": "name"}, "dupes": "allow"},
    "lihtc": {"filename": "geo/lihtc-properties-berks-poly.geoparquet", "load": {"name": "name"}, "dupes": "allow"},
    "superfund": {"filename": "geo/superfund-sites-pa.geoparquet", "load": {"name": "name"}, "dupes": "allow"},
    "wetlands": {"filename": "geo/nwi-wetlands-berks-named.geoparquet", "load": {"wetland_type": "wetland_type"}, "dupes": "allow"},
    "ace": {"filename": "geo/ag-conservation-easements-named.geoparquet", "load": {"ace_flag": "ace_flag"}, "dupes": "allow"},
})
en = d["process"]["enrich"]
en["geometry"] += [{"id": "wetlands", "fields": ["wetland_type"]}, {"id": "ace", "fields": ["ace_flag"]}]
for k, mx in [("traffic", 2), ("epa_facilities", 2), ("airports", 5), ("lihtc", 2), ("superfund", 5)]:
    en["distances"][k] = {"enabled": True, "source": k, "max_distance": mx, "unit": "mile"}
# fills
f = d["process"]["fill"]
f["unknown"] += ["wetland_type", "ace_flag", "com_structure_code", "com_use_type", "com_exterior_code",
                 "com_topo_grade", "com_util_grade", "com_location_grade", "com_frontage_grade"]
f["median"] += ["com_wall_height_ft", "com_ident_units", "com_cards", "com_stories", "tenant_flag",
                "proximity_to_traffic", "proximity_to_epa_facilities", "proximity_to_airports",
                "proximity_to_lihtc", "proximity_to_superfund", "dist_to_traffic", "dist_to_epa_facilities",
                "dist_to_airports", "dist_to_lihtc", "dist_to_superfund"]
# collapse long-tail commercial codes
d["process"]["collapse_sparse_categories"].update({
    "com_structure_code": {"sales_min": 10, "univ_min": 30, "replacement_value": "OTHER", "output_field": "com_structure_group"},
    "com_use_type": {"sales_min": 10, "univ_min": 30, "replacement_value": "OTHER", "output_field": "com_use_group"},
})
# ind_vars
mo = s["modeling"]["models"]["main"]
com_vars = ["bldg_age_years", "com_structure_group", "com_use_group", "com_wall_height_ft", "com_exterior_code",
            "com_cards", "com_stories", "com_topo_grade", "com_util_grade", "com_location_grade", "com_frontage_grade"]
for grp in ["commercial", "industrial", "apartment"]:
    iv = mo[grp]["default"]["ind_vars"]
    for v in com_vars + (["com_ident_units"] if grp == "apartment" else []):
        if v not in iv: iv.append(v)
res = mo["default"]["ind_vars"]
for v in ["tenant_flag", "wetland_type", "ace_flag", "proximity_to_traffic", "proximity_to_epa_facilities",
          "proximity_to_airports", "proximity_to_lihtc", "proximity_to_superfund"]:
    if v not in res: res.append(v)
s.setdefault("__changelog", []).append("2026-08-18 v8: C/I/A characteristics from commercial file (COM_*), tenant_flag, idle layers wired; reconcile bldg_year_built")
json.dump(s, open(p, "w"), indent=2)
print("ok")
```

Note: confirm the distance feature naming (`proximity_to_<key>` / `dist_to_<key>`) matches how existing entries appear in the universe (`proximity_to_rail`, `dist_to_rail` exist), and that `bldg_age_years` for the residential default list is already present (it is).

- [ ] **Step 2: Runner** — change line 84 to `try_models(sup=sup, settings=load_settings(), save_params=True, use_saved_params=True, verbose=V,` and add a comment `# frozen hyperparameters for attributable A/B (v8/v9); v10 sets False to re-tune`.

- [ ] **Step 3: Validate JSON + a dry load** — `python -c "import json; json.load(open('notebooks/pipeline/data/us-pa-berks2/in/settings.json')); print('json ok')"`.

---

### Task 6: Launch v8, early-abort check, verify, compare, record

**Files:**
- Archive: `$L/out` → `$L/out_v7_archive` (copy + count check)
- Logs: `notebooks/pipeline/_run_all_berks2.log`, `.err.log`

- [ ] **Step 1: Archive v7** — `cd $L && cp -r out out_v7_archive && [ "$(find out -type f | wc -l)" = "$(find out_v7_archive -type f | wc -l)" ] && echo ARCHIVE_OK`.
- [ ] **Step 2: Launch** — PowerShell: `schtasks /run /tn berks2-full`; confirm `Status: Running` and log shows `STAGE 1: ASSEMBLE`.
- [ ] **Step 3: Early-abort check at ~6 min (after `1-assemble-universe.parquet` is rewritten)** —

```python
import pandas as pd
u = pd.read_parquet("notebooks/pipeline/data/us-pa-berks2/out/look/1-assemble-universe.parquet",
    columns=["model_group","bldg_year_built","com_structure_code","com_use_type","tenant_flag","wetland_type","ace_flag",
             "proximity_to_traffic","proximity_to_superfund","proximity_to_airports","proximity_to_epa_facilities","proximity_to_lihtc"])
cia = u.model_group.isin(["commercial","industrial","apartment"]); res = u.model_group=="residential"
print("C/I/A year built populated:", u.loc[cia,"bldg_year_built"].notna().mean().round(3), "(need >= 0.80)")
print("residential year built populated:", u.loc[res,"bldg_year_built"].notna().mean().round(3), "(must match v7 ~0.99)")
for c in ["com_structure_code","com_use_type","tenant_flag","wetland_type","ace_flag","proximity_to_traffic","proximity_to_superfund","proximity_to_airports","proximity_to_epa_facilities","proximity_to_lihtc"]:
    print(f"  {c}: populated {u[c].notna().mean():.3f}")
```
If C/I/A year-built < 0.80 or residential year-built dropped: `schtasks /end /tn berks2-full`, fix, relaunch.
- [ ] **Step 4: Monitor to completion** (Monitor tool on the log for `STAGE 3 DONE`/`Traceback`); on completion verify `ls -la out/look/*sales*` mtimes are today's.
- [ ] **Step 5: Compare** — `python $L/_compare_runs.py $L/out_v7_archive $L/out --label-a v7 --label-b v8`. Judge against the v8 success criteria.
- [ ] **Step 6: Record** — append a "v8" section to `reports/berks2-income-approach-research-2026-07-18.md` (or start `reports/berks2-backlog-runs-2026-08.md`) with the table; update memory (`berks2-data-sources.md`).

---

### Task 7: v9 — deed IDs from STEB instrument numbers, scrutiny review, positivity guard

**Files:**
- Modify: `$L/_prep_derived.py` (DEED_ID rule — the block that builds `DEED_ID` inside the `if name == "master":` branch runs only on first prep; add an always-run refresh after the STEB join)
- Create: `$L/_guard_predictions.py`
- Modify: `$L/in/settings.json` only if scrutiny thresholds need relaxing (document the change in `__changelog`)

- [ ] **Step 1: DEED_ID refresh (append to `_prep_derived.py`, after STEB_INST exists)**

```python
# DEED_ID (v9): BOOK-PAGE when present, else STEB instrument number, else synthetic ND-<row>
df = pd.read_csv(FILES["master"], dtype=str, keep_default_na=False)
book, page, inst = df["BOOK"].str.strip(), df["PAGE"].str.strip(), df["STEB_INST"].str.strip()
has_bp = (book != "") & (page != "")
has_inst = inst != ""
df["DEED_ID"] = np.where(has_bp, book + "-" + page,
                np.where(has_inst, "INST-" + inst, "ND-" + pd.Series(df.index, index=df.index).astype(str)))
df.to_csv(FILES["master"], index=False)
recent = pd.to_datetime(df["SALEDT"], errors="coerce") >= "2021-01-01"
print(f"DEED_ID (2021+ sales): book-page {has_bp[recent].mean():.1%}, instrument {(~has_bp & has_inst)[recent].mean():.1%}, "
      f"synthetic {(~has_bp & ~has_inst)[recent].mean():.1%}")
```
Expected: synthetic share ≤ 10% for 2021+ (target ≥ 90% real IDs).

- [ ] **Step 2: Scrutiny review** — read `$L/out/sales_scrutiny/*/sales_scrutiny_improved.md` from v8; note how many STEB-valid sales the heuristic drops per group. If > 15% of a group's valid sales, look up the threshold keys in `openavmkit/sales_scrutiny.py` (grep `def run_sales_scrutiny` and its settings reads) and relax in `settings.json` under `analysis.sales_scrutiny`, recording the before/after counts in `__changelog`. Otherwise leave as is.

- [ ] **Step 3: `_guard_predictions.py`**

```python
"""Positivity guard for model outputs (v9). Floors every group's ensemble pred_universe
prediction at max(assr_land_value / CLR, 1) and writes pred_universe_guarded.parquet next to
it, reporting how many parcels were floored. Run from repo root after a pipeline run."""
import numpy as np, pandas as pd, glob
CLR = 0.321
for f in glob.glob("notebooks/pipeline/data/us-pa-berks2/out/models/*/main/ensemble/pred_universe.parquet"):
    d = pd.read_parquet(f, columns=["key", "prediction", "assr_land_value", "assr_market_value"])
    floor = np.maximum(d.assr_land_value.fillna(0) / CLR, 1.0)
    bad = d.prediction.isna() | (d.prediction < floor)
    d["prediction_guarded"] = np.where(bad, floor, d.prediction)
    d.to_parquet(f.replace("pred_universe.parquet", "pred_universe_guarded.parquet"), index=False)
    print(f"{f.split('/')[-4] if '/' in f else f}: floored {int(bad.sum()):,} of {len(d):,}")
```
Then point `_income_final_roll.py` at `pred_universe_guarded.parquet` (one string change) so the roll's `assessor_clr` fallback count drops.

- [ ] **Step 4: Archive v8 → launch v9 → verify → compare** (repeat Task 6 steps 1–5 with `out_v8_archive`, labels v8/v9), then run `_guard_predictions.py` and `_income_approach.py` + `_income_final_roll.py`; record.

---

### Task 8: v10 — seeded re-tune

**Files:**
- Modify: `notebooks/pipeline/_run_all_berks2.py:84` (`use_saved_params=False` for this run), `$L/in/settings.json` (`modeling.models.main.default.n_trials`: 25 → 40)

- [ ] **Step 1: Edits** — set `use_saved_params=False` and `n_trials` 40; `__changelog` note "v10 re-tune (seeded)".
- [ ] **Step 2: Archive v9 → launch → verify → compare** (Task 6 protocol, labels v9/v10). Expect longer stage 3 (serial trials, 40 trials).
- [ ] **Step 3: Re-freeze** — set the runner back to `use_saved_params=True` (params from v10 now on disk) and commit the runner.
- [ ] **Step 4: Record** v10 table; note reproducibility (params file saved; a re-launch would match).

---

### Task 9: Time-adjustment cross-check (analysis only)

**Files:**
- Create: `$L/_time_adjustment_check.py`

- [ ] **Step 1: Write and run**

```python
"""Time-adjustment cross-check (analysis only): openavmkit's residential time index vs
FHFA county HPI (annual, all-transactions) vs Zillow ZHVI (Berks County, monthly).
Run from repo root: python notebooks/pipeline/data/us-pa-berks2/_time_adjustment_check.py
"""
import pandas as pd
B = "notebooks/pipeline/data/us-pa-berks2"

# openavmkit: out/time_adjustment/residential/time_adjustment_schedule.csv
#   columns: period (date), start_indexed, end_indexed, correction_factor
#   correction_factor = multiplier bringing a sale on `period` to the valuation date;
#   the price index on `period` is therefore 1/correction_factor (valuation date = 1.0).
ta = pd.read_csv(f"{B}/out/time_adjustment/residential/time_adjustment_schedule.csv", parse_dates=["period"])
ta["index"] = 1.0 / ta["correction_factor"]
oak = ta.set_index("period")["index"].resample("YE").mean()
oak_chg = (oak.pct_change() * 100).round(2)

# FHFA: header row 5; Berks = FIPS 42011; column 'Annual Change (%)'
fh = pd.read_excel(f"{B}/in/ref/fhfa-hpi-county-annual.xlsx", header=5)
fh = fh[fh["FIPS code"].astype(str).str.zfill(5) == "42011"].set_index("Year")["Annual Change (%)"]

# Zillow county ZHVI: wide monthly columns; take Berks County row, annual mean, pct change
z = pd.read_csv(f"{B}/in/ref/zillow/zhvi-county-berks.csv")
z = z[(z["RegionName"] == "Berks County") & (z["StateName"] == "PA")]
zm = z[[c for c in z.columns if c[:2] == "20"]].T.squeeze()
zm.index = pd.to_datetime(zm.index)
zy = zm.resample("YE").mean()
z_chg = (zy.pct_change() * 100).round(2)

years = [2021, 2022, 2023, 2024, 2025]
tab = pd.DataFrame({
    "openavmkit (resid. time index)": [oak_chg.get(pd.Timestamp(f"{y}-12-31"), float("nan")) for y in years],
    "FHFA county HPI": [fh.get(y, float("nan")) for y in years],
    "Zillow ZHVI (county)": [z_chg.get(pd.Timestamp(f"{y}-12-31"), float("nan")) for y in years],
}, index=years)
print("Annual % change in the price level")
print(tab.round(2).to_string())
tab["oak - FHFA"] = tab.iloc[:, 0] - tab.iloc[:, 1]
print("
Divergence > 3 points flagged:", tab.index[tab["oak - FHFA"].abs() > 3].tolist())
```

Note: 2021's openavmkit change is undefined (first year of the schedule) — expect NaN there; compare 2022–2025.

Deliverable: a small table of annual % change 2021–2025 for the three series and a one-paragraph note in the report on divergence (> 3 points/yr flagged).

---

### Task 10: Documentation and memory

- [ ] **Step 1:** New report `reports/berks2-backlog-runs-2026-08.md` (or appended sections) with the v8/v9/v10 tables, the age-blind finding, and the frozen-param protocol.
- [ ] **Step 2:** Update `SOURCES.md` (new layers marked wired), the stack-review artifact (republish same file path), and memory (`berks2-data-sources.md`, MEMORY.md line).
- [ ] **Step 3:** Commit tracked files (`openavmkit/tuning.py`, tests, docs, reports, runner).
