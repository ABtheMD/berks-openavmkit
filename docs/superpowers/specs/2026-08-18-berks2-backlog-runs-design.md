# Berks2 backlog runs v8 → v10 — design

**Date:** 2026-08-18 · **Locality:** `us-pa-berks2` · **Baseline:** v7 (county STEB validation codes for sales validity; live in `out/`, archived copies `out_v3_archive … out_v6_archive`).

## Goal

Work through the open accuracy/equity items identified in the 2026-08-18 stack review, in a way where every change gets an attributable holdout verdict, spending roughly three ~2-hour pipeline runs plus one analysis-only pass.

## Findings that shape the design

1. **Hyperparameters are already frozen between runs.** `openavmkit.pipeline.try_models` defaults to `use_saved_params=True`; since v5 the runs have been archived by copying `out/`, so `out/models/<group>/main/lightgbm_params.json` persists and v7 reused v6's tuned LightGBM parameters (files byte-identical, dated Jul 25). LCOMP is seeded (`random_state=42`), MRA is deterministic. Therefore **data/feature changes are already comparable run-to-run**; the July "tuning variance" only bites when a re-tune happens. Optuna's sampler in `openavmkit/tuning.py` (`_tune_lightgbm`, line ~194) is unseeded and runs `n_jobs=-1`.
2. **Commercial/industrial/apartment models are age-blind.** `bldg_age_years` is 0 for 99.8% of C/I/A parcels because the commercial CAMA file's `YRBLT` was never loaded (only the residential file's year-built is, covering 0.2% of them). The commercial file (card 1 per parcel) has real values for 83.8% of C/I/A parcels: `YRBLT`, `STRUCTURE` (81 codes), `USETYPE1` (59), `WALLHGT1`, `EXTWALL1`, `FLRFROM1/FLRTO1`, `IDUNITS`, `TOTCARDS`, `TOPO1`, `UTIL1`, `LOCATION`, `FRONT`. Parking fields are empty.

## Protocol (applies to every run)

- Runner: `notebooks/pipeline/_run_all_berks2.py` via the `berks2-full` scheduled task; before each launch, archive `out/` by copy and verify file counts; after each run, verify `out/look/*sales*.parquet` mtimes are fresh (the v7a silent-failure lesson) before comparing.
- Frozen hyperparameters for v8 and v9: `try_models(..., use_saved_params=True)` stated explicitly in the runner. v10 re-tunes.
- Comparison: strict holdout — sales held out by both runs — via a generalized `_compare_runs.py <baseline_out> <candidate_out>` (the v6-vs-v7 script parameterized), reporting median ratio, COD, PRD, PRB per group, plus the assessor on the same sales.
- Library change (one, small): in `openavmkit/tuning.py` `_tune_lightgbm`, create the study with `sampler=optuna.samplers.TPESampler(seed=random_state)` and optimize with `n_jobs=1` (LightGBM already parallelizes each trial). Same treatment for the other `_tune_*` studies that accept `random_state`. Reproducible re-tunes; small runtime cost.

## v8 — bundled by model group (frozen params)

Attribution is clean because each model group is trained independently; the two bundles touch disjoint groups.

**C/I/A bundle** — `settings.json` `data.load.cama_commercial`:
- Load (card 1 rows only — the commercial load already dedupes on JOINPIN via `$$ref.dupes_universe`; `_prep_derived.py` will sort so card 1 is first): `YRBLT → bldg_year_built` (float; makes `bldg_age_years` real), `STRUCTURE → com_structure_code` (str), `USETYPE1 → com_use_type` (str), `WALLHGT1 → com_wall_height_ft` (float), `EXTWALL1 → com_exterior_code` (str), `IDUNITS → com_ident_units` (float), `TOTCARDS → com_cards` (float), `TOPO1 → com_topo_grade`, `UTIL1 → com_util_grade`, `LOCATION → com_location_grade`, `FRONT → com_frontage_grade` (str). Commercial-only fields carry a `com_` prefix so they cannot collide with the residential file's same-named codes (`LOCATION`/`FRONT` are decoded to text there). Stories: `bldg_stories` from `FLRTO1` when numeric (`B1` = basement → treat as 1) — best-effort, not required.
- **Merge precedence (verified in `openavmkit/data.py` `_merge_dict_of_dfs`):** the first source in `data.process.merge.universe` that carries a column owns it; later same-named columns are suffixed and dropped unless listed in `data.process.reconcile`. Because `cama_commercial` merges before `cama_residential`, loading `bldg_year_built` from the commercial file requires `data.process.reconcile = {"bldg_year_built": ["cama_residential"]}` so residential parcels keep their year built. Pre-launch guard: residential `bldg_year_built` populated rate in `1-assemble-universe.parquet` must equal v7's (~99%).
- `ind_vars` for `commercial`, `industrial`, `apartment` gain: `bldg_age_years` (now real), `com_structure_code`, `com_use_type`, `com_wall_height_ft`, `com_exterior_code`, `com_cards`, `com_topo_grade`, `com_util_grade`, `com_location_grade`, `com_frontage_grade` (+ `com_ident_units` for apartment). Categoricals go through `collapse_sparse_categories`; numerics get `median` fill (not `median_impr`).
- Pre-launch check: ≥ 80% of C/I/A universe rows have non-null `bldg_year_built` in `out/look/1-assemble-universe.parquet`.

**Residential bundle:**
- `tenant_flag` (owner mailing address does not start with the site address; the logic already in `_income_approach.py`) computed in `_prep_derived.py` onto the master as `TENANT_FLAG` (0/1), loaded as float, added to residential `ind_vars`.
- Idle layers wired, all with `dupes: "allow"`; point/line layers buffered to polygons like the existing ones: distances — `traffic-aadt-berks` (proximity to segments with AADT ≥ 10,000, filtered at prep, buffered), `superfund-sites-pa`, `epa-facilities-berks`, `airports-berks-region` (public-use only); spatial joins — `nwi-wetlands-berks` (wetland type), `ag-conservation-easements` (flag), `lihtc-properties-berks` as a distance. Each new numeric added to residential `ind_vars` and to `fill.median`.
- Pre-launch check: each new layer shows a non-trivial populated rate in `1-assemble-universe.parquet` (the dedupe lesson).

**Success criteria for v8** (strict holdout, v7 baseline): commercial COD materially lower (target ≤ 45 from 61); industrial/apartment not worse; residential COD ≤ 12.4 (no worse than v7) with |PRB| ≤ 0.05.

## v9 — sales-side changes (all groups, frozen params)

- `DEED_ID` in `_prep_derived.py`: `BOOK-PAGE` when present, else `STEB_INST` when present, else the synthetic `ND-<row>`. Report the share in each bucket.
- Sales scrutiny: with validity now on county codes, review `drop_heuristic_outliers` behavior — read `out/sales_scrutiny/*` from v8, and if the heuristic is discarding STEB-valid sales in bulk, relax via settings (documented threshold) rather than code.
- Positivity guard for final values: in `_income_final_roll.py` (already) and — for every model group — a post-processing step `_guard_predictions.py` that floors `pred_universe.prediction` at `max(assr_land_value / CLR, 1)` and reports how many parcels were floored. (Library-level fix in the ensemble is out of scope here; noted as a follow-up for openavmkit.)
- **Follow-on when the Recorder of Deeds RTK arrives** (does not gate v9): rebuild `DEED_ID` with the full instrument crosswalk; where the deed price is nominal but realty transfer tax implies a consideration, substitute the implied consideration (state 1% + local rate) and mark those sales; re-run once and compare.

**Success criteria for v9:** no group regresses vs v8; count of parcels needing the assessor/CLR fallback in the thin-sale roll drops from ~700 toward 0; deed-ID coverage without synthetic IDs rises from ~65% to ≥ 90% for 2021+ sales.

## v10 — seeded re-tune

- Runner passes `use_saved_params=False` for this run only (params re-saved); `n_trials`: residential 25 → 40, others unchanged. Sampler seeded per the library change.
- **Success criteria:** strict holdout vs v9 not worse; the run is reproducible (a second identical launch, if ever needed, matches params).

## Analysis-only

- Time-adjustment cross-check: compare openavmkit's fitted time adjustment (from `out/time_adjustment/`) against FHFA county HPI (`in/ref/fhfa-hpi-county-annual.xlsx`) and Zillow ZHVI for the Berks ZIPs (`in/ref/zillow/`); report the divergence by year. No run.
- Reading / SVI-Q5 uniformity is **deferred**: after v8 shows what `tenant_flag` and the new layers do to Q5 COD, decide whether a Reading-specific location treatment is warranted; that would be its own design.

## Out of scope

Retail rent source (RealtyRates parked), income-approach engine inside openavmkit, GWR/NGBoost re-admission, LVT/LYCD work.

## Deliverables

`settings.json` (v8/v9 edits with `__comment` provenance), `_prep_derived.py` (TENANT_FLAG, DEED_ID rule, commercial CARD1 handling if needed), buffered/filtered geoparquets in `in/geo/`, `_compare_runs.py`, `_guard_predictions.py`, the one `tuning.py` change (with a unit test that two seeded studies on a toy problem return identical params), archived `out_v7_archive/…out_v9_archive/`, a results appendix in `reports/berks2-income-approach-research-2026-07-18.md` or a new `reports/berks2-backlog-runs-2026-08.md`, memory updated.
