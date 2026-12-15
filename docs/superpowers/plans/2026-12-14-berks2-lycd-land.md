# Berks2 LYCD Land Values Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Berks County LYCD land rate table (town × class + size curve) for residential and farm parcels. Validate it on held-out vacant sales, and after the gates pass, feed it into the vacant-land guard and the LVT shift analysis.

**Architecture:**
- `lycd_core.py` holds pure, unit-tested functions: cells, fallback, size-curve fit, land formula and metrics.
- `_lycd_land.py` is a driver modeled on `_ky_land.py`. It loads the Berks data, builds the table, scores the validation ladder and writes the outputs.
- After a human gate, `_guard_predictions.py` and `_lvt_shift.py` are extended. A separate `_lycd_workbook.py` writes the assessor's Excel workbook.

**Tech Stack:** Python, pandas, numpy, pytest, openpyxl 3.1.5, LVTShift (local clone `C:\Users\Andre\LVTShift`).

**Spec:** `docs/superpowers/specs/2026-12-14-berks2-lycd-land-design.md`

## Global Constraints

- All new and modified scripts live in `notebooks/pipeline/data/us-pa-berks2/`. That folder is **gitignored** (`.gitignore:10`), so script tasks have no commit step. Only `reports/berks2-lycd-land-2026-12.md` and this plan/spec are git-trackable, and committing them is the user's call.
- Never commit Crexi material or `crexi-scraper/`. Never push to `fork` without asking.
- Run every script from the repo root (`C:\Users\Andre\openavmkit`) with `PYTHONIOENCODING=utf-8`.
- Classes in scope: `model_group` ∈ {`residential`, `farm`}. All other groups keep assessor land.
- Formula: `land = s_c × T[cell] × (lot / L[cell]) ^ b_c`.
  - `T` = median `sale_price_time_adj` of valid improved sales.
  - `L` = median `land_area_sqft` of those sold parcels.
  - `s_c` and `b_c` are fitted per class by OLS of `ln(P_vac) − ln(T)` on `ln(lot / L)`.
- Fallback: a town cell (`city`) with fewer than 10 improved sales uses the `school_district` cell. If that also has fewer than 10, use the county cell.
- Improved sales filter: `valid_for_ratio_study == True`, `vacant_sale != True`, `sale_price_time_adj > 0`, `land_area_sqft > 0`, most recent sale per key. This is the same filter as `_ky_land.py`.
- Vacant sales filter: `vacant_sale == True`, `valid_sale == True`, `sale_price_time_adj > 0`, most recent sale per key.
- No outlier trimming of vacant sales. This was the spec's open builder call; it is settled here so that the Excel LINEST fit equals the Python fit exactly. Record it under the report's Limitations.
- Out-of-fold fold id = `pd.util.hash_pandas_object(keys, index=False) % 5`.
- CLR = 0.321. County mills = 9.013 (already in `_lvt_shift.py`).
- **Gates:**
  - Residential LYCD medAPE ≤ 55%. To pass outright, it must also be within 5 points of the residential vacant ensemble.
  - Farm LYCD must be within 5 points of the farm vacant ensemble.
  - Any miss → **stop and report to the user** before Tasks 4–7.

## Review Focus

1. **Cells with no improved sales at any level.** A parcel whose town and school-district cells both have fewer than 10 sales must get the county cell, never NaN. Test: `test_resolve_falls_back_to_county`.
2. **Parcels with lot area ≤ 0 or NaN.** Expected: no LYCD value (NaN) and a flag, so callers keep the assessor fraction. Never a crash, never a zero land value. Test: `test_lycd_land_nonpositive_lot_is_nan`.
3. **Improved parcels where LYCD land exceeds the modeled total.** Expected: land is clipped to the total and improvement is 0, never negative, and the driver counts these parcels. Test: `test_split_land_clips_to_total`.
4. **Very large lots far outside the town's median lot** (farms, edge of town). The power curve must not explode; land grows at `b < 1`. Test: `test_size_curve_recovers_params` asserts the fitted `b` is near the true value. The driver reports error by lot-size band.
5. **Duplicate or repeat sales of one parcel.** Only the most recent valid sale per key counts in T/L and in calibration. Test: `test_build_cells_uses_latest_sale_per_key`.

---

### Task 1: Rate cells and fallback (`lycd_core.py`)

**Files:**
- Create: `notebooks/pipeline/data/us-pa-berks2/lycd_core.py`
- Test: `notebooks/pipeline/data/us-pa-berks2/test_lycd_core.py`

**Interfaces:**
- Produces:
  - `build_cells(imp: pd.DataFrame) -> pd.DataFrame`
    - Input columns: `key, sale_date, city, school_district, model_group, sale_price_time_adj, land_area_sqft`. Input is already filtered to valid improved sales.
    - Dedupes to the latest `sale_date` per key.
    - Returns one row per `(level, area, model_group)`, where `level ∈ {"town", "school_district", "county"}`, `area` is the city / district code / `"county"`, plus columns `T, L, n`.
  - `resolve_cells(parcels: pd.DataFrame, cells: pd.DataFrame, min_n: int = 10) -> pd.DataFrame`
    - Input columns: `city, school_district, model_group`.
    - Returns the same index with columns `T, L, n, level, area`. Each parcel gets the first of town → school_district → county whose `n >= min_n`. The county cell is used unconditionally.

- [ ] **Step 1: Write the failing tests**
  - `test_build_cells_medians`: two towns A (12 sales, prices 100..210 step 10, lots 1000..2100 step 100) and B (3 sales), all in district "01", class residential.
    - `cells` town A row: `T == 155.0`, `L == 1550.0`, `n == 12`.
    - District "01" row: `n == 15`.
    - County row: `n == 15`.
  - `test_build_cells_uses_latest_sale_per_key`: key "k1" sold 2020 at 100 and 2023 at 300. Only 300 counts: town `T == 300.0`, `n == 1`.
  - `test_resolve_falls_back_to_school_district`: with the cells above, a parcel in town B gets `level == "school_district"`, `area == "01"`.
  - `test_resolve_falls_back_to_county`: build with town B (3 sales) in district "02" alone plus town A in "01". A parcel in town B / district "02" gets `level == "county"`.
  - `test_resolve_unknown_town_uses_district`: a parcel whose `city` has no cell resolves like a thin town.

- [ ] **Step 2: Run the tests to verify they fail**
  - Run: `python -m pytest notebooks/pipeline/data/us-pa-berks2/test_lycd_core.py -q`
  - Expected: FAIL (`ModuleNotFoundError: lycd_core`).

- [ ] **Step 3: Implement `build_cells` and `resolve_cells` in `lycd_core.py`**
  - Use `groupby(...).agg(T=median, L=median, n=size)` at each level, then `concat`.
  - Resolve with three left-merges on `(level-specific area, model_group)`, then `np.where` cascade on `n >= min_n`.
  - Cast `school_district` to `str`.

- [ ] **Step 4: Run the tests to verify they pass**
  - Same command. Expected: 5 passed.

### Task 2: Size curve, land formula, metrics (`lycd_core.py`)

**Files:**
- Modify: `notebooks/pipeline/data/us-pa-berks2/lycd_core.py`
- Test: `notebooks/pipeline/data/us-pa-berks2/test_lycd_core.py`

**Interfaces:**
- Consumes: `T`, `L` columns from `resolve_cells` (Task 1).
- Produces:
  - `fit_size_curve(price, T, L, lot) -> tuple[float, float]`
    - Returns `(s, b)` from `np.polyfit(ln(lot/L), ln(price) − ln(T), 1)`: slope = b, s = exp(intercept).
    - Rows with any non-positive input are dropped.
  - `fit_oof(df: pd.DataFrame, n_folds: int = 5) -> pd.Series`
    - Input columns: `key, price, T, L, lot`.
    - Returns out-of-fold land estimates aligned to `df.index`. The fold id is the hash rule in Global Constraints.
  - `lycd_land(lot, T, L, s, b) -> pd.Series`
    - Returns `s × T × (lot/L)^b`.
    - Returns NaN where `lot`, `T` or `L` is not > 0.
  - `split_land(total, land) -> tuple[pd.Series, pd.Series]`
    - Returns `(land_c, impr)` with `land_c = min(land, total)` and `impr = total − land_c`.
    - Where `land` is NaN, both outputs are NaN, so the caller keeps the assessor fraction.
  - `ladder_metrics(est, price) -> dict`
    - Keys: `n, med_ratio, medape, cod, logcorr`.
    - Uses the same formulas as `_ky_land.py`: medAPE = median |est−price|/price × 100; COD = median |ratio/median ratio − 1| × 100; logcorr = Pearson on logs.
    - Rows with est ≤ 0 or NaN are dropped first.

- [ ] **Step 1: Write the failing tests**
  - `test_size_curve_recovers_params`: synthetic data, 500 rows, seed 0.
    - lot ~ lognormal, `L = 10000`, `T = 200000`.
    - `price = 0.3 × T × (lot/L)^0.52 × exp(N(0, 0.2))`.
    - Assert `abs(b − 0.52) < 0.05` and `abs(s − 0.3) < 0.03`.
  - `test_fit_oof_is_out_of_fold`: on the same data, OOF estimates are all finite. Changing the price of one row in fold 0 leaves that row's own OOF estimate unchanged.
  - `test_lycd_land_formula`: `lycd_land(20000, 200000, 10000, 0.3, 0.5) == pytest.approx(0.3 × 200000 × 2**0.5)`.
  - `test_lycd_land_nonpositive_lot_is_nan`: lots `[0, -5, NaN]` → all NaN.
  - `test_split_land_clips_to_total`: total `[100, 100]`, land `[150, 40]` → land_c `[100, 40]`, impr `[0, 60]`.
  - `test_ladder_metrics_perfect`: est == price → `medape == 0`, `cod == 0`, `med_ratio == 1`.

- [ ] **Step 2: Run the tests to verify they fail**
  - Run: `python -m pytest notebooks/pipeline/data/us-pa-berks2/test_lycd_core.py -q`
  - Expected: the 6 new tests FAIL (`AttributeError`/`ImportError`).

- [ ] **Step 3: Implement the five functions in `lycd_core.py`**

- [ ] **Step 4: Run the tests to verify they pass**
  - Expected: 11 passed.

### Task 3: Driver, validation ladder, gate verdict (`_lycd_land.py`)

**Files:**
- Create: `notebooks/pipeline/data/us-pa-berks2/_lycd_land.py`
- Outputs:
  - `out/land/lycd-rate-table.csv`
  - `out/land/lycd-params.json`
  - `out/land/lycd-land.parquet`
  - `out/land/lycd-validation.json`

**Interfaces:**
- Consumes: all of `lycd_core` (Tasks 1–2).
- Produces:
  - `lycd-land.parquet` columns: `key, model_group, city, school_district, level, area, T, L, lot, land_value, lot_band`. Covers every residential and farm parcel; `land_value` is NaN where the lot is invalid.
  - `lycd-params.json`: `{"residential": {"s":…, "b":…, "n_vac":…}, "farm": {…}}`.
  - `lycd-rate-table.csv`: all cells from `build_cells`, plus `s, b` per class.
  - `lycd-validation.json`: per class, a ladder row per basis, plus `"gate": "pass" | "fail"` and its reasons.

- [ ] **Step 1: Write the driver**
  - Load data exactly as `_ky_land.py` does:
    - Universe: `out/look/1-assemble-universe.parquet`, adding `city, school_district`.
    - Sales: `out/look/3-spatial-lag-sales.parquet`, adding `sale_date`.
    - Take `city, school_district, model_group, land_area_sqft` from the universe by key.
  - Per class:
    1. Filter the improved and vacant sales (Global Constraints) and build the cells.
    2. Resolve cells for the vacant sales and for all universe parcels of the class.
    3. Fit `(s, b)` on all vacant sales for the universe values.
    4. Compute OOF estimates for scoring.
    5. Compute `land_value` for every parcel.
    6. Assign `lot_band` = quintiles of `land_area_sqft` within the class.

- [ ] **Step 2: Add the validation ladder.** For each class, score on two sets of sales:
  - (a) **all vacant sales** (LYCD OOF, calibrated K–Y [residential only, `out/land/ky-residential-cal.parquet`; universe values, flagged in-sample as in the August report], assessor `assr_land_value / 0.321`);
  - (b) **the vacant ensemble's held-out test sales**: keys from `out/models/{class}/vacant/ensemble/pred_test.parquet`, using its `prediction`, versus LYCD OOF on the same `key_sale`s. Set (b) decides the gate.
  - **K–Y town-table benchmark (residential):** median calibrated K–Y land ÷ `lot^b` per resolved cell, times the parcel's `lot^b`. Score it on set (a).
  - Print the ladder. Also print LYCD medAPE by `level` and by `lot_band` for each class.

- [ ] **Step 3: Add diagnostics.** Print:
  - the count of residential and farm improved parcels whose LYCD land exceeds the modeled total (main ensemble `pred_universe.parquet`);
  - LYCD land for the 52 improved residential parcels with `assr_land_value <= 0` (count > 0, median);
  - aggregate LYCD land share of modeled value, residential and farm, against assessor 37.7% / K–Y 25.2% (residential).

- [ ] **Step 4: Run it**
  - Run: `PYTHONIOENCODING=utf-8 python notebooks/pipeline/data/us-pa-berks2/_lycd_land.py`
  - Expected:
    - The four outputs are written.
    - Residential `b` falls in [0.35, 0.70]; the spec expects about 0.52. A value outside that range is a bug or a data surprise, so investigate before continuing.
    - The ladder prints for both classes.
    - The last line is `GATE residential: pass|fail … | farm: pass|fail …`.

- [ ] **Step 5: GATE — stop for the user**
  - Report to the user: both classes' ladders (set b), fallback-level and lot-band breakdowns, `s`/`b`, and the diagnostics.
  - If either gate failed, **do not start Task 4**. Wait for the user's decision (keep LYCD, use approach B, or keep the farm vacant model).
  - If both passed, still show the numbers, and continue only on the user's go-ahead.

### Task 4: Assessor workbook (`_lycd_workbook.py`)

**Files:**
- Create: `notebooks/pipeline/data/us-pa-berks2/_lycd_workbook.py`
- Output: `reports/berks2-lycd-rate-table.xlsx`

**Interfaces:**
- Consumes: the Task 3 filters (import the loading and filter helpers from `_lycd_land.py`, refactored into functions `load_sales()` and `filter_improved()` / `filter_vacant()` if not already), plus `lycd-params.json` and `lycd-rate-table.csv`.
- Produces the workbook, with sheets:
  - **Sales:** one row per improved sale used: key, city, school_district, class, price, lot.
  - **VacantSales:** key, city, class, price, lot, plus T, L of its cell, `ln(P/T)` and `ln(lot/L)`.
  - **RateTable:** one row per town × class.
    - `T` = array formula `MEDIAN(IF((Sales!B:B=town)*(Sales!D:D=class), Sales!E:E))` over bounded ranges.
    - `L` is the same over lot.
    - `n` = `COUNTIFS`.
    - `T_used` / `L_used` pick the school-district or county row by `IF(n<10, …)` from district and county blocks on the same sheet.
  - **Calibration:** `b = INDEX(LINEST(VacantSales ln(P/T), VacantSales ln(lot/L)),1)` and `s = EXP(INDEX(LINEST(...),2))` per class.
  - **Example:** one real parcel. Inputs are its town, class and lot. The land formula references RateTable and Calibration, and the sheet shows the Python value next to it.
  - **Method:** a plain-English method note, 6–10 lines.

- [ ] **Step 1: Write the builder.** Use openpyxl `ArrayFormula` for the MEDIAN(IF) cells, and use bounded ranges (`$B$2:$B$N`), not whole columns.
- [ ] **Step 2: Verify the structure in Python**
  - Run: `PYTHONIOENCODING=utf-8 python notebooks/pipeline/data/us-pa-berks2/_lycd_workbook.py`
  - Expected: the script re-opens the file and asserts:
    - the sheet names;
    - the Sales row count equals the Task 3 improved-sales count per class;
    - the Example sheet's Python value equals `lycd-land.parquet` for that key.
- [ ] **Step 3: Verify the formulas in Excel.** Ask the user to open the workbook in Excel.
  - Expected: the Example sheet's formula value matches the Python value to within $1.
  - The Calibration `b`/`s` match `lycd-params.json` to 3 decimals. This works because the Calibration sheet fits on all vacant sales, like the universe fit.
  - Python cannot evaluate Excel formulas here, so this one check needs the user.

### Task 5: Vacant-land guard uses LYCD (`_guard_predictions.py`)

**Files:**
- Modify: `notebooks/pipeline/data/us-pa-berks2/_guard_predictions.py:29-47`

**Interfaces:**
- Consumes: `out/land/lycd-land.parquet` (`key, land_value`).
- Produces:
  - `pred_universe_guarded.parquet` per group, as today.
  - For `grp in {"residential", "farm"}` and `is_vacant` with a finite LYCD `land_value > 0`: `prediction_guarded = land_value` and a new bool column `was_lycd_landed`.
  - Residential and farm vacant parcels without an LYCD value fall back to the current rule (for residential: assessor land / CLR; farm stays unguarded as today).
  - Other groups are unchanged.
  - The improved-parcel floor is unchanged (`assr_land_value / CLR`).

- [ ] **Step 1: Back up the current guarded outputs.** Copy each `out/models/*/main/ensemble/pred_universe_guarded.parquet` to `…guarded.pre-lycd.parquet`.
- [ ] **Step 2: Edit the guard** as in Interfaces. Extend the per-group print line with `| vacant->LYCD {n}`.
- [ ] **Step 3: Run it and check**
  - Run: `PYTHONIOENCODING=utf-8 python notebooks/pipeline/data/us-pa-berks2/_guard_predictions.py`
  - Expected:
    - residential `vacant->LYCD` is close to 7,745 and farm close to 2,057 (the vacant counts from the builder check), minus invalid lots;
    - commercial, industrial, apartment and exempt lines are identical to the pre-LYCD run (diff the backup on those groups: 0 changed rows).
- [ ] **Step 4: Re-run the scorecard and compare**
  - Run: `PYTHONIOENCODING=utf-8 python notebooks/pipeline/data/us-pa-berks2/_assessment_scorecard.py`
  - Save the stdout to `out/land/scorecard-post-lycd.txt`. Re-run against the backup files to get `scorecard-pre-lycd.txt`, then record the residential/farm deltas for the report.

### Task 6: LVT scenarios S4L and S4L-split (`_lvt_shift.py`)

**Files:**
- Modify: `notebooks/pipeline/data/us-pa-berks2/_lvt_shift.py`
  - `SCENARIOS` (~line 60)
  - land-basis block (after the K–Y block, ~line 157)
  - basis map in the solve loop (~line 184)

**Interfaces:**
- Consumes: `out/land/lycd-land.parquet`.
- Produces:
  - Columns `land_L, impr_L` (S4L): residential and farm vacant parcels get `land_L = LYCD land_value`, `impr_L = 0`. Residential and farm improved parcels use `split_land(mv, land_value)`. Everything else uses `land_v, impr_v`, which keeps farm on the vacant model only if farm failed its gate and the user chose that.
  - Columns `land_Ls, impr_Ls` (S4L-split): the same, but vacant residential and farm parcels keep the old `mv` as all land.
  - Scenarios `"S4L": ("model_L", "lvt", True)` and `"S4Ls": ("model_Ls", "lvt", True)`, with basis-map entries `"model_L": ("land_L", "impr_L")` and `"model_Ls": ("land_Ls", "impr_Ls")`.
  - Rows without LYCD (NaN) fall back to `land_v/impr_v`.
  - A printed line: the residential + farm vacant tax base, `land_L` sum vs old `mv` sum.

- [ ] **Step 1: Make the edits** described in Interfaces, importing `split_land` from `lycd_core`.
- [ ] **Step 2: Run it**
  - Run: `PYTHONIOENCODING=utf-8 python notebooks/pipeline/data/us-pa-berks2/_lvt_shift.py`
  - Expected:
    - the run completes (the existing revenue-neutrality `assert abs(drift) < 1e-6` holds for S4L and S4Ls);
    - the lens tables show S4L and S4Ls columns next to S4/S4v/S4k;
    - `out/lvt/parcel-bills.parquet` contains `bill_S4L` and `bill_S4Ls`.
  - Save the stdout to `out/lvt/lvt-shift-post-lycd.txt`.

### Task 7: Report (`reports/berks2-lycd-land-2026-12.md`)

**Files:**
- Create: `reports/berks2-lycd-land-2026-12.md`

**Interfaces:**
- Consumes: the stdout and JSON from Tasks 3–6.
- Produces a report with these sections:
  1. **Method**, written for the assessor: the formula, how T/L/s/b are rebuilt, the fallback rule, and a pointer to the workbook.
  2. **Validation ladder:** residential and farm. Set (b) is the gate table; set (a) is context; include the K–Y town-table benchmark. Add breakdowns by fallback level and lot band.
  3. **Pathologies before/after:**
     - degenerate splits (292);
     - condo-style land=$0 (52);
     - aggregate land share;
     - improved parcels clipped;
     - 1 Deka Rd unchanged (out of scope).
  4. **Guard/scorecard deltas.**
  5. **LVT:** the S4L and S4Ls equity lenses next to S4/S4v/S4k, plus the vacant-base change, and how the land-split effect differs from the vacant-total effect.
  6. **Limitations.**

- [ ] **Step 1: Write the report.** Every number is copied from the saved outputs; no number comes from memory.
- [ ] **Step 2: Check it**
  - Run: `git diff --stat` and `git status --short reports/ docs/superpowers/`.
  - Expected: only the new report, the spec and the plan appear as new or changed tracked-eligible files. Nothing under `crexi-scraper/`.
- [ ] **Step 3: Ask the user** whether to commit the report, spec and plan to `feature/settings-generator-v2`. Commit only on a yes, and never push.
