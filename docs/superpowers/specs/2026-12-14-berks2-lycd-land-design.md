# Berks2 LYCD land values — design

Date: 2026-12-14 · Locality: `us-pa-berks2` · Status: draft for approval

Order of work: build and validate the table, then check the gates (residential and farm), then
the guard, then the LVT scenarios. A failed gate stops the work for a user decision before any
downstream wiring.

## Intent

Produce a fair, per-parcel **land value** for Berks County residential and farm parcels using
a "Least You Can Do" (LYCD) rate table. The values have two uses, in this order:

1. **Make the Berks LVT shift numbers trustworthy.** The LVT analysis
   (`reports/berks2-lvt-shift-2026-08-05.md`) showed that the land basis flips the equity
   story. The 1994 assessor land fractions make pure LVT look regressive; every market basis
   reverses that. "Fair land values" is the gating deliverable for any LVT pitch.
2. **Show the county assessor a method they could adopt.** The assessor's office must be able
   to **rebuild the rate table from its own sales** in a spreadsheet, every year, without
   openavmkit.

One method serves both uses (user decision). The LVT numbers rest on the same table the
assessor is shown. They do not rest on a black-box model.

## Evidence this builds on (current state)

All paths are relative to `notebooks/pipeline/data/us-pa-berks2/` unless noted.

**Validation ladder.** Median absolute % error predicting held-out residential vacant sale
prices (from `reports/berks2-lvt-shift-2026-08-05.md` §"Resolving the land basis"):

| Land basis | medAPE | COD | log-corr |
|---|---|---|---|
| vacant-sale ensemble (`out/models/residential/vacant/ensemble/`) | 44.4% | 44.9 | 0.720 |
| calibrated Kolbe–Yatchew (`out/land/ky-residential-cal.parquet`, `_ky_land.py`) | 47.9% | 52.2 | 0.589 |
| assessor fraction / CLR 0.321 | 65.4% | 64.9 | 0.677 |

- On commercial (71 vacant sales), the assessor fraction wins (medAPE 54.3%, corr 0.84).
  The commercial vacant model failed: 5.3× too high.
- **Size elasticity.** Berks vacant sales show land value growing with lot area at an
  elasticity of about 0.52, not 1.0. Raw K–Y and any plain rate × lot-size method overshoot
  5–6× on large lots.
- **Data density.** Berks has 337 valid residential vacant sales across 60 municipalities: a
  median of 4 per town, and only 6 towns have 10 or more. Residential improved valid sales:
  70 of 72 towns have 10 or more, median 139. Farm improved valid sales: median 6 per town,
  14 of 42 towns have 10 or more. Farm has 94 valid vacant sales.
- **Known pathologies of the 1994 split:**
  - 292 improved parcels with degenerate splits (100% land or 100% improvement).
  - 49 condo-style parcels with land = $0.
  - 1 Deka Rd (key 545200215475): $0 improvements on a 689k sq ft plant.
  - Share correlation with market land is only 0.42, even though the residential aggregate
    is about right.
  - Farm `assr_land_value` is the Clean & Green use value, not market value.
- **Prior art.** Russell Richie's `calc_lycd_land_values` lives on the `russell` remote,
  branch `fix/modeling-positional-align-contrib`, file `openavmkit/land.py` (commit
  `25e8c90`). It works per (subarea, model_group): rate = alloc × median improved market
  value ÷ median lot, then land = rate × lot. Cells with fewer than `min_improved_per_cell`
  improved parcels fall back to group, then global. The alloc is derived from the ratio of
  vacant to improved per-unit values. Its land is **linear in lot size**, which Berks data
  rejects. Upstream openavmkit has no LYCD code; it only reserves the `land.lycd.*.location`
  settings key.

## Goals

- A **rate table** by municipality × class (residential, farm), plus a county **size curve**.
  Land value for any covered parcel follows from the table and the parcel's lot size.
- A per-parcel land value for every residential and farm parcel.
- A score on the same validation ladder, against the vacant-sale ensemble and the assessor.
- An assessor-facing **Excel workbook** in which the rates are live formulas over a sales
  summary, so the table visibly rebuilds. It comes with a short method note.
- The vacant-land guard and the LVT shift analysis consume the new land values.

## Non-goals

- Commercial, industrial, apartment, exempt and UNKNOWN land. These keep the assessor's
  land values (user decision: residential and farm only). The assessor message for these
  classes is "your commercial land tables validate."
- Changes to openavmkit library code (including porting Russell's `land.py`). That is a
  possible follow-up if the method validates.
- Clean & Green use values. LYCD computes **market** land for farms. C&G stays a separate
  preferential value and stays held out of LVT runs, as in the existing scenarios.
- Re-running the improved-property models, or changing improved parcels' total values.
- Pushing anything to the `fork` remote.

## Anti-goals

The work fails, even if it runs, if:

- The assessor could not reproduce the table from sales with spreadsheet arithmetic.
- It overvalues large lots, as linear-in-area methods do. This hits farms and
  edge-of-town residential.
- It wins only on the county aggregate while still misallocating land across parcels.
  That is the 1994 roll's failure.

## Approaches considered

**Method (what the LVT numbers rest on):**

- **A. One LYCD table for both uses (chosen).** One defensible set of numbers that the
  assessor can rebuild. It may cost a few points of accuracy against the ensemble.
- B. Ensemble for LVT, LYCD only for the assessor. Rejected: it leaves two sets of numbers
  to reconcile, and the LVT figures still rest on a black box.
- C. Ensemble for everything. Rejected: the assessor cannot adopt it.

**Where town rates come from:**

- **1. Rebuilt from sales: county land share × town improved-sale index (chosen).** It is
  reproducible in a spreadsheet. It assumes one land share per class everywhere.
- 2. Summarize calibrated K–Y or the ensemble into a town table. Probably more accurate,
  but we derive it and the assessor can only apply it. **Kept as a benchmark** (K–Y
  summarized into the same table and scored on the ladder) to show what simplicity costs.

**Classes:**

- **A. Residential and farm only (chosen).** The assessor fraction already wins commercial.
- B. All classes. Rejected: only 53 commercial vacant sales, and improved commercial value
  mixes in business and building value.

**Build route:**

- **1. A Berks pipeline script, `_lycd_land.py` (chosen).** Follows the pattern of
  `_ky_land.py` and `_income_approach.py`. The fastest path to knowing whether the method
  validates.
- 2. Port the method into openavmkit first. Deferred until the method validates.
- 3. Settings-driven `land.lycd` pipeline integration. Only worth it if this becomes
  standard for every locality.

## The method (decided)

Applied per class (residential, farm), calibrated separately for each class.

For town *t* (municipality = `city`, 73 values) and class *c*:

- `T[t,c]` = median time-adjusted price (`sale_price_time_adj`) of valid improved sales
  (`valid_for_ratio_study`, not `vacant_sale`, most recent sale per parcel) in that cell.
- `L[t,c]` = median `land_area_sqft` of those same sold parcels.

Land value of parcel *i* in cell (t,c) with lot area `A_i`:

```
land_i = s_c × T[t,c] × (A_i / L[t,c]) ^ b_c
```

- `s_c` is the **county land share** for class c.
- `b_c` is the **size exponent** (expected near 0.52).

Both are calibrated on valid vacant sales of class c by OLS of
`ln(P_vac) − ln(T[t,c])` on `ln(A / L[t,c])`, so the intercept gives ln s_c and the slope
gives b_c. Every term is a median or a two-parameter fit an assessor can reproduce.

**Residential land level (user decisions 2026-12-14, after the first gate run).**
Vacant Berks residential lots sell for about 9% of their town's median house. The
vacant-sale fit (`s` = 0.089) would put residential land at only 10% of improved value,
against about 25% from two other estimates and 30% from the assessor:
- calibrated K–Y (25.2%), which reads land value from improved sales; **corrected
  2026-12-15:** 25.2% was an all-class aggregate, and on homes K–Y gives 10–12%, so it does
  not support the 25% level (see the report, section 1);
- the vacant-sale ensemble applied to improved parcels (25%), which is trained on vacant
  sales but prices each lot from its own features. A raw lot lacks the
utilities, septic, driveway and approvals that the land under a house carries. So
residential uses **two shares on the same town table and size curve**:

- **`s_imp`** (land under an improved parcel) is anchored so that the aggregate of
  `min(land, modeled total)` over improved residential parcels equals **25%** of their
  modeled value (`lycd_core.anchor_share`). It is about 0.218.
- **`s_vac`** (a vacant parcel) is the vacant-sale fit. It is about 0.089.
- `b` is fitted on vacant sales and shared by both.

Farm uses one fitted share for both. The vacant-sale ladder scores `s_vac`, because vacant
sales are vacant parcels. At `s_imp`, vacant-sale ratios run about 2.25× by design, with
COD and correlation unchanged. Side effect to note in the report: on developed lots, site
improvements are taxed as land.

**Thin cells (decided).** A (town, class) cell with fewer than 10 improved sales uses the
school-district cell (`school_district`, 20 values). If that also has fewer than 10, it uses
the county cell. Record the fallback level per parcel.

**Vacant parcels.** Their total value is **set** to `land_i`, computed at `s_vac`. This replaces the
improved-model total, which has no business valuing land (user decision 2026-12-14). It
applies everywhere these values flow: the guard, and the LVT `mv`.

**Improved parcels** keep the modeled total. Their land is `min(land_i, total)` and
improvement is the remainder. This matches how Russell's code and `_lvt_shift.py` clip land
shares to [0, 1].

## Validation (decided)

- Score LYCD on the same ladder: medAPE, COD and log-corr against held-out valid vacant
  sale prices, for residential and for farm.
- `s_c` and `b_c` must be fitted **out-of-fold** (5-fold hash split on key, as `_ky_land.py`
  does) so the vacant sales used for scoring never trained the parameters.
- Compare on the same parcels against:
  - the vacant-sale ensemble, on its held-out test parcels;
  - calibrated K–Y (and K–Y summarized to the town table);
  - the assessor fraction / CLR.
- **Acceptance, residential:**
  - LYCD must beat the assessor clearly: medAPE ≤ 55% vs 65.4%.
  - LYCD should land within about 5 points of the ensemble: about 50% or better.
  - If it beats the assessor but trails the ensemble by more than that, stop and bring the
    numbers back for a decision between keeping A or moving to approach B. Do not silently
    switch.
- **First run (2026-12-14): residential failed this gate, but the benchmark had moved.**
  - The August "assessor 65%" did not reproduce on today's sales. On the 60-sale gate set:
    assessor 45.1%, vacant-sale ensemble 54.5%, LYCD 58.5%.
  - A resampling check showed these are statistically tied.
  - The user accepted LYCD for residential with the land-level decisions above.
- **Acceptance, farm (user decision 2026-12-14):**
  - The comparator is the **farm vacant-sale ensemble** (`out/models/farm/vacant/ensemble/`),
    scored on its held-out parcels. The farm assessor land is Clean & Green use value, so it
    is not a benchmark. Report it only for context.
  - Farm LYCD must land within about 5 points of the farm vacant model's medAPE.
  - If it is clearly worse, **stop and bring the numbers back**, the same rule as
    residential. Do not quietly keep either method.
  - Report farm results by fallback level (town / school district / county), because most
    farm cells will fall back. Also report by lot-size band, because large lots are the
    anti-goal risk.
- Report **pathology before/after**: degenerate-split parcels, condo land = $0, and the
  aggregate residential land share (vs assessor 37.7% on S4v, K–Y 25.2%). 1 Deka Rd is
  commercial/industrial and is out of scope. Note it as unchanged.

## Downstream wiring (decided)

- **`_guard_predictions.py`.** For residential and farm vacant parcels, **set**
  `prediction_guarded` to the LYCD land value. This is the same "set" behavior the v10 guard
  uses today with `assr_land_value / CLR`. Farm is currently excluded from the vacant rule
  because its assessor land is C&G use value. LYCD gives market land, so farm vacant parcels
  are now included. Other groups keep the assessor rule.
  - *My call:* the improved-parcel **floor** stays on `assr_land_value / CLR` this round.
    Moving it would change improved totals, which is out of scope. Note how many improved
    parcels have LYCD land above their modeled total, as a diagnostic.
  - Downstream consumers of the guarded file (e.g. `_assessment_scorecard.py`) need a
    re-run. The scorecard change for residential/farm vacant parcels gets a short
    explanation in the report.
- **`_lvt_shift.py`.** It currently builds `mv` from the **unguarded** main-ensemble
  `prediction`, so a guard change alone never reaches the LVT solve.
  - Add land basis `model_L`: LYCD land share for residential and farm improved parcels,
    and assessor fraction elsewhere.
  - Add a second total `mv_L`, equal to `mv` except that residential and farm **vacant**
    parcels are set to their LYCD land value (land fraction 1.0).
  - Add scenario **`S4L`** (pure LVT, C&G held out) on `mv_L` + `model_L`.
  - Add a decomposition scenario **`S4L-split`** on the old `mv` + `model_L`. It separates
    the land-split effect from the vacant-total effect.
  - Report both next to S4/S4v/S4k with the same equity lenses (SVI Q5, Reading SD,
    tenant-occupied, homesteads, vacant land). Also report the change in the
    residential + farm vacant tax base.
  - Farm in `model_L` uses LYCD only if farm passes its gate. Otherwise the work has
    stopped for a decision before this step.

## Outputs (decided)

- `_lycd_land.py`, in the Berks2 data folder. Run it from the repo root like `_ky_land.py`.
- `out/land/lycd-rate-table.csv`: town × class → T, L, n improved sales, fallback level;
  plus s_c and b_c.
- `out/land/lycd-land.parquet`: key, model_group, town, rate cell used, fallback level,
  lot area, land value.
- `reports/berks2-lycd-rate-table.xlsx`: a sheet of sales summary data, a rate-table sheet
  whose T, L and land formulas reference it, a calibration sheet showing s_c and b_c, and a
  worked example parcel.
- `reports/berks2-lycd-land-2026-12.md`: the method note (written for the assessor), the
  validation ladder with LYCD added, pathology before/after, and the S4L equity table next
  to S4/S4v/S4k.

## Constraints

- Branch `feature/settings-generator-v2` tracks the **public** `fork` remote. Never commit
  Crexi material or `crexi-scraper/`. Nothing in this work uses Crexi data. Don't push
  without asking.
- Run Python with `PYTHONIOENCODING=utf-8` on Windows. The LVTShift library prints Δ.
- The LVT engine is LVTShift (`C:\Users\Andre\LVTShift`). Extend `_lvt_shift.py`; do not
  hand-roll solvers. County mills are 9.013.
- Import openavmkit from this repo, as `_ky_land.py` does, if any openavmkit helper is used.

## Left to the builder

- Robust form of `T` (median of prices vs median of price-per-adjusted-lot). Prefer
  whichever the assessor can most easily reproduce, if the ladder is indifferent.
- **Condo lot area.** All residential parcels have `land_area_sqft > 0`, but condo units may
  each carry the full parent lot. Check for duplicated lot areas among condo-style parcels
  and share the lot across units when identifiable. Otherwise keep the assessor fraction and
  flag them.
- Outlier trimming of vacant sales before calibration. Keep it simple and document it.
- Whether farm needs its own exponent or can share residential's (calibrated separately by
  default; collapse to one if farm's fit is unstable).
- Workbook layout and styling.

## Revision 2026-12-15: neighbourhood price for residential (user decision)

The border smoothness check (report section 2c) found the town table made land values
jump at 28 of 65 town borders, driven by the town median lot L. Residential now uses
T = median time-adjusted price of the 50 nearest valid improved residential sales and
L = the county median lot (8,276 sq ft); b and s_vac are refit on vacant sales and s_imp
re-anchored at 25%. The density-split vacant share is retired (one share does better
under the new T). Farm keeps the town table. The workbook computes each residential T by
formula from sale coordinates, so the assessor can still rebuild every rate. This
replaces "one town rate table" for residential; the rest of the spec stands.
