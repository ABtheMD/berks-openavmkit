# Berks2 LVT Shift Analysis — Design

Date: 2026-08-05. Approved by user (scenario ladder S0–S5; assessor land fraction as land
basis). Revised same day: user directed the analysis to use the **LVTShift** library
(github.com/gregmiller00/LVTShift, MIT; local clone `..\LVTShift`, beside this repo) as the
calculation engine instead of a hand-rolled solver.

## Purpose

Simulate revenue-neutral land value tax (LVT) shifts for Berks County, PA (us-pa-berks2,
150,985 parcels) and report who wins and loses by class, municipality, and equity tier.
County-wide companion to the existing city-scope model in
`LVTShift/cities/reading/model.ipynb` (full-stack 4:1 split-rate, 26,299 parcels).

## Engine

`lvt.lvt_utils` from the LVTShift clone (imported via `sys.path`):
- `calculate_current_tax` — per-levy baseline bills
- `model_split_rate_tax` — revenue-neutral split-rate solve per taxing jurisdiction
- `model_full_building_abatement(abatement_percentage=1.0)` — pure LVT
- `exclude_mask` — holds Act 319 clean & green parcels out of the solve (bills unchanged),
  per the library's intended use for productivity-assessed agricultural parcels
- `calculate_category_tax_summary` / `print_category_tax_summary` — class impact table

## Inputs (all on disk under `notebooks/pipeline/data/us-pa-berks2/out/`)

- **Modeled market value**: v6 ensemble `models/<group>/main/ensemble/pred_universe.parquet`
  for residential and farm; `income/final-thin-sale-values.parquet` (`final_value`) for the
  8,951 commercial / industrial / apartment thin-sale parcels. Guard non-positive or missing
  predictions → assessor / CLR fallback (CLR 2025 = 0.321). UNKNOWN group (383 parcels) →
  assessor / CLR fallback.
- **Land split**: assessor land fraction `assr_land_value / assr_market_value` from
  `look/1-assemble-universe.parquet`, applied to modeled market value. openavmkit emits no
  modeled land decomposition (`prediction_land_sqft` is a per-sqft normalization, not a
  split). Zero/missing fractions filled with model-group × school-district median; vacant
  parcels forced to land fraction 1.0 (modeled basis only).
- **Millage**: county **9.0130** mills (official 2026, per the Reading model's budget-
  validated constants — supersedes the 7.657 2025 figure in `_income_approach.py`) +
  school district mills FY2025-26 (20 SCHDIST codes; SCHDIST 19 = 17.93 matches the
  Reading model). Municipal mills MISSING county-wide (DCED postback-only) — stated as a
  limitation everywhere results appear.
- **Equity lenses**: model group, municipality (`city`, 73 values), Reading SD vs rest,
  SVI quintile, homestead flag (lens only; exclusion amounts not modeled county-wide),
  tenant flag (`income/tenant-flags.parquet`), clean & green, vacant, land-share decile.

## Simulation

Revenue neutrality enforced **per taxing jurisdiction** via separate solver calls: county
levy county-wide, each school district levy within its district; parcel bill = sum of the
two components. Exempt parcels (model_group `exempt`) excluded before the solve. Act 319
clean & green parcels held out via `exclude_mask` in the main run (their bills stay at
status quo, reflecting state-law preferential assessment), with one sensitivity scenario
including them.

| ID | Basis | Ratio | Meaning |
|----|-------|-------|---------|
| S0 | assessed (1994 roll) | current mills | status quo baseline |
| S1 | modeled market | 1:1 | reassessment only — isolates stale-roll effects |
| S2 | modeled market | 2:1 | mild split-rate |
| S3 | modeled market | 5:1 | strong split-rate |
| S4 | modeled market | land only | pure LVT |
| S4cg | modeled market | land only | sensitivity: clean & green NOT held out |
| S5a/b/c | assessed (1994 roll) | 2:1 / 5:1 / land only | implementable without reassessment |

## Outputs

- `_lvt_shift.py` in the berks2 data dir; writes `out/lvt/parcel-bills.parquet` and prints
  summary tables (library category summary + custom lens tables).
- Report `reports/berks2-lvt-shift-2026-08-05.md`: per scenario, median % and $ bill
  change, share of parcels paying less, by every lens; revenue-neutrality check; headline
  narrative; consistency note vs the Reading city model.

## Limitations (must appear in report)

Municipal mills missing (school+county stack only; Reading city full stack lives in the
LVTShift Reading model); Act 319 use values not on disk, so held-out C&G parcels keep
bills computed from base-year market value (overstated vs their true use-value bills);
homestead exclusion amounts not modeled county-wide (Reading SD's $20,550 is known but
per-district amounts are not on disk); assessor 1994 land fractions likely understate
current land share — pure-LVT results conservative for land-rich parcels; ~1,000
income-roll parcels are assessor/CLR fallback values; condo-style parcels with assessor
land = 0 pay ~nothing under modeled pure LVT (allocation artifact, counted in report).

## Addendum (same day)

Land-basis sensitivity added after all: the v6 run already contained openavmkit
vacant-sale land models for residential+farm (`out/models/<g>/vacant/ensemble/`), so
S3v/S4v rerun the split-rate and pure-LVT scenarios with vacant-model land shares.
No new modeling was performed.

## Addendum 2 (2026-08-06)

Both future-work land items were executed: (1) commercial vacant models ran (71 sales
clear the floor) but failed validation — land predictions 5.3× totals; settings skip
restored, driver script kept. (2) Kolbe–Yatchew wired as public API
`openavmkit.modeling.run_kolbe_yatchew_land_analysis` with unit tests
(`tests/test_kolbe_yatchew.py`); raw K-Y fails county-scale (size elasticity ~0.52 vs
assumed 1.0); OOF-calibrated variant validates 2nd behind the vacant-sale ensemble on
held-out vacant sales. S4k robustness scenario added — equity-flip direction confirmed
on both market-derived bases.

## Out of scope

Municipal levy simulation county-wide; legal
analysis of two-rate enablement; Census API joins (SVI already on parcels).
