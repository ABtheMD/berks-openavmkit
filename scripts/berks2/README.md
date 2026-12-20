# Berks County (us-pa-berks2) land and LVT scripts

Code behind `reports/berks2-lycd-land-2026-12.md`, `reports/berks2-lycd-rate-table.xlsx`
and `reports/berks2-lycd-method-note.pdf`. Moved here from the gitignored data folder on
2026-12-15 so it has history; the data and outputs stay in
`notebooks/pipeline/data/us-pa-berks2/` (not in git).

Every script switches to the repo root when it starts, so it runs from any folder. Run
with `PYTHONIOENCODING=utf-8` on Windows.

| Script | What it does |
|---|---|
| `lycd_core.py` | LYCD functions: rate cells, size curve, nearest-sales price, anchored share, comp adjustments |
| `test_lycd_core.py` | 35 unit tests: `python -m pytest scripts/berks2/test_lycd_core.py -q` |
| `_lycd_land.py` | Fits LYCD, writes land values, params, rate table and validation |
| `_lycd_comp_support.py` | Five adjusted vacant comps per parcel against LYCD (run before the workbook) |
| `_lycd_workbook.py` | Builds the assessor workbook and checks it by LibreOffice recalculation |
| `_method_note_pdf.py` | `python _method_note_pdf.py NOTE.md OUT.html OUT.pdf` (needs wkhtmltopdf) |
| `_guard_predictions.py` | Vacant-land guard: caps vacant parcels at LYCD land |
| `_assessment_scorecard.py` | County ratio-study scorecard (leaves out C/I/A land sales) |
| `built_after_sale.py` | Land sales recorded as improved sales: flag in the CAMA master (run it) and `land_sale_mask` for the scorecard |
| `guard_rules.py` | Guard rules (the 3x-assessor cap on commercial/industrial/apartment), unit-tested |
| `test_guard_rules.py` | 3 unit tests: `python -m pytest scripts/berks2/test_guard_rules.py -q` |
| `test_built_after_sale.py` | 5 unit tests: `python -m pytest scripts/berks2/test_built_after_sale.py -q` |
| `_lvt_shift.py` | LVT scenarios; needs the LVTShift clone beside this repo or `LVTSHIFT_PATH` |
| `_ky_land.py` | Kolbe–Yatchew land estimates (the S4k LVT scenario; not the 25% anchor) |
| `_land_silver_checks.py`, `_buildable_check.py`, `_dense_vacant_profile.py`, `_dense_vacant_fit.py` | Report section 2a checks (run the profile before the fit) |
| `_fresh_sales_test.py` | Section 2b check on sales after the data pull |
| `_acreage_mismatch.py` | Parcels whose county-file and map acreage differ by more than 2x; writes `reports/berks2-acreage-mismatch.csv` (2 tests in `test_acreage_mismatch.py`) |
| `_lycd_smoothness.py`, `_lycd_smooth_variants.py` | Section 2c border checks |
| `_lvt_by_municipality.py` | LVT summary appendix: S4L bill change by municipality (after `_lvt_shift`) |
| `_ci_land_residual.py` | Section 5b: Tyler cost check on commercial land, LVT on both bounds (after `_lvt_shift`) |
| `_exempt_cost.py` | Section 5c: exempt parcels by depreciated cost plus alternative-use land (after `_ci_land_residual` at CHART=4035) |
| `tyler_cost.py` | Tyler cost tables applied to the commercial file; shared by sections 5b and 5c |
| `exempt_rules.py` | Section 5c's rules (6 tests in `test_exempt_rules.py`) |
| `_lvt_resolve.py` | Shared pure-LVT re-solve used by the two `_ci_land_*` scripts |
| `_ci_land_check.py` | Section 5a: commercial land on vacant sales + LVT sensitivity (after `_lvt_shift`) |

Order for a full rebuild: `_ky_land` → `_lycd_land` → `_lycd_comp_support` →
`_guard_predictions` → `_assessment_scorecard` → `_lvt_shift` → `_lycd_workbook`; the
check scripts after `_guard_predictions`.
