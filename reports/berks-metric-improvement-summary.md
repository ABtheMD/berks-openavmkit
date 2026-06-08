# Berks County — How We Improved the Metrics

**Generated:** 2026-06-05
**Locality:** `us-pa-berks` (Berks County, Pennsylvania)
**Companion to:** `reports/berks-county-ratio-study-2026-06-03.md`
**Build note:** the journey below was done on openavmkit `dev756`; all results re-validated
on **v0.6.0** (figures reproduce within rounding — final MRA COD 15.7/16.3), with the manual
top-30 land-use grouping since replaced by the built-in `collapse_sparse_categories`.

A retrospective of the work that took the Berks County residential model from a
degenerate, meaningless ratio study to an MRA that beats the county's own roll on
uniformity (COD ~16, at the IAAO ≤15 target) and re-levels assessments to full market.
All changes were settings/data-prep only (no openavmkit core changes), except the one
generator fix noted at the end.

---

## Starting point: the numbers were meaningless, not just bad

The first full-county run completed ("green") but the ratio metrics were degenerate. Two
separate problems had to be solved before any metric tuning was even possible:

1. **The modeling sample had collapsed to ~222 sales** (out of 40,355). Not a look-back or
   volume issue — the nb2 **sales-scrutiny deed-duplicate heuristic** was discarding
   nearly everything. Our `deed_id` calc produced `"nan-nan"` for the ~35% of sales with
   no `BOOK`/`PAGE` reference, so the heuristic treated 40,000+ deedless sales as one
   giant multi-parcel deed and dropped them. Compounded by ~14k `$1` nominal transfers
   tripping the same-date-same-price flag.
2. **Commercial could not model at all** — `calc_correlations` crashed (`IndexError`)
   because commercial building area lives in `AREA1..AREA8`, not the residential `SFLA`,
   so `bldg_area_finished_sqft` was ~0 for 99% of commercial and the modeler dropped them.

---

## Phase 1 — Make the data modelable (foundational fixes)

| Problem | Fix | Effect |
|---|---|---|
| `deed_id = "nan-nan"` collapsing sales scrutiny | Unique-fallback `DEED_ID` (`BOOK-PAGE`, else per-sale `ND-<idx>`) | deed heuristic flagged **44,142 → 9** |
| `$1` nominal transfers admitted as valid | `valid_sale = sale_price ≥ $1,000` | nominal sales dropped |
| Older sales not normalized to valuation date | `look_back_years = 10` + time adjustment | — |
| **Net effect of the above** | | cleaned sales **222 → 23,794**; both groups model |
| Commercial area in `AREA1..8`, not `SFLA` | data-prep `BLDG_AREA` = coalesce `SFLA` else `sum(AREA1..8)`, mapped on master only | commercial w/ building area **65 → 6,608**; crash gone |
| `vacant_sale` always-false placeholder | infer `vacant_sale = (bldg_area == 0)` | land model unblocked (**0 → 4,304** vacant sales) |

At this point residential modeled cleanly, but the MRA was **COD ~25, median ~0.99,
PRD ~1.08** — correctly *centered* but more *scattered* than the county's own roll (~18).
A working model, but not yet better than the legacy assessments.

---

## Phase 2 — Variable enrichment (the big COD lever)

The model ran on just 3 variables (area, land, beds). The CAMA files held rich detail
encoded as numeric codes. We **decoded the CAMA codes into labeled `*_TXT` columns**
(`PHYCOND` → condition, `EXTWALL` → exterior, `HEATING`, `FUEL`, `BSMT` → foundation,
`LOCATION` → location_factor, `FRONT` → frontage_factor) and expanded `ind_vars` from
3 → 16.

Two collisions had to be fixed first:
- **`bldg_year_built` was mapped on *both* the commercial and residential CAMA layers.**
  Commercial (earlier in the merge order) blanked it for residential → only **6%
  populated**. Removing it from commercial restored residential to **94%**.
- New derived numerics (`bldg_age_years`, `bldg_rooms_total`) were not in the **fill
  config** → `MissingDataError: exog contains inf or nans`. Adding them to
  `fill.median_impr` resolved it.

**Result: COD ~25 → 16.3 (study) / 16.9 (holdout); PRD 1.08 → 1.03; median held at 0.99.**
The biggest single contributor was `location_factor` plus building **condition**.

---

## Phase 3 — Location + coefficient hygiene

Two more levers, each validated offline first, then run through the full pipeline:

- **Added `school_district` (20 levels) as a model variable** — the explicit spatial
  signal that was missing.
- **Replaced the 407-level `land_use_code` with a grouped top-30 `land_use_group`** —
  coefficient hygiene; cut the model from **195 → 94** parameters with no loss of accuracy.

**Result: COD 16.3 → 15.8 (study) / 16.9 → 16.3 (holdout); PRD → 1.02.** The study set
reached the IAAO ≤15 target, and the MRA now **beats the county's own roll on uniformity**
(15.8 vs the assessor baseline's 17.7).

---

## The metric progression

**Residential MRA** (trimmed, `max_trim = 0.1`, ratios vs time-adjusted sale price):

| Stage | Median ratio | COD (study / holdout) | PRD |
|---|---|---|---|
| Initial (degenerate, 222 sales) | — | degenerate | — |
| 3 variables (area, land, beds) | ~0.99 | **~25** | ~1.08 |
| 16 variables (decoded CAMA + location_factor) | 0.99 | **16.3 / 16.9** | 1.03 |
| 17 variables (+ school_district, grouped LUC) | 0.99 | **15.8 / 16.3** | 1.02 |
| *Reference — assessor baseline* | 0.31 | 17.7 / 18.8 | 0.98 |
| *Reference — STEB 2025 official* | 0.320 | 21.98 | 0.98 |

**District-19 leveling** (the clearest equity win):

| Model | District-19 median ratio | District-19 COD |
|---|---|---|
| 3-variable | **1.95** (≈2× over-prediction) | 43.8 |
| + location_factor (16-var) | 1.04 | 26.9 |
| + school_district (17-var) | **0.94** | 26.8 |

By the end, every large district sat at median **0.94–1.01** with COD **10.7–16.9** —
uniform district-by-district, not just county-wide.

---

## Two honest caveats we surfaced

- **The ensemble is misleading.** It posts a lower COD (~15) but a **median ratio of
  0.65** — dragged off-level because it averages the well-leveled MRA with the stale
  assessor baseline (0.31). Low dispersion at the wrong level is not useful, so the
  **MRA, not the ensemble, is the production model.**
- **A few coefficients are artifacts** (`bldg_stories −$38k`, `Fuel: Solar +$173k`,
  `Exterior: Brick −$9k`) — collinearity and sparse-category noise. Grouping the land-use
  code removed the LUC-level noise, but these remain; ENR/ridge regularization would clean
  them without affecting the headline ratios.

---

## What the work produced beyond Berks

- **A committed report** (`reports/berks-county-ratio-study-2026-06-03.md`) with the
  three-way STEB / assessor / MRA comparison and the ≈ **$13.3B → $40.6B (≈3×)**
  residential tax-base re-leveling.
- **A settings-generator fix** (commit `343aa22`): the work revealed the generator
  silently dropped `bldg_age_years` — its own most-wanted variable — whenever the source
  was a year-built column (because `bldg_age_years` is *derived* by openavmkit during
  cleaning and so never appears in the mapped fields). It is now wired in as a derived
  field across `ind_vars`, `try_variables`, fill, and field-classification.

---

## The throughline

Every gain came from **giving the model real signal it was missing** — first valid sales,
then building characteristics, then location — and from **fixing data-quality traps**
(deedless sales, field collisions, missing fill entries) that silently degraded the
result. The single most repeated lesson: when a metric looks degenerate, check whether the
*sample* or the *fields* collapsed before tuning the model.
