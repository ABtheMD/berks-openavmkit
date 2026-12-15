# Income-Approach Data Stack for Berks County's Thin-Sale Classes

**Deep-research run 2026-07-18** · 108 agents · 25 sources fetched · 117 claims extracted ·
25 adversarially verified (3-0 votes, zero killed) · synthesized to 9 findings.
Target: commercial (~8,100 parcels, sales-model COD 53), industrial (~950, 19 sales),
apartment (~250, 4 sales), and Reading's tenant-occupied rowhouse stock.

## The verified stack (all confirmed live, grain and cost checked)

### Market rents (the numerator)

| Source | Grain | Cost | Machine-readable | Notes |
|---|---|---|---|---|
| **HUD 50th-percentile rents** — huduser.gov/portal/datasets/50per.html | County (Berks row verified: FY2026 $1,171–$2,250 by BR count) | Free | Excel, FY2003–2026 | One tier above the 40th-pct FMRs we already load; the median-rent anchor for apartment/rowhouse GRM work. |
| **Apartment List research downloads** | National/state/metro/county/city, monthly since 2017 | Free | CSV | Measures **new-lease** rents (the income-approach input), ACS-anchored with a repeat-rent index (BLS-corroborated methodology). Companion monthly **Vacancy Index** feeds the vacancy allowance. Berks-row presence unconfirmed — single-county Reading MSA gives metro fallback. |
| **Cushman & Wakefield Philadelphia MarketBeats** | Market/submarket, quarterly | Free (ungated PDFs) | PDF → manual table | Four series: CBD Office, Suburban Office, Philadelphia Industrial, and **PA I-81/I-78 Corridor Industrial** — the last one covers the northern-Berks/Hamburg warehouse cluster, our industrial stock's actual market. |

### Cap rates & expense ratios (the denominator)

| Source | Grain | Cost | Notes |
|---|---|---|---|
| **CBRE U.S. Cap Rate Survey** | 50+ metros incl. Philadelphia, Pittsburgh, **Allentown** (industrial Class A 5–5.5%, H2 2025) | Free, semiannual | ~3,600 estimates; PDF extraction needed. |
| **RealtyRates Market + Investor Surveys** | 12 regions / 45 metros, 7 property types, quarterly | **$179/yr** (possibly $79 single) | The cheapest near-complete set: rents, occupancy, expense ratios, cap rates, GRM/EGIM — and the source PA assessor training explicitly names. |
| **IREM Income/Expense IQ national summary** (with BOMA/NAA) | National benchmarks, 2023 data | Free PDF | Implies expense ratios ≈ **54% office / 41% multifamily / 36% industrial** — stratum-typical defaults where nothing finer exists. |

### Method legitimacy (this is the part that makes it defensible)

- **IAAO Standard on Mass Appraisal** (2017 language retained in the 2025 revision): the income
  approach is "the most appropriate method" for commercial/industrial when income data exist, and
  the standard **explicitly sanctions stratum-typical figures and published surveys** in place of
  parcel-level actuals — i.e., exactly the stack above.
- **Cook County's published cap-rate policy** provides the operational template: direct
  capitalization (stabilized NOI ÷ OAR) rather than DCF for the retrospective assessment date.
- **Pennsylvania's own CCAP/AAP assessor curriculum** (rev. Nov 2023) teaches the 8-step
  PGI → vacancy → EGI → expenses → NOI → **tax-loaded cap rate** (base rate + millage × CLR,
  worked Lawrence County example) → IRV method and names "nationally recognized publications" as
  sanctioned inputs. Tyler Technologies' active PA reassessments (Northumberland, Beaver,
  Lycoming) run this way in practice.

## Sketch: an income-approach module for openavmkit

1. **Rent schedule** per stratum (apartment/BR-count from HUD 50th-pct + Apartment List trend;
   office & industrial $/sqft from MarketBeats/IREM; retail from RealtyRates if purchased) →
   PGI = rent × units or × `bldg_area_finished_sqft`.
2. **Vacancy & collection loss** from Apartment List vacancy (multifamily) / MarketBeat vacancy
   (office, industrial).
3. **Expenses** via IREM/RealtyRates stratum ratios → NOI.
4. **Loaded cap rate** = CBRE/RealtyRates base rate for the Allentown/Philadelphia market
   + effective tax rate (millage × CLR — we already have district millage and the 2025 CLR).
5. **Value = NOI ÷ loaded rate**; run as a new model engine per AGENTS.md §7 recipe, ensembled
   or used as the primary for the thin-sale groups, with the assessor and sales models as
   cross-checks. Rowhouse rentals: GRM = HUD 50th-pct median rent × published GRM (RealtyRates).

## Open questions (no claims survived verification — follow-up pass)

1. **Reading's rental registration list** — the city runs a rental inspection program; is the
   registry obtainable (right-to-know request?), and how well does our computable
   owner-mailing-address-mismatch flag agree with it?
2. **Parcel-grain business-income proxies** (CBP, IRS SOI, liquor/business licenses, POI density)
   — nothing with documented assessment use survived; treat as research-grade, not build-grade.
3. **Apartment List Berks-county row** — confirm on download; else use Reading-MSA grain.
4. **Tyler's actual PA expense/cap schedules** — potentially obtainable via right-to-know from
   Northumberland/Beaver/Lycoming as calibration targets.

## Suggested acquisition order

Free tier first (HUD 50th-pct, Apartment List CSVs, CBRE PDF, IREM PDF, C&W MarketBeats) —
covers apartments and industrial credibly. The single purchase worth considering is
**RealtyRates ($179/yr)**: it fills retail, provides GRM/EGIM for the rowhouse segment, and is
the publication PA's own training names, which matters if these values ever face appeal scrutiny.

---

## Build results (2026-07-25) — `_income_approach.py`

The schedule above is now implemented (RealtyRates deferred per project constraint; free
sources only). Strata come from the county's own LUC dictionary
(`in/berks-cama-extracts-metadata-data-dictionary.pdf`, all 479 codes parsed to
`in/ref/luc-decode.json`); tax loading uses the official SCHDIST→district table (dictionary
p.18 — code 20 is the Adamstown/Cocalico sliver) × PDE FY2025-26 mills + county 7.657, × CLR
0.321. Municipal mills remain the documented gap (~0.1–0.3pp of effective rate).

**Coverage: 3,188 parcels valued** — 244 apartment (per-section APTUNITS/APTNOBED bedroom mix
× HUD 50th-pct rents), 691 improved industrial (C&W corridor rents, warehouse 8.85 vs
manufacturing/old 6.58 by LUC), 698 pure office (IREM national), 1,555 mixed
store-below/apartments-above (resi floors + ground floor at office rent, ground share =
1/stories from the LUC). Unvalued, pending a retail source: 1,346 retail + 4,155
special-purpose. Also computed: a tenant flag (owner mailing ≠ site address) for **51,291
parcels (34% of the county)**.

**Market calibration** (IAAO-sanctioned): two-tier location factors (Reading SD vs rest) per
stratum, fitted as the median sales ratio on a deterministic half of ≥2022 improved sales and
**evaluated only on the held-out half**; strata under 10 calibration sales keep the raw
schedule.

| Stratum (eval sales) | Income COD | Assessor COD | Income med ratio | Notes |
|---|---|---|---|---|
| Apartment (n=4) | **12.6** | 16.5 | 1.53 (raw) | Raw schedule sits at CLR (0.342 vs 0.321 across all 244 parcels) — income is the defensible primary here |
| Industrial (n=42) | 50.1 | 38.1 | 0.90 | Sold stock earns ~60% of corridor rents (old-mill discount; factor 1.7) |
| Office (n=53) | 40.1 | 27.6 | 1.09 | Factors 0.65 suburbs / 1.70 Reading — national IREM rent is *below* suburban Berks, far above Reading |
| Mixed (n=118) | 50.7 | 36.2 | 1.10 | Reading factor 1.28 |
| Rowhouse GRM (n=2,222) | 32.6 | 23.9 | 0.96 | Tiered GRM: Reading 61 vs rest 142 — halved the flat-GRM COD of 65 |

**Verdict.** As a standalone valuer on *sold* stock the calibrated income approach trails the
assessor (COD 40–51 vs 28–38) — expected, since sold parcels are exactly where sales-based
methods work. Its role: (1) **primary for apartments**, where 10 county-wide sales can't
support a sales model and the schedule independently lands on the statewide CLR; (2)
market-level cross-check / ensemble candidate for the ~3,000 industrial-office-mixed parcels
that never sell; (3) the tenant flag + tiered GRM as an equity probe for Reading's rental
stock. The headline empirical finding is the **Reading location structure**: rowhouses trade
at 43% of the suburban rent multiple, offices at ~38% — a real, large, and previously
unquantified gradient that any income schedule for this county must carry.

Artifacts: `out/income/income-values.parquet` (3,188 values, raw + calibrated),
`out/income/tenant-flags.parquet` (51,291), `out/income/location-factors.json`; calibration
recorded in `in/ref/income/income-schedule.json` under `empirical_calibration`.

## Ensemble test & final roll (2026-08-05) — `_income_blend_eval.py`, `_income_final_roll.py`

Deterministic post-hoc test on the v6 holdout predictions (no pipeline re-run, so no tuning
variance; fixed blend recipes, nothing fitted). The leak-free read excludes the sales the
income location factors were calibrated on.

| Group (leak-free holdout) | Sales ensemble | Income only | Geometric blend | Assessor |
|---|---|---|---|---|
| Commercial, income-covered (n≈38) | COD 50.4 | 38.9 | **36.7** | 36.5 |
| Industrial, income-covered (n≈11) | COD 79.1 | **33.4** | 38.1 | 36.0 |
| Apartment (n=4) | 36.3 | 98.8 | 53.1 | 35.7 | — n too small to arbitrate |

Verdicts: **commercial office/mixed → geometric blend** of ensemble × income (reaches assessor
parity on stock where the pure ensemble was 14 COD points worse); **industrial → income is
primary**, not a blend ingredient — it beats the sales ensemble by ~45 COD points and edges the
assessor; **apartment → income primary** on the CLR-anchor evidence (4 sales prove nothing
either way).

> **Superseded 2026-08-18 by the v7 re-decision below** (county STEB validation codes replaced the
> $1,000 validity floor; industrial moved from income-primary to geometric blend).

`out/income/final-thin-sale-values.parquet` applies these per-group policies to all **8,951
thin-sale parcels** (apartment 246, commercial 7,780, industrial 925): 2,065 geo-blend, 1,123
income-primary, 4,761 ensemble (retail/special, no income source), 1,002 assessor/CLR fallback
(the sales ensemble emitted missing or *negative* values there — vacant-industrial
extrapolation). Roll-level check, median assessed/final vs the 0.321 CLR benchmark:
industrial 0.321, apartment 0.341, commercial 0.266.

## v7: county STEB validation codes replace the $1,000 floor (2026-08-18)

**Data.** The county's own arm's-length coding of every deed transfer turned out to be free:
DCED "All Sales Data" (statewide, one workbook per year 2011–2025, Berks parcel ID embedded in
Notes) plus Berks' monthly STEB submission files (Jan 2024–present, with instrument numbers and
deed dates). `_build_steb_sales.py` unifies them (106,578 rows; the two sources agree on the code
for 99.4% of 17.5k overlapping sales). `_prep_derived.py` joins them to the CAMA sale on
JOINPIN + sale month (98.4% of 2018+ sales matched, prices agree 99.7%); `settings.json` now
sets `valid_sale = STEB code ∈ {00,49,50}`. **20.5% of sales that passed the old $1,000 rule are
STEB-invalid** (family transfers 17% of all transfers, multi-parcel, estate, sheriff, quitclaim…);
valid sales fell 33,299 → 25,920 before scrutiny, 25,427 → 21,796 after; the heuristic
outlier pass then dropped 2,681 instead of 5,854. Sale-date typos (years 2047–2108) fell out
automatically.

**Effect on the sales models** (`_compare_v6_v7_steb.py`, strict read = sales held out by both
runs, v7 time-adjusted price):

| Group | n | v6 ensemble COD | v7 ensemble COD | assessor COD | assessor COD, old-rule → STEB-valid |
|---|---|---|---|---|---|
| Residential | 1,675 | 12.5 | 12.4 | 19.0 | 19.0 → 17.8 |
| Commercial | 78 | 83.9 | **61.2** (PRB +0.09 → −0.03) | 32.2 | 42.3 → 39.1 |
| Industrial | 7 | 77 | 73 | 19 | 47.9 → **35.1** |

Residential accuracy is unchanged (within tuning noise) — the model was already robust to the
~20% contamination — but the sales base is now defensible on the county's own coding, and the
median ratio moved to 0.991. Commercial gained ~23 COD points and lost its price-related bias.
The noise audit is the quiet headline: **1.2 (residential) to 12.8 (industrial) COD points of what
looked like assessor error was invalid sales**. Report metric (trimmed improved): 15.0 vs v6 15.2.

**Effect on the income approach.** Re-calibrated on STEB-valid sales with the full per-district
millage (county 9.013 + municipal + school by `TAXDIST`; effective tax ≈ 1.48% in Reading):
apartment schedule still at CLR (0.354 vs 0.321), GRM tiers hold (Reading 61 vs 145). But the
industrial picture changed: sold industrial stock trades at an *assessor* ratio of ~0.52 (the
parcels that sell are the inferior ones) and the schedule overvalues them 2–3× at every size
class, so the calibration factor jumped 1.7 → 2.7. On clean sales the assessor's industrial COD is
21; the geometric ensemble×income blend (COD 34–44) beats income-only (62–69) and the sales
ensemble (91–104). **Industrial therefore moves from income-primary to geometric blend**; commercial
keeps the blend (leak-free COD 36.9 vs ensemble 91); apartment stays income-primary on the CLR
anchor. Roll (`_income_final_roll.py`, 8,951 parcels): 2,627 geo-blend, 561 income, 5,071
ensemble, 692 assessor/CLR fallback; median assessed/final = 0.352 apt / 0.215 comm / 0.444 ind
(industrial finals sit ~28% below assessor-implied market, consistent with the sales evidence).

Artifacts: `in/ref/steb/` (sources + `berks-steb-sales.parquet`), `in/ref/berks-2026-millage-by-taxdist.csv`,
`out_v6_archive/` (pre-STEB run), `out/` = v7. Open: use `STEB_INST` to replace the synthetic
`DEED_ID` for multi-parcel grouping (2021+ coverage 88–95%); size-stratified industrial calibration
once more sales accrue.
