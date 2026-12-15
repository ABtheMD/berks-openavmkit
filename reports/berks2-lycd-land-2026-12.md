# Berks County LYCD Land Values: residential and farm (2026-12-14)

**What this is.** A "Least You Can Do" (LYCD) land value for every residential and farm
parcel in Berks County, built from a rate table that the assessor's office can rebuild
from its own sales in a spreadsheet. It feeds the vacant-land guard and the LVT shift
analysis.

- Spec: `docs/superpowers/specs/2026-12-14-berks2-lycd-land-design.md`
- Plan: `docs/superpowers/plans/2026-12-14-berks2-lycd-land.md`
- Workbook: `reports/berks2-lycd-rate-table.xlsx`

Commercial, industrial, apartment and exempt parcels keep the assessor's land values.

## 1. Method (for the assessor)

```
land = share × T × (lot / L) ^ b
```

- **T**: the median time-adjusted price of valid improved sales in the parcel's town
  (municipality) and class.
- **L**: the median lot size of those same sales.
- **Fallback:** a town with fewer than 10 sales uses its school district's T and L, and
  failing that, the county's.
- **b** (size exponent) and **s_vac** (vacant-lot share) come from one straight-line fit on
  valid vacant sales: ln(price / T) against ln(lot / L).
- **s_imp** (land under a house) is set so that residential land totals 25% of improved
  market value.

| Class | Improved sales | Rate cells | Vacant sales | b | s_vac | s_imp |
|---|---|---|---|---|---|---|
| Residential | 18,622 | 93 | 337 | 0.496 | 0.0887 | 0.2182 |
| Farm | 312 | 58 | 94 | 0.589 | 0.4385 | 0.4385 (one share) |

**Why two residential shares.** Vacant Berks lots sell for about 9% of their town's median
house. Fitted on vacant sales alone, residential land would be only 10% of improved value.
Two other estimates put land under homes near 25%:
- calibrated Kolbe–Yatchew (25.2%), which reads land value from improved sales;
- the vacant-sale model applied to improved parcels (25%).

The vacant-sale model is trained on the same kind of vacant sales that give LYCD 10%. It
reaches 25% because it prices a house's lot from that lot's own features and location,
not from a town-wide share. The assessor's split gives 30%.

A developed lot carries utilities, septic, driveway and approvals that a raw lot does not.
So:

- land under a house uses s_imp;
- a vacant lot uses s_vac, the share its own market supports.

Both use the same town table and the same size curve. The fitted exponent of about 0.5
means doubling a lot adds about 41% to its land value, not 100%.

**How rates fall back.**
- Residential: 130,039 of 130,107 parcels get their own town's rate, 65 use their school
  district's, and 3 use the county's.
- Farm: 3,123 parcels use their town's rate, 3,627 their school district's, and 335 the
  county's. Few towns have 10 farm sales.

**Rebuilding it.** `reports/berks2-lycd-rate-table.xlsx` holds every rate as a live
formula over the sales:
- `MEDIAN(IF)` per cell, and `LINEST` for b and s_vac;
- s_imp is a stated input;
- the Example sheet works through one parcel.

Recalculated in LibreOffice, the workbook reproduces the Python fit to 4 decimals, and the
example parcel matches to the cent ($127,452.11). The Method sheet gives the yearly rebuild steps: one row per parcel for its latest valid sale, room for up to 50,000 sales, and vacant sales kept in per-class blocks. A Checks sheet flags any rebuild that falls outside the formulas' ranges. RateTable shows which towns are too thin to set their own rate.

## 2. Validation: held-out vacant sale prices

**Gate set** (the vacant-sale model's own held-out test sales; LYCD fitted without them):

| Class | Basis | n | Median value ÷ sale price | Median error | COD | Log-correlation |
|---|---|---|---|---|---|---|
| Residential | LYCD (s_vac) | 60 | 0.72 | 58.5% | 55.6 | 0.549 |
| | Vacant-sale model | 60 | 0.68 | 54.5% | 46.2 | 0.574 |
| | Assessor land ÷ CLR | 60 | 1.02 | 45.1% | 44.2 | 0.680 |
| Farm | LYCD | 18 | 1.01 | **23.0%** | 21.9 | 0.771 |
| | Vacant-sale model | 18 | 0.66 | 35.9% | 31.3 | 0.818 |
| | Assessor (Clean & Green use value) | 18 | 0.11 | 88.8% | 54.2 | 0.573 |

**All valid vacant sales** (LYCD out-of-fold):

| Class | Basis | n | Median value ÷ sale price | Median error | COD | Log-correlation |
|---|---|---|---|---|---|---|
| Residential | LYCD | 337 | 0.90 | 55.1% | 53.3 | 0.688 |
| | Assessor land ÷ CLR | 337 | 0.88 | 52.7% | 54.9 | 0.695 |
| | Kolbe–Yatchew calibrated (in-sample) | 288 | 0.74 | 53.5% | 52.7 | 0.563 |
| | Kolbe–Yatchew town table (in-sample) | 337 | 0.86 | 53.3% | 55.1 | 0.708 |
| Farm | LYCD | 94 | 0.88 | 40.6% | 36.8 | 0.398 |
| | Assessor (Clean & Green) | 94 | 0.08 | 92.4% | 68.9 | 0.467 |

- **Farm passes clearly.**
- **Residential failed its preset gate** (median error 55% or less, within 5 points of the
  vacant-sale model). However, the benchmark the gate was built on no longer reproduces:
  - The August report had the assessor at 65.4% off. On today's sales (the cleaned-up
    valid-sale list from August 18) it is 45–53% off.
  - Resampling the 60 gate sales gives 90% intervals for LYCD's median error minus the
    other bases' of [−8.6, +13.1] points against the vacant-sale model and [−2, +24]
    against the assessor.
  - **All three residential bases are statistically tied.** Sixty vacant sales can no
    longer tell them apart.
  - The user accepted LYCD for residential on 2026-12-14, with the two-share decision
    above.
**LYCD by fallback level and lot size** (all valid vacant sales, out-of-fold). Lot
quintiles are the universe's lot-size quintiles for the class.

| Class | Group | n | Median error | Median value ÷ sale price |
|---|---|---|---|---|
| Residential | own town rate | 336 | 55.2% | — |
| | school-district rate | 1 | 26.6% | — |
| | lot Q1 (smallest) | 46 | 83.6% | 1.79 |
| | lot Q2 | 29 | 83.7% | 1.73 |
| | lot Q3 | 26 | 48.3% | 1.17 |
| | lot Q4 | 52 | 58.3% | 0.89 |
| | lot Q5 (largest) | 184 | 50.8% | 0.74 |
| Farm | own town rate | 46 | 40.2% | — |
| | school-district rate | 45 | 44.3% | — |
| | county rate | 3 | 19.5% | — |
| | lot Q1 (smallest) | 16 | 66.6% | 1.57 |
| | lot Q2 | 22 | 40.2% | 0.92 |
| | lot Q3 | 16 | 54.4% | 0.91 |
| | lot Q4 | 31 | 33.2% | 0.73 |
| | lot Q5 (largest) | 9 | 31.6% | 0.70 |

- **Large lots are undervalued, not overvalued,** in both classes (0.70–0.74). So the
  spec's "overvalues large lots" failure does not occur. The power curve is, if anything,
  slightly too flat at the top.
- **Small lots are overvalued** (1.57–1.79). Small infill lots that sell are often slivers
  or unbuildable.
- **Farm parcels on school-district rates do almost as well as those on town rates**
  (44.3% vs 40.2%).
- **At s_imp,** values on vacant sales run about 2.25× sale price by design. COD and
  correlation are unchanged.

## 2a. Independent checks of the two residential shares (added 2026-12-15)

These are the checks the OpenAVMKit group treats as the "silver standard": land prices taken from lots that actually got built on, and from new construction. Script: `_land_silver_checks.py`; output: `out/land/land-silver-checks.json`. Medians with bootstrap 95% ranges.

**Lots sold, then built on.** These are residential sales whose current house was built in a year after the sale. At the time of sale the parcel was a vacant lot, or a house about to be cleared. Two sales priced above the town median house were dropped as probable sales of homes under construction, leaving 21.

| | n | Price ÷ town median house | LYCD land at the vacant share (0.089) ÷ price | LYCD land at the improved share (0.218) ÷ price |
|---|---|---|---|---|
| Lots that got built on | 21 | 0.44 (0.37–0.66) | 0.46 (0.31–0.48) | **1.14 (0.76–1.18)** |
| Lots still vacant today | 337 | 0.17 (0.15–0.19) | **0.91 (0.79–1.05)** | 2.25 |

Lots that went on to be built on sold for about 2.6× what still-vacant lots fetch, relative to their town. That difference holds after the size curve is applied. The improved share prices them about right, and the vacant share prices them at less than half.

This is direct evidence for the two-share explanation. The vacant-sale pool is dominated by lots that don't get developed: unbuildable, odd, surplus or held land. A buildable lot is worth roughly the land under a home.

This also answers the "same rate for vacant and improved land" position (Lars, OpenAVMKit Discord, 5/28/26), with a qualification: it holds for buildable lots, not for the vacant-sale pool as a whole.

Caveats:
- 21 sales is a small sample.
- Some of these may be teardowns whose price includes an old house, or parcels whose recorded year built reflects a rebuild. Either would push the prices up.
- With only one assessment snapshot, a true teardown can't be told apart from a lot sale.

**New construction.** These are 111 valid sales of homes built in the sale year or the year before (median $508k, 2,315 sq ft).

| Assumed building cost per sq ft | Land ÷ price | Land ÷ LYCD land at the improved share | Share with negative land |
|---|---|---|---|
| $150 | 0.30 | 1.66 | 5% |
| $162 (NAHB 2024 national, construction only) | 0.24 | 1.36 | 5% |
| $180 | 0.16 | 0.92 | 15% |
| $200 | 0.06 | 0.38 | 32% |

Read the other way:
- The improved share puts land at 17% of a new home's price, which implies a building cost of $176/sq ft (range $171–186).
- The vacant share puts land at 7%, which implies $199/sq ft (range $193–211).

NAHB's 2024 national survey puts the finished lot at 13.7% of the sales price, with construction-only cost of about $162/sq ft. Overhead, financing, commission and builder profit add roughly another 22% of the price.

The result depends heavily on the building cost assumed, and there is no Berks residential cost table. So this test can't pick between the shares. Both are plausible, and the improved share sits slightly closer to the national lot share.

**Net.** Neither check contradicts the 25% anchor, and the built-on-lot check supports it directly. It also flags a possible weakness in the vacant share: a *buildable* vacant lot valued at 0.089 is probably undervalued by about half. Telling buildable from unbuildable vacant lots needs zoning (minimum lot size, frontage) data that this run doesn't have. This is the next refinement if vacant-lot bills matter in the LVT discussion.

## 3. Problems in the 1994 split: before and after

| Problem | Before | With LYCD |
|---|---|---|
| Improved parcels with a degenerate assessor split (100% land or 100% building), all classes | 292 | All 206 residential and farm ones now have a market land value. The 86 in other classes (45 commercial, 35 exempt, 4 unknown, 2 industrial) are unchanged. |
| Residential improved parcels with assessor land ≤ $0 (condo-style) | 52 | All 52 have positive land; median $24,876 |
| Residential land share of improved value | assessor 29.7% | 25.0% (by construction) |
| Farm land share of improved value | assessor 24.2% (Clean & Green) | 49.7% (market) |
| Improved parcels where LYCD land exceeds the modeled total (land capped at the total) | — | residential 335 of 122,362; farm 67 of 5,028 |
| 1 Deka Rd (industrial, $0 improvements) | — | Unchanged: out of scope |

Checked: the condo-style parcels have their own small lots (median about 870 sq ft). They
are not copies of a parent lot.

## 4. Vacant-land guard and county scorecard

`_guard_predictions.py` v11 sets residential (7,745) and farm (2,057) vacant parcels to
their LYCD land value. Farm was excluded before, because its assessor land is the Clean &
Green value. Every other group has 0 changed rows (checked against a backup).

| | Before | After |
|---|---|---|
| Residential guarded total | $42,504M | $42,565M |
| Farm guarded total | $6,820M | $6,440M |

**Scorecard** (`_assessment_scorecard.py`, all valid sales):

| Class | COD | PRB |
|---|---|---|
| Residential | 13.01 → 13.57 | −0.083 → −0.148 |
| Farm | 24.67 → 33.89 | −0.380 → −0.542 |

Other classes are identical. On vacant-parcel sales only:

| Class | Value ÷ sale price | COD |
|---|---|---|
| Residential | 0.876 → 0.913 | 54.9 → 53.5 |
| Farm | 1.119 → 0.906 | 18.8 → 38.6 |

**The farm change is a trade-off, not a free win.** On the main farm model's own held-out
vacant sales (n=19), with LYCD fitted out-of-fold so neither side saw these sales:

| Farm vacant value | Median value ÷ sale price | Median error | COD | Log-correlation |
|---|---|---|---|---|
| Old (main farm model) | 1.56 | 58.1% | 24.6 | 0.649 |
| LYCD | 1.07 | 26.5% | 30.1 | 0.788 |

- **LYCD fixes the level.** The old model priced vacant farmland about 56% above what it
  sells for.
- **LYCD is less uniform.** COD rises from 24.6 to 30.1. Across all 94 farm vacant sales
  its out-of-fold COD is 36.8, which matches the post-guard vacant-subset COD of 38.6.
- **Part of the farm scorecard's COD rise (24.67 → 33.89) is real.** Part comes from the
  "before" figures including sales the main model trained on.

An earlier draft of this report called the farm worsening purely an in-sample artifact.
That compared in-sample LYCD values and was wrong.

The residential PRB moved further toward regressivity: −0.083 before, −0.148 after. Both
values are already outside IAAO's ±0.05 band. The move comes from re-pricing the 337
vacant-parcel sales, about 1.8% of the residential sample. Re-check it on the next full
model run.

## 5. LVT: pure land value tax with LYCD land (S4L, S4Ls)

`_lvt_shift.py` adds two scenarios:
- **S4L:** LYCD land for residential and farm; vacant residential and farm parcels valued
  at their LYCD land.
- **S4Ls:** the same land split, but vacant parcels keep the old modeled value. This
  isolates the effect of the land split alone.

Both are revenue-neutral on the school + county stack ($774.7M), with Clean & Green held
out. The aggregate land share on the S4L basis is 32.0%.

Median % change in bill vs today, with the share paying less in parentheses (this run,
same model values for every scenario):

| Lens | S4 assessor split | S4v vacant model | S4k K–Y | **S4L LYCD** | S4Ls (split only) |
|---|---|---|---|---|---|
| SVI Q5 (most vulnerable) | +16.8% (35%) | −31.3% (77%) | −33.9% (76%) | **+0.7% (49%)** | −0.9% (51%) |
| SVI Q1 (least vulnerable) | +0.0% (49%) | −1.1% (53%) | −34.5% (76%) | **−5.9% (55%)** | −7.6% (57%) |
| Reading SD | +14.7% (38%) | −37.4% (80%) | −32.1% (77%) | **+1.8% (48%)** | +0.2% (50%) |
| Rest of county | +3.8% (42%) | −5.4% (58%) | −34.6% (76%) | **−6.9% (57%)** | −8.5% (58%) |
| Tenant-occupied | +18.3% (32%) | +0.0% (49%) | −7.9% (54%) | **+5.4% (39%)** | +4.1% (40%) |
| Homesteads | +0.0% (48%) | −10.4% (67%) | −39.6% (87%) | **−11.9% (63%)** | −13.4% (65%) |
| Residential | +6.6% (43%) | −12.3% (67%) | −38.0% (84%) | **−9.5% (60%)** | −11.0% (61%) |
| Vacant | +241.5% (4%) | +279.3% (4%) | +561.9% (3%) | **+223.0% (5%)** | +285.8% (4%) |
| Commercial | +76.2% (26%) | +113.3% (21%) | +234.0% (11%) | **+111.3% (21%)** | +107.5% (21%) |
| Industrial | −35.4% (61%) | −25.0% (56%) | +16.8% (44%) | **−23.1% (57%)** | −24.6% (57%) |
| Apartment | −49.7% (71%) | −42.4% (67%) | +1.5% (50%) | **−40.0% (67%)** | −41.2% (68%) |

**Reading the table**
- **The equity story changes again.** On LYCD land, pure LVT is roughly **neutral** for
  the most vulnerable quintile and for Reading SD. It is not the strongly progressive
  shift that the vacant-model and K–Y bases showed, and not the regressive one the 1994
  split showed.
  - Homesteads and residential still come out ahead.
  - Tenant-occupied parcels pay more (+5.4%).
  - A likely cause, not tested: LYCD gives every lot in a town the same rate curve, so it
    removes the within-town land variation that the market bases priced into Reading's
    small lots.
- **The vacant-lot valuation choice barely moves the residential and equity lenses, but
  matters a lot to vacant-land owners.**
  - The S4L-to-S4Ls gap is 1–2 points on the SVI, Reading, tenant, homestead and
    residential lenses.
  - On the vacant lens it is 63 points: +223.0% vs +285.8%.
  - For non-Clean & Green vacant residential and farm parcels, the tax base is $473M
    under LYCD vs $771M on the old model value. Total bills are $22.5M vs $35.4M; today
    they are $5.4M.
- **These lenses are a fresh run on the current models, not the August figures.** The S4,
  S4v and S4k columns differ from the August report, because the model values have been
  rebuilt since v6. Compare scenarios within this table only.
- **The land basis still decides the equity story.** On the most defensible and
  reproducible basis (LYCD), the headline is "homeowners gain, vulnerable areas break
  even, commercial and vacant land pay more." It is no longer "vulnerable areas gain
  most."

## 6. Limitations

- **Residential vacant-sale evidence cannot tell the methods apart.** LYCD, the vacant-sale
  model and the assessor are tied on 60 held-out sales. The residential level (25%) is
  anchored to the Kolbe–Yatchew and vacant-sale-model estimates, not observed directly.
- **No outlier trimming** of vacant sales, so the Excel LINEST equals the Python fit.
- **s_imp is a stated number in the workbook.** Solving it needs every parcel's modeled
  value, which the workbook doesn't carry. Clipping at the parcel's total moves it by less
  than 1%.
- **Farm trade-off.** LYCD fixes the level of vacant farmland (1.56× → 1.07× sale price) but is less uniform (COD 24.6 → 30.1 on held-out sales).
- **Farm is thin.** 94 vacant sales, 18 on the gate set, and most parcels on school-district
  or county rates.
- **Site improvements are taxed as land on developed lots** (the two-share design). A
  pure-LVT purist would separate them.
- The scorecard's residential PRB moved from −0.083 to −0.148. Re-check it after the next
  full model run.
- Municipal mills are still missing (school + county only), as in the August report.

## Reproduce (repo root, `PYTHONIOENCODING=utf-8`)

```
python -m pytest notebooks/pipeline/data/us-pa-berks2/test_lycd_core.py -q   # 16 tests
python notebooks/pipeline/data/us-pa-berks2/_lycd_land.py          # table, values, ladder
python notebooks/pipeline/data/us-pa-berks2/_lycd_workbook.py      # workbook + recalc check
python notebooks/pipeline/data/us-pa-berks2/_guard_predictions.py  # guard v11
python notebooks/pipeline/data/us-pa-berks2/_assessment_scorecard.py
python notebooks/pipeline/data/us-pa-berks2/_lvt_shift.py          # S4L / S4Ls + out/lvt/lycd-lens-summary.csv (§5 table)
```

Backups of the pre-LYCD state are saved as `*.pre-lycd.*` next to each output, and as
`_lvt_shift.pre-lycd.py`.
