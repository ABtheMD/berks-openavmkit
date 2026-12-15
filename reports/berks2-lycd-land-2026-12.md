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
- **b** (size exponent) comes from one straight-line fit on valid vacant sales:
  ln(price / T) against ln(lot / L).
- **s_vac** (vacant-lot share) is fitted at that b, separately for **built-up** vacant lots
  (more than 40 residential parcels, itself included, within 250 m) and **other** vacant
  lots. Each share is the exponential of the average of ln(price / T) − b × ln(lot / L)
  over that group's vacant sales. This split was added 2026-12-15 (section 2a). Farm uses
  one share.
- **s_imp** (land under a house) is set so that residential land totals 25% of improved
  market value.

| Class | Improved sales | Rate cells | Vacant sales | b | s_vac, other | s_vac, built-up | s_imp |
|---|---|---|---|---|---|---|---|
| Residential | 18,622 | 93 | 337 (115 built-up) | 0.496 | 0.1066 | 0.0621 | 0.2182 |
| Farm | 312 | 58 | 94 | 0.589 | 0.4385 | 0.4385 | 0.4385 (one share) |

Before the density split, residential used a single vacant share of 0.0887.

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
- a vacant lot uses s_vac, the share its own market supports, which is lower in built-up
  areas.

Both use the same town table and the same size curve. The fitted exponent of about 0.5
means doubling a lot adds about 41% to its land value, not 100%.

**How rates fall back.**
- Residential: 130,039 of 130,107 parcels get their own town's rate, 65 use their school
  district's, and 3 use the county's.
- Farm: 3,123 parcels use their town's rate, 3,627 their school district's, and 335 the
  county's. Few towns have 10 farm sales.

**Rebuilding it.** `reports/berks2-lycd-rate-table.xlsx` holds every rate as a live
formula over the sales:
- `MEDIAN(IF)` per cell, `LINEST` for b, and `AVERAGEIFS` over the VacantSales residuals
  for the two residential vacant shares (the neighbour count is a data column);
- s_imp is a stated input;
- the Example sheet works through one parcel.

Recalculated in LibreOffice, the workbook reproduces the Python fit to 4 decimals, and the
example parcel matches to the cent ($127,452.11), and the two residential vacant shares match to 4 decimals. The Method sheet gives the yearly rebuild steps: one row per parcel for its latest valid sale, room for up to 50,000 sales, and vacant sales kept in per-class blocks. A Checks sheet flags any rebuild that falls outside the formulas' ranges. RateTable shows which towns are too thin to set their own rate.

## 2. Validation: held-out vacant sale prices

**Gate set** (the vacant-sale model's own held-out test sales; LYCD fitted without them):

| Class | Basis | n | Median value ÷ sale price | Median error | COD | Log-correlation |
|---|---|---|---|---|---|---|
| Residential | LYCD (s_vac, density split) | 60 | 0.78 | **51.4%** | 46.9 | 0.572 |
| | LYCD, single vacant share (2026-12-14) | 60 | 0.72 | 58.5% | 55.6 | 0.549 |
| | Vacant-sale model | 60 | 0.68 | 54.5% | 46.2 | 0.574 |
| | Assessor land ÷ CLR | 60 | 1.02 | 45.1% | 44.2 | 0.680 |
| Farm | LYCD | 18 | 1.01 | **23.0%** | 21.9 | 0.771 |
| | Vacant-sale model | 18 | 0.66 | 35.9% | 31.3 | 0.818 |
| | Assessor (Clean & Green use value) | 18 | 0.11 | 88.8% | 54.2 | 0.573 |

**All valid vacant sales** (LYCD out-of-fold):

| Class | Basis | n | Median value ÷ sale price | Median error | COD | Log-correlation |
|---|---|---|---|---|---|---|
| Residential | LYCD (density split) | 337 | 0.92 | **51.2%** | 51.4 | 0.708 |
| | LYCD, single vacant share | 337 | 0.90 | 55.1% | 53.3 | 0.688 |
| | Assessor land ÷ CLR | 337 | 0.88 | 52.7% | 54.9 | 0.695 |
| | Kolbe–Yatchew calibrated (in-sample) | 288 | 0.74 | 53.5% | 52.7 | 0.563 |
| | Kolbe–Yatchew town table (in-sample) | 337 | 0.86 | 53.3% | 55.1 | 0.708 |
| Farm | LYCD | 94 | 0.88 | 40.6% | 36.8 | 0.398 |
| | Assessor (Clean & Green) | 94 | 0.08 | 92.4% | 68.9 | 0.467 |

- **Farm passes clearly.**
- **With the density split, residential now passes its preset gate** (51.4%: under 55% and
  within 5 points of the vacant-sale model's 54.5%). The assessor is still lowest on this
  small set (45.1%). The notes below describe the single-share run of 2026-12-14.
- **Residential (single share) failed its preset gate** (median error 55% or less, within 5 points of the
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
| Residential | own town rate | 336 | 51.2% | 0.91 |
| | school-district rate | 1 | 50.0% | 0.50 |
| | built-up vacant lots | 115 | 53.2% | 0.95 |
| | other vacant lots | 222 | 48.8% | 0.88 |
| | lot Q1 (smallest) | 46 | 63.7% | 1.27 |
| | lot Q2 | 29 | 64.1% | 1.39 |
| | lot Q3 | 26 | 42.7% | 1.04 |
| | lot Q4 | 52 | 54.6% | 0.96 |
| | lot Q5 (largest) | 184 | 46.0% | 0.85 |
| Farm | own town rate | 46 | 40.2% | — |
| | school-district rate | 45 | 44.3% | — |
| | county rate | 3 | 19.5% | — |
| | lot Q1 (smallest) | 16 | 66.6% | 1.57 |
| | lot Q2 | 22 | 40.2% | 0.92 |
| | lot Q3 | 16 | 54.4% | 0.91 |
| | lot Q4 | 31 | 33.2% | 0.73 |
| | lot Q5 (largest) | 9 | 31.6% | 0.70 |

- **Large lots are undervalued, not overvalued,** in both classes (0.70–0.85). So the
  spec's "overvalues large lots" failure does not occur. The power curve is, if anything,
  slightly too flat at the top.
- **Small lots are overvalued** (residential 1.27–1.39 after the density split, 1.73–1.79
  before; farm 1.57). Small infill lots that sell are often slivers, side lots or rowhouse
  gap lots.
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

**Net.** Neither check contradicts the 25% anchor, and the built-on-lot check supports it directly. It also raised a question: would a *buildable* vacant lot valued at 0.089 be undervalued by about half?

**Buildable-lot test: negative (added 2026-12-15).** Script: `_buildable_check.py`. Every vacant residential lot was classed as buildable if it passes all five tests below; the limits come from the improved residential parcels.
- lot at least the 5th-percentile improved lot in its zoning district (district with at least 20 improved parcels, otherwise zoning category);
- slope no steeper than the 95th percentile of improved parcels (9.7°);
- rectangularity at least the 5th percentile of improved parcels (0.32);
- outside the A/AE flood zone;
- zoned R, AG or MU.

That classes 56% of the 7,745 vacant lots as buildable. On the 337 vacant sales:

| Vacant sales | n | Price ÷ town median house | LYCD land at the vacant share ÷ price |
|---|---|---|---|
| Buildable | 200 | 0.17 (0.14–0.20) | 0.80 (0.72–0.94) |
| Not buildable | 137 | 0.16 (0.13–0.20) | 1.08 (0.93–1.22) |

Buildable vacant lots sell for no more than the rest, about 17% of the town median house, against 44% for the lots that were later built on. Valuing them at the improved share would put them at about twice their sale prices. Physical buildability, as far as this data can measure it, does not explain the gap, so **no buildable share was added**. Only two individual tests mark clearly cheaper lots, both on small samples: undersized lots (n=19, 4% of the town median) and flood-zone lots (n=13, 8%).

The likely explanation is development readiness that this data can't see: lots sold with sewer, water and subdivision approval, as builders buy them, against raw land.

**What does separate vacant-sale prices is density.** Grouped by how many residential parcels lie within 250 m:

| Neighbouring parcels within 250 m | Vacant sales | Price ÷ town median house | Vacant share ÷ price | Vacant lots in the roll | LYCD land |
|---|---|---|---|---|---|
| 5 or fewer | 56 | 0.19 | 0.89 | 1,176 | $85.5M |
| 6–15 | 105 | 0.24 | 0.62 (0.48–0.76) | 1,939 | $118.9M |
| 16–40 | 61 | 0.17 | 0.83 | 1,430 | $66.9M |
| More than 40 | 115 | 0.07 | **1.36 (1.13–1.75)** | 3,200 | $87.5M |

The table shows two problems:
- **Built-up areas: vacant lots are overvalued by about a third.** These are Reading, Spring, Exeter and Muhlenberg (3,200 lots).
- **Semi-rural areas: vacant lots are undervalued by about 40%.**

The cause in built-up areas isn't established. Candidates are leftover strips and HOA open space in subdivisions, side lots sold to neighbours, blighted city lots, and the size curve being too generous to very small lots. This is the open refinement for the vacant share. It matters for LVT because over-valuing vacant lots in Reading would over-tax exactly the parcels the policy targets.

**Why built-up vacant lots sell cheaply (added 2026-12-15).** Scripts: `_dense_vacant_profile.py`, `_dense_vacant_fit.py`. Of the 115 vacant sales with more than 40 residential parcels within 250 m:
- **Median price $13,000.** Half are in Reading, mostly lots of 400–2,200 sq ft selling for $1,000–3,500: rowhouse gap lots.
- **Reading: 5% of the town median house.** The dense suburban lots in Spring, Exeter and Muhlenberg sell at 9%.
- **Side-lot purchases are the cheapest.** In 26% of these sales, the owner's mailing address is a home within 150 m. Those sold at 4% of the town median. Excluding them still leaves the rest overvalued by about a quarter (1.24).
- **The size curve is not the cause.** Within this group, price rises with lot size at a similar rate (exponent 0.57, against 0.39 elsewhere). The difference is a level shift: at the same relative lot size, built-up lots sell for about half as much relative to local houses.
- **Shape and multi-parcel deeds are not the cause.** Median rectangularity is 0.92, and none of these sales shares a deed with another parcel.

**A density-split vacant share fixes it.** Built-up is defined as more than 40 residential parcels within 250 m. The size curve stays at 0.496 and the improved share is unchanged; only the vacant share is fitted separately for the two groups, out of fold on the 337 vacant sales.

| Vacant share | Median error | COD | Median ratio, 5 or fewer neighbours | 6–15 | 16–40 | more than 40 |
|---|---|---|---|---|---|---|
| One share (0.089, current) | 55.1% | 53.3 | 0.88 | 0.63 | 0.87 | 1.36 |
| Two shares (0.107 other, 0.062 built-up) | **50.7%** | **50.6** | 1.07 | 0.75 | 0.97 | 0.93 |

The result holds whether built-up starts at 25, 40 or 60 neighbours (median error 50.5–51.2%). Splitting on Reading alone does less well (COD 52.1). Applying it would cut built-up vacant land by about 30%, from $87.5M to about $61M, and raise other vacant land by about 20%, from $271M to about $326M. That is a net increase of about $29M (+8%) across the 7,745 vacant lots. **Applied 2026-12-15** (the user approved it). See section 1 for the method, section 2 for validation, and section 5 for the LVT effect. On the county residential scorecard (all 18,959 residential sales) it moves COD from 13.57 to 13.41 and PRB from −0.148 to −0.132; land under homes and all farm values are unchanged.

## 2b. Out-of-time check: sales after the data pull (added 2026-12-15)

The modeled data ends with sales of 2026-06-26. The county's CAMA Master file was refreshed on
2026-11-09, so it holds 2,885 sales recorded after that date (through October). Every value below is
**frozen**: nothing was refit, so neither our models nor the assessor had seen these sales.

**Screening without state validation codes.** STEB codes for July onward are not published yet (the
county's monthly files end at June 2026). A stand-in screen replaces them:
- price at least $1,000, a single-parcel deed, and a buyer that isn't a government body, lender or
  conservation group;
- no shared surname between buyer and seller (the July owner), and no estate seller;
- for vacant lots: no building in the November file, and a price below the town's median home sale.
  New houses aren't assessed for months, so a builder's finished-home sale still looks vacant;
  65 such sales were dropped.

Tried on January–June 2026, where the STEB codes are known, the basic screen kept about 20%
non-market sales among improved homes and about 40% among vacant lots (mostly code 22 "other",
estates and related companies). That inflated every method's vacant-lot error by 10–30 points.
The screen uses no assessed or modeled value, so it shouldn't favour any one method.

| Sales after 2026-06-26 | n | Median error | Value ÷ price | COD | Correlation |
|---|---|---|---|---|---|
| Improved residential: model | 1,714 | **11.4%** | 1.01 | 11.4 | 0.484 |
| Improved residential: assessor | 1,714 | 17.1% | 0.95 | 17.1 | 0.491 |
| Vacant residential: LYCD | 30 | 61.2% | 1.21 | 65.8 | 0.596 |
| Vacant residential: vacant-sale model | 28 | 57.1% | 0.72 | 54.4 | 0.486 |
| Vacant residential: assessor | 30 | 66.2% | 0.76 | 61.9 | 0.274 |
| — built-up lots: LYCD | 13 | 110.5% | 2.11 | 86.5 | 0.543 |
| — other lots: LYCD | 17 | 44.4% | 1.19 | 49.2 | 0.370 |
| Vacant farm (all methods) | 4 | — | — | — | — |

**What it shows**
- **The improved-home model hasn't gone stale.** On sales it never saw, the error is 11.4%, against
  11.1% on the January–June sales it was trained on, and the value-to-price ratio is 1.01. Four
  months of market movement don't show up.
- **Vacant residential: the three methods are about level**, as on the held-out set: 57–66% error
  on 30 noisy sales. Against the same screen on January–June (LYCD 70%, vacant-sale model 64%,
  assessor 84%), none got worse.
- **Built-up lots are the one warning.** LYCD comes out at about twice the price on 13 sales,
  several of them $1,500–$2,200 Reading lots. Some of those are likely non-market; others are the
  gap lots that drove the density split. Too few, and too unscreened, to move the 0.062 share now.
- **Farm: 4 sales**, which can't support any conclusion.

**Next step.** Re-run this check once the county posts July–December STEB files, replacing the
stand-in screen with the real codes. A full refit isn't needed on this evidence.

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
same model values for every scenario; S4L re-run 2026-12-15 with the density-split vacant
share, which moved every lens except vacant by under 1 point):

| Lens | S4 assessor split | S4v vacant model | S4k K–Y | **S4L LYCD** | S4Ls (split only) |
|---|---|---|---|---|---|
| SVI Q5 (most vulnerable) | +16.8% (35%) | −31.3% (77%) | −33.9% (76%) | **+0.5% (49%)** | −0.9% (51%) |
| SVI Q1 (least vulnerable) | +0.0% (49%) | −1.1% (53%) | −34.5% (76%) | **−6.1% (56%)** | −7.6% (57%) |
| Reading SD | +14.7% (38%) | −37.4% (80%) | −32.1% (77%) | **+1.8% (48%)** | +0.2% (50%) |
| Rest of county | +3.8% (42%) | −5.4% (58%) | −34.6% (76%) | **−7.1% (57%)** | −8.5% (58%) |
| Tenant-occupied | +18.3% (32%) | +0.0% (49%) | −7.9% (54%) | **+4.5% (39%)** | +4.1% (40%) |
| Homesteads | +0.0% (48%) | −10.4% (67%) | −39.6% (87%) | **−11.9% (63%)** | −13.4% (65%) |
| Residential | +6.6% (43%) | −12.3% (67%) | −38.0% (84%) | **−9.6% (60%)** | −11.0% (61%) |
| Vacant | +241.5% (4%) | +279.3% (4%) | +561.9% (3%) | **+223.5% (7%)** | +285.8% (4%) |
| Commercial | +76.2% (26%) | +113.3% (21%) | +234.0% (11%) | **+111.4% (21%)** | +107.5% (21%) |
| Industrial | −35.4% (61%) | −25.0% (56%) | +16.8% (44%) | **−23.0% (57%)** | −24.6% (57%) |
| Apartment | −49.7% (71%) | −42.4% (67%) | +1.5% (50%) | **−40.1% (67%)** | −41.2% (68%) |

**Reading the table**
- **The equity story changes again.** On LYCD land, pure LVT is roughly **neutral** for
  the most vulnerable quintile and for Reading SD. It is not the strongly progressive
  shift that the vacant-model and K–Y bases showed, and not the regressive one the 1994
  split showed.
  - Homesteads and residential still come out ahead.
  - Tenant-occupied parcels pay more (+4.5%).
  - A likely cause, not tested: LYCD gives every lot in a town the same rate curve, so it
    removes the within-town land variation that the market bases priced into Reading's
    small lots.
- **The vacant-lot valuation choice barely moves the residential and equity lenses, but
  matters a lot to vacant-land owners.**
  - The S4L-to-S4Ls gap is 1–2 points on the SVI, Reading, tenant, homestead and
    residential lenses.
  - On the vacant lens it is 62 points: +223.5% vs +285.8%.
  - For non-Clean & Green vacant residential and farm parcels, the tax base is $489M
    under LYCD vs $771M on the old model value ($473M before the density split). Total bills
    are $23.2M vs $35.4M; today they are $5.4M.
  - The density split moves vacant-lot bills between areas. Built-up vacant residential
    lots (3,200) have a median S4L bill of $683, against $127 today; other vacant
    residential lots (4,545) have $2,175, against $387. In Reading SD (992 vacant
    residential lots, 97% built-up) the median goes from $90 today to $281. Built-up lots'
    land, and so their LVT base, is about 30% lower than under the single share; other
    vacant lots' is about 20% higher.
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
python -m pytest notebooks/pipeline/data/us-pa-berks2/test_lycd_core.py -q   # 27 tests
python notebooks/pipeline/data/us-pa-berks2/_lycd_land.py          # table, values, ladder
python notebooks/pipeline/data/us-pa-berks2/_lycd_workbook.py      # workbook + recalc check
python notebooks/pipeline/data/us-pa-berks2/_guard_predictions.py  # guard v11
python notebooks/pipeline/data/us-pa-berks2/_assessment_scorecard.py
python notebooks/pipeline/data/us-pa-berks2/_lvt_shift.py          # S4L / S4Ls + out/lvt/lycd-lens-summary.csv (§5 table)
python notebooks/pipeline/data/us-pa-berks2/_fresh_sales_test.py   # 2b; needs in/refresh-2026-12/ pull
```

Backups of the pre-LYCD state are saved as `*.pre-lycd.*` next to each output, and as
`_lvt_shift.pre-lycd.py`.
