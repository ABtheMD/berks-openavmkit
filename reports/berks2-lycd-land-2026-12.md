# Berks County LYCD Land Values: residential and farm (2026-12-14)

**What this is.** A "Least You Can Do" (LYCD) land value for every residential and farm
parcel in Berks County, built from sales by formulas that the assessor's office can
rebuild from its own sales in a spreadsheet. It feeds the vacant-land guard and the LVT
shift analysis.

**Revised 2026-12-15: residential land now uses a neighbourhood price, not a town price**
(section 2c). The town rate table made land values jump at town borders. Sections 1, 2, 3,
4 and 5 show the current version; sections 2a and 2b keep the town-table figures where
they were measured, with the neighbourhood re-runs added.

- Spec: `docs/superpowers/specs/2026-12-14-berks2-lycd-land-design.md`
- Plan: `docs/superpowers/plans/2026-12-14-berks2-lycd-land.md`
- Workbook: `reports/berks2-lycd-rate-table.xlsx`

Commercial, industrial, apartment and exempt parcels keep the assessor's land values.

## 1. Method (for the assessor)

```
land = share × T × (lot / L) ^ b
```

**Residential** (since 2026-12-15, section 2c):
- **T**: the median time-adjusted price of the **50 valid improved residential sales nearest
  the parcel** (straight-line distance between parcel centroids). Those 50 sales are also
  the parcel's comparables.
- **L**: one county figure, the median lot of all valid improved residential sales
  (8,276 sq ft).

**Farm** (unchanged):
- **T**: the median price of valid improved farm sales in the parcel's town; **L**: the
  median lot of those sales.
- A town with fewer than 10 sales uses its school district's T and L, and failing that,
  the county's.

**Both classes:**
- **b** (size exponent) and **s_vac** (vacant-lot share) come from one straight-line fit
  on valid vacant sales: ln(price / T) against ln(lot / L).
- **s_imp** (land under a house) is set so that residential land totals 25% of improved
  market value. Farm uses one share for everything.
- Vacant parcels use s_vac. Land under improved parcels uses s_imp, capped at the parcel's
  total value.

| Class | Improved sales | T from | Vacant sales | b | s_vac | s_imp |
|---|---|---|---|---|---|---|
| Residential | 18,622 | 50 nearest sales | 337 | 0.366 | 0.0839 | 0.1843 |
| Farm | 312 | town table (58 cells) | 94 | 0.589 | 0.4385 | 0.4385 (one share) |

The town-table version (2026-12-14 to 2026-12-15) used b = 0.496, s_imp = 0.2182, and
vacant shares of 0.1066 (other) and 0.0621 (built-up).

**Why two residential shares.** Vacant Berks lots sell for about 16% of the local median
house. Fitted on vacant sales alone, land under homes would come to about 10% of their
value. The evidence for land under a house points higher:
- the vacant-sale model applied to improved parcels: 25.0%. It is trained on the same kind
  of vacant sales as LYCD, but prices a house's lot from that lot's own features and
  location;
- lots that were sold and then built on: about 20% (range about 19–28%; section 2a);
- new construction: about 20% at an assumed $176/sq ft building cost, but 6–30% across
  $150–200 (section 2a);
- the assessor's 1994 split: 30%.

The 25% level is a judgement inside that 20–30% range, closest to the vacant-sale model.
A developed lot carries utilities, septic, driveway and approvals that a raw lot does
not, so land under a house uses s_imp and a vacant lot uses s_vac, the share its own
market supports.

**Correction (2026-12-15).** Earlier versions also cited "calibrated Kolbe–Yatchew
(25.2%)" as a second method agreeing on 25%. That figure was the LVT run's land share
across all property classes, not a residential share. On homes, calibrated Kolbe–Yatchew
gives 10–12%: it is scaled to vacant-lot sales, so it lands at the raw-lot level, not
independently of it. Uncalibrated Kolbe–Yatchew gives about 50% (level form, with 10,800
parcels capped at 100%) or 99% (log form), neither usable. It is no longer cited as
support for the level.

**Why one county lot size.** With L fixed for the county, land rises with lot size at the
same rate everywhere: doubling a lot adds about 29% to its land value (b = 0.37). Under the
town table, L was each town's median lot. A borough's small median lot then priced its edge
parcels' land well above that of the same-sized lots across the border (section 2c).

**The density split is no longer used.** It was added on 2026-12-15 because built-up
vacant lots came out 1.36× their sale prices under the town table. With the neighbourhood
price, one vacant share does better (out-of-fold error 44.6% vs 45.5%) and is less biased
by density (0.97 built-up, 0.89 other, against 1.09 and 0.83 with the split).

**Rebuilding it.** `reports/berks2-lycd-rate-table.xlsx` holds every rate as a live
formula over the sales:
- **Residential T**: each vacant sale's 50 nearest sales are found by formula. The
  distance to every sale comes from the latitude and longitude columns, `SMALL` picks the
  50th-nearest distance, and `MEDIAN(IF)` takes the prices within it.
- **Farm T and L, and the county L**: `MEDIAN(IF)` per cell on the RateTable sheet.
- **b and s_vac**: `LINEST` on the Calibration sheet. s_imp is a stated input.
- **Example sheet**: works one parcel through, including its own 50-nearest-sales T.

Recalculated in LibreOffice, the workbook reproduces the Python b and shares to 4
decimals, and the example parcel to the cent ($217,440.21). The Method sheet gives the
yearly rebuild steps: one row per parcel for its latest valid sale, with the parcel
centroid's coordinates, and room for up to 50,000 sales. A Checks sheet flags any rebuild
that falls outside the formulas' ranges.

**Land comp grid (CompGrid sheet, added 2026-12-15).** Type any residential or farm parcel
key into B3 and the sheet shows:
- the parcel's LYCD land, rebuilt from the sheets above;
- the 5 nearest valid vacant sales of the same class (the parcel's own sale excluded),
  each adjusted to the parcel: sale price × location (parcel T ÷ comp T) × size
  ((parcel lot ÷ comp lot)^b) × developed site (s_imp ÷ s_vac = 2.2 when the parcel has a
  house, 1 for a vacant lot), with their median, low and high;
- for a residential parcel, the 50 home sales whose median is its T, with distances.

A Parcels sheet holds the inputs for all 137,192 parcels with a usable lot and centroid,
plus Python's values for checking. Recalculated in LibreOffice, the grid reproduces
Python's comps and adjusted values exactly for a residential and a farm test parcel. It
makes the workbook 13 MB, up from 1.4 MB.

How well the comps support LYCD, over every parcel (`_lycd_comp_support.py`):

| Parcels | Count | LYCD ÷ median adjusted comp | Within 0.67–1.5× | Inside the 5 comps' range | Typical comp distance | Comp spread (high ÷ low) |
|---|---|---|---|---|---|---|
| Residential, improved | 122,362 | 0.87 | 75% | 95% | 1.9 km | 7.6× |
| Residential, vacant | 7,745 | 0.90 | 71% | 95% | 2.0 km | 7.7× |
| Farm, improved | 5,028 | 0.89 | 72% | 91% | 4.6 km | 3.8× |
| Farm, vacant | 2,057 | 0.89 | 75% | 92% | 4.5 km | 3.9× |

LYCD sits inside its own comps' range for over 90% of parcels and typically about 10%
below their median, as expected when the share is fitted on all vacant sales at once.
The spread is the caution: five adjusted vacant sales typically differ by 4–8× between
low and high, so the grid supports the LYCD value as a range, not a point. About 3–6% of
parcels fall outside half to double their comps' median. In Reading LYCD runs about a
quarter below its comps (0.76), within that spread; it is worth watching alongside the
section 2b caution. The farm test parcel above is one of the misfits: LYCD $365,286
against a $78,587 comp median.

## 2. Validation: held-out vacant sale prices

**Gate set** (the vacant-sale model's own held-out test sales; LYCD fitted without them):

| Class | Basis | n | Median value ÷ sale price | Median error | COD | Log-correlation |
|---|---|---|---|---|---|---|
| Residential | **LYCD, neighbourhood price** | 60 | 0.75 | **45.9%** | 44.0 | 0.603 |
| | LYCD, town table + density split | 60 | 0.78 | 51.4% | 46.9 | 0.572 |
| | LYCD, town table, single share | 60 | 0.72 | 58.5% | 55.6 | 0.549 |
| | Vacant-sale model | 60 | 0.68 | 54.5% | 46.2 | 0.574 |
| | Assessor land ÷ CLR | 60 | 1.02 | 45.1% | 44.2 | 0.680 |
| Farm | LYCD | 18 | 1.01 | **23.0%** | 21.9 | 0.771 |
| | Vacant-sale model | 18 | 0.66 | 35.9% | 31.3 | 0.818 |
| | Assessor (Clean & Green use value) | 18 | 0.11 | 88.8% | 54.2 | 0.573 |

**All valid vacant sales** (LYCD out-of-fold):

| Class | Basis | n | Median value ÷ sale price | Median error | COD | Log-correlation |
|---|---|---|---|---|---|---|
| Residential | **LYCD, neighbourhood price** | 337 | 0.90 | **44.6%** | 44.2 | 0.731 |
| | LYCD, town table + density split | 337 | 0.92 | 51.2% | 51.4 | 0.708 |
| | LYCD, town table, single share | 337 | 0.90 | 55.1% | 53.3 | 0.688 |
| | Assessor land ÷ CLR | 337 | 0.88 | 52.7% | 54.9 | 0.695 |
| | Kolbe–Yatchew calibrated (in-sample) | 288 | 0.74 | 53.5% | 52.7 | 0.563 |
| Farm | LYCD | 94 | 0.88 | 40.6% | 36.8 | 0.398 |
| | Assessor (Clean & Green) | 94 | 0.08 | 92.4% | 68.9 | 0.467 |

- **Both classes pass their preset gates.** Residential: 45.9%, under 55% and within 5
  points of the vacant-sale model (54.5%).
- **Residential LYCD now ties the assessor on the held-out 60** (45.9% vs 45.1%) and beats
  every other basis on all 337 sales (44.6% vs the assessor's 52.7%).
- **Sixty sales still can't separate the methods.** On the town-table version, resampling
  gave 90% intervals 21–26 points wide for the differences between bases.
- **History.** The town-table single share failed the gate (58.5%) on 2026-12-14. The
  user accepted it with the two-share decision, then the density split brought it to
  51.4%. The August report's "assessor 65.4%" benchmark no longer reproduces on today's
  valid-sale list (45–53%).

**LYCD by group** (all valid vacant sales, out-of-fold). Lot quintiles are the universe's
lot-size quintiles for the class.

| Class | Group | n | Median error | Median value ÷ sale price |
|---|---|---|---|---|
| Residential | built-up vacant lots (more than 40 residential parcels within 250 m) | 115 | 54.9% | 0.97 |
| | other vacant lots | 222 | 42.6% | 0.89 |
| | lot Q1 (smallest) | 46 | 55.5% | 0.79 |
| | lot Q2 | 29 | 69.9% | 1.21 |
| | lot Q3 | 26 | 33.2% | 1.09 |
| | lot Q4 | 52 | 50.6% | 1.09 |
| | lot Q5 (largest) | 184 | 42.0% | 0.86 |
| Farm | own town rate | 46 | 40.2% | — |
| | school-district rate | 45 | 44.3% | — |
| | county rate | 3 | 19.5% | — |
| | lot Q1 (smallest) | 16 | 66.6% | 1.57 |
| | lot Q2 | 22 | 40.2% | 0.92 |
| | lot Q3 | 16 | 54.4% | 0.91 |
| | lot Q4 | 31 | 33.2% | 0.73 |
| | lot Q5 (largest) | 9 | 31.6% | 0.70 |

- **Residential has no strong bias by lot size or density any more.** Under the town table
  the smallest lots ran 1.27–1.39× their prices and built-up lots needed their own share.
- **Large lots are slightly undervalued** in both classes (0.70–0.86), so the spec's
  "overvalues large lots" failure does not occur.
- **Farm parcels on school-district rates do almost as well as those on town rates**
  (44.3% vs 40.2%).
- **At s_imp,** values on vacant sales would run about 2.2× sale price by design. COD and
  correlation are unchanged.

## 2a. Independent checks of the two residential shares (added 2026-12-15)

These are the checks the OpenAVMKit group treats as the "silver standard": land prices taken from lots that actually got built on, and from new construction. Script: `_land_silver_checks.py`; output: `out/land/land-silver-checks.json`. Medians with bootstrap 95% ranges.

**The tables in this section are for the town-table version.** Re-run on the neighbourhood
version (2026-12-15), the conclusions hold:
- Lots that got built on: the improved share prices them at 1.23× (0.89–1.32), the vacant
  share at 0.56×. Still-vacant lots: the vacant share prices them at 0.90×.
- New construction: the improved share puts land at 19.9% of a new home's price (implied
  building cost $176/sq ft); the vacant share at 9.1% ($196/sq ft). NAHB's national lot
  share is 13.7%.
- The density findings below led to the density split, which the neighbourhood price
  has since made unnecessary (section 2c).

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

The result holds whether built-up starts at 25, 40 or 60 neighbours (median error 50.5–51.2%). Splitting on Reading alone does less well (COD 52.1). Applying it would cut built-up vacant land by about 30%, from $87.5M to about $61M, and raise other vacant land by about 20%, from $271M to about $326M. That is a net increase of about $29M (+8%) across the 7,745 vacant lots. **Applied 2026-12-15** (the user approved it), **then retired the same day** when the neighbourhood price removed the built-up bias (section 2c). See section 1 for the method, section 2 for validation, and section 5 for the LVT effect. On the county residential scorecard (all 18,959 residential sales) it moves COD from 13.57 to 13.41 and PRB from −0.148 to −0.132; land under homes and all farm values are unchanged.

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
| Vacant residential: **LYCD, neighbourhood price** | 30 | 72.3% | 1.63 | 67.5 | 0.528 |
| — built-up lots | 13 | 79.6% | 1.72 | 82.4 | 0.309 |
| — other lots | 17 | 62.5% | 1.62 | 50.9 | 0.505 |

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

**The neighbourhood version does worse on these 30 sales** (re-run 2026-12-15; the rows
above the bold ones are the town-table values as measured). Its median error is 11 points
higher than the town table's (72.3% vs 61.2%), but the 90% resampling range runs from 8
points better to 39 points worse. On the 18 sales of $25,000 or more it is 61% vs 47%
(range −9 to +25). The gap comes from mid-sized rural lots, which the neighbourhood
version values about 1.5–2× higher. On STEB-valid sales such lots are not overvalued
(section 2: 0.86–1.09 by lot quintile, 0.89 for non-built-up lots). Twelve of the 30
sales are under $25,000 for lots of up to 6 acres. On those, both LYCD versions and the
vacant-sale model come out 4.5–5.7× the price, and they are probably what the stand-in
screen leaks. This is the first thing to check
when real codes arrive.

**Next step.** Re-run this check once the county posts July–December STEB files, replacing the
stand-in screen with the real codes. A full refit isn't needed on this evidence.

## 2c. Border smoothness and the neighbourhood price (added 2026-12-15)

Scripts: `_lycd_smoothness.py` (output `out/land/lycd-smoothness.json` and
`lycd-smoothness-pairs.csv`) and `_lycd_smooth_variants.py`
(`out/land/lycd-smooth-variants.json`).

**The test.** For each pair of neighbouring towns, take the improved residential parcels
within 300 m of the other town and compare the land share of modeled value on the two
sides (median of logs). A fair land value shouldn't make that share jump at a municipal
line unless the market does. Pairs with at least 20 parcels a side: 65. A jump of more
than 25% is flagged.

**The town table failed it.** It flagged 28 of the 65 borders, against 17 for the
assessor's 1994 split. The worst was Hamburg–Windsor: homes on both sides are worth about
the same, but LYCD land was 4.8× higher on the Hamburg side. Others: Amity–Earl,
Colebrookdale–Earl, Alsace–Lower Alsace, Brecknock–Cumru, Alsace–Muhlenberg.

**The cause was the town median lot L,** not the town price T. Across borders, the
land-share jump correlated −0.64 with the jump in L and only −0.31 with the jump in T. Hamburg's median lot is
4,356 sq ft and Windsor's 22,651. A Hamburg edge parcel with a Windsor-sized lot counted
as large for its town, so its land was priced up.

**Variants tested** (residential; each refit out of fold on the 337 vacant sales with the
density split, then anchored at 25%):

| Version | Borders flagged | Typical jump | Vacant-sale error | COD |
|---|---|---|---|---|
| Town price, town lot size (town table) | 28 | 0.21 | 51.2% | 51 |
| Town price, county lot size | 39 | 0.27 | 43.1% | 42 |
| Town price, local lot size (200 nearest homes) | 34 | 0.23 | 51.8% | 50 |
| Local price and local lot size (50 nearest sales) | 13 | 0.09 | 51.1% | 53 |
| **Local price (50 nearest sales), county lot size** | **12** | **0.10** | **45.5%** | **45** |
| Assessor 1994 split (benchmark) | 17 | 0.10 | — | — |

The last version is robust to the neighbourhood size: 25, 50, 100 or 200 nearest sales
give 45–47% error and 12–17 flagged borders. **The user approved the switch on
2026-12-15.** Farm keeps the town table, because the nearest-sales price did slightly
worse there (42.9% vs 40.6% error on 94 farm vacant sales).

**After the switch** (with one vacant share, section 1): 12 borders flagged, a median jump
of 0.102 (the assessor's is 0.102), and land jumps that track value jumps (correlation
0.76, up from 0.45). The largest remaining jumps:
- Hamburg–Windsor: land 2.3× higher on the Hamburg side, down from 4.8×.
- Colebrookdale–Douglass.
- Lower Alsace–Reading.

**Where the land moved.** Land as a share of modeled value, improved residential parcels:

| Area | Parcels | Median lot | Town table | Neighbourhood price | Vacant-sale model | Assessor |
|---|---|---|---|---|---|---|
| Reading city | 21,516 | 1,742 sq ft | 22.8% | **11.5%** | 12.3% | 30.6% |
| Rest of county, lots under 8,000 sq ft | 28,588 | 4,356 sq ft | 18.8% | **15.4%** | 22.2% | 30.5% |
| Rest of county, lots of 8,000 sq ft or more | 72,258 | 20,038 sq ft | 26.8% | **29.1%** | 27.2% | 29.5% |

The town table gave Reading's rowhouse lots the same share as an average Reading lot,
because each town's own median lot set the curve. Measured against one county lot size,
Reading's small lots carry much less land. The vacant-sale model, fitted separately,
lands within a point of the new figure. That shift is what moves the LVT result in
section 5.

## 3. Problems in the 1994 split: before and after

| Problem | Before | With LYCD |
|---|---|---|
| Improved parcels with a degenerate assessor split (100% land or 100% building), all classes | 292 | All 206 residential and farm ones now have a market land value. The 86 in other classes (45 commercial, 35 exempt, 4 unknown, 2 industrial) are unchanged. |
| Residential improved parcels with assessor land ≤ $0 (condo-style) | 52 | All 52 have positive land; median $30,228 |
| Residential land share of improved value | assessor 29.7% | 25.0% (by construction) |
| Farm land share of improved value | assessor 24.2% (Clean & Green) | 49.7% (market) |
| Improved parcels where LYCD land exceeds the modeled total (land capped at the total) | — | residential 258 of 122,362; farm 67 of 5,028 |
| 1 Deka Rd (industrial, $0 improvements) | — | Unchanged: out of scope |

Checked: the condo-style parcels have their own small lots (median about 870 sq ft). They
are not copies of a parent lot.

## 4. Vacant-land guard and county scorecard

`_guard_predictions.py` v11 sets residential (7,745) and farm (2,057) vacant parcels to
their LYCD land value. Farm was excluded before, because its assessor land is the Clean &
Green value. Every other group has 0 changed rows (checked against a backup).

| | Before | After |
|---|---|---|
| Residential guarded total | $42,504M | $42,627M |
| Farm guarded total | $6,820M | $6,440M |

**Scorecard** (`_assessment_scorecard.py`, all valid sales):

| Class | COD | PRB |
|---|---|---|
| Residential | 13.01 → 13.35 | −0.083 → −0.127 |
| Farm | 24.67 → 33.89 | −0.380 → −0.542 |

Other classes are identical. On vacant-parcel sales only:

| Class | Value ÷ sale price | COD |
|---|---|---|
| Residential | 0.876 → 0.900 | 54.9 → 43.6 |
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

Figures are for the neighbourhood version. The residential PRB moved toward regressivity:
−0.083 before LYCD, −0.127 now (−0.148 on the town table). Both values are already outside
IAAO's ±0.05 band. The move comes from re-pricing the 337 vacant-parcel sales, about 1.8%
of the residential sample. Re-check it on the next full model run.

## 5. LVT: pure land value tax with LYCD land (S4L, S4Ls)

`_lvt_shift.py` adds two scenarios:
- **S4L:** LYCD land for residential and farm; vacant residential and farm parcels valued
  at their LYCD land.
- **S4Ls:** the same land split, but vacant parcels keep the old modeled value. This
  isolates the effect of the land split alone.

Both are revenue-neutral on the county + school + municipal stack ($873.7M), with Clean &
Green held out. **Municipal taxes were added on 2026-12-16** ($99.0M a year, from the
county's 2026 rate sheet by tax district; 72 of 74 municipalities levy one, median 4.8
mills, Reading city 19.2). Each municipal levy is solved revenue-neutral within its own
municipality, like each school levy within its district. Run with `MUNI=0`, the script
reproduces the earlier school + county results exactly.

**Homestead exclusions were added the same day.** Each of the 73,265 approved homesteads
gets its school district's state property-tax relief, from the state education
department's 2025-26 estimate per homestead ($227 in Governor Mifflin to $731 in
Reading), as a fixed credit against its school tax. That's $27.5M today, so bills net to
$846.1M. The state pays the relief, so each levy is still solved on gross tax and the
same credit follows the homestead into every scenario, capped at its school tax. Under
S4L the cap leaves $1.2M unused, because some homes' school tax drops below their credit;
a district would in practice spread that to its other homesteads. Run with `HS=0`, the
script reproduces the results without relief exactly. The aggregate land share on the S4L basis is 32.0%.

Median % change in bill vs today, with the share paying less in parentheses. This run uses
the same model values for every scenario; S4L and S4Ls were re-run on 2026-12-15 with the
neighbourhood-price land. The town-table S4L is kept for comparison.

| Lens | S4 assessor split | S4v vacant model | S4k K–Y | **S4L LYCD** | S4Ls (split only) | S4L town table† |
|---|---|---|---|---|---|---|
| SVI Q5 (most vulnerable) | +18.2% (35%) | −29.3% (76%) | −33.7% (76%) | **−35.5% (78%)** | −37.1% (79%) | +0.5% (49%) |
| SVI Q1 (least vulnerable) | +0.0% (48%) | −0.0% (51%) | −34.1% (76%) | **−1.5% (52%)** | −2.9% (53%) | −6.1% (56%) |
| Reading SD | +15.3% (38%) | −35.7% (79%) | −32.1% (76%) | **−35.4% (79%)** | −37.2% (80%) | +1.8% (48%) |
| Rest of county | +5.3% (41%) | −4.2% (57%) | −34.2% (75%) | **−8.6% (57%)** | −10.0% (58%) | −7.1% (57%) |
| Tenant-occupied | +19.3% (32%) | +0.0% (49%) | −6.7% (54%) | **+0.0% (47%)** | +0.0% (48%) | +4.5% (39%) |
| Homesteads | +0.0% (47%) | −9.5% (65%) | −40.8% (86%) | **−16.9% (65%)** | −18.3% (66%) | −11.9% (63%) |
| Residential | +7.9% (43%) | −11.1% (66%) | −38.0% (83%) | **−18.8% (66%)** | −20.2% (67%) | −9.6% (60%) |
| Vacant | +245.7% (5%) | +295.8% (5%) | +579.0% (4%) | **+242.9% (6%)** | +326.6% (5%) | +223.5% (7%) |
| Commercial | +75.7% (26%) | +117.8% (20%) | +237.5% (11%) | **+134.4% (19%)** | +130.0% (20%) | +111.4% (21%) |
| Industrial | −35.2% (61%) | −23.9% (55%) | +20.5% (43%) | **−19.9% (54%)** | −20.9% (54%) | −23.0% (57%) |
| Apartment | −48.5% (71%) | −41.5% (67%) | +3.2% (49%) | **−32.6% (64%)** | −33.7% (65%) | −40.1% (67%) |

† The town-table column was run on the school + county stack without homestead relief
and is kept for comparison. Adding municipal taxes moved the other columns by at most 4.4
points (8.8 on the vacant lens); adding homestead relief moved them by at most 2.9 points,
and every equity lens moved toward larger savings (SVI Q5 −37.1% → −38.1%, homesteads
−17.0% → −18.4%). **Capping commercial values at three times the assessor's (2026-12-17,
section 6) then moved them back by 1.3–2.9 points** (SVI Q5 −38.1% → −35.5%, Reading
−38.4% → −35.4%, homesteads −18.4% → −16.9%), because less commercial value means less
commercial land to shift the tax onto. The table above is after the cap.

**In dollars** (median yearly bill, county + school + municipal, after homestead relief):

| Group | Parcels | Today (S0) | Pure LVT (S4L) | Median change |
|---|---|---|---|---|
| SVI Q5 (most vulnerable) | 28,881 | $1,662 | $1,051 | −$531 |
| Reading SD | 25,276 | $1,477 | $950 | −$487 |
| Homesteads | 73,265 | $4,753 | $4,302 | −$580 |
| Residential | 130,092 | $4,193 | $3,583 | −$591 |
| Commercial | 7,751 | $5,514 | $11,050 | +$4,560 |

Municipal taxes raise the dollar stakes most in Reading, where the city rate (19.2 mills)
is above the school rate (17.9). Reading's homestead credit ($731) is the county's
largest, so it lowers Reading bills today and under LVT alike: a Reading homestead's
median bill goes from $1,166 to $661.

**Reading the table**
- **The equity story changed back.** On neighbourhood-price LYCD, pure LVT cuts the median
  bill by about 35% for the most vulnerable quintile and for Reading SD. Nearly four in five
  of those parcels pay less. The town table showed these groups breaking even. The cause is
  the land shift in section 2c: Reading's small lots now carry about 11.5% of their value
  as land instead of 22.8%.
- **The three market-based land bases now agree on direction.** LYCD (−35.5%), the
  vacant-sale model (−29.3%) and Kolbe–Yatchew (−33.7%; this basis puts land under homes
  at about 10%, the raw-lot level) all cut the most vulnerable
  quintile's bills by about 30–35%. The town table was the outlier, and its
  "neutral" result came from the border artifact, not from the market.
- **Homeowners and residential gain more** (−16.9% and −18.8%). Tenant-occupied parcels
  now break even (+0.0%, against +4.5%). Commercial pays more (+134%).
- **The vacant-lot valuation choice matters to vacant-land owners, not to the equity
  lenses.**
  - The S4L-to-S4Ls gap is about 1 point on the SVI, Reading, tenant, homestead and
    residential lenses, and 84 points on the vacant lens (+242.9% vs +326.6%).
  - For non-Clean & Green vacant residential and farm parcels, the tax base is $518M
    under LYCD vs $771M on the old model value ($489M on the town table with the density
    split). Total bills are $25.8M vs $38.9M; today they are $5.9M.
  - Median vacant residential bills: built-up lots (3,200) $1,195, against $182 today;
    other lots (4,545) $2,622, against $414. In Reading SD (992 vacant residential lots)
    the median goes from $155 today to $443.
- **These lenses are a fresh run on the current models, not the August figures.** The S4,
  S4v and S4k columns differ from the August report, because the model values have been
  rebuilt since v6. Compare scenarios within this table only.
- **The land basis still decides the equity story,** and the most defensible basis now
  agrees with the other market bases: "vulnerable areas and homeowners gain; commercial
  and vacant land pay more."

## 5a. How much the result depends on commercial land

LYCD covers residential and farm land only. Commercial, industrial and apartment parcels
keep the assessor's 1994 land split, scaled to market: land is 29.6% of their improved
modeled value (after the section 6 cap). This section checks whether sales could do better, and how far the LVT
result moves if that share is wrong (`_ci_land_check.py`, checked 2026-12-16).

**The vacant sales can't beat the assessor here.** Berks has 66 valid vacant commercial
and industrial sales (53 commercial, 13 industrial; median $261k, 2.6 acres), against
337 for residential. Every method tried does worse on them than the assessor:

| Method (scored on the 66 sales) | Sales | Median error | Value ÷ price | COD | Correlation |
|---|---|---|---|---|---|
| **Assessor land ÷ CLR** | 65 | **50.6%** | 0.87 | 55.7 | **0.85** |
| Commercial vacant-sale model (its own training sales) | 43 | 63.1% | 0.83 | 59.3 | 0.72 |
| LYCD-style, neighbourhood home price, out of fold | 66 | 71.0% | 1.17 | 69.7 | 0.70 |
| LYCD-style, residential size curve, out of fold | 66 | 69.1% | 1.12 | 67.2 | 0.70 |
| One county price, no location, out of fold | 66 | 69.9% | 0.96 | 71.5 | 0.73 |
| Kolbe–Yatchew commercial (its own calibration) | 39 | 69.7% | 0.48 | 81.4 | 0.66 |

The assessor's 0.85 correlation is unusually high for 1994 values. A likely reason,
not tested: newly split commercial lots are assessed close to the price they just sold
for, which would flatter the assessor on exactly these sales. Even so, nothing here
supports replacing it, so the LVT scenarios keep it.

**How much it matters.** Pure LVT (S4L land, county + school + municipal, homestead
relief credited, Clean & Green held out), re-solved with improved commercial, industrial and apartment land scaled up or
down. Median % change in bill against today:

| Commercial land vs today | SVI Q5 | Reading SD | Homesteads | Residential | Commercial | Industrial |
|---|---|---|---|---|---|---|
| Half (15%) | −18.5% | −16.4% | −3.5% | −5.1% | +41.0% | −50.2% |
| Three-quarters (22%) | −27.9% | −27.2% | −10.7% | −12.6% | +92.1% | −32.6% |
| **Today (30%)** | **−35.5%** | **−35.4%** | **−16.9%** | **−18.8%** | **+134.4%** | **−19.9%** |
| One and a quarter (37%) | −41.5% | −42.0% | −22.1% | −24.0% | +166.8% | −6.8% |
| One and a half (44%) | −46.2% | −47.0% | −26.5% | −28.2% | +182.2% | +0.0% |

- **The direction holds across the whole range:** vulnerable areas, Reading and
  homeowners pay less; commercial pays more.
- **The size doesn't.** Each quarter-step in commercial land moves the most vulnerable
  fifth's saving by 5–9 points. Halving commercial land roughly halves the residential gains.
  Quote the S4L figures as resting on the 1994 commercial split.
- **A cost-based check follows in section 5b.**

## 5b. Cost-based check on commercial land

`_ci_land_residual.py` (2026-12-16) prices every commercial, industrial and apartment
building from the Berks commercial file with Tyler's 2022 cost tables from the Beaver
County reassessment. Berks uses Tyler's own use codes, and 99.9% of building sections
match. Each section gets an interior rate by use, a frame rate by floor level, and an
exterior-wall rate scaled by wall area. Paving, canopies and other yard items are added
where Tyler prices them (66% of items). The total is depreciated by age with Tyler's
average-condition chart that bottoms out at 35% good.

Two ways to split value into land and buildings:
- **Land curve.** On 968 valid improved sales, fit
  `price = M × depreciated cost + a × T × (lot ÷ L)^b`, with T the neighbourhood home
  price. Fitted: M = 1.22, b = 0.21. Out of fold it prices those sales with a 36% median
  error, against 26% for the modeled values the LVT uses (which were trained on these
  sales), so it's a usable but rough model. Land is the fitted land term.
- **Value minus cost.** Land is the modeled value minus M × depreciated cost, floored at 0.

| Land as a share of improved value | Today (1994 split) | Land curve | Value minus cost |
|---|---|---|---|
| Commercial (6,597 parcels) | 32.5% | 14.1% | 44.8% |
| Industrial (691) | 19.2% | 11.0% | 3.5% |
| Apartments (244) | 18.3% | 8.2% | 27.8% |
| **All** | **29.6%** | **13.3%** | **37.7%** |

Switching to Tyler's charts that bottom out at 20% or 50% good moves these by at most 5
points, because the multiplier M absorbs the change. The two methods disagree for two
reasons:
- **Large commercial properties.** The top tenth of commercial parcels by value holds 62%
  of commercial value and is worth about 1.55 times what cost plus the land curve
  explains. Value minus cost calls that whole gap land; the land curve calls none of it
  land. The truth is likely in between: some is location, some is income or business
  value that a cost model doesn't see.
- **Old industrial buildings.** Tyler's costs come to 1.6–1.9 times industrial market
  value, so 85% of plants have no land left after subtracting cost. That's what heavy
  economic obsolescence looks like, not evidence that their land is worthless.

**What it means for the LVT** (pure LVT, everything else as in section 5):

| Commercial land basis | SVI Q5 | Reading SD | Homesteads | Residential | Commercial | Industrial | Apartments |
|---|---|---|---|---|---|---|---|
| Land curve (13.3%) | −12.7% | −11.0% | −0.2% | −1.8% | +108.8% | +31.7% | −54.7% |
| **Today, 1994 split (29.6%)** | **−35.5%** | **−35.4%** | **−16.9%** | **−18.8%** | **+134.4%** | **−19.9%** | **−32.6%** |
| Value minus cost (37.7%) | −36.4% | −34.8% | −22.4% | −23.4% | +131.3% | −100.0% | −16.0% |

- **The cost check brackets the 1994 split, so it stays.** It can't pick a better
  number: the two cost-based splits span 13% to 38%, and 30% sits inside.
- **Vulnerable areas and Reading save under every basis tested,** from about 11% to 36%.
- **The homestead gain depends on commercial land.** It shrinks steadily as commercial
  land falls: −16.9% at 30%, −3.5% at 15% (section 5a), −0.2% at the 13% low bound.
- The −100% industrial figure under value minus cost is an artifact of zero land on
  obsolete plants, not a real prediction.

## 6. Limitations

- **Residential vacant-sale evidence cannot fully tell the methods apart.** On 60 held-out
  sales LYCD and the assessor are tied. LYCD leads on all 337 out of fold, but loses on
  the 30 unscreened post-pull sales (section 2b). The residential level (25%) is a
  judgement within the 20–30% the evidence spans, closest to the vacant-sale model
  (section 1); it is not observed directly.
- **The neighbourhood price needs coordinates and a nearest-sales step.** Every
  residential parcel has a centroid today. The workbook does the step by formula, about
  337 × 19,000 distance calculations per recalculation. LibreOffice handled it in the
  build check; Excel hasn't been tried.
- **Border jumps remain at 12 borders,** the largest Hamburg–Windsor at 2.3×. That is
  fewer than the assessor's 17, but an appellant on those lines could still point to one.
- **Farm stays on the town table,** so farm land still steps at town and school-district
  borders.
- **No outlier trimming** of vacant sales, so the Excel LINEST equals the Python fit.
- **s_imp is a stated number in the workbook.** Solving it needs every parcel's modeled
  value, which the workbook doesn't carry. Clipping at the parcel's total moves it by less
  than 1%.
- **Farm trade-off.** LYCD fixes the level of vacant farmland (1.56× → 1.07× sale price) but is less uniform (COD 24.6 → 30.1 on held-out sales).
- **Farm is thin.** 94 vacant sales, 18 on the gate set, and most parcels on school-district
  or county rates.
- **Site improvements are taxed as land on developed lots** (the two-share design). A
  pure-LVT purist would separate them.
- The scorecard's residential PRB moved from −0.083 to −0.127. Re-check it after the next
  full model run.
- **Commercial, industrial and apartment land keep the 1994 split** (30% of improved
  value). Vacant sales can't improve on it, a cost-based check brackets it at 13–38%, and
  the S4L gains scale with it; the homestead gain all but disappears at the low end
  (sections 5a and 5b).
- **Eleven commercial, industrial and apartment "sales" were land sales** and are left out
  of the scorecard (7 commercial, 3 industrial, 1 apartment). Each building was finished in a
  later year than the sale, so the record pairs a lot's price with today's building. The
  county's own viewer confirmed one: 401 Delaware Dr, Maxatawny sold vacant in September 2021
  for $130,000, and its machine shop was permitted in 2022–23 and assessed as new
  construction in October 2023 (`built_after_sale.py`). Leaving them out:

  | Scorecard | Our COD | Assessor COD |
  |---|---|---|
  | Commercial (936 → 929 sales) | 59.9 → **48.9** | 44.8 → **42.3** |
  | Industrial (86 → 83) | 65.5 → **62.1** | 62.9 → **45.0** |
  | Apartment (12 → 11) | 173 → **108** | 226 → **62** |

  Residential, farm and exempt are unchanged. Retraining the models without these sales was
  tested and did not help: on the other 929 commercial sales COD went 52.4 → 53.5, within
  noise. So the published values are kept and only the scoring changes. The screen is in
  `settings.json` for the next full rebuild. That rebuild needs care: today's openavmkit code
  (upstream merge since September) keeps about 2,500 more valid sales in stage 2, mostly
  residential, which would move the land values. (2026-12-16.)
- **Commercial, industrial and apartment values are capped at three times the assessor's
  value at market level** (assessed ÷ CLR; `_guard_predictions.py` v12, 2026-12-17). The
  commercial model produced implausible values on small or odd buildings: a 240 sq ft
  building valued at $14.1M ($58,879 per sq ft), and the machine shop above at $10.1M.
  - **Why the assessor, not a $/sq ft limit.** 1,174 commercial parcels have no recorded
    building area, and on tiny buildings $/sq ft mostly reflects land. Value against the
    assessor tests cleanly instead.
  - **Why 3×.** On 175 held-out commercial test sales the model is badly over wherever it
    exceeds 3× the assessor (26 sales; median value ÷ price 2.74, against 0.81 for the
    assessor), and capping takes held-out COD from 79.2 to 67.2. Only 3.3% of valid
    commercial sale prices, and none for industrial or apartments, run above 3× the
    assessor, so the cap rarely clips a real price.
  - **Effect.** 847 commercial values come down, by $821M in total (commercial roll
    $10.85B → $10.02B); the machine shop goes to $2.39M. Parcels over $1,000 per sq ft fall
    from 44 to 23, and the highest from $58,879 to $5,140. Industrial and apartment values
    don't change, because they take the income value. Residential, farm and exempt are
    untouched. Commercial scorecard COD goes 48.9 → **45.0** (assessor 42.3).
  - **LVT.** Less commercial value means less commercial land, so the S4L savings shrink
    by 1.3–2.9 points: SVI Q5 −38.1% → −35.5%, Reading −38.4% → −35.4%, homesteads
    −18.4% → −16.9%. Sections 5, 5a and 5b show the capped figures.
- **Commercial values are still less uniform than the assessor's** (COD 45.0 against 42.3
  on 929 sales after the cap), and building cost doesn't fix it. Adding Tyler's depreciated cost to an
  out-of-fold commercial model made COD worse (44.8 → 46.7; industrial 67.4 → 77.9), so it
  isn't used. Most of the remaining gap comes from 54 cheap sales (median $167k, against
  $504k for all) that we value at more than 2.5× price. For 27 of them the assessor is also
  more than twice its usual ratio; leaving those out, COD is 38.1 for us and 37.5 for the
  assessor. They carry valid-sale codes and single-parcel deeds, so they aren't dropped.
  The likely missing variable is condition: the Berks commercial file records no condition,
  depreciation or obsolescence. Several of these parcels are assessed at exactly their sale
  price, which could reflect post-sale appeals and would flatter the assessor's COD; that
  needs the assessment history to confirm. (Checked 2026-12-16.)
- **Homestead relief uses the state's 2025-26 estimate per homestead,** not each
  district's adopted 2026 exclusion, and only for school tax. Farmstead exclusions and the
  few municipal homestead exclusions are not modeled, and relief the LVT cap leaves unused
  ($1.2M under S4L) isn't passed on to other homesteads. Bills use 2026 county and
  municipal mills and FY2025-26 school mills; 13 parcels whose school code disagrees with
  their tax district keep their school district's rate.

## Reproduce (`PYTHONIOENCODING=utf-8`)

The scripts live in `scripts/berks2/` (moved there 2026-12-15) and run from any folder;
their data stays in the gitignored `notebooks/pipeline/data/us-pa-berks2/`.

```
python -m pytest scripts/berks2/test_lycd_core.py scripts/berks2/test_built_after_sale.py scripts/berks2/test_guard_rules.py -q   # 43 tests
python scripts/berks2/_lycd_land.py          # table, values, ladder
python scripts/berks2/_lycd_comp_support.py  # comp support per parcel (before the workbook)
python scripts/berks2/_lycd_workbook.py      # workbook + CompGrid + recalc check
python scripts/berks2/_guard_predictions.py  # guard v12 (adds the 3x-assessor cap on C/I/A)
python notebooks/pipeline/data/us-pa-berks2/_income_final_roll.py   # roll reads the guarded values
python scripts/berks2/_assessment_scorecard.py   # leaves out C/I/A land sales (built_after_sale.py)
python scripts/berks2/_lvt_shift.py          # S4L / S4Ls + out/lvt/lycd-lens-summary.csv (§5 table)
python scripts/berks2/_ci_land_check.py      # 5a: commercial land scores + LVT sensitivity
python scripts/berks2/_ci_land_residual.py   # 5b: Tyler cost check (CHART=4020/8050 for sensitivity)
python scripts/berks2/_fresh_sales_test.py   # 2b; needs in/refresh-2026-12/ pull
python scripts/berks2/_lycd_smooth_variants.py   # 2c variant table
python scripts/berks2/_lycd_smoothness.py                # 2c border check
```

Backups of the pre-LYCD state are saved as `*.pre-lycd.*` next to each output, and as
`_lvt_shift.pre-lycd.py`. The town-table outputs (before section 2c) are in
`out/land/pre-local/`.
