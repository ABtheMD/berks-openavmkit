# Berks County LYCD Land Values: residential and farm (2026-12-14)

**What this is.** A "Least You Can Do" (LYCD) land value for every residential and farm
parcel in Berks County, built from sales by formulas that the assessor's office can
rebuild from its own sales in a spreadsheet. It feeds the vacant-land guard and the LVT
shift analysis.

**Prices brought to the valuation date, 2026-12-19 (v14).** The rebuild below adjusted every
sale price to the last sale date, about June 2026, though the valuation date is 1 January
2026. An openavmkit fix (upstream #443, not yet merged) adjusts them to the valuation date
instead. That scales every price by one factor per class: residential 0.973, farm 0.880,
commercial 0.819, exempt 0.981, with industrial and apartment unchanged. Commercial and farm
move most because their price index jumps in its last quarter (commercial by about 22% over
its 2025 level), and the old anchor sat on that jump. The land method doesn't change: the
shares and size curves move by at most 0.001, and accuracy against
time-adjusted prices is the same. Values fall by those factors (commercial roll $10.04B →
$8.42B), and the pure-LVT savings for vulnerable areas shrink by about 3 points (section 5).
Figures marked "rebuild" are now the v14 figures; where v14 changed one, the v13 value
(2026-12-18) is noted beside it.

**Rebuilt 2026-12-18 on today's openavmkit.** Every figure in sections 1, 2, 3, 4, 5, 5a
and 5b, and the current-version figures in 2a, 2b, 2c and 6, now come from a full rebuild
(pipeline stages 1–3 for every group, then every step in this report). Two upstream changes
drove it:
- **More valid sales.** openavmkit now spares sales on separate deeds that only share a date
  and price (upstream #406). Valid residential sales went from 18,959 to 21,239 and vacant
  residential sales from 337 to 380. The newly kept sales are ordinary market sales: the
  published model, which never saw them, valued them at a median 1.00 of price.
- **Cross-validation.** openavmkit now scores every sale out of fold (5 folds) instead of
  holding back 20%. The gate set in section 2 is therefore every vacant sale, not 60.

The rebuild also found and fixed an upstream bug (in `openavmkit/data.py`): a sale with no
recorded year built was given a building age of 0, which blocked the usual fill from the
parcel record, so almost every Berks sale looked like a new house. Before the fix,
residential values fell by a third. The September values never had this bug, because it
arrived in an upstream change of 2026-09-22.

What moved: residential land rose slightly (vacant share 0.084 → 0.101), farm land now
scales almost one-for-one with acreage (b 0.59 → 0.98), and the pure-LVT savings for
vulnerable areas shrank by about 4 points (section 5). The pre-rebuild figures survive in
the tables labelled September data and "before rebuild".

**Revised 2026-12-15: residential land now uses a neighbourhood price, not a town price**
(section 2c). The town rate table made land values jump at town borders. Tables marked
"September data" are the town-table or earlier figures as measured, kept for the history.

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
  (7,841 sq ft).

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
| Residential | 20,859 | 50 nearest sales | 380 | 0.331 | 0.1010 | 0.1902 |
| Farm | 341 | town table (58 cells) | 110 | 0.982 | 0.3593 | 0.3593 (one share) |

Before the rebuild (September data) the figures were: residential b = 0.366, s_vac = 0.0839,
s_imp = 0.1843 on 337 vacant sales; farm b = 0.589 and share 0.4385 on 94. The town-table
version (2026-12-14 to 2026-12-15) used b = 0.496, s_imp = 0.2182, and vacant shares of
0.1066 (other) and 0.0621 (built-up).

**Farm b near 1 (rebuild).** Farm land now rises almost in proportion to acreage: doubling a
farm's acreage nearly doubles its land value. It fits the vacant sales better (out-of-fold
error 40.6% → 33.3%, correlation 0.40 → 0.65), but it puts more of a large farm's value in
land. Farm land is now 57% of improved farm value (50% before), and 448 of 5,028 improved
farms have land above their modeled total, capped at the total (67 before). Farm bills don't
change in any LVT scenario, because Clean & Green is held at today's bill, so this matters
for the assessor's land roll, not for section 5.

Checked 2026-12-19:

- **The exponent is stable.** A fit that discounts outlying sales gives 0.94, a fit through
  the median 0.93, and the bootstrap 90% range is 0.86–1.12. Dropping the ten sales with the
  most pull on the fit still gives 0.95. Vacant farmland sells for a nearly flat
  $15,000–16,000 an acre from 10 to 80 acres (at 1 January 2026 prices).
- **September's 0.59 came from one bad sale,** not from the sales the rebuild added. A
  Robeson farm sold in 2022 for $600,000 as 62 acres, but its parcel now maps at a quarter
  acre (section 6). The tiny lot gave it huge pull on the fit, and today's sales screening
  drops it. Without it, the September sales give 0.90.
- **The weak spot is farms above 80 acres.** 818 improved farms are that big, but only 4
  vacant sales are, at about $12,000 an acre. There LYCD puts land at about 94% of the
  modeled total. On the 30 big-farm sales land comes to 0.90 of price and the model to
  0.98, so both are about right on average. These farms hold 339 of the 448 caps. On the
  median capped farm (116 acres) land exceeds the modeled total by 23%, which leaves no
  building value; the assessor puts those buildings at about $370,000 at market level.
  Tapering the curve above 80 acres would shrink the caps, but only 4 vacant sales support
  any shape there, so the curve is left as fitted.

**Why two residential shares.** Vacant Berks lots sell for about 19% of their town's median
house. Fitted on vacant sales alone, land under homes would come to about 13% of their
value. The evidence for land under a house points higher (rebuild figures):
- the vacant-sale model applied to improved parcels: 25.9%. It is trained on the same kind
  of vacant sales as LYCD, but prices a house's lot from that lot's own features and
  location;
- lots that were sold and then built on: the improved share prices them at 1.11× their
  sale price (0.89–1.21), which puts land under a house at about 23% (21–28%; section 2a);
- new construction: about 20% at the implied $169/sq ft building cost, but 3–27% across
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
same rate everywhere: doubling a lot adds about 26% to its land value (b = 0.33). Under the
town table, L was each town's median lot. A borough's small median lot then priced its edge
parcels' land well above that of the same-sized lots across the border (section 2c).

**The density split is no longer used.** It was added on 2026-12-15 because built-up
vacant lots came out 1.36× their sale prices under the town table. With the neighbourhood
price, one vacant share does better. On the rebuild: out-of-fold error 44.5% vs 45.9% with
the split, and built-up lots at a median 0.95 of price against 0.93 for the rest (1.06 for
built-up lots with the split).

**Rebuilding it.** `reports/berks2-lycd-rate-table.xlsx` holds every rate as a live
formula over the sales:
- **Residential T**: each vacant sale's 50 nearest sales are found by formula. The
  distance to every sale comes from the latitude and longitude columns, `SMALL` picks the
  50th-nearest distance, and `MEDIAN(IF)` takes the prices within it.
- **Farm T and L, and the county L**: `MEDIAN(IF)` per cell on the RateTable sheet.
- **b and s_vac**: `LINEST` on the Calibration sheet. s_imp is a stated input.
- **Example sheet**: works one parcel through, including its own 50-nearest-sales T.

Recalculated in LibreOffice, the workbook reproduces the Python b and shares to 4
decimals, and the example parcel to the cent ($200,626.99 on v14). The Method sheet gives the
yearly rebuild steps: one row per parcel for its latest valid sale, with the parcel
centroid's coordinates, and room for up to 50,000 sales. A Checks sheet flags any rebuild
that falls outside the formulas' ranges.

**Land comp grid (CompGrid sheet, added 2026-12-15).** Type any residential or farm parcel
key into B3 and the sheet shows:
- the parcel's LYCD land, rebuilt from the sheets above;
- the 5 nearest valid vacant sales of the same class (the parcel's own sale excluded),
  each adjusted to the parcel: sale price × location (parcel T ÷ comp T) × size
  ((parcel lot ÷ comp lot)^b) × developed site (s_imp ÷ s_vac = 1.9 when the parcel has a
  house, 1 for a vacant lot), with their median, low and high;
- for a residential parcel, the 50 home sales whose median is its T, with distances.

A Parcels sheet holds the inputs for all 137,192 parcels with a usable lot and centroid,
plus Python's values for checking. Recalculated in LibreOffice, the grid reproduces
Python's comps and adjusted values exactly for a residential and a farm test parcel. It
makes the workbook 13 MB, up from 1.4 MB.

How well the comps support LYCD, over every parcel (`_lycd_comp_support.py`):

| Parcels | Count | LYCD ÷ median adjusted comp | Within 0.67–1.5× | Inside the 5 comps' range | Typical comp distance | Comp spread (high ÷ low) |
|---|---|---|---|---|---|---|
| Residential, improved | 122,362 | 0.92 | 73% | 92% | 1.7 km | 6.6× |
| Residential, vacant | 7,745 | 0.90 | 72% | 94% | 1.8 km | 6.7× |
| Farm, improved | 5,028 | 0.95 | 69% | 93% | 4.2 km | 3.9× |
| Farm, vacant | 2,057 | 0.94 | 66% | 92% | 4.2 km | 4.0× |

LYCD sits inside its own comps' range for over 90% of parcels and typically 5–10% below
their median, as expected when the share is fitted on all vacant sales at once. The spread
is the caution: five adjusted vacant sales typically differ by 4–7× between low and high,
so the grid supports the LYCD value as a range, not a point. In Reading, LYCD on improved
parcels now runs at 0.92 of its comps (0.76 before the rebuild) and on vacant lots at 0.82.
The farm test parcel in the build check sits at 0.79 of its comps' median (LYCD $555,284
against $699,337).

## 2. Validation: held-out vacant sale prices

**Gate set** (rebuild). openavmkit now scores the vacant-sale model on every sale out of
fold, so its "test" sales are all the vacant sales. LYCD is compared on the same sales with
its own out-of-fold values, so neither side saw the sale it is scored on. Sales where either
value is 0 are left out.

| Class | Basis | n | Median value ÷ sale price | Median error | COD | Log-correlation |
|---|---|---|---|---|---|---|
| Residential | **LYCD, neighbourhood price** | 372 | 0.93 | **43.7%** | 43.4 | 0.685 |
| | Vacant-sale model | 372 | 0.79 | 47.5% | 44.5 | 0.655 |
| | Assessor land ÷ CLR | 372 | 0.85 | 52.0% | 57.0 | 0.648 |
| Farm | **LYCD** | 109 | 0.87 | **33.1%** | 38.4 | 0.652 |
| | Vacant-sale model | 109 | 0.60 | 51.1% | 38.1 | 0.643 |
| | Assessor (Clean & Green use value) | 109 | 0.08 | 91.8% | 68.0 | 0.484 |

**All valid vacant sales** (LYCD out-of-fold):

| Class | Basis | n | Median value ÷ sale price | Median error | COD | Log-correlation |
|---|---|---|---|---|---|---|
| Residential | **LYCD, neighbourhood price** | 380 | 0.94 | **44.5%** | 44.0 | 0.715 |
| | Assessor land ÷ CLR | 380 | 0.85 | 52.3% | 57.9 | 0.687 |
| | Kolbe–Yatchew calibrated (in-sample) | 320 | 0.83 | 51.4% | 51.3 | 0.522 |
| Farm | LYCD | 110 | 0.87 | 33.3% | 38.6 | 0.649 |
| | Assessor (Clean & Green) | 110 | 0.09 | 91.7% | 67.8 | 0.475 |

- **Both classes pass their preset gates.** Residential: 43.7%, under 55% and better than
  the vacant-sale model (47.5%). Farm: 33.1% against the model's 51.1%.
- **Residential LYCD beats the assessor on every measure** on the rebuild (43.7% vs 52.0%
  error). On the September data's 60 held-out sales the two were tied (45.9% vs 45.1%).
- **The gate set is larger but not independent of the fit.** Out-of-fold scoring keeps each
  sale out of its own fit, but all 380 sales also set the shares used for the roll.
- **History (September data).** The town-table single share failed the gate (58.5%) on
  2026-12-14. The user accepted it with the two-share decision, then the density split
  brought it to 51.4%, and the neighbourhood price to 45.9%. The August report's "assessor
  65.4%" benchmark no longer reproduces on today's valid-sale list.

**LYCD by group** (all valid vacant sales, out-of-fold). Lot quintiles are the universe's
lot-size quintiles for the class.

| Class | Group | n | Median error | Median value ÷ sale price |
|---|---|---|---|---|
| Residential | built-up vacant lots (more than 40 residential parcels within 250 m) | 144 | 56.7% | 0.95 |
| | other vacant lots | 236 | 38.1% | 0.93 |
| | lot Q1 (smallest) | 56 | 61.7% | 0.97 |
| | lot Q2 | 41 | 72.1% | 0.86 |
| | lot Q3 | 28 | 46.3% | 1.26 |
| | lot Q4 | 63 | 45.7% | 1.05 |
| | lot Q5 (largest) | 192 | 37.3% | 0.89 |
| Farm | own town rate | 56 | 34.8% | — |
| | school-district rate | 52 | 31.7% | — |
| | county rate | 2 | 78.2% | — |
| | lot Q1 (smallest) | 17 | 24.5% | 1.03 |
| | lot Q2 | 24 | 47.7% | 0.76 |
| | lot Q3 | 25 | 41.9% | 0.87 |
| | lot Q4 | 34 | 29.7% | 0.81 |
| | lot Q5 (largest) | 10 | 20.4% | 0.94 |

- **Residential has no strong bias by lot size or density.** Under the town table the
  smallest lots ran 1.27–1.39× their prices and built-up lots needed their own share.
  Built-up lots are still the hardest to price (56.7% error), but not biased (0.95).
- **Large lots are slightly undervalued** in both classes (0.89 and 0.94), so the spec's
  "overvalues large lots" failure does not occur. With farm b near 1, the farm size bias
  of the September fit (small farm lots 1.57×, large 0.70×) is gone.
- **Farm parcels on school-district rates do as well as those on town rates**
  (31.7% vs 34.8%).
- **At s_imp,** values on vacant sales would run about 1.9× sale price by design. COD and
  correlation are unchanged.

## 2a. Independent checks of the two residential shares (added 2026-12-15)

These are the checks the OpenAVMKit group treats as the "silver standard": land prices taken from lots that actually got built on, and from new construction. Script: `_land_silver_checks.py`; output: `out/land/land-silver-checks.json`. Medians with bootstrap 95% ranges.

**Rebuild (2026-12-18).** Re-run on the rebuilt sales and values, the conclusions hold:
- Lots that got built on (28 sales, up from 21): the improved share prices them at 1.11×
  (0.89–1.21), the vacant share at 0.59×. They sold for 43% of their town's median house.
  Still-vacant lots (380): the vacant share prices them at 0.93× (0.88–0.99).
- New construction (115 sales, median $491k at 1 January 2026 prices, 2,296 sq ft): the
  improved share puts land at 20.4% of a new home's price (implied building cost $169/sq ft);
  the vacant share at 10.8% ($187/sq ft). NAHB's national lot share is 13.7%.
- Buildable-lot test: still negative. 56% of vacant lots class as buildable; buildable
  vacant sales (226) sold for 19% of the town median house against 17% for the rest (154).
- Density: the vacant share now prices lots in every density band at 0.89–0.99 of price
  (0.93 for more than 40 neighbours), so built-up lots are no longer overvalued. A density
  split would still do slightly worse than one share (45.9% vs 44.5% error).

**The tables below are the September data**: town-table version unless marked. The
neighbourhood re-runs of 2026-12-15 gave the same conclusions (built-on lots at 1.23× on the
improved share, still-vacant at 0.90× on the vacant share).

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

**Rebuild (2026-12-18; figures v14).** The rebuild uses the same data pull, so these sales are
still out of time. v14 values sit at 1 January 2026 prices, which takes about 3% off every
ratio below against v13. With the seller check (the second-last block of the script's output):

| Sales after 2026-06-26, rebuild | n | Median error | Value ÷ price | COD | Correlation |
|---|---|---|---|---|---|
| Improved residential: model | 1,714 | **12.1%** | 0.98 | 12.1 | 0.494 |
| Improved residential: assessor | 1,714 | 17.1% | 0.95 | 17.1 | 0.491 |
| Vacant residential: LYCD | 30 | 77.0% | 1.74 | 71.6 | 0.520 |
| Vacant residential: vacant-sale model | 30 | **48.2%** | 1.05 | 50.7 | 0.532 |
| Vacant residential: assessor | 30 | 66.2% | 0.76 | 61.9 | 0.274 |
| — built-up lots: LYCD | 13 | 125.7% | 2.26 | 86.0 | 0.296 |
| — other lots: LYCD | 17 | 70.9% | 1.71 | 49.8 | 0.501 |
| Vacant farm: LYCD | 4 | 63.4% | 1.63 | 26.3 | — |

- **The improved-home model still holds up out of time** (12.1% against 17.1% for the
  assessor).
- **On these 30 vacant sales LYCD reads 1.74× price, but the sample causes it, not LYCD**
  (checked 2026-12-19). The same frozen land values, scored on vacant residential sales
  (STEB-valid where the codes exist):

  | Vacant residential sales | n | LYCD ÷ price |
  |---|---|---|
  | All valid modeled sales, 2021 to June 2026 (time-adjusted) | 380 | 0.93 |
  | Each half-year from 2025 on | 24–35 each | 0.78–0.82 |
  | January–June 2026, STEB-valid | 34 | 0.74 (90% range 0.61–0.92) |
  | July–October, stand-in screen, sales of $20,000 or more | 19 | 0.86 (90% range 0.63–1.14) |
  | July–October, stand-in screen, all | 30 | 1.74 (90% range 0.97–2.26) |

  Two things lift the July–October figure:
  - **The screen is one-sided.** It drops "vacant" sales priced like a house (new homes not
    yet assessed), but has no rule for cheap non-market deeds. Applied to January–June sales,
    the same screen raises LYCD from 0.78 to 0.93 of price with no change in values.
  - **Eleven of the 30 sold for under $20,000**, among them two lots bought by one buyer on
    one day at $2,200 each, a $1,500 deed and an $8,000 rural lot. These look like side-lot,
    adjoiner and nominal transfers that the state codes usually void. Without them the rest
    read 0.86, exactly what January–June sales of $20,000 or more read under the same
    screen and drop (0.86, n=29).

  The vacant-sale model moved the same way, from 0.56 of price on January–June STEB-valid
  sales to 1.05 here, so the shift is in the sample rather than in either estimator. **No
  value is changed.** If anything, valid vacant lots have sold about 20% above LYCD since
  2025, within the noise of a few dozen sales a year. The check is worth repeating once the
  July–December STEB codes are published. `_fresh_sales_test.py` now prints both checks:
  a `$20k+` line in every block, and a last block applying the new-construction drop to
  January–June.

The rest of this section is the September data.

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

**Rebuild (2026-12-18).** The neighbourhood price still passes: 13 of 65 borders flagged,
against 17 for the assessor, with a median jump of 0.118 (assessor 0.102) and land jumps
that track value jumps (correlation 0.74). The largest are unchanged: Hamburg–Windsor (land
2.2× higher on the Hamburg side), Colebrookdale–Douglass and Lower Alsace–Reading. The
variant ranking holds on the rebuild's 380 vacant sales:

| Version (rebuild) | Borders flagged | Typical jump | Vacant-sale error | COD |
|---|---|---|---|---|
| Town price, town lot size (town table) | 27 | 0.20 | 48.7% | 49 |
| Town price, county lot size | 40 | 0.27 | 44.9% | 43 |
| Town price, local lot size | 36 | 0.24 | 50.5% | 49 |
| Local price and local lot size | 12 | 0.10 | 50.8% | 50 |
| **Local price, county lot size (current)** | **13** | **0.12** | **46.6%** | **47** |
| Assessor 1994 split (benchmark) | 17 | 0.10 | — | — |

These are fitted with the density split, as in September; with one vacant share the current
version's error is 44.5%. The tables below are the September data.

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

| Area | Parcels | Median lot | Town table | Neighbourhood price | **Rebuild** | Vacant-sale model (rebuild) | Assessor |
|---|---|---|---|---|---|---|---|
| Reading city | 21,516 | 1,742 sq ft | 22.8% | 11.5% | **12.5%** | 17.2% | 30.6% |
| Rest of county, lots under 8,000 sq ft | 28,588 | 4,356 sq ft | 18.8% | 15.4% | **16.1%** | 22.8% | 30.5% |
| Rest of county, lots of 8,000 sq ft or more | 72,258 | 20,038 sq ft | 26.8% | 29.1% | **28.9%** | 27.8% | 29.5% |

On the rebuild, small lots carry about a point more land (the vacant share rose and the
size curve flattened), and large lots slightly less. That point is most of why the
section 5 savings shrank.

The town table gave Reading's rowhouse lots the same share as an average Reading lot,
because each town's own median lot set the curve. Measured against one county lot size,
Reading's small lots carry much less land. The vacant-sale model, fitted separately,
landed within a point of the new figure on the September data (12.3%); on the rebuild it
puts Reading at 17.2% (16.8% on v13). That shift is what moves the LVT result in section 5.

## 3. Problems in the 1994 split: before and after

| Problem | Before | With LYCD |
|---|---|---|
| Improved parcels with a degenerate assessor split (100% land or 100% building), all classes | 292 | All 206 residential and farm ones now have a market land value. The 86 in other classes (45 commercial, 35 exempt, 4 unknown, 2 industrial) are unchanged. |
| Residential improved parcels with assessor land ≤ $0 (condo-style) | 52 | All 52 have positive land; median $33,312 |
| Residential land share of improved value | assessor 29.7% | 25.0% (by construction) |
| Farm land share of improved value | assessor 24.2% (Clean & Green) | 57.2% (market; 49.7% before the rebuild) |
| Improved parcels where LYCD land exceeds the modeled total (land capped at the total) | — | residential 173 of 122,362; farm 448 of 5,028 (258 and 67 before the rebuild) |
| 1 Deka Rd (industrial, $0 improvements) | — | Unchanged: out of scope |

Checked: the condo-style parcels have their own small lots (median about 870 sq ft). They
are not copies of a parent lot.

## 4. Vacant-land guard and county scorecard

`_guard_predictions.py` (v12) sets residential (7,745) and farm (2,057) vacant parcels to
their LYCD land value. Farm was excluded before LYCD, because its assessor land is the Clean
& Green value.

| Guarded total | September data | v13 (2026-12-18) | **v14** |
|---|---|---|---|
| Residential | $42,627M | $42,478M | **$41,342M** |
| Farm | $6,440M | $6,440M | **$5,668M** |
| Exempt | $1,657M | $2,838M | **$2,785M** |

**Scorecard** (`_assessment_scorecard.py`, all valid sales):

| Class | Sales, Sept → rebuild | Our COD | Our PRB | Assessor COD |
|---|---|---|---|---|
| Residential | 18,959 → 21,239 | 13.35 → 16.33 | −0.127 → −0.131 | 21.5 → 21.6 |
| Farm | 406 → 451 | 33.89 → 37.79 | −0.542 → −0.407 | 52.6 → 53.2 |
| Commercial | 929 → 1,040 | 45.0 → 49.4 | — | 42.3 → 42.6 |
| Industrial | 83 → 86 | 62.1 → 67.6 | — | 45.0 → 47.9 |
| Exempt | 162 → 172 | 78.1 → 63.2 | — | — |

The rebuild column is v14. On v13 it read farm 38.05, commercial 48.9 and exempt 62.8; the
residential and industrial scores didn't change.

**The residential COD rise is mostly a change in what is measured.** The scorecard scores
values on the sales the models trained on. The September production model fit its own
sales more tightly (its LightGBM member scored 10.9 on its own sales, against 14.3 now), and
2,280 more sales are in the score. On the 3,796 sales the September run held out, which
neither model's score is flattered on, the rebuild does better: COD 17.5 against 18.4.

**Farm and commercial COD rose too.** Farm values now use the steeper size curve (section
1), and commercial and industrial gain 111 and 3 newly valid sales. The 11 land sales
recorded as improved C/I/A sales (section 6) are now dropped at stage 2 by the
built-after-sale screen in `settings.json`, so the scorecard no longer needs to leave them
out.

**Exempt value rose from $1.66B to $2.84B** ($2.79B on v14). The rebuilt exempt ensemble includes the linear
model, which values the largest exempt buildings by floor area (a 2.08M sq ft campus comes
to $64M, against $630k before). Exempt parcels pay no tax, so the LVT is unaffected.
Section 5c values exempt parcels by cost instead.

On vacant-parcel sales only, guarded values run at a median 0.93 of price for residential
(380 sales) and 0.91 for farm (110), against 0.90 and 0.91 in September. Section 2 gives
their out-of-fold accuracy.

The residential PRB (−0.131) is still outside IAAO's ±0.05 band, as it was before LYCD.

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
S4L the credits come to $26.7M, $0.8M less than today, because some homes' school tax drops
below their credit; a district would in practice spread that to its other homesteads. Run
with `HS=0`, the script reproduces the results without relief exactly. The aggregate land
share on the S4L basis is 33.7% (33.9% on v13, 32.0% before the rebuild).

Median % change in bill vs today, with the share paying less in parentheses. Every
scenario uses the v14 model values (2026-12-19); the last column is S4L on v13.

| Lens | S4 assessor split | S4v vacant model | S4k K–Y | **S4L LYCD** | S4Ls (split only) | S4L on v13 |
|---|---|---|---|---|---|---|
| SVI Q5 (most vulnerable) | +20.0% (33%) | −17.8% (73%) | −10.5% (62%) | **−28.2% (75%)** | −29.1% (75%) | −31.2% (76%) |
| SVI Q1 (least vulnerable) | +0.0% (47%) | +0.0% (50%) | −14.3% (64%) | **+0.0% (49%)** | 0.0% (50%) | −0.2% (51%) |
| Reading SD | +17.6% (36%) | −17.8% (74%) | −8.8% (62%) | **−28.0% (75%)** | −28.7% (76%) | −31.1% (77%) |
| Rest of county | +8.0% (39%) | −1.7% (54%) | −12.9% (63%) | **−3.8% (54%)** | −5.1% (55%) | −6.6% (56%) |
| Tenant-occupied | +19.9% (31%) | +0.0% (47%) | +0.0% (44%) | **+0.0% (45%)** | +0.0% (46%) | +0.0% (46%) |
| Homesteads | +2.9% (44%) | −5.5% (61%) | −20.1% (72%) | **−11.8% (62%)** | −12.9% (63%) | −14.6% (64%) |
| Residential | +10.8% (40%) | −6.4% (62%) | −16.4% (68%) | **−13.2% (62%)** | −14.3% (63%) | −16.1% (65%) |
| Vacant | +261.0% (5%) | +291.1% (5%) | +480.9% (5%) | **+277.1% (5%)** | +343.9% (5%) | +262.7% (5%) |
| Commercial | +55.6% (29%) | +87.3% (23%) | +156.0% (15%) | **+105.0% (21%)** | +102.7% (22%) | +132.3% (18%) |
| Industrial | −33.1% (59%) | −22.2% (55%) | +5.5% (47%) | **−16.0% (54%)** | −17.6% (54%) | −19.9% (55%) |
| Apartment | −44.7% (70%) | −37.0% (66%) | −9.7% (54%) | **−29.7% (63%)** | −30.5% (64%) | −33.4% (65%) |

**History of the S4L column.** The town-table S4L (2026-12-15) left the most vulnerable fifth
and Reading about even (+0.5%, +1.8%). The neighbourhood price moved them to about −37%;
municipal taxes and homestead relief (2026-12-16) moved every equity lens by at most 4.4
points, toward larger savings; the 3× commercial cap (2026-12-17) moved them back by 1.3–2.9
points (SVI Q5 −35.5%, Reading −35.4%). The rebuild (v13) then moved them back about 4 more
points. Its two causes: residential land rose slightly (small lots now carry about a point
more land, section 2c), and the vacant share rose from 0.084 to 0.101, so vacant lots carry
more of the tax. Bringing prices to the valuation date (v14) moved them back about 3 more
points: commercial values fell about 16% against 2.7% for homes, so commercial land carries
less of the shifted tax.

**In dollars** (median yearly bill, county + school + municipal, after homestead relief):

| Group | Parcels | Today (S0) | Pure LVT (S4L) | Median change |
|---|---|---|---|---|
| SVI Q5 (most vulnerable) | 28,881 | $1,662 | $1,191 | −$425 |
| Reading SD | 25,276 | $1,477 | $1,067 | −$386 |
| Homesteads | 73,265 | $4,753 | $4,556 | −$403 |
| Residential | 130,092 | $4,193 | $3,845 | −$416 |
| Commercial | 7,751 | $5,514 | $9,878 | +$3,710 |

Municipal taxes raise the dollar stakes most in Reading, where the city rate (19.2 mills)
is above the school rate (17.9). Reading's homestead credit ($731) is the county's
largest, so it lowers Reading bills today and under LVT alike: a Reading homestead's
median bill goes from $1,166 to $745 ($713 on v13, $661 before the rebuild).

**Reading the table**
- **The equity story holds, a little smaller.** On the rebuilt neighbourhood-price LYCD, pure
  LVT cuts the median bill by about 28% for the most vulnerable quintile and for Reading SD,
  against 31% on v13 and about 35% before the rebuild. About three in four of those parcels pay less.
- **The three market-based land bases agree on direction, less on size.** LYCD (−28.2%), the
  vacant-sale model (−17.8%) and Kolbe–Yatchew (−10.5%) all cut the most vulnerable
  quintile's bills. On the September data they agreed at 29–35%; on the rebuild the two
  model-based bases give smaller cuts, because both now put more land on small lots (the
  vacant-sale model puts Reading at 17.2% land, against LYCD's 12.5%). The town table was the
  outlier in September, and its "neutral" result came from the border artifact.
- **Homeowners and residential gain** (−11.8% and −13.2%). Tenant-occupied parcels break even
  (+0.0%). Commercial pays more (+105%).
- **The vacant-lot valuation choice matters to vacant-land owners, not to the equity
  lenses.**
  - The S4L-to-S4Ls gap is about 1 point on the SVI, Reading, tenant, homestead and
    residential lenses, and 67 points on the vacant lens (+277.1% vs +343.9%).
  - For non-Clean & Green vacant residential and farm parcels, the tax base is $527M under
    LYCD vs $726M on the old model value ($558M under LYCD on v13, $518M before the
    rebuild). Total bills are $28.2M vs $38.6M; today they are $5.9M.
  - Median vacant residential bills: built-up lots (3,200) $1,537, against $182 today;
    other lots (4,544) $3,092, against $414. In Reading SD (992 vacant residential lots)
    the median goes from $155 today to $582.
- **Compare scenarios within this table only.** The S4, S4v and S4k columns differ from the
  August report, because the model values have been rebuilt since v6.
- **The land basis still decides the size of the equity gain,** and every market basis agrees
  on its direction: "vulnerable areas and homeowners gain; commercial and vacant land pay
  more."

## 5a. How much the result depends on commercial land

LYCD covers residential and farm land only. Commercial, industrial and apartment parcels
keep the assessor's 1994 land split, scaled to market: land is 29.5% of their improved
modeled value (v14, after the section 6 cap). This section checks whether sales could do better, and how far the LVT
result moves if that share is wrong (`_ci_land_check.py`, checked 2026-12-16).

**The vacant sales can't beat the assessor here.** On the rebuild Berks has 73 valid vacant
commercial and industrial sales (61 commercial, 12 industrial; median $190k at 1 January 2026 prices, 1.7 acres),
against 380 for residential. Every method tried does worse on them than the assessor:

| Method (scored on the 73 sales) | Sales | Median error | Value ÷ price | COD | Correlation |
|---|---|---|---|---|---|
| **Assessor land ÷ CLR** | 72 | **58.0%** | 1.04 | 56.4 | **0.81** |
| Commercial vacant-sale model (its own training sales) | 50 | 59.5% | 1.18 | 64.5 | 0.50 |
| LYCD-style, neighbourhood home price, out of fold | 73 | 67.2% | 1.23 | 65.3 | 0.68 |
| LYCD-style, residential size curve, out of fold | 73 | 73.9% | 1.08 | 71.3 | 0.68 |
| One county price, no location, out of fold | 73 | 66.3% | 0.95 | 67.8 | 0.70 |
| Kolbe–Yatchew commercial (its own calibration) | 52 | 63.8% | 0.96 | 65.0 | 0.67 |

On v13's higher commercial prices the assessor's lead was wider (51.5% error); the
vacant-sale model now comes within 1.5 points, but only on its own training sales.

The assessor's 0.81 correlation is unusually high for 1994 values. A likely reason,
not tested: newly split commercial lots are assessed close to the price they just sold
for, which would flatter the assessor on exactly these sales. Even so, nothing here
supports replacing it, so the LVT scenarios keep it.

**How much it matters.** Pure LVT (S4L land, county + school + municipal, homestead
relief credited, Clean & Green held out), re-solved with improved commercial, industrial and apartment land scaled up or
down. Median % change in bill against today:

| Commercial land vs today | SVI Q5 | Reading SD | Homesteads | Residential | Commercial | Industrial |
|---|---|---|---|---|---|---|
| Half (15%) | −11.6% | −9.3% | 0.0% | 0.0% | +21.0% | −49.0% |
| Three-quarters (22%) | −20.7% | −19.7% | −6.0% | −7.3% | +67.3% | −31.8% |
| **Today (30%)** | **−28.2%** | **−28.0%** | **−11.8%** | **−13.2%** | **+105.0%** | **−16.0%** |
| One and a quarter (37%) | −34.3% | −34.6% | −16.8% | −18.2% | +137.5% | −1.8% |
| One and a half (44%) | −39.2% | −39.8% | −20.9% | −22.4% | +163.6% | +3.9% |

- **The direction holds across the whole range:** vulnerable areas, Reading and
  homeowners pay less; commercial pays more.
- **The size doesn't.** Each quarter-step in commercial land moves the most vulnerable
  fifth's saving by 5–9 points. Halving commercial land cuts it from 28% to 12%, and the
  homestead gain disappears (0.0%).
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
- **Land curve.** On valid improved sales, fit
  `price = M × depreciated cost + a × T × (lot ÷ L)^b`, with T the neighbourhood home
  price. On v14's 1,064 sales: M = 0.99, b = 0.23 (1.16 and 0.21 on v13,
  whose higher commercial prices the multiplier absorbed). Out of fold it prices those
  sales with a 34% median error, against 30% for the modeled values the LVT uses (which
  were trained on these sales), so it's a usable but rough model. Land is the fitted land term.
- **Value minus cost.** Land is the modeled value minus M × depreciated cost, floored at 0.

| Land as a share of improved value | Today (1994 split) | Land curve | Value minus cost |
|---|---|---|---|
| Commercial (6,597 parcels) | 32.8% | 14.8% | 43.9% |
| Industrial (691) | 19.2% | 9.9% | 8.4% |
| Apartments (244) | 18.3% | 7.1% | 38.5% |
| **All** | **29.5%** | **13.4%** | **37.7%** |

Switching to Tyler's charts that bottom out at 20% or 50% good moves these by at most 5
points (all classes: land curve 12.7–13.4%, value minus cost 32.9–39.1%), because the
multiplier M absorbs the change. The two methods disagree for two reasons (measured on the
September data):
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
| Land curve (13.4%) | −5.2% | −2.9% | 0.0% | +2.3% | +83.5% | +20.8% | −59.4% |
| **Today, 1994 split (29.5%)** | **−28.2%** | **−28.0%** | **−11.8%** | **−13.2%** | **+105.0%** | **−16.0%** | **−29.7%** |
| Value minus cost (37.7%) | −29.7% | −27.8% | −17.2% | −17.8% | +103.2% | −100.0% | +36.0% |

- **The cost check brackets the 1994 split, so it stays.** It can't pick a better
  number: the two cost-based splits span 13% to 38%, and 30% sits inside.
- **Vulnerable areas and Reading save under every basis tested,** from about 3% to 30%.
- **The homestead gain depends on commercial land.** It shrinks steadily as commercial
  land falls: −11.8% at 30%, none at 15% (section 5a) or at the 13% low bound, where
  residential bills rise slightly (+2.3%).
- The −100% industrial figure under value minus cost is an artifact of zero land on
  obsolete plants, not a real prediction.

## 5c. Exempt parcels by cost (added 2026-12-20)

Sales models can't value most exempt property: schools, churches, hospitals and campuses
almost never sell, and the exempt model values its largest buildings by floor area
(section 4). `_exempt_cost.py` values them the way an assessor would: building cost for
special-purpose buildings, and land at its best alternative use.

- **Buildings.** Tyler's depreciated cost, priced exactly as in section 5b, times the same
  market multiplier (M = 0.99, fitted on commercial sales). This applies to the 1,290
  exempt parcels with buildings in the county's commercial file.
- **Land.** The larger of two values: the parcel as a residential lot (the LYCD
  residential vacant curve, with its 50-nearest-sales price) or as farmland (the LYCD farm
  curve at its town's rate). The residential curve flattens quickly with lot size, so
  above about 1.6 acres the farm value is the larger (813 parcels).
- **Everything else.** The 897 improved parcels with no commercial building record have
  house-type buildings and sell like houses, so they keep the sales model. The 2,272
  vacant parcels get their land.

| Exempt parcels | Parcels | Sales model | Cost and land |
|---|---|---|---|
| With a priced building (cost + land) | 1,290 | $1,778M | $3,288M |
| Vacant (land) | 2,272 | $690M | $580M |
| House-type buildings (sales model kept) | 897 | $319M | $319M |
| **All** | **4,459** | **$2,787M** | **$4,188M** |

The large buildings move most. The 2.08M sq ft campus costs $624M to replace and comes to
$311M after depreciation, against $63M from the sales model, which has seen nothing like it
sell.

**Against sales:**
- **151 house-type sales:** unchanged (COD 9.1).
- **13 sales of parcels with a priced building:** median 0.90 of price, against 1.12 for
  the sales model, but far more scattered (COD 56.9 against 30.5). The sales model was
  trained on these sales and the cost values weren't. The largest, $87.4M for 62 acres, is
  valued at $33M; a hospital-type sale probably carries value beyond the real estate.
- **8 vacant sales:** land comes to 0.87 of price (COD 67.5). The sales model put them at
  3.6 times price.

**Beyond the evidence.** 65 parcels are larger than the largest vacant farm sale (154
acres): 40,577 acres, mostly game lands, parks and watershed. At the farm rate their land
comes to $572M. Forest land likely sells below farmland, so this is probably high. These
parcels are flagged (`beyond_evidence` in `out/land/exempt-cost.parquet`); without their
land the exempt total would be $3.62B.

Exempt parcels pay no tax, so no bill changes. The guarded roll (section 4) still carries
the sales model's exempt values; quote this section's instead.

## 6. Limitations

- **Residential vacant-sale evidence cannot fully tell the methods apart.** On the rebuild
  LYCD leads the assessor and the vacant-sale model on all 380 sales out of fold. On the 30
  post-pull sales it reads 1.74× price, but that comes from the stand-in screen and 11 sales
  under $20,000; on the rest it reads 0.86 (section 2b).
  The residential level (25%) is a judgement within the 20–30% the evidence spans, closest
  to the vacant-sale model (section 1); it is not observed directly.
- **The neighbourhood price needs coordinates and a nearest-sales step.** Every
  residential parcel has a centroid today. The workbook does the step by formula, about
  380 × 21,000 distance calculations per recalculation. LibreOffice handled it in the
  build check; Excel hasn't been tried.
- **Border jumps remain at 13 borders,** the largest Hamburg–Windsor at 2.2×. That is
  fewer than the assessor's 17, but an appellant on those lines could still point to one.
- **Farm stays on the town table,** so farm land still steps at town and school-district
  borders.
- **No outlier trimming** of vacant sales, so the Excel LINEST equals the Python fit.
- **s_imp is a stated number in the workbook.** Solving it needs every parcel's modeled
  value, which the workbook doesn't carry. Clipping at the parcel's total moves it by less
  than 1%.
- **Farm land scales almost one-for-one with acreage** (b = 0.98 on the rebuild, 0.59 before;
  the 0.59 came from one bad sale, section 1). The exponent is stable, but above 80 acres it
  rests on 4 vacant sales. It fits vacant farm sales better, but puts 57% of improved farm
  value in land, and 448 improved farms (339 of them over 80 acres) have land capped at their
  modeled total, leaving them no building value. The farm scorecard COD rose from
  33.9 to 37.8. Before LYCD, the main farm model priced vacant farmland about 56% above its
  sale prices; LYCD fixes that level but is less uniform.
- **Farm is thin.** 110 vacant sales, and about half the parcels on school-district or county
  rates.
- **Lot sizes come from the parcel map, and 327 parcels disagree with the county file by more
  than 2×** (checked 2026-12-19; list in `reports/berks2-acreage-mismatch.csv`). 147 are
  sub-parcel records, such as buildings on a shared lot, that inherit the parent's map
  outline. The other 180 are ordinary parcels (95 residential, 41 farm): in 134 the map shows
  more land, in 46 less. The 197 with an LYCD value carry $73.0M of land ($80.3M on v13) that rests on the map
  figure. The fits are unaffected: no vacant sale differs by more than 1.5×, and only 27 of
  25,753 valid sales differ by more than 2×. The worst case was a 62-acre Robeson farm sale
  ($600,000, 2022) whose parcel now maps at 0.25 acre, likely after a subdivision. It drove
  September's farm size exponent down to 0.59, and today's sales screening drops it. The
  county can say which acreage is right for each listed parcel.
- **Site improvements are taxed as land on developed lots** (the two-share design). A
  pure-LVT purist would separate them.
- **The scorecard's residential PRB is −0.131** on the rebuild (−0.083 before LYCD, −0.127
  in September), outside IAAO's ±0.05 band.
- **Commercial, industrial and apartment land keep the 1994 split** (30% of improved
  value). Vacant sales can't improve on it, a cost-based check brackets it at 13–38%, and
  the S4L gains scale with it; the homestead gain all but disappears at the low end
  (sections 5a and 5b).
- **Eleven commercial, industrial and apartment "sales" were land sales** (7 commercial,
  3 industrial, 1 apartment). They were left out of the September scorecard, and the rebuild
  drops them at stage 2. Each building was finished in a
  later year than the sale, so the record pairs a lot's price with today's building. The
  county's own viewer confirmed one: 401 Delaware Dr, Maxatawny sold vacant in September 2021
  for $130,000, and its machine shop was permitted in 2022–23 and assessed as new
  construction in October 2023 (`built_after_sale.py`). Leaving them out (September data):

  | Scorecard | Our COD | Assessor COD |
  |---|---|---|
  | Commercial (936 → 929 sales) | 59.9 → **48.9** | 44.8 → **42.3** |
  | Industrial (86 → 83) | 65.5 → **62.1** | 62.9 → **45.0** |
  | Apartment (12 → 11) | 173 → **108** | 226 → **62** |

  Residential, farm and exempt are unchanged. Retraining the models without these sales was
  tested and did not help: on the other 929 commercial sales COD went 52.4 → 53.5, within
  noise. So the September values were kept and only the scoring changed (2026-12-16). The
  screen sits in `settings.json`, and the 2026-12-18 rebuild applies it at stage 2.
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
  - **On v14** the cap brings down 380 commercial values (650 on v13, 847 in September);
    the commercial roll is $8.42B ($10.04B on v13).
- **Commercial values are still less uniform than the assessor's** (COD 49.4 against 42.6
  on v14's 1,040 sales; 45.0 against 42.3 on 929 in September), and building cost
  doesn't fix it. The rest of this bullet is the September data. Adding Tyler's depreciated cost to an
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
  (S4L credits $0.8M less than today) isn't passed on to other homesteads. Bills use 2026 county and
  municipal mills and FY2025-26 school mills; 13 parcels whose school code disagrees with
  their tax district keep their school district's rate.
- **v14 depends on an openavmkit change not yet merged upstream** (#443: time-adjust sale
  prices to the valuation date). Without it openavmkit adjusts to the last sale date, which
  puts commercial values about 20% higher and gives the v13 figures. The rebuild's earlier
  fix (sale building age when the sales table has no year built) was merged upstream as #441
  on 2026-12-18.
- **Exempt values come from cost, not sales (section 5c).** The rebuilt exempt sales model
  values its largest buildings by floor area (total $2.79B on v14), so its values shouldn't
  be quoted. Section 5c's cost values total $4.19B, of which $572M is farm-rate land on 65
  tracts larger than any farm sale, likely high. Exempt parcels pay no tax, so neither
  touches the LVT.

## Reproduce (`PYTHONIOENCODING=utf-8`)

The scripts live in `scripts/berks2/` (moved there 2026-12-15) and run from any folder;
their data stays in the gitignored `notebooks/pipeline/data/us-pa-berks2/`.

```
python -m pytest scripts/berks2/test_lycd_core.py scripts/berks2/test_built_after_sale.py scripts/berks2/test_guard_rules.py -q   # 46 tests
python scripts/berks2/_ky_land.py            # Kolbe-Yatchew land (S4k), read by _lycd_land.py
python scripts/berks2/_lycd_land.py          # table, values, ladder
python scripts/berks2/_lycd_comp_support.py  # comp support per parcel (before the workbook)
python scripts/berks2/_lycd_workbook.py      # workbook + CompGrid + recalc check
python scripts/berks2/_guard_predictions.py  # guard v12 (adds the 3x-assessor cap on C/I/A)
python notebooks/pipeline/data/us-pa-berks2/_income_approach.py     # income values
python notebooks/pipeline/data/us-pa-berks2/_income_final_roll.py   # roll reads the guarded values
python scripts/berks2/_assessment_scorecard.py   # leaves out C/I/A land sales (built_after_sale.py)
python scripts/berks2/_lvt_shift.py          # S4L / S4Ls + out/lvt/lycd-lens-summary.csv (§5 table)
python scripts/berks2/_ci_land_check.py      # 5a: commercial land scores + LVT sensitivity
python scripts/berks2/_ci_land_residual.py   # 5b: Tyler cost check (CHART=4020/8050 for sensitivity)
python scripts/berks2/_exempt_cost.py        # 5c: exempt by cost (after 5b at CHART=4035)
python scripts/berks2/_fresh_sales_test.py   # 2b; needs in/refresh-2026-12/ pull
python scripts/berks2/_acreage_mismatch.py   # section 6 acreage list
python scripts/berks2/_lycd_smooth_variants.py   # 2c variant table
python scripts/berks2/_lycd_smoothness.py                # 2c border check
```

The 2026-12-18 rebuild first re-ran openavmkit pipeline stages 1–3 for every group, then the
steps above in this order. The pre-rebuild output snapshot was deleted on 2026-12-19.

Backups of the pre-LYCD state are saved as `*.pre-lycd.*` next to each output, and as
`_lvt_shift.pre-lycd.py`. The town-table outputs (before section 2c) are in
`out/land/pre-local/`.
