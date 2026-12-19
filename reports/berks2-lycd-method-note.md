# Land values from sales: a method note for Berks County

December 2026 (rebuilt 18 December; prices at 1 January 2026 from 19 December) · residential and farm parcels

**What this is.** A land value for each of Berks County's 137,192 residential and farm
parcels, built only from Berks sales, by formulas the assessment office can rebuild every
year in a spreadsheet (`berks2-lycd-rate-table.xlsx`). The full analysis is in
`berks2-lycd-land-2026-12.md`. Commercial, industrial, apartment and exempt land is not
covered.

**Why it's needed.** The current split between land and building dates from the 1994 base
year, and it puts land at about 30% of value almost everywhere: 30.6% for Reading
rowhouses and 29.5% for suburban lots of half an acre or more. Estimated from sales, the two
are about 13% and 29%.

## The formula

```
land = share × T × (lot ÷ L) ^ b
```

| | Residential | Farm |
|---|---|---|
| **T**, local price level | median time-adjusted price of the 50 nearest valid home sales | median valid farm sale price in the town (school district, then county, when the town has fewer than 10) |
| **L**, reference lot | 7,841 sq ft, the county median lot of valid home sales | median lot of the same sales as T |
| **b**, size exponent | 0.331 (doubling a lot adds 26%) | 0.982 (doubling nearly doubles it) |
| **share**, vacant lot | 0.101 | 0.359 |
| **share**, land under a house | 0.190 | 0.359 |

- **Sales used:** valid arm's-length sales (state STEB codes) through June 2026,
  time-adjusted to 1 January 2026; one sale per parcel, the latest. 20,859 home sales,
  341 farm sales, 380 residential and 110 farm vacant-lot sales.
- **b and the vacant share** come from one straight-line fit on the vacant sales:
  ln(price ÷ T) against ln(lot ÷ L). In the workbook this is `LINEST` on the Calibration
  sheet.
- **The improved share (0.190)** is set so residential land totals 25% of improved market
  value. The evidence spans about 20–30%: a vacant-land model applied to improved parcels
  gives 25.9%, lots that were sold and then built on about 23%, new homes about 20%, and the
  1994 split 30%.
  25% is a judgement inside that range. It is a stated input in the workbook.

## How well it holds up

| Check | Sales-based land | Current (1994) land ÷ CLR |
|---|---|---|
| All 380 residential vacant sales, median error (each fitted without itself) | **44.5%** | 52.3% |
| Same sales, against a vacant-land model scored the same way (372 sales) | **43.7%** | model 47.5% |
| All 110 farm vacant sales, median error | **33.3%** | 91.7% (Clean & Green use value) |
| Town borders where land jumps more than 25% (of 65) | **13** | 17 |
| Parcels whose value falls inside their 5 adjusted comps' range | 92–94% | — |

Vacant-lot prices are noisy, so 45% median errors are normal for any land method. The
comparison that matters most is the largest one: all 380 residential vacant sales.

## Questions you are likely to ask

**Why is vacant land valued lower than land under a house?** Raw lots and developed lots
are different products. Berks vacant lots sell for about 19% of the town's median house.
The 28 lots that were sold and then built on sold for much more (43%): valued at the
improved share they come out at 1.11× their prices, and at the vacant share 0.59×. Lots
still vacant come out at 0.93× under the vacant share. A developed lot carries utilities,
septic, driveway and approvals; the improved share counts those as land.

**Why not take the sale price and subtract the building cost?** It depends entirely on the
cost assumed. For the 115 homes sold in the year they were built or the year after, land is
27% of price at $150/sq ft of building, 21% at $162 and 3% at $200. Berks has no residential
cost table to settle it. The improved share implies $169/sq ft, a plausible figure.

**The comps on the CompGrid sheet spread widely.** They do. Five nearby vacant sales,
adjusted for location and size, typically differ 4–7× from lowest to highest; that is the
vacant-lot market. The formula is fitted on all the sales at once, so it usually lands
inside that range, 5–10% below the comps' median. Treat the grid as support for a
range, not a single figure.

**Reading's land values look low.** Land is 12.5% of a Reading home's value here, against
30.6% in the 1994 split. The vacant-land model, fitted separately, finds 17.2%. Reading's
rowhouse gap lots sell for about 5% of the town's median house.

**Why a neighbourhood price instead of a town rate table?** A town table made land jump
at town lines: at Hamburg–Windsor, land was 4.8× higher on one side for homes of the same
value. The nearest-50-sales price cut the flagged borders from 27 to 13 and lowered the
error on vacant sales from 49% to 45%.

## Rebuilding it each year

1. **Sales sheet:** paste one row per parcel, its latest valid improved sale, with the
   time-adjusted price and the parcel centroid's latitude and longitude (room for 50,000).
2. **VacantSales sheet:** paste the valid vacant sales, farm block first, then
   residential. Each sale's T, and b and the vacant shares, recalculate.
3. **Checks sheet:** every line must read OK before the values are used.
4. **CompGrid sheet:** type any parcel key into B3 to see its land value, its 5 nearest
   vacant sales adjusted to it, and the 50 home sales behind its T.

Recalculated in LibreOffice, the workbook reproduces the Python values to the cent. Excel
hasn't been tried.

## Known limits

- **The 25% level is a judgement, not observed:** it rests mainly on one model, inside a
  20–30% range of evidence. At 20%, land under homes would be a fifth lower.
- **Sales after June 2026 need the state codes.** On 30 vacant sales recorded July–October,
  screened without the state codes, the formula reads 1.74× price. That comes from the
  sample: 11 sold for under $20,000 (side lots and nominal deeds), and without them it reads
  0.86. On validated sales it reads 0.74–0.93 of price, so the vacant share stands.
- **13 borders still jump by more than 25%,** the largest Hamburg–Windsor at 2.2×.
- **Farm is thin** (110 vacant sales) and still uses town rates, so it steps at town lines.
  Its size exponent near 1 is stable (robust fits 0.93–0.94), but above 80 acres it rests
  on 4 vacant sales. There a farm's land comes out near its whole value: 448 of 5,028
  improved farms, 339 of them over 80 acres, are capped at their modeled total.
- **Site improvements count as land** on developed lots, by design.
