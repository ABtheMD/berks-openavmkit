# Berks County — School-District Location Weights (Residential MRA)

**Generated:** 2026-06-05
**Locality:** `us-pa-berks` (Berks County, Pennsylvania)
**Build:** `feature/settings-generator` @ merge `0df1e63` (openavmkit **v0.6.0**); land-use
grouping via the built-in `collapse_sparse_categories` (78 surviving land-use levels +
OTHER). Figures from the 2026-06-05 full-county run.
**Source:** `out/models/residential/main/mra/params.csv` (enriched residential MRA); district
code→name crosswalk from `Berks_CAMA_Exports_Metadata.pdf` ("School District Codes", p.17).
**Companion to:** `reports/berks-county-ratio-study-2026-06-03.md`

These are the `school_district` coefficients from the residential MRA — the
**all-else-equal location premium** each district carries. For two otherwise-identical
homes (same size, age, condition, exterior, etc.), this is how much value the school
district *alone* adds or subtracts.

---

## Headline: a ~$109,000 spread

| | District | Weight |
|---|---|---|
| **Most valuable** | **Wyomissing Area (S18)** | **+$89,328** |
| **Least valuable** | **Reading (S19)** | **−$20,001** |
| **Difference** | | **≈ $109,329** |

An identical house in **Wyomissing Area** is worth about **$109k more** than the same house
in the **Reading** city school district, purely from location. Reading (the urban core) is
the only district with a *negative* weight — and it is the district the size-only model had
been over-predicting ~2×, which adding this variable corrected (district-19 median ratio
1.95 → 0.94; see the main report §7).

---

## Full ranking (named)

Coefficients are relative to the **dropped reference district, Antietam (S01) = $0**
(one-hot encoding holds one level at $0, baked into the intercept). Values above $0 are
*more* valuable than Antietam; Reading is *below* it.

| Rank | District (code) | Weight (vs Antietam) |
|---|---|---|
| 1 | Wyomissing Area (S18) | **+$89,328** |
| 2 | Cocalico (S20) | +$70,736 ⚠️ |
| 3 | Upper Perkiomen (S13) | +$69,576 |
| 4 | Twin Valley (S16) | +$65,356 |
| 5 | Oley Valley (S12) | +$58,419 |
| 6 | Boyertown Area (S02) | +$53,041 |
| 7 | Daniel Boone Area (S05) | +$51,840 |
| 8 | Brandywine Heights Area (S03) | +$47,698 |
| 9 | Kutztown Area (S10) | +$47,677 |
| 10 | Wilson (S17) | +$41,012 |
| 11 | Governor Mifflin (S08) | +$33,867 |
| 12 | Schuylkill Valley (S14) | +$32,774 |
| 13 | Tulpehocken Area (S15) | +$32,589 |
| 14 | Hamburg Area (S09) | +$24,150 |
| 15 | Conrad Weiser Area (S04) | +$23,499 |
| 16 | Fleetwood Area (S07) | +$23,437 |
| 17 | Muhlenberg (S11) | +$17,189 |
| 18 | Exeter Township (S06) | +$13,024 |
| — | **Antietam (S01)** | **$0 (reference)** |
| 19 | **Reading (S19)** | **−$20,001** |

---

## How to read these

- **They are marginal, all-else-equal effects.** The model already controls for size, age,
  condition, exterior, heating, foundation, baths, land area, use code, and frontage, so
  the district weight is the *additional* premium attributable to location after holding
  the house's physical characteristics constant. It is **not** the difference in average
  sale price between districts.
- **The ordering is sensible.** Affluent suburban districts (Wyomissing Area, Twin Valley,
  Oley Valley, Daniel Boone) sit at the top; the City of Reading sits at the bottom — the
  expected urban/suburban value gradient for Berks.
- **Antietam being the $0 reference is an encoding artifact**, not a claim that Antietam is
  cheapest. Antietam lands in the lower-middle of the range; Reading is the genuine floor at
  −$20k *below* Antietam.

## Caveats

- ⚠️ **Cocalico (S20)** is a tiny sliver of Berks (only ~4 parcels — most of Cocalico SD is
  in Lancaster County). Its +$70,736 coefficient (now the 2nd-largest) is a **sparse-sample
  artifact** and must not be trusted. Upper Perkiomen (S13, ~1,000 Berks parcels) is also
  relatively small. The new `collapse_sparse_categories` config does **not** apply to
  `school_district` — only to the land-use code — so these district coefficients are still
  raw; openavmkit's MRA standard-error output (v0.6.0) or dropping <N-parcel districts would
  confirm/strip the noise.
- Weights come from the **enriched residential MRA** (production model), trimmed ratios,
  valuation date 2026-01-01. They shift slightly with the train/test split seed and variable
  set (e.g., the land-use grouping change moved the top↔bottom spread from ~$113k to ~$109k).
- The model keyed on the geo layer's numeric `SCHOOL` code (`01`–`20`), which maps 1:1 to
  the metadata's `S01`–`S20` district IDs used for the names above.
