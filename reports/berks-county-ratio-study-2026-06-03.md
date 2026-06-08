# Berks County (PA) — AVM Ratio-Study Report

**Generated:** 2026-06-03 (residential model enriched in two passes same day: +CAMA
characteristics, then +`school_district`/grouped land use — see §3.1)
**Revised:** 2026-06-05 — **re-validated on openavmkit v0.6.0**; figures reproduce within
rounding (MRA COD 15.7/16.3 vs 15.8/16.3), and the manual top-30 land-use grouping was
replaced by the built-in `collapse_sparse_categories` (78 levels + OTHER, equivalent result).
Added the v0.6.0 **Vertical Equity Index (VEI)** — see §3.1 / §5.6.
**Locality:** `us-pa-berks` (Berks County, Pennsylvania)
**Tool:** OpenAVMKit pipeline (notebooks 01-assemble → 02-clean → 03-model), full-county run
**Valuation date:** 2026-01-01
**Build:** `feature/settings-generator` @ merge `0df1e63` (openavmkit **v0.6.0**, tag `v0.6.0`).
Original run was on `0.0.post1.dev756+g1bf0d4d22`.

---

## 1. Purpose

Validate the OpenAVMKit pipeline at full county scale and benchmark its outputs against an
independent, authoritative source: the Pennsylvania **State Tax Equalization Board (STEB)**
2025 Common Level Ratio study (certified 2026-05-20). For each land class we compare three
views of the same county:

1. **STEB (official):** the state-certified ratio study of the **county's existing assessments**.
2. **OpenAVMKit "assessor" baseline:** OpenAVMKit's own ratio study of those same existing
   assessed values (`assr_market_value`) — a check that the kit reproduces reality.
3. **OpenAVMKit MRA (modeled):** a fresh multiple-regression AVM built from sales.

All ratios are **assessment ÷ sale price**; STEB percentages are shown as decimals
(32.00% → 0.32). All figures are **outlier-trimmed** unless noted.

---

## 2. Dataset

**Source (public ArcGIS, no auth):** `services3.arcgis.com/dGYe1jDYrTw1wwpc`
(catalog: `https://opendata.berkspa.gov/api/feed/dcat-us/1.1.json`)

| Layer | Endpoint | Raw rows |
|---|---|---|
| CAMA Master (universe + sales) | `Berks_Assessment_CAMA_Master_File/FeatureServer/14` | 163,977 |
| CAMA Residential (bldg detail) | `Berks_Assessment_CAMA_Residential_File/FeatureServer/15` | 215,984 |
| CAMA Commercial (bldg detail) | `Berks_Assessment_CAMA_Commercial_File/FeatureServer/13` | 169,503 |
| County Parcels (geometry) | `Berks_County_Parcels_V2/FeatureServer/2` | 156,851 |

**Assembled universe:** 150,989 parcels (geometry-complete), 114,359 raw sales.
**Modeled valid sales (post-cleaning):** 23,794.

**Model groups** (keyed on the broad assessment `CLASS`, not the 183-value use code `LUC`):

| Group | Filter | Parcels | Sales |
|---|---|---|---|
| `residential` | `CLASS == R` | 130,122 | 101,289 |
| `commercial` | `CLASS == C` | 7,785 | 6,226 |
| (unmodeled) | F/E/I/A/UT/UE | ~12,955 | — |

**Key pipeline configuration / data prep applied:**
- Join key: derived `JOINPIN = PARID[2:14]` (= the 12-digit `PIN`); all CAMA + geo layers
  keyed on it; universe filtered to geometry-backed parcels.
- `land_class ← CLASS` on the master layer only (de-duplicated off the detail/geo layers).
- `bldg_area_finished_sqft ← BLDG_AREA`, a per-parcel coalesce of residential `SFLA`
  (else `sum(AREA1..AREA8)` from the commercial CAMA file).
- `valid_sale = sale_price ≥ $1,000` (drops $1 nominal transfers).
- `deed_id` = a robust `DEED_ID` (`BOOK-PAGE` where present, else a per-sale unique token)
  to keep the multi-parcel-deed heuristic from grouping deedless sales.
- `look_back_years = 10`; sales time-adjusted to the valuation date.
- `land_use_group ← LUC_GROUP` (the 407-level `LUC` collapsed to its top-30 values + `OTHER`) and
  `log_land_sqft ← LOG_LAND_SQFT` (`ln(1 + acres·43560)`) added in data-prep.
- Models run: `assessor`, `mra` (+ `ensemble`). Independent variables:
  - **residential (17, enriched):** numeric — `bldg_area_finished_sqft, land_area_sqft,
    bldg_age_years, bldg_stories, bldg_rooms_bed, bldg_rooms_bath_full, bldg_rooms_bath_half,
    bldg_rooms_total`; categorical — `bldg_condition_txt, bldg_exterior, bldg_heating,
    bldg_heating_fuel, bldg_foundation, land_use_group, location_factor, frontage_factor,
    school_district`. The `*_TXT` categoricals were decoded from the CAMA numeric codes in
    data-prep (e.g. `PHYCOND → bldg_condition_txt`, `EXTWALL → bldg_exterior`,
    `LOCATION → location_factor`) using the county metadata dictionary.
  - **vacant (residential land):** `land_area_sqft, log_land_sqft, land_use_group, latitude,
    longitude`.
  - **commercial:** `[bldg_area_finished_sqft, land_area_sqft]`.

---

## 3. Comparison by land class

> OpenAVMKit was configured with two model groups (`residential`, `commercial`), so the
> three-way comparison is available for those classes. STEB's other land classes are shown
> for reference in §4; OpenAVMKit did not model them (see §6).

### 3.1 Residential

*Figures below are from the **enriched 17-variable** MRA (final run 2026-06-03), which adds a
`school_district` location factor and replaces the 407-level `land_use_code` with a grouped
top-30 `land_use_group`. The earlier 16- and 3-variable runs are described in the box that follows.*

| Source | Sample (study / holdout) | Median ratio | COD (trimmed) | PRD |
|---|---|---|---|---|
| **STEB 2025 (official assessor)** | 4,167 | **0.320** | **21.98** | 0.979 |
| **OpenAVMKit — assessor baseline** | 19,754 / 3,933 | **0.31** | **17.7 / 18.8** | 0.98 |
| **OpenAVMKit — MRA (modeled, 17 vars)** | 19,814 / 3,966 | **0.99 / 0.98** | **15.8 / 16.3** | 1.02 |

*IAAO targets: median ratio 0.90–1.10; COD ≤ 15 (single-family); PRD 0.98–1.03.
All figures `max_trim = 0.1`, ratios vs time-adjusted sale price.*

**Vertical equity (VEI, new in v0.6.0).** The Vertical Equity Index measures how the
assessment ratio drifts across the value spectrum (0 = perfect vertical equity; sign follows
PRD): **assessor +43.2, MRA −11.2, ensemble +0.8**. This is the most striking equity result —
PRD rated the assessor roll as fine (0.98), but **VEI reveals large vertical inequity (≈43)
that PRD masked, and the MRA cuts it ~4× (to ≈11)**. So the MRA isn't only tighter (COD) and
re-leveled (median) — it is substantially more *vertically equitable*. (Treat the VEI
magnitudes as openavmkit-scale, directionally consistent with PRD, not absolute IAAO
thresholds. The ensemble's VEI ≈0.8 looks best but it remains under-leveled at median 0.65,
so the MRA is still the production model.)

**The MRA beats the county's own roll on uniformity** (study COD 15.8 vs the assessor baseline's
17.7) *and* re-levels it to full market (median 0.99 vs 0.31), with PRD in spec (1.02). The study
COD now sits essentially at the IAAO ≤15 single-family target; the holdout (16.3) is within a
point. Adding `school_district` tightened between-district equity sharply (§7), and collapsing
the 407-level land-use code (via v0.6.0 `collapse_sparse_categories`: 330 rare codes → OTHER,
78 levels kept) removed the sparse-category noise with no loss of accuracy.

> **Ensemble caveat.** The `ensemble` blend posts an even lower COD (14.9 study / 15.8 holdout)
> but its **median ratio is 0.65** — it is dragged off-level because it averages the well-leveled
> MRA (0.99) with the stale assessor baseline (0.31). Low dispersion at the wrong level is not
> useful, so **the MRA — not the ensemble — is the production model here.** A level-aware blend
> (or dropping the assessor leg) would be needed before the ensemble is reportable.

> **Earlier runs.** *3 variables (area, land, beds):* median ~0.99 but **COD ~25** — centered but
> scattered, *worse* than the legacy roll. *16 variables* (adding decoded CAMA condition, exterior,
> heating, foundation, baths, age, use code, location/frontage factors): COD **~25 → 16.3**, PRD
> 1.08 → 1.03. *17 variables* (this run, adding `school_district` + grouped land use): COD
> **16.3 → 15.8 (study) / 16.9 → 16.3 (holdout)**. Each layer of location/characteristic detail
> bought a further drop in dispersion.

**Learned dollar weights (MRA OLS coefficients, `mra/params.csv`).** Each categorical level is
one-hot encoded and its regression coefficient *is* its contribution to value — learned from
sales, not assigned:

| Variable | Weight | Variable | Weight |
|---|---|---|---|
| Finished area | **+$103 / sqft** | Condition: VeryGood | **+$49,692** |
| Building age | **−$493 / yr** | Condition: Good | +$15,120 |
| Full bath | +$18,903 | Condition: Fair | −$14,519 |
| Half bath | +$13,857 | Condition: Poor | −$13,680 |
| Foundation: Part/Full | +$22k / +$17k | Exterior: Stone / Stucco | +$30,843 / +$5,111 |
| Heating: Central AC | +$11,641 | Exterior: Brick | −$9,433 |
| School district (range) | **−$24,151 … +$88,962** | Frontage: DeadEnd | −$11,389 |
| Location: MajorStrip | +$435,320 | Location: SecondaryStrip | +$344,633 |

The condition ladder is monotonic, the size/age/bath signs are all sensible, and the new
`school_district` weights span ~$113k between the lowest- and highest-value districts — the spatial
signal that corrects district-level mis-leveling (§7). A few coefficients remain **collinearity or
sparse-category artifacts** and should not be read literally: `bldg_stories −$38,280` (at fixed
area, more stories ≈ narrower rowhomes), `Exterior: Brick −$9,433` (same effect), and
`Fuel: Solar +$172,897` (one-off sample). Grouping the land-use code removed the bulk of the
sparse-level noise (LUC dummies 155 → 28); the remaining artifacts live in `bldg_stories`,
`bldg_exterior`, and `bldg_heating_fuel`, where ENR/ridge regularization or collapsing rare levels
would be the next cleanup — without affecting the headline ratios.

### 3.2 Commercial

| Source | Sample | Median ratio | COD | PRD |
|---|---|---|---|---|
| **STEB 2025 (official assessor)** | 322 | **0.380** | **23.75** | 1.164 |
| **OpenAVMKit — assessor baseline** | ~200–1,031 | **0.25–0.26** | **34–43** | 1.10–1.16 |
| **OpenAVMKit — MRA (modeled)** | 198 (holdout) | **0.69** | **125–130** | 0.84–0.93 |

*IAAO target COD ≤ 20 (income/commercial). The commercial MRA is NOT production-usable —
see §5 and §8.*

### 3.3 Residential — vacant land

Initially the pipeline modeled **no** vacant land: the generator emitted an always-false
`vacant_sale` placeholder, so zero sales were tagged vacant and no land model ran. After
defining `vacant_sale = (building area == 0)`, **4,304 residential vacant-land sales** were
identified (was 0), ~502 valid for the land ratio study, ~400 modeled. STEB does not split
vacant land by residential/commercial, so the closest references are its Lot/Land classes.

| Source | Sample | Median ratio | COD | PRD |
|---|---|---|---|---|
| STEB 2025 — Lot (<10 ac) | 103 | 0.223 | 50.22 | 1.310 |
| STEB 2025 — Land (>10 ac) | 25 | 0.200 | 61.92 | 1.850 |
| **OpenAVMKit — assessor (vacant R parcels)** | 456 / 93 | **0.29 / 0.33** | **79.7 / 80.2** | 1.4–1.5 |
| **OpenAVMKit — MRA land model (enriched)** | 450 / 91 | **1.16 / 1.06** | **93.8 / 83.6** | 1.5–1.8 |

**Findings:**
- The `vacant_sale` fix **unblocked the land model**, and enriching it (adding `log(land_area)` +
  the grouped land-use code, on top of `land_area + lat/lon`) **fixed its level**: the MRA land
  median fell from **~1.5 → 1.06–1.16**, i.e., it no longer grossly over-predicts.
- **But land dispersion is still poor for everyone.** The MRA land COD stays **~84–94** and the
  county's own land assessments sit at **COD ~80** (level ~0.30) — both far above the improved
  residential roll (~16). STEB's land classes confirm land is intrinsically hard (Lot COD 50, Land
  COD 62); our COD is higher because the population differs (we measure *all* vacant R-class
  parcels; STEB's "Lot" is specifically small vacant lots).
- **The land model is better-leveled but still not production-usable.** Frontage and a true
  location factor — the fields that drove the residential gain — are **building-derived and blank
  on vacant parcels** (`location_factor` is constant "Neighborhood", `frontage_factor` all
  "UNKNOWN"), so the only land signals available were size (now log-transformed) and use code.
  Genuine land valuation needs zoning, parcel frontage/depth, and site influences the current feed
  lacks (see §8).
- The vacant split leaves the **improved** residential model unaffected (it trains on improved
  sales only); the residential gains in §3.1 are independent.

---

## 4. STEB land-class reference (Berks, 2025, trimmed)

Full state breakdown for context (OpenAVMKit modeled only Residential and Commercial):

| STEB land class | Sample | Median ratio | COD | PRD |
|---|---|---|---|---|
| Residential | 4,167 | 0.320 | 21.98 | 0.979 |
| Manufactured Home | 15 | 0.339 | 43.05 | 1.162 |
| Lot (<10 acres) | 103 | 0.223 | 50.22 | 1.310 |
| Industrial w/ Building | 35 | 0.403 | 37.62 | 1.458 |
| Commercial | 322 | 0.380 | 23.75 | 1.164 |
| Agriculture (10+ ac w/ bldg) | 90 | 0.267 | 28.35 | 1.106 |
| Land (>10 acres) | 25 | 0.200 | 61.92 | 1.850 |
| **ALL** | **4,755** | **0.321** | **23.50** | **1.008** |

**Certified Common Level Ratio (CLR) for Berks 2025: 32.1** (used in assessment appeals,
applicable 2026-07-01 → 2027-06-30).

---

## 5. Headline findings

1. **OpenAVMKit reproduces the official assessor study (validation).** OpenAVMKit measures the
   county's residential assessment ratio at **0.31** vs STEB's **0.32**, and the state's
   certified CLR is **32.1** — three independent measurements agree. This is strong evidence
   the kit's ratio-study engine and the full-county data pipeline faithfully represent Berks's
   actual assessments.

2. **Berks assessments are stale — about one-third of market.** A median ratio near **0.32**
   means assessed values sit at ~32% of current market value. OpenAVMKit quantifies the
   under-assessment exactly as the state does.

3. **The MRA model corrects the level.** The modeled median ratio is **0.99** on both the study
   and holdout sets, i.e., the AVM re-values residential property to *full market* — the central
   purpose of a refresh.

4. **Residential uniformity now beats the legacy roll.** With the decoded CAMA characteristics
   plus a `school_district` location factor and a grouped land-use code, the MRA's **COD fell from
   ~25 → 15.8 (study) / 16.3 (holdout)** — now *better* than the existing assessments' **17.7 /
   18.8**, with the study set essentially at the IAAO ≤15 single-family target. PRD moved into spec
   (1.08 → 1.02), removing the earlier regressivity. Location signal did the heavy lifting:
   `location_factor` first, then `school_district`, which tightened between-district equity and
   removed a 2× district mis-leveling (see §7). *(The `ensemble` blend shows a lower COD of ~15 but
   a median ratio of only 0.65 — under-leveled by averaging in the stale assessor values — so the
   MRA, not the ensemble, is the usable model; see §3.1.)*

5. **Commercial is not yet trustworthy.** OpenAVMKit's commercial assessor ratio (0.25–0.26)
   diverges from STEB (0.38), and the commercial MRA COD (125+) is unusable. Commercial has
   sparse sales and only a coarse `AREA1..8` size proxy.

6. **Vacant land: level fixed, dispersion still poor.** Fixing the `vacant_sale` flag surfaced
   4,304 residential vacant-land sales; enriching the land model with `log(land_area)` + grouped
   land use pulled its level from a ~1.5 over-prediction to **median ~1.06–1.16**. But COD stays
   **~84–94** (the county's own land COD is ~80), because the fields that fixed residential —
   frontage and a true location factor — are blank on vacant parcels. Land remains not
   production-usable and needs zoning/frontage/site attributes the feed lacks (§3.3, §8).

---

## 6. Dollar impact (residential)

Translating the level finding into tax-base terms:

| Quantity | Value |
|---|---|
| Existing assessed market value (residential universe, 130,122 parcels) | **≈ $13.3 billion** |
| OpenAVMKit MRA-modeled market value (enriched) | **≈ $40.6 billion** |
| Implied level (assessed ÷ modeled) | **≈ 0.328** |
| Implied uplift to full market | **≈ 3.05×** |

This is consistent with the 0.32 median ratio and the certified CLR of 32.1: bringing residential
assessments to market would roughly **triple the residential assessed base** (~$13.3B → ~$40.6B).

> **Important:** a full reassessment is **revenue-neutral by PA statute** — the millage rate rolls
> back so total tax collected is unchanged. This figure represents a **base re-leveling and a shift
> of relative burden**, not a tax increase. The modeled value is a research estimate, not a
> certified roll.

---

## 7. Spatial equity (residential MRA, by school district)

Median ratio and COD of the **enriched** MRA on residential sales, by school-district code
(codes only; name mapping not loaded), ratios vs time-adjusted price, `max_trim = 0.1`,
n ≥ 50:

| District code | n sales | Median ratio | COD |
|---|---|---|---|
| 19 | 4,680 | 0.94 | 26.8 |
| 17 | 2,046 | 1.01 | 10.7 |
| 08 | 1,804 | 0.99 | 12.8 |
| 06 | 1,603 | 0.97 | 13.6 |
| 11 | 1,601 | 0.99 | 11.5 |
| 02 | 1,207 | 0.99 | 16.9 |
| 04 | 1,087 | 1.01 | 13.8 |
| 05 | 1,053 | 1.00 | 11.8 |

**Finding — the location variables fixed between-district inequity.** In the 3-variable run,
district **19** was grossly mis-levelled: the size-only model over-predicted it **~2×** (median
1.95, COD 43.8) because it could not tell a low-value submarket from a high-value one of similar
size. Adding `location_factor` (16-var run) cut that to median 1.04, and adding `school_district`
as an explicit model variable (this run) brought it to a **near-level median 0.94**. Every other
large district now sits at **median 0.97–1.01 with COD 10.7–16.9** — essentially all inside the
IAAO ≤15 target *district by district*, not just county-wide. The `school_district` weights span
~$113k (−$24k for district 19 to +$89k for district 18), the explicit spatial leveling. District
**19** remains the least *uniform* (COD 26.8, well-leveled now but internally scattered) and is the
clearest candidate for a finer sub-market/neighborhood breakdown than the school-district proxy
(see §8.2). The lesson inverts the original version: progressive location detail moved the model
from "county COD masks large district inequity" to "leveled across all districts, one district
still internally noisy."

---

## 8. Points of improvement

### 8.1 Dataset

- **Deed coverage:** ~35% of priced sales have no `BOOK`/`PAGE` deed reference. A populated,
  unique deed identifier (or the instrument number `INSTRUNO`) would let the multi-parcel-deed
  validity heuristic work as intended instead of needing the unique-fallback workaround.
- **Commercial building size:** commercial area lives in `AREA1..AREA8` (multi-section), not the
  residential `SFLA`. The current coalesce sums them as a rough proxy; commercial valuation needs
  proper per-use areas, structure types, and unit/income attributes.
- **Nominal/non-arms-length sales:** 12.6% of priced sales are `$1`. A documented validity rule
  (price floor, deed-type filter) at source would be cleaner than the `$1,000` floor applied here.
- **Sale dates:** a handful of future/garbage sale years (2047, 2090, 2108) survive in the raw
  feed; tighten date validation at ingest.
- **Land attributes:** to value vacant land (and the land component of improved parcels), bring in
  zoning, frontage/depth, site influences, and a finer location field — area alone leaves land
  COD in the 50–160 range (§3.3).
- **Sale-time vacancy:** `vacant_sale` is currently inferred from *current* building presence; a
  reliable `year_built` (vs `sale_year`) would let it reflect vacancy *at the time of sale*.
- **Sampling alignment:** independent layer pulls were geographically disjoint at sample scale;
  for the full run, layers were re-pulled and `JOINPIN`-aligned. Future automated pulls should
  align on a common parcel key by construction.

### 8.2 Settings file

- **More model variables** (residential) — **DONE, and it worked.** Adding decoded CAMA condition,
  exterior, heating/fuel, foundation, age, story height, bath counts, use code, and the
  `location_factor`/`frontage_factor` fields (16-var run) pulled residential COD from **~25 → 16.3**;
  a second pass adding **`school_district`** as a model variable and replacing the 407-level
  `land_use_code` with a grouped top-30 **`land_use_group`** (17-var run) reached **15.8 study /
  16.3 holdout**, PRD 1.02 — better than the legacy roll and at the ≤15 target on the study set
  (§3.1, §7). Grouping the use code also cut the model from 195 to 94 coefficients with no accuracy
  loss. Remaining headroom: regularize the residual sparse-category artifacts (`bldg_stories`,
  Solar fuel, rare exteriors) and add a finer sub-district neighborhood field for district 19,
  whose level is now correct but whose internal COD is still ~27.
- **Vacant land variables** — **DONE (partial).** Adding `log(land_area)` + grouped land use to the
  vacant model fixed its level (median ~1.5 → ~1.1) but COD stayed ~84–94: frontage/location are
  blank on vacant parcels, so genuine improvement needs zoning/frontage/site data (§3.3, §8.1).
- **Per-group commercial variables:** model commercial on commercial-appropriate features
  (total/finished commercial area, use type, structure) rather than residential fields.
- **More model groups:** the universe contains unmodeled classes — `F`/agriculture (7,084),
  `E`/exempt (4,447), `I`/industrial (926), `A` (246). Add groups (or a land/vacant model) so
  these are valued instead of falling into `UNKNOWN`.
- **`deed_id` generation:** have the settings generator emit a unique-fallback `deed_id` rather
  than a plain `join(deed_book, deed_page)` that yields `nan-nan` for deedless sales.
- **`vacant_sale` generation (fixed):** the generator now infers `vacant_sale = (building area
  == 0)` when a building-area field is present, instead of an always-false placeholder that
  suppressed every land model. The land/vacant model needs ≥2–3 dense land variables
  (`land_area_sqft, latitude, longitude` used here) to avoid a degenerate variable set.
- **Sale-validity rules:** promote the `$1,000` floor (and any deed-type rules) into an explicit,
  documented `valid_sale` definition rather than an ad-hoc threshold.
- **Look-back / time adjustment:** the 10-year window + time adjustment worked well; revisit
  whether a shorter improved-sale window with the same time adjustment tightens COD further.

---

## 9. Methodology, caveats & glossary

- **"Assessor baseline" vs "MRA":** the assessor baseline runs the ratio study on the county's
  existing `assr_market_value`; the MRA builds new predicted values from sales and runs the same
  study on predictions. Same engine, different value column — that's why the baseline is a clean
  validation against STEB.
- **Trimming:** STEB trims outliers via IQR × 3 (IAAO-style); OpenAVMKit reports both raw and
  trimmed COD/PRD. Trimmed figures are compared here.
- **Time adjustment caveat:** OpenAVMKit time-adjusts a multi-year sale window to the valuation
  date, which removes market-movement dispersion and *lowers* its assessor-baseline COD (17.7)
  relative to STEB's raw-2025 COD (21.98). The **median ratio (level)** is the apples-to-apples
  number and matches cleanly; COD is directionally comparable, not identical.
- **Sample differences:** STEB uses county-certified 2025 valid sales; OpenAVMKit uses its
  cleaned, time-adjusted 10-year holdout/study sets. Sample sizes therefore differ by design.
- **Glossary:**
  - *Median ratio (level):* central tendency of assessment÷price; 1.00 = full market.
  - *COD (Coefficient of Dispersion):* average % deviation of ratios from the median —
    *uniformity/equity*. Lower is better; IAAO ≤15 SF residential, ≤20 commercial.
  - *PRD (Price-Related Differential):* >1.03 indicates regressivity (high-value under-assessed),
    <0.98 progressivity. Target 0.98–1.03.

---

## 10. Reproducibility

- Settings: `notebooks/pipeline/data/us-pa-berks/in/settings.json`
- Data prep / re-pull: `notebooks/pipeline/data/us-pa-berks/_download_full.py`
  (paginates ArcGIS at 2,000/req; converts epoch-ms dates to ISO), followed by the JOINPIN /
  BLDG_AREA / DEED_ID preparation documented in §2, then
  `_prep_derived.py` (adds `LUC_GROUP` = top-30 land-use codes + OTHER, and
  `LOG_LAND_SQFT` = `ln(1 + acres·43560)`).
- Run: notebooks 01→03 with env var `LOCALITY=us-pa-berks` (or the headless `_run_all_berks.py`,
  which clears all three stage checkpoints and runs assemble → clean → model in sequence).
- Lever validation harness: `_experiments.py` A/B-tests variable sets on the existing train/test
  split without a full re-run (used to vet `school_district`, grouped land use, and `log(land)`).
- Sample (~5k) fast-iteration data preserved at `in/_sample_backup/`.

*Figures in this report are from the 2026-06-03 full-county run; absolute COD/PRD values depend
on the random train/test split seed and the trimming/time-adjustment settings noted above.*
