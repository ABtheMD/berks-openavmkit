# Philadelphia County (PA) — AVM Ratio-Study Report

**Generated:** 2026-06-04; **revised 2026-06-05** — re-run on openavmkit **v0.6.0** with
**all six property classes** modeled (the earlier run was limited to single- + multi-family
by openavmkit bugs that v0.6.0 has since fixed; see §6).
**Locality:** `us-pa-philadelphia` (City & County of Philadelphia, Pennsylvania)
**Tool:** OpenAVMKit pipeline (notebooks 01-assemble → 02-clean → 03-model), full-county run
**Valuation date:** 2026-01-01
**Build:** `feature/settings-generator` @ merge `0df1e63` (upstream v0.6.0, tag `v0.6.0`,
`25bd8b7`)

---

## 1. Purpose

Run the full Philadelphia property set through OpenAVMKit and benchmark its outputs
against the county's existing assessments. Philadelphia is a deliberate **contrast to
Berks County**: Philadelphia's Office of Property Assessment (OPA) performs a
**near-annual reassessment**, so its roll should already sit close to full market — the
opposite of Berks, whose roll sits at ~32% of market. This report asks: *does an
out-of-the-box AVM add value where the existing assessments are already current and
well-maintained?*

For each modeled class we compare:

1. **OpenAVMKit "assessor" baseline** — a ratio study of the county's existing
   `market_value` (OPA's roll).
2. **OpenAVMKit MRA (modeled)** — a fresh multiple-regression AVM built from sales.
3. **OpenAVMKit ensemble** — a blend of the two.

All ratios are **assessment ÷ time-adjusted sale price**, outlier-trimmed
(`max_trim = 0.1`) unless noted.

---

## 2. Dataset

**Source (Carto SQL API, public, no auth):** `https://phl.carto.com/api/v2/sql`

| Layer | Table | Rows |
|---|---|---|
| OPA properties (universe + embedded sales) | `opa_properties_public` | 583,593 |
| DOR parcel polygons (geometry) | `dor_parcel` | 579,953 (deduped) |

**Assembled universe:** 528,593 parcels (geometry-backed; OPA rows joined to a DOR
parcel polygon on `pin`). 409,437 raw sales; 70,897 after cleaning/scrutiny; the ratio
study uses a 3-year look-back.

**Model groups** (filtered on OPA `category_code_description`) — **all six now modeled on
v0.6.0**, covering **528,297 of 528,593 parcels (99.94%)**; only 296 fall to `UNKNOWN`:

| Group | Parcels | Modeled? |
|---|---|---|
| `single_family` (SINGLE FAMILY) | 421,931 | ✅ |
| `multi_family` (MULTI FAMILY + APARTMENTS > 4) | 43,190 | ✅ |
| `vacant_land` (VACANT LAND + residential/non-res variants) | 37,496 | ✅ (land/MRA; few valid sales) |
| `mixed_use` (MIXED USE) | 13,482 | ✅ |
| `commercial` (COMMERCIAL + OFFICES + RETAIL + HOTEL + GARAGE-COMM) | 9,338 | ✅ |
| `industrial` (INDUSTRIAL) | 2,860 | ✅ |
| (unmodeled tail: GARAGE-RESIDENTIAL, SPECIAL PURPOSE, None) | 296 | ✗ |

**Key pipeline configuration / data prep:**
- **Geometry:** OPA carries point geometry, but openavmkit's `geo_parcels` layer
  **requires polygons** (it silently drops points), so parcel polygons were pulled from
  `dor_parcel` and joined to OPA on `pin` (a left join on the geo layer makes the
  universe geometry-complete by construction).
- **Sales:** `valid_sale = sale_price ≥ $1,000`; embedded from the OPA file; 41 garbage
  pre-1900 sale dates nulled (they overflow int64 nanoseconds when differenced from the
  valuation date).
- **`quality_grade` normalized** `+→P`, `-→M` (`A-`→`AM`) so the grades don't collapse
  to a colliding one-hot column name (see §6).
- `look_back_years = 3` (Philadelphia records ~15–21k arm's-length single-family sales
  per year, so a short, recent window is ample).
- **Enriched model variables (15, single-family):** numeric — `bldg_area_finished_sqft,
  land_area_sqft, bldg_age_years, bldg_stories, bldg_rooms_bed, bldg_rooms_bath_full`;
  categorical — `bldg_condition_txt` (exterior_condition), `bldg_interior_condition`,
  `bldg_quality_txt` (quality_grade), `bldg_exterior` (general_construction), `bldg_ac`
  (central_air), `bldg_heating` (fuel), `bldg_view`, `zoning`, `location_ward`
  (geographic_ward, 66 wards — the Philadelphia analogue to Berks's school district).

---

## 3. Comparison by class

### 3.1 Single-family residential

| Source | Sample (study / holdout) | Median ratio | COD (trimmed) | PRD |
|---|---|---|---|---|
| **OpenAVMKit — assessor baseline (OPA roll)** | 46,598 / 9,320 | **0.96 / 0.95** | **17.1 / 18.6** | 1.06 |
| **OpenAVMKit — MRA (modeled, 15 vars)** | 47,510 / 9,500 | **0.99 / 0.97** | **32.2 / 33.5** | 1.10 |
| **OpenAVMKit — ensemble** | 46,916 / 9,391 | **0.96 / 0.95** | **20.6 / 21.8** | 1.07 |

*IAAO targets: median ratio 0.90–1.10; COD ≤ 15 (single-family); PRD 0.98–1.03.*

**The headline result is the inverse of Berks.** Philadelphia's **own roll is already at
full market** (median 0.96) **and reasonably uniform** (COD ~17–19) — confirming that the
annual reassessment works. **OpenAVMKit's out-of-the-box MRA does *not* beat it:** the MRA
is well-*levelled* (median 0.99) but markedly more *scattered* (COD ~32–33), and the
ensemble (COD ~21) only partly closes the gap. Where Berks's stale roll let the MRA cut
COD from the assessor's 18 to 16 *and* re-level from 0.31 to 0.99, here a professionally
maintained current roll is the harder benchmark, and a quick 15-variable AVM lands above it.

**Why the MRA is more scattered:** Philadelphia single-family value is dominated by
**fine-grained location** (block-by-block rowhome submarkets) that OPA's CAMA captures
with geographic models far finer than our 66-ward `location_ward`. The single biggest
lever to bring the MRA COD down would be a finer neighborhood/census-tract location factor
(see §6). PRD ~1.10 also flags mild regressivity in the modeled values.

### 3.2 Multi-family residential

| Source | Sample (study / holdout) | Median ratio | COD | PRD |
|---|---|---|---|---|
| **OpenAVMKit — assessor baseline** | 5,183 / 1,043 | **1.02 / 1.02** | **20.6 / 21.5** | 1.13–1.18 |
| **OpenAVMKit — MRA (modeled)** | 5,268 / 1,061 | **0.69 / 0.65** | **174 / 194** | 0.71 |
| **OpenAVMKit — ensemble** | 5,222 / 1,055 | **0.84 / 0.81** | **70 / 77** | 0.88–0.93 |

The county roll is fine (median ~1.02, COD ~21). **The MRA is not usable** (COD 174,
under-levelled to 0.69) — multi-family is income-driven property that a sales-comparison
MRA on building characteristics cannot value, exactly as commercial behaved in Berks.

### 3.3 Commercial, mixed-use, industrial (non-residential)

These classes were unblocked by v0.6.0. Two patterns stand out: their **assessor levels are
lower** than residential (i.e., more under-assessed), and **the MRA cannot model them**
(income-driven, sparse sales). Assessor vs MRA, trimmed, study set:

| Class | n (study) | Assessor median | Assessor COD | MRA median | MRA COD |
|---|---|---|---|---|---|
| Commercial | 679 | **0.76** | 39 | 1.07 | 62 |
| Mixed use | 1,279 | **0.81** | 31 | 0.99 | 53 |
| Industrial | 262 | **0.56** | 35 | 1.20 | 73 |

The county under-assesses commercial (~0.76), mixed-use (~0.81) and especially industrial
(~0.56) relative to residential (~0.96), and all three are far less uniform (COD 31–39)
than the residential roll (~17). The MRA "re-levels" them toward 1.0 but with COD 53–73 and
high PRD — **not production-usable**, exactly as expected for income property valued from
building characteristics rather than rents.

### 3.4 Vacant land

The `vacant_land` group (37,496 parcels) ran, but Philadelphia has **too few valid
vacant-land sales** in the 3-year window for a meaningful land ratio study (the trimmed
sample fell below the reporting floor). As in Berks, vacant land is the hardest class and
needs zoning/frontage/site attributes the feed lacks.

---

## 4. Headline findings

1. **Philadelphia's assessments are at full market (~0.96) — the annual reassessment
   works.** Where Berks sits at 0.32 of market, Philadelphia's OPA roll is essentially
   levelled. The implied tax-base uplift to market is **~1.02×** (single-family assessed
   ≈ $106.5B vs MRA-modeled ≈ $108.8B), versus ~3× for Berks.

2. **Philadelphia's roll is also fairly uniform** (single-family COD ~17, multi-family
   ~21) — a well-run roll, not just a levelled one.

   2a. **But the uniformity is class-specific.** Residential is the best-assessed class;
   the non-residential classes are **more under-assessed and less uniform** — commercial
   ~0.76 (COD 39), mixed-use ~0.81 (COD 31), industrial ~0.56 (COD 35). If a re-leveling
   ever happened, the burden shift would fall hardest on under-assessed industrial and
   commercial property, not single-family homes.

3. **An out-of-the-box AVM does not beat a current, professionally maintained roll.** The
   enriched MRA is correctly *levelled* (median 0.99) but more *scattered* (COD ~32) than
   OPA's own roll (~17). This is the central lesson of the Berks↔Philadelphia contrast:
   **OpenAVMKit adds the most value where assessments are stale (Berks), and little where
   they are already current (Philadelphia)** — at least without finer location modeling.

4. **Income property (multi-family) is not modelable** with a characteristics MRA
   (COD 174), consistent with the Berks commercial finding.

5. **Most of the engineering cost was data/tooling, not modeling** — see §6.

---

## 5. Dollar impact (single-family)

| Quantity | Value |
|---|---|
| Existing assessed market value (single-family, 421,931 parcels) | **≈ $106.5 billion** |
| OpenAVMKit MRA-modeled market value | **≈ $108.8 billion** |
| Implied level (assessed ÷ modeled) | **≈ 0.98** |
| Implied uplift to full market | **≈ 1.02×** |

Unlike Berks (a ~3× re-leveling), bringing Philadelphia's single-family roll to the
modeled market would barely move the base — because it is already there.

---

## 6. Points of improvement

### 6.1 Modeling / settings
- **Finer location is the #1 lever.** A census-tract or neighborhood location factor (vs
  the 66-ward field used here) is the clearest way to pull single-family MRA COD from ~32
  toward OPA's ~17 — Philadelphia value is micro-location-driven. *Caveat:* `census_tract`
  must be coerced to a string/categorical first (see below).
- **Income approach for multi-family / commercial.** These need rents/income, not building
  characteristics; a sales-comparison MRA cannot value them.
- **Regularization** would tame the MRA's mild regressivity (PRD ~1.10).

### 6.2 Tooling blockers from the first run — now fixed upstream in v0.6.0
The first (2026-06-04) run hit a chain of openavmkit edge cases that forced narrowing to
single- + multi-family. **openavmkit v0.6.0 (released 2026-06-05) fixed essentially all of
them**, which is why this revision models all six classes. For the record:

| First-run blocker | v0.6.0 fix |
|---|---|
| One-hot column-name collision (`A`/`A-` → duplicate `bldg_quality_txt_A` → "cannot reindex on an axis with duplicate labels") | `clean_column_names` now de-duplicates column names deterministically. Our `+/-→P/M` prep is no longer required (kept, harmless). |
| Variable-selection crash on degenerate/all-vacant model groups | "variable-selection crashes on degenerate model groups" fixed — `vacant_land` now runs. |
| `identify_outliers` crash on missing `assr_*`/`deed_id` | "fix crash in identify_outliers". |
| `calc_correlations` None on thin variable sets | "guard against all-NA scores in calc_correlations". |
| Mixed-type parquet crash on a numeric, string-filled location field | "collapsed-category output fields now correctly classified as categorical" + a safe `output_field` collapse path. |
| Stale/duplicate-column enrichment cache | "fix invalid cache from duplicate columns in enrichment". |

Two items remain **data-prep responsibilities** (correctly, not core bugs): pulling
**polygon** geometry for `geo_parcels` (DOR polygons — points are rejected by design), and
nulling garbage **pre-1900 sale dates** (they overflow int64 nanosecond math). Also still
true operationally: **`rm -rf <locality>/out cache`** before re-running after a data edit
(`delete_checkpoints` alone can serve a stale assemble cache).

### 6.3 Coverage
With v0.6.0, **all six classes model and 528,297 of 528,593 parcels (99.94%) are valued**
(only 296 tiny-category parcels fall to `UNKNOWN`). The residential MRA is production-grade
on *level* but not *uniformity* vs OPA's roll; the non-residential MRAs are not
production-usable (income property) and are reported for completeness and as the
under-assessment finding (§4.2a). **Still open:** a finer location factor for the
single-family MRA (now easy via v0.6.0 `collapse_sparse_categories` with an `output_field`
on `census_tract`), and the v0.6.0 **condo pathway** to value the condo/unit accounts that
lack their own parcel geometry.

---

## 7. Methodology & reproducibility

- **"Assessor baseline" vs "MRA":** same ratio-study engine; the baseline runs on OPA's
  existing `market_value`, the MRA on fresh sale-based predictions.
- **Trimming:** `max_trim = 0.1`; ratios vs time-adjusted sale price.
- **STEB cross-check (to add):** Pennsylvania's STEB certifies a Common Level Ratio for
  Philadelphia; it sits near 100% (full market), consistent with the 0.96 baseline here —
  the precise certified figure should be inserted from the STEB 2025 report for a complete
  three-source comparison like the Berks report's.
- **Data prep / pulls:** `_download_full.py` (OPA attributes, nulls pre-1900 sales,
  normalizes `quality_grade`), `_download_parcels.py` (DOR polygons). Run via
  `_run_all_philly.py` (clears checkpoints, runs assemble → clean → model). **Always
  `rm -rf <locality>/out cache` before re-running after a data edit.**
- Sample (~5k) fast-iteration data preserved at `in/_sample_backup/`.

*Figures are from the 2026-06-04 full-county run; absolute COD/PRD depend on the
train/test split seed and trimming/time-adjustment settings.*
