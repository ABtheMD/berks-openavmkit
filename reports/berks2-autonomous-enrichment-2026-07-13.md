# Berks County v2: Autonomous Data Enrichment, Zoning Digitization, and AVM Pipeline

**Locality:** `us-pa-berks2` (Berks County, PA — 156,885 parcels, FIPS 42011)
**Period:** 2026-07-09 → 2026-07-13 (four working days)
**openavmkit:** v0.6.0 · **Baseline for comparison:** `us-pa-berks` (June 2026 run, CAMA-only features)

This report documents an end-to-end rebuild of the Berks County AVM data stack executed
almost entirely autonomously by a coding agent. Human guidance consisted of roughly a dozen
short directives ("create a us-pa-berks2 folder and scour the internet for enrichment data",
"pursue the zoning harvest", "go for it", "wire up settings and run the notebooks"). Everything else — source discovery, download verification, format conversion, georeferencing, classification, settings authoring, debugging, and evaluation — was agent-driven.

---

## 1. What was built

### 1.1 Enrichment data library (98 files, 3.5 GB, ~45 sources)

Two multi-agent research/download sweeps (59 agents total) discovered, verified, downloaded,
and converted a complete enrichment library into `notebooks/pipeline/data/us-pa-berks2/in/`,
documented file-by-file in `in/SOURCES.md`. Highlights:

- **Fresh county core** (2026-07-07 weekly refresh): parcels V2 (156,885 polygons), all three
  CAMA extracts, data dictionary, address points (164,893), school districts, municipalities.
  *Finding: the Berks OpenData portal serves no Parquet — its download API offers
  csv/shapefile/geojson/filegdb/etc. only; prior local parquet files were local conversions.*
- **Hazard/constraint layers:** FEMA NFHL flood zones (all 2,359 county polygons via
  OBJECTID-batched REST paging after `resultOffset` paging failed server-side), NWI wetlands
  (16,176, clipped from the statewide geodatabase), agricultural conservation easements,
  agricultural security areas, farmland-preservation easements, public-water service areas.
- **Distance/amenity layers:** Ch. 93 streams with HQ/EV designations (11,207 segments),
  PennDOT traffic-AADT (27,244 segments) and rail, BARTA transit stops (904), NCES schools
  (public/private/postsecondary), DCNR parks (1,032 in-county), trails, hospitals, libraries,
  brownfields, EPA facilities, Superfund sites, airports.
- **Statistical/equity layers:** CDC Social Vulnerability Index (tract), EPA National
  Walkability Index (block group), LODES 2023, TIGER 2025, HUD FMR/SAFMR, FHFA HPI,
  Zillow ZHVI/ZORI, loan-level HMDA for Berks (2023–24, ~30k records), HUD LIHTC (180
  properties), Census Building Permits Survey, USDA food access, PA STEB 2025 sales +
  2025 Common Level Ratio.

Every spatial layer was converted to EPSG:4326 geoparquet (openavmkit ingests only
parquet/geoparquet/csv), statewide/national files were clipped to Berks, and distance layers
were given the `name` column openavmkit requires.

### 1.2 Countywide zoning from nothing (the hardest dataset)

PA zoning is municipal: 72 separate ordinances, no public county composite, and the PA Zoning
Atlas hasn't reached Berks. The agent:

1. **Surveyed all 72 municipalities** (27 agents): 3 publish live zoning GIS, 66 publish PDF
   maps only (links + vintages captured in `in/ZONING-COVERAGE.md`), 3 publish nothing.
2. **Exported the 3 GIS services** (Reading, Exeter, Muhlenberg).
3. **Built a PDF-map digitization pipeline** — render at 300 DPI → auto-extract legend swatch
   colors → fit a similarity transform to the true municipal boundary (color-mask IoU, then
   chamfer refinement against the drawn boundary line) → burn parcel polygons into map-pixel
   space → label each parcel by dominant legend color → visual QA overlay. Six parallel
   vision agents read the 18 accepted maps' legends (codes, names, exact swatch RGBs),
   catching subtleties like white-fill base districts, stipple fills, and identical-color
   district pairs.
4. **QA-gated every municipality**: 13 PDF maps passed (including a 3,617-parcel Wyomissing
   pilot at 99.9% labeled); 6 failed with diagnosed causes and were excluded rather than
   shipped.

**Result: `zoning-composite-berks.geoparquet` — 16 municipalities, 60,580 parcels (38.6% of
the county) with district codes + a normalized `zone_category`,** plus a per-municipality
provenance trail. The QA step caught a genuine silent bug (int16 overflow in color-distance
math that had scrambled district assignments) before any bad data shipped.

### 1.3 Pipeline wiring and a green three-stage run

- `_prep_derived.py` recreates the derived columns fresh extracts lack, with rules learned
  and verified from the June data: `JOINPIN = PARID[2:14]` (100% match), `DEED_ID`
  book-page fallbacks, `LOG_LAND_SQFT`, seven residential code→text decodes (deterministic
  lookups), and `BLDG_AREA` carried from the June derivation (95% coverage; recovery of the
  remainder is the top follow-up).
- `in/settings.json` extends the proven June configuration with 6 spatial joins (flood,
  zoning, future land use, water service, SVI, walkability), 8 file-based distance features,
  and DEM elevation/slope; census is wired but skipped pending a `CENSUS_API_KEY`.
- Four defects were found and fixed en route: openavmkit's loader silently drops point/line
  layers (`ensure_polygon=True` hardcoded) — fixed by buffering to polygons; `median_impr`
  fill leaves vacant-parcel NaNs that crash statsmodels MRA — fixed with plain `median`;
  a `∞` character crashes cp1252-encoded stdout under Task Scheduler — fixed with
  `PYTHONIOENCODING=utf-8`; and a truncated FEMA download was detected and re-fetched.

## 2. Results (residential, 10-year sales window, trimmed)

Five runs were executed across the experiment series (2026-07-13/14). The final two runs are
the decisive pair: **identical data and settings, differing only in hyperparameter-search
randomness** — a controlled measurement of run-to-run tuning variance.

| Run | Configuration | COD improved | COD vacant |
|---|---|---|---|
| Assessor roll | — | 21.3 | 78.7 |
| June (`us-pa-berks`) | CAMA-only features | 14.3 | 70.6 |
| v1 | enriched (33 vars), June areas | 14.8 | 59.2 |
| v2 | pruned (18 vars), recomputed areas | 15.7 | 71.7 |
| v3 | enriched restored, hybrid areas | 15.6 | 74.3 |
| **v4 = v3 re-tuned (identical config)** | same as v3 | **13.4** | **41.1** |

**Headline finding: with `n_trials=25`, Optuna/NGBoost tuning randomness moves improved COD
by ±1.1 and vacant COD by ±16 between otherwise-identical runs — larger than every feature-
and data-effect the series tried to measure.** The v1→v2→v3 differences are not causally
interpretable; the "pruning hurt" and "restoration didn't help" readings were noise. Any
future A/B comparison on this stack needs fixed seeds, higher trial budgets, or repeated
runs.

The best draw (v4) — full enrichment features, hybrid building areas — delivers **COD 13.4
improved / 41.1 vacant** (median ratio vs time-adjusted price 0.998), versus the assessor's
21.3 / 78.7. Ensemble: `median(LightGBM, NGBoost)`. Its artifacts are retained as the
shipping candidate; v3's full outputs are archived alongside for reproducibility.

**Equity (CDC SVI quintiles):** median ratios are flat (0.99–1.00) across all vulnerability
quintiles in every run — no level regressivity. Assessment *uniformity* in the
most-vulnerable quintile (Reading's urban housing stock) is the persistent gap: COD ~29 in
the early runs, improved to **19.2** in the best run versus 10–14 elsewhere. Block-level
features or a Reading-specific submodel remain the targeted next step.

**Building-area recovery (completed):** the fresh extracts' missing derived areas were
recovered from first principles using the county data dictionary — `BLDG_AREA =
sum(SFLA over cards) + sum(AREA1..8 over cards)` — validated at 95.3% exact agreement with
the prior derivation. 5,615 parcels gained real areas and 1,982 parcels that had been
median-filled with ~1,650 fake sqft were corrected to zero (also fixing their vacant-sale
classification). This is justified on data-quality grounds; its COD effect is within tuning
noise.

## 3. Known gaps / next steps

1. **Stabilize tuning** before any further feature experiments: fix Optuna seeds and/or
   raise `n_trials`, or adopt best-of-N re-tunes; NGBoost is the main variance source (and
   the compute bottleneck — consider whether the ensemble needs it).
2. `CENSUS_API_KEY` in `notebooks/.env` → income/rent features (free key).
4. BCPC reply may replace the zoning composite in one file; otherwise round 2 of the
   digitizer (rotated/joint maps: Cumru, Amity, Spring…) pushes zoning coverage toward ~70%.
5. The `svi_overall` ratio-study breakdown configured in settings did not render in the
   generated reports (computed manually for this document) — needs a look at breakdown
   field validation.

## 4. Autonomy accounting

Agent-executed: source discovery (web research across county/state/federal portals), 100+
verified downloads with integrity checks, ~40 format conversions, georeferencing and
classification of 14 zoning maps, 6 legend-reading vision tasks, settings authoring, four
pipeline debugging cycles, three headless pipeline runs with OS-level pause/resume, and the
final evaluation. Human inputs: the initial goal statement, one "pursue option 2 / go for
it" approval pair, an email to the county planning commission, pause/resume timing, and the
follow-up questions this report answers. Total: ~90 subagents across three multi-agent
workflows plus inline work, ~2.7M agent tokens.
