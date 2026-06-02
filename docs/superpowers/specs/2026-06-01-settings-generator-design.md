# Settings.json Generator — Design

**Date:** 2026-06-01
**Status:** Approved (design), pending implementation plan

## Problem

Authoring a `settings.json` for a new OpenAVMKit locality is the most laborious part of onboarding a jurisdiction. The bulk of the work is mechanical but tedious: discovering the input files, mapping each messy source column (`HEATED_AREA`, `GDV_REID`, `GRADE`) onto OpenAVMKit's canonical field names (`bldg_area_finished_sqft`, `key`, ...), coercing dtypes, defining `dupes` rules, and scaffolding the modeling/analysis sections.

We want a **generator** that takes a directory of data files and produces a **structurally complete, runnable** `settings.json` on a best-effort basis — something a human can run through notebook 1 (`01-assemble`) and then refine by following annotated breadcrumbs, rather than writing from a blank `{}`.

## Goals

- Take a data directory, auto-discover input files, and emit a full `settings.json`.
- Handle at least `.csv` and `.parquet` (plus `.geoparquet`, `.shp`, `.gpkg` for geometry).
- Map source columns to canonical names deterministically and offline.
- Produce a file that **loads through `load_settings()`** without error and is structurally complete enough to attempt an assemble run.
- Annotate every guessed/stubbed value so a human can audit and finish it.

## Non-goals

- Replicating expert-tuned modeling configuration (hand-picked `ind_vars`, multi-group `$$ref.filters` trees, per-group skip lists). The modeling/analysis tail gets sensible defaults + commented stubs, not inference.
- Producing a model that performs well out of the box. The deliverable is *loadable and assemble-able*, not *accurate*.
- Network/LLM calls **at generate-time**. Running the generator on a data directory is fully deterministic and offline. (The *dev-time* alias-mining / portal-schema-harvesting utilities may hit the network to refresh `canonical_aliases.json`, but they are never invoked during `generate_settings()`.)

## Key decisions (from brainstorming)

1. **Output scope:** full best-effort `settings.json` — aggressive on `data.load`/`locality`/`merge`, conservative (defaults + commented stubs) on modeling/analysis.
2. **Mapping engine:** deterministic heuristic + curated alias dictionary + fuzzy similarity + dtype sanity. No network. Unmapped columns surfaced with comments.
3. **Interface:** core module + `pipeline.py` wrapper (notebook-callable) + CLI entry point.
4. **Input discovery:** auto-discover files, infer roles (parcels / sales / geometry / supplemental) from filename patterns + column signatures.

> **Expected to evolve.** The module boundaries, the alias table, and the role/fill heuristics are a starting point. They will grow and shift as the generator is tested against more municipalities. The design optimizes for testable seams so this iteration is cheap.

## Schema patterns observed (informing v1)

Five real jurisdictions anchor the design, deliberately spanning different naming conventions, sales layouts, file structures, and unit systems so the generator doesn't overfit to one shape. Schemas were harvested from each jurisdiction's open-data portal (ArcGIS GeoServices REST / DCAT catalog / Socrata) without downloading bulk data — see "Alias table" for the harvesting method.

| Jurisdiction | Naming style | Sales | Characteristics | Units | Primary design driver |
|---|---|---|---|---|---|
| Guilford County, NC (bundled) | `UPPER_SNAKE` (`GDV_REID`, `HEATED_AREA`, `GRADE`) | **Separate file** (`sale.csv`) | Rich, separate `building.csv` | imperial | baseline (multi-file) |
| Berks County, PA | `UPPERCASE` iasWorld/Tyler (`PARID`, `SFLA`, `YRBLT`, `PHYCOND`) | **Embedded, wide history** (`PRICE`+`SALEDT`; `SALEPR1/2/3`) | Rich, same wide file (232 cols) | imperial | embedded sales, numbered groups, competing CAMA files |
| Puerto Rico (SIGE/CRIM) | **Spanish** (`num_catastro`, `barrio`, `municipio`, `cali`/`clasi`) | **Thin separate CSV** (key+price+date) or **absent** in public layers | Very sparse (geometry + zoning only) | **cuerdas** | language-extensible aliases, unit table, key-prefix, thin/absent sales |
| Philadelphia, PA (OPA) | `lower_snake`, near-canonical (`sale_price`, `total_livable_area`, `year_built`) | **Embedded single sale** | Rich, same file | imperial | exact-match tier; dtype-override coercion |
| Los Angeles County (Assessor) | `CamelCase` (`SQFTmain`, `YearBuilt`, `Roll_ImpValue`) | **None — non-disclosure state** (Prop 13) | Rich + assessed values | imperial | camelCase normalize; missing-target diagnostic |

These observations drive the v1 capabilities the original outline lacked, all folded into the stages below:

- **Embedded-sales detection** + **numbered-group summarization** + **multi-file role resolution** (Berks).
- **Language-extensible aliases**, an **extensible unit-conversion table** (cuerdas/acres/hectares), **key-prefix detection**, and **thin / absent sales handling** (Puerto Rico).
- **Exact-match tier** validation and **dtype-override-on-strong-name-match coercion** (Philadelphia, e.g. `year_built` typed `String` → `bldg_year_built` via `asint`).
- **camelCase normalization** and a **missing-modeling-target diagnostic** — the rich-characteristics-but-no-`sale_price` case is an entire *class* of jurisdictions (California and other non-disclosure states), so this is a v1 must-have, not an edge case (Los Angeles).

**Units note:** no live *metric* jurisdiction was sampled, but OpenAVMKit already supports metric and the `data_dictionary` carries the `_sqm`/`_m` canonicals, so the unit table (seeded with cuerdas/acres/hectares → sqft/sqm) covers the metric path by construction. Treated as designed-but-not-portal-tested.

## Architecture

Approach: **Profile → Map → Assemble**, three isolated stages connected by typed dataclass contracts.

```
openavmkit/
├── settings_generator.py        # orchestrator: generate_settings(data_dir, ...) -> dict
│                                 #   plus the Assembler logic
├── settings_gen/                # focused sub-units
│   ├── __init__.py
│   ├── profiler.py              # file discovery, sampling, schema profiling, role assignment
│   ├── mapper.py                # column → canonical matching engine
│   └── aliases.py               # alias-table loader + alias-mining dev utility
├── pipeline.py                  # + generate_settings(...) thin wrapper
└── resources/settings/
    └── canonical_aliases.json   # seed alias table (data, version-controlled, editable)
```

### Data flow

```
data_dir ─▶ Profiler ─▶ [FileProfile, …]
                           │
                           ▼
                        Mapper ─▶ [ColumnMapping, …]
                           │   ▲
                           │   └── canonical_aliases.json + data_dictionary.json
                           ▼
                        Assembler ─▶ settings dict ─▶ json.dump (with __comments)
                                                          ▼
                                          <out_path>  (default <data_dir>/../settings.json)
```

### Stage contracts (dataclasses)

- **`FileProfile`**: `path`, `handle`, `role` (`parcels`|`sales`|`geo`|`geo_parcels`|`supplemental`), `is_embedded_sales` (dual-role flag), `role_reason`, `role_confidence`, `columns: list[ColumnProfile]`, `has_geometry`, `crs`, `row_count_est`, `sale_signal`, `numbered_groups: list[GroupProfile]`, `latlon_cols`, `key_prefix_rel` (optional).
- **`ColumnProfile`**: `source_name`, `dtype`, `null_pct`, `cardinality`, `cardinality_ratio`, `samples`.
- **`ColumnMapping`**: `source_col`, `canonical`, `confidence`, `reason`, `dtype` (or `None`/`unmapped`), `coercion` (optional, e.g. `asint` for a strong-name/dtype-mismatch case).
- A corpus-level **`CorpusProfile`** (the orchestrator's view across files) carries the `missing_target` flag and its cause (`non_disclosure` | `geometry_only` | `none`).

These contracts let the Mapper be unit-tested in isolation against the Guilford answer key without touching disk.

## Stage 1 — Profiler

**Discovery.** Recursively walk `data_dir` for `.csv`, `.parquet`, `.geoparquet`, `.shp`, `.gpkg`. Each file → one candidate `data.load` entry. Handle derived from path: `geo/parcels.parquet` → `geo_parcels`, `sale.csv` → `sales` (stem, normalized, path-prefixed for subdirs to avoid collisions).

**Sampling, not loading.** Large files (e.g. `parcels.csv` ≈ 220 MB) are never fully read:
- CSV → `pd.read_csv(nrows=N)` (default N=1000) for schema + samples; cheap line-count estimate for `row_count_est`.
- Parquet → schema from metadata (free) + small row sample.
- Geo → same, plus detect `geometry` column and read CRS.

**Per-column profile:** inferred dtype, % null, distinct-count / cardinality ratio, sample values.

**Group detection.** The Profiler detects **numbered repeated-group columns** — columns matching `^(?P<base>.*?)(?P<n>\d+)$` that form a group of size ≥ K (default 3), e.g. `TYPE1..8`, `CODE1..8`, `SALEPR1..3`. Each group is recorded once (`base`, member count, member dtypes) so downstream stages can treat it as a unit rather than as N independent columns. This keeps the Berks commercial file (232 cols, mostly such groups) from producing 200 lines of noise.

**Sale-signal detection.** Per file, the Profiler computes a `sale_signal`: present when the file has (a price-like column AND a date-like column) **or** a numbered sale-history group (`SALEPR*`/`SALEMTH*`/`SALEYR*` or similar). This is what lets role assignment recognize sales that live *inside* the parcel/CAMA record rather than in a dedicated file. A file may also be a **thin** sales source — only `key` + price + date + a couple of sparse characteristics (the Puerto Rico CSV: `catastro,parcel,salesamt,salesdt,bedrooms,bathrooms`); the signal fires the same way.

**Missing-target detection.** After profiling all files, the Profiler computes a corpus-level flag: is there **any** `sale_price`/`sale_date` signal anywhere across the inputs? If not, the jurisdiction is **not modelable from this data alone** — the common case for California and other *non-disclosure* states (LA County's assessor roll has rich characteristics and assessed values but no sale price by law), and also for portals that publish only geometry + zoning (Puerto Rico's public layers). This flag drives a loud top-level diagnostic in the output (see Stage 3). It is distinct from "rich vs sparse": LA is rich-but-no-target; PR public is sparse-and-no-target — both trip it.

**Key-prefix detection.** When two key-like columns are present and one is consistently a truncation/prefix of the other (e.g. PR `parcel` = `catastro` with its trailing segment removed), the Profiler records the relationship and the per-column null rates. The **more-populated** column is preferred as the primary `key`; the other becomes `key2`. (PR has rows with an empty `catastro` but a present `parcel`, so the join key must be chosen by population, not by which looks more granular.)

**Lat/lon as columns.** If a non-geometry table carries latitude/longitude columns (LA's `CENTER_LAT`/`CENTER_LON`), the Profiler records them so the Assembler can map `latitude`/`longitude` and compute `locality.center` even without a geometry layer.

**Role assignment** (filename pattern + column signature; signature wins on conflict):
- has `geometry` → **geo**; the geo file whose handle/name looks like parcels → **geo_parcels** (required by the pipeline).
- a standalone tabular file dominated by a sale signal (and not the main characteristics file) → **sales**.
- largest non-geo tabular file with a plausible parcel key → **parcels** (the universe).
- everything else → **supplemental**.
- Each assignment records `role_reason` and `role_confidence`; low-confidence calls get a `__comment` in the output.

**Embedded sales (dual role).** If no standalone **sales** file is found but the **parcels** file carries a `sale_signal`, that file is marked **dual-role** (`parcels` + `embedded_sales`). The Assembler then emits *two* `data.load` entries from the one file (see Stage 3). This is the Berks case; without it the generator would silently produce a universe with no sales set.

**Competing-role resolution.** When several non-geo files qualify as **parcels** (e.g. Berks Master/Residential/Commercial CAMA, all keyed on `PARID` with overlapping columns), the Profiler picks the **broadest** (most rows / most distinct keys, tie-broken by column count) as `parcels` and demotes the rest to **supplemental** characteristic tables that merge onto the universe by key. A `__comment` records the choice and lists the alternatives so a human can re-assign.

- **Exactly one** `parcels` and **one** `geo_parcels` are expected after resolution. Zero strong candidates → still emit, but with a loud top-level `__comment` flagging the problem (no hard fail).

**Date-format detection:** for date-like columns, try an ordered list of common `strftime` patterns against samples; emit the first that parses cleanly (e.g. `%m/%d/%Y %H:%M`). If none match → plain rename + `__comment`.

## Stage 2 — Mapper

For each source column, produce a `ColumnMapping`:

1. **Normalize** source name: lowercase, strip, **split camelCase** (`SQFTmain` → `sqft main`, `YearBuilt` → `year built`, `RollImpValue` → `roll imp value`), and collapse separators. CamelCase splitting matters because naming conventions vary widely across vendors (`UPPER_SNAKE`, `UPPERCASE`, `lower_snake`, `CamelCase` all appear in the five sampled jurisdictions).
2. **Candidate scoring** against every canonical field in `data_dictionary.json`, taking the max of:
   - Exact / normalized-name match → 1.0. (Carries near-canonical portals like Philadelphia almost entirely.)
   - Alias-table hit → 0.95.
   - Fuzzy similarity (rapidfuzz token-set ratio if available, else stdlib `difflib`) against canonical name **and** dictionary `name`/`description` text → scaled 0–0.85.
3. **Dtype sanity gate.** Penalize *weak-name* candidates whose expected dictionary type is incompatible with the profiled source dtype (e.g. free text → numeric canonical). **A strong name match (≥ ~0.9) overrides a dtype mismatch and emits a coercion** rather than being penalized away — e.g. Philadelphia/LA `year_built` typed `String` still maps to `bldg_year_built` with an `asint` coercion; an Integer `pin` still maps to `key` coerced to `string`. The dtype gate filters fuzzy noise; it never vetoes a confident name match.
4. **Decision.** Best candidate above the confidence threshold (default 0.6) wins. Sub-threshold/tie bests are left **unmapped** and surfaced in a `__unmapped` comment block (source column + top suggestion).
5. **One-to-one guard.** Each canonical is claimed once per file by its highest-confidence source column; losers fall to unmapped.

**Annotation.** Active mappings below ~0.9 get an inline confidence note via a sibling `__comment`. Keys (`key`/`key2`) are special-cased to always coerce to `string`.

**Alias table.** `canonical_aliases.json` maps canonical → list of known source tokens. It is **language-extensible** — tokens are not assumed to be English. Seeded three ways:
- A hand-curated core set spanning vendors and languages:
  - iasWorld/Tyler (Berks): `sfla`→`bldg_area_finished_sqft`, `yrblt`→`bldg_year_built`, `phycond`→`bldg_condition_*`, `fullbaths`/`halfbaths`→`bldg_rooms_bath_full`/`_half`, `parid`/`pin`/`propid`→`key`, `saledt`→`sale_date`, `luc`/`landuse`→`land_class`.
  - OPA/near-canonical (Philadelphia): `total_livable_area`→`bldg_area_finished_sqft`, `total_area`→`land_area_sqft`, `market_value`→`assr_market_value`, `exterior_condition`/`interior_condition`→`bldg_condition_*`, `quality_grade`→`bldg_quality_*`.
  - CamelCase assessor (LA): `sqftmain`→`bldg_area_finished_sqft`, `roll_landvalue`→`assr_land_value`, `roll_impvalue`→`assr_impr_value`, `usetype`/`usecode`→`land_class`, `ain`→`key`.
  - **Spanish** (Puerto Rico): `num_catastro`/`catastro`→`key`, `barrio`→`neighborhood`, `municipio`→`city`, `cali`→`zoning`, `clasi`→`land_class`, `descrip`→`zoning_desc`, `cuerdas`→`land_area` (see unit table in Stage 3).
- A **dev-only miner** (in `aliases.py`) that reads existing `notebooks/pipeline/data/*/in/settings.json`, extracts real `load` source→canonical pairs, and emits alias candidates.
- **Open-data portal schema harvesting** (dev-only): a helper that, given an ArcGIS Hub / DCAT catalog, a GeoServices REST layer URL, or a Socrata catalog, pulls field names (`?f=json` etc.) to grow the alias corpus from real assessor schemas without downloading bulk data. Sources sampled so far: Berks (`opendata.berkspa.gov`), Puerto Rico (`sigejp.pr.gov`), Philadelphia (`data-phl.opendata.arcgis.com`), LA County (`data.lacounty.gov`).

None of these run at generate-time — they refresh the JSON during development.

**Optional dependency.** `rapidfuzz` is optional; absent it, fall back to stdlib `difflib`.

## Stage 3 — Assembler

Builds the settings dict section by section. Every inferred/guessed value carries a `__comment`.

| Section | Population | Confidence |
|---|---|---|
| `locality` | `slug` from dir name (override via flag); `state`/`county` parsed from slug when it matches `xx-yy-name` (handles non-state codes like `pr`); `units` default `imperial`; `center` from geo_parcels centroid, else from mean of lat/lon columns when no geometry exists; `name` = `__comment` stub. | Mostly derived |
| `data.load.<handle>` | Profiler+Mapper output: `filename`, `dupes` (`auto` for geo/supplemental, `$$ref.dupes_universe`/`_sales` for parcels/sales), `load` (mapped columns + dtypes); unmapped columns in a `__unmapped` block, with numbered groups collapsed to one summary line each (`"__unmapped_group_TYPE": "TYPE1..8 — 8 cols, repeated sub-area group, unmapped"`). | Core deliverable |
| `data.load.<sales>` (embedded) | For a dual-role file, a **second** `data.load` entry pointing at the same `filename` under a `sales` handle, mapping `key` + the current-sale columns (`PRICE`→`sale_price`, `SALEDT`→`sale_date`, `BOOK`/`PAGE`→`deed_*`). | Best-effort |
| `data.load.*.calc` | Pattern-triggered only: a land-area column in a non-canonical unit → conversion calc via the **unit table** (see below); build `key_sale` on the sales entry; key-prefix derivation calc when applicable (see below); `valid_sale`/`vacant_sale` emitted as `__comment` stubs. | Best-effort + stubs |
| `data.process.merge` | `universe` = parcels + supplemental handles; `sales` = sales handle. | Derived |
| `data.process.enrich.geometry` | List of geo handles (minus geo_parcels). `distances`/`census`/`streets`/`overture` emitted **disabled** with example structure. | Stub-on, off by default |
| `data.process.fill` | Auto-bucketed from `data_dictionary` type/groups: numerics → `median_impr`/`zero_vacant`, categoricals → `mode_impr`/`none_vacant`, location fields → `unknown`. Only mapped fields. | Heuristic defaults |
| `modeling.metadata` | `valuation_date` placeholder (next Jan 1); `modeler` stubs. | Stubs |
| `modeling.models` | `default` with big-five + mapped location fields as `ind_vars`; lean `run` list (`assessor`, `mra`, `gwr`, `xgboost`, `lightgbm`, `catboost`). | Sensible defaults |
| `modeling.model_groups` | Single `single_family` catch-all + commented examples (not the `$$ref.filters` tree). | Minimal + stubs |
| `analysis.ratio_study` / equity | Template-default breakdowns using whichever of `sale_price`/area/age/quality mapped. | Defaults |
| `field_classification` | `+`-extended lists from mapped numeric/categorical columns, classified via dictionary type + profiled cardinality. | Heuristic |

**Serialization.** Tabs (repo style), key order following the canonical example, `__comment` annotations preserved. A run prints a **console summary**: file count, columns mapped/unmapped, per-file role, and stubbed sections needing attention.

**Guiding principle:** the output should run through notebook 1 and get *somewhere*; the `__comment`/`__unmapped` breadcrumbs guide refinement. It won't model well out of the box, but it will load and assemble.

### Embedded & wide-format sales

When the Profiler marks the parcels file dual-role, the Assembler emits a separate `sales` `data.load` entry against the same file, mapping the **current** sale (one price + one date + deed book/page). OpenAVMKit's loader already supports multiple `data.load` entries pointing at the same filename, so no new loader behavior is required.

**Wide sale *history* (`SALEPR1/2/3`, …) is documented, not reshaped.** Turning a wide sale-history (one row, N historical sales in numbered columns) into the long, one-row-per-sale form OpenAVMKit expects is a data *transformation* (a melt), which is outside what `calc` column-renames can express and outside what a settings file can do. v1 therefore wires up only the single most-recent embedded sale and emits a prominent `__comment` block listing the detected history columns and recommending a small preprocessing melt (a documented limitation, not a silent gap). Automatic melting is explicit future work.

### Numbered repeated-group columns

Numbered groups detected by the Profiler are handled as units: if the group's base name maps to a canonical, the first/representative member is mapped and the rest noted; otherwise the whole group collapses to a single `__unmapped_group_<base>` summary comment. This is what keeps very wide CAMA files (e.g. Berks commercial, 232 cols) readable in the output.

### Unit-conversion table

A small, extensible table maps source area/length units to OpenAVMKit canonicals and the multiplier to reach the locality's unit system. When the Mapper sees a land-area column whose name/units imply a non-canonical unit, the Assembler emits the matching `calc`:

| Source unit | → imperial (`land_area_sqft`) | → metric (`land_area_sqm`) |
|---|---|---|
| acres | `["*", <col>, 43560]` | `["*", <col>, 4046.86]` |
| hectares | `["*", <col>, 107639]` | `["*", <col>, 10000]` |
| **cuerdas** (PR) | `["*", <col>, 42306.96]` | `["*", <col>, 3930.40]` |
| sqm ↔ sqft | `["/", <col>, 0.092903]` | (already canonical) |

The table is data, not code — new units (e.g. another locale's customary unit) are added by extending it. This generalizes the single acres→sqft trigger; cuerdas is the first non-US-customary entry.

### Key-prefix derivation

When the Profiler flags a key-prefix relationship (PR `parcel` = truncated `catastro`), the Assembler maps the more-populated column to `key`, the other to `key2`, and — if the granular column is the populated one but the join target is the truncation — optionally emits a `substr`/`split_before` calc to derive the parcel-level key. All dashed/segmented keys are loaded as `string` to preserve dashes and leading zeros.

### Missing modeling target — loud diagnostic

When the Profiler's **missing-target flag** is set (no `sale_price`/`sale_date` anywhere), the Assembler still emits a structurally valid `settings.json` but prepends a prominent top-level `__warning` block and prints it to the console summary, distinguishing the two causes:

- **Non-disclosure jurisdiction** (rich characteristics + assessed values, no sale price — e.g. California/LA, and other non-disclosure states): "This data has no sale price. <state> appears to be a non-disclosure jurisdiction; you must supply sales (price + date keyed on parcel) from another source before modeling. Assessed values are present and usable as an `assessor` baseline / `pass_through` target."
- **Geometry/zoning-only** (sparse, no target — e.g. PR public layers): "Only spatial/zoning layers were found; no characteristics or sales. Supply a sales file and a characteristics source to model."

This prevents the generator from emitting a confident-looking file that can never train a model. The `assessor` value, when present, is still wired as a usable baseline.

## Interfaces

### CLI

```bash
python -m openavmkit.settings_generator <data_dir> [options]
```

| Flag | Default | Purpose |
|---|---|---|
| `data_dir` (positional) | — | Folder to scan. |
| `--out PATH` | `<data_dir>/../settings.json` | Output path. Refuses overwrite unless `--force`. |
| `--force` | off | Allow overwrite (backs existing up to `settings.json.bak`). |
| `--sample-rows N` | 1000 | Rows sampled per file. |
| `--threshold F` | 0.6 | Mapping confidence cutoff. |
| `--slug NAME` | dir name | Override locality slug. |
| `--dry-run` | off | Print summary + would-be JSON to stdout, write nothing. |

### Pipeline wrapper

```python
def generate_settings(data_dir, *, sample_rows=1000, threshold=0.6,
                      slug=None, out_path=None, write=True) -> dict:
    """Scaffold a settings.json from the data files in `data_dir`.

    Returns the settings dict; writes to disk when `write` is True.
    (NumPy-style docstring in implementation.)
    """
```

Returns the dict so notebook users can inspect/tweak before writing. The CLI is a thin `argparse` shell over this.

**Safety:** never overwrites without explicit opt-in; backs up existing file to `settings.json.bak`.

## Error handling (degrade, don't crash)

- File that fails to read → skipped with a `__comment`; generation continues.
- Missing required role (no parcels / no geo_parcels) → still emit, loud top-level `__comment`.
- Missing modeling target (no `sale_price`/`sale_date` anywhere) → still emit, loud top-level `__warning` distinguishing non-disclosure vs geometry-only (see Stage 3).
- Unparseable dates / ambiguous dtypes → plain rename + `__comment`. Strong-name matches with dtype mismatch → mapped with a coercion (Stage 2).
- Missing optional deps (`rapidfuzz`, geo libs for centroid) → degrade gracefully (stdlib fuzzy; centroid from lat/lon columns, else skip `center` with a comment).

## Testing

- **Mapper unit tests against the Guilford answer key.** `tests/data/nc-guilford/raw/settings.json` holds real `load` mappings; assert the engine recovers `HEATED_AREA→bldg_area_finished_sqft`, `GDV_REID→key`, etc., above threshold. Highest-value test.
- **Profiler tests** on tiny synthetic CSV/parquet fixtures: role assignment, dtype inference, date-format detection, geometry detection, numbered-group detection, sale-signal detection.
- **Berks-shaped fixture test.** A small synthetic single-wide-file fixture (embedded current sale + a numbered sale-history group + competing CAMA-style variant) asserting: dual-role detection produces both a parcels and a sales `data.load` entry, numbered groups collapse to summary comments, and the history-melt `__comment` is emitted. Guards against regressing the wide-embedded shape.
- **Per-shape fixture tests** for the remaining sampled jurisdictions:
  - *camelCase + missing-target* (LA-style): `SQFTmain`/`YearBuilt` map correctly via camelCase normalization; absence of any sale signal trips the non-disclosure `__warning`.
  - *Spanish + units + key-prefix* (PR-style): `barrio`/`municipio`/`num_catastro` map via the language-extensible aliases; `cuerdas` triggers the unit-conversion calc; `parcel` (truncated) vs `catastro` resolves by population to `key`/`key2`.
  - *near-canonical + dtype coercion* (Philadelphia-style): exact-match tier maps the bulk; `year_built` typed `String` still maps with an `asint` coercion.
- **Assembler tests**: given hand-built `FileProfile`/`ColumnMapping` lists, assert the emitted dict has required keys, valid structure, and `__comment`/`__warning` stubs where expected.
- **End-to-end**: run on a small fixture dir; assert the output **loads through `load_settings()`** (the real preprocessor) without error.
- Location: `tests/test_settings_generator.py`, with small fixtures under `tests/data/` (large gitignored data not required).

## Open questions / future work

- Threshold (0.6) and sample size (1000) are starting defaults; tune as more municipalities are tested.
- The alias table will grow; the miner may eventually run across all bundled localities and a curated list of open-data portals automatically.
- Role heuristics may need per-jurisdiction hint overrides later (deferred; not in this iteration).
- **Automatic wide→long sale-history melt** is deferred to a v2. v1 wires the current sale and documents the history columns.
- **Metric units** are designed-for (unit table + `_sqm`/`_m` canonicals) but not yet validated against a live metric portal; sample a Canadian/EU jurisdiction when convenient.
- **Key-prefix derivation** is the most heuristic-heavy piece; if it proves brittle across jurisdictions, fall back to emitting both keys unmodified with a `__comment` rather than a derivation calc.
- Five jurisdictions sampled (Guilford, Berks, Puerto Rico, Philadelphia, LA County) — deemed sufficient coverage of naming / sales-layout / file-structure axes to lock v1 heuristics.

### Deferred to a later iteration (implemented as documented-not-built in v1)

A final holistic review confirmed the following are intentionally **not** emitted by v1; they are low-impact and the generated file is fully loadable without them:

- **`key_sale` calc on sales entries.** The `ref.dupes_sales` rule subsets on `key_sale`, but no `calc` builds it. This does not break loading — `_handle_duplicated_rows` no-ops when `key_sale` is absent and OpenAVMKit derives the sale key downstream. A future version can synthesize `["join", ["values", <key>, <date>], "str:---"]`.
- **`valid_sale` / `vacant_sale` stubs.** Not emitted; the user adds these per jurisdiction (they are inherently jurisdiction-specific deed/qualification logic).
- **Date-format string detection.** Datetime-like columns are tagged `datetime` but a `strftime` format string is not inferred; pandas' default parsing is relied on.
- **Wide sale-history `__comment`.** Numbered sale-history groups are collapsed into a generic `__unmapped_group_*` comment rather than a melt-recommendation note.

Everything else in the Stage-3 table — locality (incl. center from lat/lon), data.load (+ embedded sales, numbered-group collapse, unit-conversion calc for acres/cuerdas/hectares, key-prefix → key/key2), merge, fill, enrich.geometry, modeling, analysis, field_classification, and the missing-target diagnostic — is implemented and wired through `generate_settings()` end-to-end.
