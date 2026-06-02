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

Two real jurisdictions anchor the design. They are deliberately different so the generator doesn't overfit to one shape.

| Aspect | Guilford County, NC (bundled) | Berks County, PA (open data portal) |
|---|---|---|
| CAMA vendor style | County-built; `GDV_REID`, `HEATED_AREA`, `GRADE` | iasWorld/Tyler-style; `PARID`, `SFLA`, `YRBLT`, `PHYCOND`, `LUC` |
| File layout | Separate `parcels.csv`, `sale.csv`, `building.csv` + geo parquets | One wide CAMA file (Master / Residential / Commercial variants) + a geometry-only parcel layer |
| Sales | **Separate sales file** with `sale_date` + `sale_price` | **Embedded in the CAMA record**: a current sale (`PRICE`+`SALEDT`+`BOOK`/`PAGE`) plus a wide sale history (`SALEPR1/SALEMTH1/SALEYR1`, …2, …3) |
| Width | Moderate | Very wide (commercial file = 232 cols) with **numbered repeated-group columns** (`TYPE1..8`, `CODE1..8`, `SECT1..8`, `APTUNITS1..8`) |
| Role competition | One clear parcels file | **Several files** (Master/Res/Commercial) each carry `PARID` and overlap |

These observations drive three v1 capabilities the original outline lacked: **embedded-sales detection**, **numbered-group summarization**, and **multi-file role resolution**. They are folded into the stages below. (Source for Berks schemas: the ArcGIS GeoServices REST layers behind the county's ArcGIS Hub / DCAT catalog — see "Alias table" for how portals are harvested.)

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

- **`FileProfile`**: `path`, `handle`, `role` (`parcels`|`sales`|`geo`|`geo_parcels`|`supplemental`), `role_reason`, `role_confidence`, `columns: list[ColumnProfile]`, `has_geometry`, `crs`, `row_count_est`.
- **`ColumnProfile`**: `source_name`, `dtype`, `null_pct`, `cardinality`, `cardinality_ratio`, `samples`.
- **`ColumnMapping`**: `source_col`, `canonical`, `confidence`, `reason`, `dtype` (or `None`/`unmapped`).

These contracts let the Mapper be unit-tested in isolation against the Guilford answer key without touching disk.

## Stage 1 — Profiler

**Discovery.** Recursively walk `data_dir` for `.csv`, `.parquet`, `.geoparquet`, `.shp`, `.gpkg`. Each file → one candidate `data.load` entry. Handle derived from path: `geo/parcels.parquet` → `geo_parcels`, `sale.csv` → `sales` (stem, normalized, path-prefixed for subdirs to avoid collisions).

**Sampling, not loading.** Large files (e.g. `parcels.csv` ≈ 220 MB) are never fully read:
- CSV → `pd.read_csv(nrows=N)` (default N=1000) for schema + samples; cheap line-count estimate for `row_count_est`.
- Parquet → schema from metadata (free) + small row sample.
- Geo → same, plus detect `geometry` column and read CRS.

**Per-column profile:** inferred dtype, % null, distinct-count / cardinality ratio, sample values.

**Group detection.** The Profiler detects **numbered repeated-group columns** — columns matching `^(?P<base>.*?)(?P<n>\d+)$` that form a group of size ≥ K (default 3), e.g. `TYPE1..8`, `CODE1..8`, `SALEPR1..3`. Each group is recorded once (`base`, member count, member dtypes) so downstream stages can treat it as a unit rather than as N independent columns. This keeps the Berks commercial file (232 cols, mostly such groups) from producing 200 lines of noise.

**Sale-signal detection.** Per file, the Profiler computes a `sale_signal`: present when the file has (a price-like column AND a date-like column) **or** a numbered sale-history group (`SALEPR*`/`SALEMTH*`/`SALEYR*` or similar). This is what lets role assignment recognize sales that live *inside* the parcel/CAMA record rather than in a dedicated file.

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

1. **Normalize** source name: lowercase, strip, collapse separators.
2. **Candidate scoring** against every canonical field in `data_dictionary.json`, taking the max of:
   - Exact / normalized-name match → 1.0.
   - Alias-table hit → 0.95.
   - Fuzzy similarity (rapidfuzz token-set ratio if available, else stdlib `difflib`) against canonical name **and** dictionary `name`/`description` text → scaled 0–0.85.
3. **Dtype sanity gate.** Penalize candidates whose expected dictionary type is incompatible with the profiled source dtype (e.g. free text → numeric canonical).
4. **Decision.** Best candidate above the confidence threshold (default 0.6) wins. Sub-threshold/tie bests are left **unmapped** and surfaced in a `__unmapped` comment block (source column + top suggestion).
5. **One-to-one guard.** Each canonical is claimed once per file by its highest-confidence source column; losers fall to unmapped.

**Annotation.** Active mappings below ~0.9 get an inline confidence note via a sibling `__comment`. Keys (`key`/`key2`) are special-cased to always coerce to `string`.

**Alias table.** `canonical_aliases.json` maps canonical → list of known source tokens. Seeded three ways:
- A hand-curated core set, including the iasWorld/Tyler-style synonyms Berks surfaced (`sfla`→`bldg_area_finished_sqft`, `yrblt`→`bldg_year_built`, `phycond`→`bldg_condition_*`, `fullbaths`/`halfbaths`→`bldg_rooms_bath_full`/`_half`, `parid`/`pin`/`propid`→`key`, `saledt`→`sale_date`, `luc`/`landuse`→`land_class`, etc.).
- A **dev-only miner** (in `aliases.py`) that reads existing `notebooks/pipeline/data/*/in/settings.json`, extracts real `load` source→canonical pairs, and emits alias candidates.
- **Open-data portal schema harvesting** (dev-only): a helper that, given an ArcGIS Hub / DCAT catalog or a GeoServices REST layer URL, pulls field names (`?f=json`) to grow the alias corpus from real assessor schemas without downloading bulk data. Berks County (`opendata.berkspa.gov`) is the first such source.

None of these run at generate-time — they refresh the JSON during development.

**Optional dependency.** `rapidfuzz` is optional; absent it, fall back to stdlib `difflib`.

## Stage 3 — Assembler

Builds the settings dict section by section. Every inferred/guessed value carries a `__comment`.

| Section | Population | Confidence |
|---|---|---|
| `locality` | `slug` from dir name (override via flag); `state`/`county` parsed from slug when it matches `xx-yy-name`; `units` default `imperial`; `center` from geo_parcels centroid; `name` = `__comment` stub. | Mostly derived |
| `data.load.<handle>` | Profiler+Mapper output: `filename`, `dupes` (`auto` for geo/supplemental, `$$ref.dupes_universe`/`_sales` for parcels/sales), `load` (mapped columns + dtypes); unmapped columns in a `__unmapped` block, with numbered groups collapsed to one summary line each (`"__unmapped_group_TYPE": "TYPE1..8 — 8 cols, repeated sub-area group, unmapped"`). | Core deliverable |
| `data.load.<sales>` (embedded) | For a dual-role file, a **second** `data.load` entry pointing at the same `filename` under a `sales` handle, mapping `key` + the current-sale columns (`PRICE`→`sale_price`, `SALEDT`→`sale_date`, `BOOK`/`PAGE`→`deed_*`). | Best-effort |
| `data.load.*.calc` | Pattern-triggered only: acres column present → `land_area_sqft` calc; build `key_sale` on the sales entry; `valid_sale`/`vacant_sale` emitted as `__comment` stubs. | Best-effort + stubs |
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
- Unparseable dates / ambiguous dtypes → plain rename + `__comment`.
- Missing optional deps (`rapidfuzz`, geo libs for centroid) → degrade gracefully (stdlib fuzzy; skip `center` with a comment).

## Testing

- **Mapper unit tests against the Guilford answer key.** `tests/data/nc-guilford/raw/settings.json` holds real `load` mappings; assert the engine recovers `HEATED_AREA→bldg_area_finished_sqft`, `GDV_REID→key`, etc., above threshold. Highest-value test.
- **Profiler tests** on tiny synthetic CSV/parquet fixtures: role assignment, dtype inference, date-format detection, geometry detection, numbered-group detection, sale-signal detection.
- **Berks-shaped fixture test.** A small synthetic single-wide-file fixture (embedded current sale + a numbered sale-history group + competing CAMA-style variant) asserting: dual-role detection produces both a parcels and a sales `data.load` entry, numbered groups collapse to summary comments, and the history-melt `__comment` is emitted. Guards against regressing the second jurisdiction shape.
- **Assembler tests**: given hand-built `FileProfile`/`ColumnMapping` lists, assert the emitted dict has required keys, valid structure, and `__comment` stubs where expected.
- **End-to-end**: run on a small fixture dir; assert the output **loads through `load_settings()`** (the real preprocessor) without error.
- Location: `tests/test_settings_generator.py`, with small fixtures under `tests/data/` (large gitignored data not required).

## Open questions / future work

- Threshold (0.6) and sample size (1000) are starting defaults; tune as more municipalities are tested.
- The alias table will grow; the miner may eventually run across all bundled localities and a curated list of open-data portals automatically.
- Role heuristics may need per-jurisdiction hint overrides later (deferred; not in this iteration).
- **Automatic wide→long sale-history melt** is deferred to a v2. v1 wires the current sale and documents the history columns.
- More portals should be sampled to confirm v1 covers the common shapes before locking heuristics (Berks is jurisdiction #2 of an intended several).
