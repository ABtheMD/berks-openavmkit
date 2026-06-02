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
- Network/LLM calls. The generator is deterministic and offline.

## Key decisions (from brainstorming)

1. **Output scope:** full best-effort `settings.json` — aggressive on `data.load`/`locality`/`merge`, conservative (defaults + commented stubs) on modeling/analysis.
2. **Mapping engine:** deterministic heuristic + curated alias dictionary + fuzzy similarity + dtype sanity. No network. Unmapped columns surfaced with comments.
3. **Interface:** core module + `pipeline.py` wrapper (notebook-callable) + CLI entry point.
4. **Input discovery:** auto-discover files, infer roles (parcels / sales / geometry / supplemental) from filename patterns + column signatures.

> **Expected to evolve.** The module boundaries, the alias table, and the role/fill heuristics are a starting point. They will grow and shift as the generator is tested against more municipalities. The design optimizes for testable seams so this iteration is cheap.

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

**Role assignment** (filename pattern + column signature; signature wins on conflict):
- has `geometry` → **geo**; the geo file whose handle/name looks like parcels → **geo_parcels** (required by the pipeline).
- columns look like sale price + sale date → **sales**.
- largest non-geo tabular file with a plausible parcel key and no sale signature → **parcels** (the universe).
- everything else → **supplemental**.
- Each assignment records `role_reason`; low-confidence calls get a `__comment` in the output.
- **Exactly one** `parcels` and **one** `geo_parcels` are expected. Zero or multiple strong candidates → still emit, but with a loud top-level `__comment` flagging the problem (no hard fail).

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

**Alias table.** `canonical_aliases.json` maps canonical → list of known source tokens. Seeded two ways:
- A hand-curated core set.
- A **dev-only miner** (in `aliases.py`) that reads existing `notebooks/pipeline/data/*/in/settings.json`, extracts real `load` source→canonical pairs, and emits alias candidates. Not run at generate-time — it refreshes the JSON during development.

**Optional dependency.** `rapidfuzz` is optional; absent it, fall back to stdlib `difflib`.

## Stage 3 — Assembler

Builds the settings dict section by section. Every inferred/guessed value carries a `__comment`.

| Section | Population | Confidence |
|---|---|---|
| `locality` | `slug` from dir name (override via flag); `state`/`county` parsed from slug when it matches `xx-yy-name`; `units` default `imperial`; `center` from geo_parcels centroid; `name` = `__comment` stub. | Mostly derived |
| `data.load.<handle>` | Profiler+Mapper output: `filename`, `dupes` (`auto` for geo/supplemental, `$$ref.dupes_universe`/`_sales` for parcels/sales), `load` (mapped columns + dtypes); unmapped columns in a `__unmapped` block. | Core deliverable |
| `data.load.*.calc` | Pattern-triggered only: acres column present → `land_area_sqft` calc; build `key_sale` on the sales file; `valid_sale`/`vacant_sale` emitted as `__comment` stubs. | Best-effort + stubs |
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
- **Profiler tests** on tiny synthetic CSV/parquet fixtures: role assignment, dtype inference, date-format detection, geometry detection.
- **Assembler tests**: given hand-built `FileProfile`/`ColumnMapping` lists, assert the emitted dict has required keys, valid structure, and `__comment` stubs where expected.
- **End-to-end**: run on a small fixture dir; assert the output **loads through `load_settings()`** (the real preprocessor) without error.
- Location: `tests/test_settings_generator.py`, with small fixtures under `tests/data/` (large gitignored data not required).

## Open questions / future work

- Threshold (0.6) and sample size (1000) are starting defaults; tune as more municipalities are tested.
- The alias table will grow; the miner may eventually run across all bundled localities automatically.
- Role heuristics may need per-jurisdiction hint overrides later (deferred; not in this iteration).
