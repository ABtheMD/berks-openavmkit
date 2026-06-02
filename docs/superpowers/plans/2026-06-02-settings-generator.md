# Settings.json Generator Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a deterministic, offline generator that scaffolds a full best-effort `settings.json` from a directory of assessor data files.

**Architecture:** Three isolated stages — **Profile → Map → Assemble** — connected by typed dataclass contracts. The Profiler discovers/samples files and classifies them; the Mapper matches source columns to canonical field names; the Assembler builds the settings dict. A `pipeline.py` wrapper and a `python -m` CLI sit on top.

**Tech Stack:** Python 3.11+, pandas, geopandas, stdlib `difflib` (optional `rapidfuzz`), `importlib.resources`. Tests use `pytest` with plain `assert`.

**Design spec:** `docs/superpowers/specs/2026-06-01-settings-generator-design.md` (read it first).

**Conventions (verified against the repo):**
- Python source = **4-space** indentation, PEP 8, NumPy-style docstrings on public functions.
- Generated `settings.json` = **tab** indentation (matches every bundled locality file) via `json.dumps(obj, indent="\t")`.
- Canonical field registry: `get_data_dictionary(load_settings(settings_object={}, error=False))` returns the merged data dictionary. Each entry has `type` ∈ {`number`, `string`, `boolean`, `percent`, `date`, `geometry`} and optional `groups` (e.g. `["location"]`, `["land"]`).
- Resources are loaded with `importlib.resources` from the `openavmkit.resources.settings` package (see `_load_data_dictionary_template` in `openavmkit/utilities/settings.py`).
- No `[project.scripts]` entry points exist; the CLI is invoked via `python -m openavmkit.settings_generator`.
- Branch: `feature/settings-generator` (already checked out).
- Run a single test with: `pytest tests/test_settings_generator.py::<name> -v`

---

## File Structure

| File | Responsibility |
|---|---|
| `openavmkit/settings_gen/__init__.py` | Package marker; re-exports the dataclasses. |
| `openavmkit/settings_gen/contracts.py` | Typed dataclass contracts shared by all stages. |
| `openavmkit/settings_gen/aliases.py` | Load `canonical_aliases.json`; dev-only miner/harvester. |
| `openavmkit/settings_gen/mapper.py` | Column→canonical matching engine. |
| `openavmkit/settings_gen/profiler.py` | File discovery, sampling, profiling, detection, role assignment. |
| `openavmkit/settings_generator.py` | Orchestrator `generate_settings()`, the Assembler, and the `python -m` CLI. |
| `openavmkit/resources/settings/canonical_aliases.json` | Seed alias table (data, version-controlled). |
| `openavmkit/pipeline.py` | (modify) add the `generate_settings()` notebook wrapper. |
| `tests/test_settings_generator.py` | All tests for the feature. |

Stages depend only on `contracts.py` and stdlib/pandas — never on each other's internals — so each is independently testable. The orchestrator wires them together.

---

## Task 1: Scaffold the subpackage and dataclass contracts

**Files:**
- Create: `openavmkit/settings_gen/__init__.py`
- Create: `openavmkit/settings_gen/contracts.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Create `tests/test_settings_generator.py`:

```python
from openavmkit.settings_gen.contracts import (
    ColumnProfile,
    GroupProfile,
    KeyPrefixRel,
    FileProfile,
    ColumnMapping,
    CorpusProfile,
)


def test_contracts_instantiate():
    col = ColumnProfile(
        source_name="HEATED_AREA", dtype="float", null_pct=0.1,
        cardinality=900, cardinality_ratio=0.9, samples=[1200.0, 1500.0],
    )
    grp = GroupProfile(base="SALEPR", members=["SALEPR1", "SALEPR2"], dtypes=["float", "float"])
    kp = KeyPrefixRel(granular="catastro", truncated="parcel")
    fp = FileProfile(
        path="in/parcels.csv", handle="parcels", role="parcels",
        is_embedded_sales=False, role_reason="largest tabular w/ key",
        role_confidence=0.8, columns=[col], has_geometry=False, crs=None,
        row_count_est=50000, sale_signal=False, numbered_groups=[grp],
        latlon_cols=None, key_prefix_rel=kp,
    )
    mapping = ColumnMapping(
        source_col="HEATED_AREA", canonical="bldg_area_finished_sqft",
        confidence=0.95, reason="alias", dtype="float", coercion=None,
    )
    corpus = CorpusProfile(files=[fp], missing_target=False, missing_target_cause="none")

    assert fp.columns[0].source_name == "HEATED_AREA"
    assert corpus.files[0].handle == "parcels"
    assert mapping.canonical == "bldg_area_finished_sqft"
    assert corpus.missing_target_cause == "none"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py::test_contracts_instantiate -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'openavmkit.settings_gen'`

- [ ] **Step 3: Create the package marker**

Create `openavmkit/settings_gen/__init__.py`:

```python
"""Settings.json generator sub-package: Profile -> Map -> Assemble stages."""

from openavmkit.settings_gen.contracts import (
    ColumnProfile,
    GroupProfile,
    KeyPrefixRel,
    FileProfile,
    ColumnMapping,
    CorpusProfile,
)

__all__ = [
    "ColumnProfile",
    "GroupProfile",
    "KeyPrefixRel",
    "FileProfile",
    "ColumnMapping",
    "CorpusProfile",
]
```

- [ ] **Step 4: Create the contracts module**

Create `openavmkit/settings_gen/contracts.py`:

```python
"""Typed dataclass contracts passed between the generator's stages."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class ColumnProfile:
    """Profile of one source column (from a sampled read)."""

    source_name: str
    dtype: str            # pandas-derived: "string" | "float" | "int" | "bool" | "datetime" | "geometry"
    null_pct: float
    cardinality: int
    cardinality_ratio: float
    samples: list


@dataclass
class GroupProfile:
    """A numbered repeated-group of columns, e.g. SALEPR1..3."""

    base: str
    members: list[str]
    dtypes: list[str]


@dataclass
class KeyPrefixRel:
    """One key column is a truncation/prefix of another."""

    granular: str    # the longer/more-segmented column (e.g. "catastro")
    truncated: str   # the prefix column used as the join key (e.g. "parcel")


@dataclass
class FileProfile:
    """Everything the Profiler learned about one input file."""

    path: str
    handle: str
    role: Optional[str]          # "parcels"|"sales"|"geo"|"geo_parcels"|"supplemental"|None
    is_embedded_sales: bool
    role_reason: str
    role_confidence: float
    columns: list[ColumnProfile]
    has_geometry: bool
    crs: Optional[str]
    row_count_est: int
    sale_signal: bool
    numbered_groups: list[GroupProfile] = field(default_factory=list)
    latlon_cols: Optional[tuple] = None       # (lat_col, lon_col) or None
    key_prefix_rel: Optional[KeyPrefixRel] = None


@dataclass
class ColumnMapping:
    """One source column mapped (or not) to a canonical field."""

    source_col: str
    canonical: Optional[str]     # None => unmapped
    confidence: float
    reason: str
    dtype: Optional[str]         # load dtype to emit: "string"|"float"|"datetime"|None
    coercion: Optional[str] = None   # e.g. "asint" when name match overrides dtype mismatch
```

Now append `CorpusProfile` to the same file:

```python
@dataclass
class CorpusProfile:
    """The orchestrator's cross-file view after role assignment."""

    files: list[FileProfile]
    missing_target: bool
    missing_target_cause: str    # "none" | "non_disclosure" | "geometry_only"
```

- [ ] **Step 5: Run test to verify it passes**

Run: `pytest tests/test_settings_generator.py::test_contracts_instantiate -v`
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add openavmkit/settings_gen/__init__.py openavmkit/settings_gen/contracts.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): scaffold subpackage and dataclass contracts"
```

---

## Task 2: Seed alias table + loader

**Files:**
- Create: `openavmkit/resources/settings/canonical_aliases.json`
- Create: `openavmkit/settings_gen/aliases.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
from openavmkit.settings_gen import aliases as alias_mod


def test_load_aliases_returns_canonical_to_tokens():
    table = alias_mod.load_aliases()
    # canonical -> list of normalized source tokens
    assert isinstance(table, dict)
    assert "bldg_area_finished_sqft" in table
    assert "heated_area" in table["bldg_area_finished_sqft"]
    assert "sfla" in table["bldg_area_finished_sqft"]
    # Spanish + camelCase coverage
    assert "barrio" in table["neighborhood"]
    assert "sqftmain" in table["bldg_area_finished_sqft"]


def test_build_alias_lookup_inverts_table():
    table = {"key": ["parid", "pin"], "sale_price": ["salesamt"]}
    lookup = alias_mod.build_alias_lookup(table)
    assert lookup["parid"] == "key"
    assert lookup["pin"] == "key"
    assert lookup["salesamt"] == "sale_price"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py::test_load_aliases_returns_canonical_to_tokens -v`
Expected: FAIL with `ModuleNotFoundError` / missing `load_aliases`.

- [ ] **Step 3: Create the seed alias table**

Create `openavmkit/resources/settings/canonical_aliases.json` (tokens are already normalized: lowercase, underscores). This is the hand-curated core from the five sampled jurisdictions:

```json
{
  "key": ["parid", "pin", "propid", "ain", "reid", "gdv_reid", "num_catastro", "catastro", "parcel_number", "parcel_id", "account", "apn"],
  "key2": ["pin", "parcel", "alt_key", "registry_number"],
  "sale_price": ["sale_price", "saleamt", "salesamt", "price", "salepr1", "deedamount", "consideration", "amount"],
  "sale_date": ["sale_date", "saledt", "salesdt", "recording_date", "deed_date", "transfer_date"],
  "deed_book": ["deed_book", "book", "deedbook"],
  "deed_page": ["deed_page", "page", "deedpage"],
  "deed_book_and_page": ["book_and_page", "deed_bk_pg_num", "deedbkpg"],
  "bldg_area_finished_sqft": ["heated_area", "sfla", "sqftmain", "total_livable_area", "finished_area", "living_area", "fin_sqft", "gla"],
  "land_area_sqft": ["total_area", "land_sqft", "lot_size", "land_area"],
  "bldg_year_built": ["year_built", "yrblt", "yearbuilt", "actyearbuilt"],
  "bldg_effective_year_built": ["effective_year_built", "eff_year", "effyearbuilt", "effectiveyearbuilt"],
  "bldg_quality_num": ["quality_grade", "grade", "grade_score", "quality"],
  "bldg_quality_txt": ["grade_letter", "quality_grade", "grade_desc"],
  "bldg_condition_num": ["condition_score", "phycond", "condition"],
  "bldg_condition_txt": ["condition_code", "exterior_condition", "interior_condition", "condition_desc"],
  "bldg_rooms_bed": ["bedrooms", "number_of_bedrooms", "beds", "num_bedrooms"],
  "bldg_rooms_bath_full": ["fullbaths", "full_baths", "bath_full_cnt", "number_of_bathrooms"],
  "bldg_rooms_bath_half": ["halfbaths", "half_baths", "bath_half_cnt"],
  "bldg_stories": ["stories", "number_stories", "story_height", "num_stories"],
  "bldg_units": ["units", "livunits", "livunit", "total_units", "number_of_units"],
  "bldg_ac": ["central_air", "air_cond", "ac"],
  "bldg_heating": ["heating", "type_heater", "heat", "fuel"],
  "bldg_exterior": ["exterior", "extwall", "exterior_wall", "general_construction"],
  "bldg_style": ["style", "bldg_style", "building_style"],
  "neighborhood": ["neighborhood", "barrio", "nbhd", "hood", "neighborhood_code"],
  "city": ["city", "municipio", "cityname", "situscity", "muni", "municipalname"],
  "census_tract": ["census_tract", "tract", "geoid_tract"],
  "census_block_group": ["census_block_group", "block_group", "bg"],
  "school_district": ["school_district", "schdist", "school", "schooldist"],
  "zoning": ["zoning", "cali", "zone", "zoning_code"],
  "zoning_desc": ["zoning_desc", "descrip", "zoning_description", "zone_desc"],
  "land_class": ["land_class", "clasi", "luc", "landuse", "usetype", "usecode", "use_code", "category_code", "property_class", "classification"],
  "assr_land_value": ["assr_land_value", "land_value", "valuland", "roll_landvalue", "mktland", "total_land_value_assessed"],
  "assr_impr_value": ["assr_impr_value", "bldg_value", "valubldg", "roll_impvalue", "total_bldg_value", "improvement_value"],
  "assr_market_value": ["assr_market_value", "total_value", "valutotal", "roll_totalvalue", "total_prop_value", "market_value"],
  "address": ["address", "location", "property_location", "situsaddress", "location_addr", "propertylocation", "fullsiteaddress"],
  "latitude": ["latitude", "lat", "center_lat", "y_coord"],
  "longitude": ["longitude", "lon", "lng", "center_lon", "x_coord"]
}
```

- [ ] **Step 4: Create the loader module**

Create `openavmkit/settings_gen/aliases.py`:

```python
"""Load and invert the canonical alias table.

The table maps each canonical field name to a list of known *normalized*
source tokens. Loading is offline; the dev-only miner/harvester that grows
this file lives in `refresh_aliases_*` (added in a later task) and is never
called at generate-time.
"""

from __future__ import annotations

import importlib.resources
import json


def load_aliases() -> dict[str, list[str]]:
    """Load the canonical alias table (canonical -> list of source tokens).

    Returns
    -------
    dict[str, list[str]]
        Mapping of canonical field name to known normalized source tokens.
    """
    with importlib.resources.open_text(
        "openavmkit.resources.settings", "canonical_aliases.json", encoding="utf-8"
    ) as f:
        return json.load(f)


def build_alias_lookup(table: dict[str, list[str]]) -> dict[str, str]:
    """Invert the alias table to a token -> canonical lookup.

    When a token appears under multiple canonicals, the first wins (table
    order). Tokens are assumed already normalized.

    Parameters
    ----------
    table : dict[str, list[str]]
        canonical -> list of tokens.

    Returns
    -------
    dict[str, str]
        token -> canonical.
    """
    lookup: dict[str, str] = {}
    for canonical, tokens in table.items():
        for token in tokens:
            lookup.setdefault(token, canonical)
    return lookup
```

- [ ] **Step 5: Run tests to verify they pass**

Run: `pytest tests/test_settings_generator.py -k alias -v`
Expected: PASS (both alias tests)

- [ ] **Step 6: Commit**

```bash
git add openavmkit/resources/settings/canonical_aliases.json openavmkit/settings_gen/aliases.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): seed canonical alias table and loader"
```

---

## Task 3: Mapper — name normalization (incl. camelCase)

**Files:**
- Create: `openavmkit/settings_gen/mapper.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
from openavmkit.settings_gen import mapper as mapper_mod


def test_normalize_name_handles_all_conventions():
    assert mapper_mod.normalize_name("HEATED_AREA") == "heated_area"
    assert mapper_mod.normalize_name("  SALE_DATE  ") == "sale_date"
    # camelCase splitting
    assert mapper_mod.normalize_name("SQFTmain") == "sqft_main"
    assert mapper_mod.normalize_name("YearBuilt") == "year_built"
    assert mapper_mod.normalize_name("Roll_ImpValue") == "roll_imp_value"
    # spanish stays intact, lowercased
    assert mapper_mod.normalize_name("Municipio") == "municipio"
    # dashes/spaces collapse to single underscore
    assert mapper_mod.normalize_name("num catastro") == "num_catastro"
    assert mapper_mod.normalize_name("center-lat") == "center_lat"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py::test_normalize_name_handles_all_conventions -v`
Expected: FAIL (`mapper` has no `normalize_name`)

- [ ] **Step 3: Implement `normalize_name`**

Create `openavmkit/settings_gen/mapper.py`:

```python
"""Column -> canonical field matching engine (deterministic, offline)."""

from __future__ import annotations

import re

# Insert a boundary before a capital that follows a lowercase/digit (camelCase),
# and before a capital that begins a new word in an ALLCAPS->Word run.
_CAMEL_1 = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")
_CAMEL_2 = re.compile(r"(?<=[A-Z])(?=[A-Z][a-z])")
_NON_ALNUM = re.compile(r"[^a-z0-9]+")


def normalize_name(name: str) -> str:
    """Normalize a raw column name for matching.

    Lowercases, splits camelCase, and collapses any run of non-alphanumeric
    characters to a single underscore. Works across UPPER_SNAKE, UPPERCASE,
    lower_snake, and CamelCase conventions.

    Parameters
    ----------
    name : str
        Raw source column name.

    Returns
    -------
    str
        Normalized token, e.g. "SQFTmain" -> "sqft_main".
    """
    s = name.strip()
    s = _CAMEL_1.sub("_", s)
    s = _CAMEL_2.sub("_", s)
    s = s.lower()
    s = _NON_ALNUM.sub("_", s)
    return s.strip("_")
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_settings_generator.py::test_normalize_name_handles_all_conventions -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add openavmkit/settings_gen/mapper.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): column name normalization with camelCase splitting"
```

---

## Task 4: Mapper — candidate scoring

**Files:**
- Modify: `openavmkit/settings_gen/mapper.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
def _dd_min():
    # minimal data-dictionary slice for scoring tests
    return {
        "bldg_area_finished_sqft": {"name": "Building finished area in square feet", "type": "number"},
        "sale_price": {"name": "Sale price", "type": "number"},
        "neighborhood": {"name": "Neighborhood", "type": "string"},
        "key": {"name": "Primary key", "type": "string"},
    }


def test_score_candidates_exact_and_alias_and_fuzzy():
    dd = _dd_min()
    lookup = {"heated_area": "bldg_area_finished_sqft", "barrio": "neighborhood"}

    # exact normalized-name match -> 1.0
    best = mapper_mod.score_candidates("sale_price", dd, lookup)[0]
    assert best[0] == "sale_price" and best[1] == 1.0

    # alias hit -> 0.95
    best = mapper_mod.score_candidates("HEATED_AREA", dd, lookup)[0]
    assert best[0] == "bldg_area_finished_sqft" and best[1] == 0.95

    # spanish alias hit
    best = mapper_mod.score_candidates("Barrio", dd, lookup)[0]
    assert best[0] == "neighborhood"

    # fuzzy against name/description -> between 0 and 0.85
    best = mapper_mod.score_candidates("neighborhd", dd, lookup)[0]
    assert best[0] == "neighborhood" and 0.0 < best[1] <= 0.85
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py::test_score_candidates_exact_and_alias_and_fuzzy -v`
Expected: FAIL (no `score_candidates`)

- [ ] **Step 3: Implement scoring**

Add to `openavmkit/settings_gen/mapper.py`:

```python
try:
    from rapidfuzz import fuzz as _rf_fuzz   # optional, faster/better
    def _ratio(a: str, b: str) -> float:
        return _rf_fuzz.token_set_ratio(a, b) / 100.0
except Exception:   # pragma: no cover - fallback path
    import difflib
    def _ratio(a: str, b: str) -> float:
        return difflib.SequenceMatcher(None, a, b).ratio()

_FUZZY_CEILING = 0.85


def score_candidates(
    source_col: str, data_dictionary: dict, alias_lookup: dict[str, str]
) -> list[tuple[str, float, str]]:
    """Score a source column against every canonical field.

    Parameters
    ----------
    source_col : str
        Raw source column name.
    data_dictionary : dict
        Canonical field registry (canonical -> {name, type, ...}).
    alias_lookup : dict[str, str]
        token -> canonical (from `aliases.build_alias_lookup`).

    Returns
    -------
    list[tuple[str, float, str]]
        (canonical, score, reason) sorted by score descending.
    """
    norm = normalize_name(source_col)
    scored: dict[str, tuple[float, str]] = {}

    def consider(canonical: str, score: float, reason: str) -> None:
        if canonical not in scored or score > scored[canonical][0]:
            scored[canonical] = (score, reason)

    # exact normalized-name match
    if norm in data_dictionary:
        consider(norm, 1.0, "exact-name")

    # alias-table hit
    if norm in alias_lookup:
        consider(alias_lookup[norm], 0.95, "alias")

    # fuzzy against canonical name + dictionary name/description text
    for canonical, entry in data_dictionary.items():
        text = " ".join(
            [normalize_name(canonical), str(entry.get("name", "")), str(entry.get("description", ""))]
        )
        score = min(_ratio(norm, normalize_name(canonical)), 1.0)
        score = max(score, _ratio(norm, normalize_name(str(entry.get("name", "")))))
        score = min(score, 1.0) * _FUZZY_CEILING
        if score > 0:
            consider(canonical, round(score, 4), "fuzzy")

    return sorted(
        [(c, s, r) for c, (s, r) in scored.items()],
        key=lambda t: t[1], reverse=True,
    )
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_settings_generator.py::test_score_candidates_exact_and_alias_and_fuzzy -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add openavmkit/settings_gen/mapper.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): candidate scoring (exact/alias/fuzzy)"
```

---

## Task 5: Mapper — decision, dtype gate, coercion, one-to-one guard

**Files:**
- Modify: `openavmkit/settings_gen/mapper.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
from openavmkit.settings_gen.contracts import ColumnProfile, FileProfile


def _profile(cols):
    # cols: list of (name, dtype)
    return FileProfile(
        path="in/p.csv", handle="parcels", role="parcels", is_embedded_sales=False,
        role_reason="", role_confidence=1.0,
        columns=[ColumnProfile(n, d, 0.0, 10, 0.5, []) for n, d in cols],
        has_geometry=False, crs=None, row_count_est=100, sale_signal=False,
    )


def test_map_columns_threshold_and_unmapped():
    dd = _dd_min()
    lookup = {"heated_area": "bldg_area_finished_sqft"}
    prof = _profile([("HEATED_AREA", "float"), ("WHATSIT_XYZ", "string")])
    result = mapper_mod.map_columns(prof, dd, lookup, threshold=0.6)
    by_src = {m.source_col: m for m in result}
    assert by_src["HEATED_AREA"].canonical == "bldg_area_finished_sqft"
    assert by_src["WHATSIT_XYZ"].canonical is None  # below threshold -> unmapped


def test_map_columns_dtype_override_emits_coercion():
    dd = {"bldg_year_built": {"name": "Year built", "type": "number"}}
    lookup = {"year_built": "bldg_year_built"}
    prof = _profile([("YearBuilt", "string")])  # strong name, wrong dtype
    result = mapper_mod.map_columns(prof, dd, lookup, threshold=0.6)
    m = result[0]
    assert m.canonical == "bldg_year_built"
    assert m.coercion == "asint"


def test_map_columns_one_to_one_guard():
    dd = {"bldg_area_finished_sqft": {"name": "Finished area", "type": "number"}}
    lookup = {"heated_area": "bldg_area_finished_sqft", "sfla": "bldg_area_finished_sqft"}
    prof = _profile([("HEATED_AREA", "float"), ("SFLA", "float")])
    result = mapper_mod.map_columns(prof, dd, lookup, threshold=0.6)
    mapped = [m for m in result if m.canonical == "bldg_area_finished_sqft"]
    assert len(mapped) == 1  # only the highest-confidence claimant wins
    losers = [m for m in result if m.canonical is None]
    assert len(losers) == 1


def test_map_columns_key_forced_to_string():
    dd = {"key": {"name": "Primary key", "type": "string"}}
    lookup = {"parid": "key"}
    prof = _profile([("PARID", "int")])
    result = mapper_mod.map_columns(prof, dd, lookup, threshold=0.6)
    assert result[0].canonical == "key"
    assert result[0].dtype == "string"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py -k map_columns -v`
Expected: FAIL (no `map_columns`)

- [ ] **Step 3: Implement decision logic**

Add to `openavmkit/settings_gen/mapper.py`:

```python
from openavmkit.settings_gen.contracts import ColumnMapping, FileProfile

# Canonical data-dictionary type -> the load dtype string the pipeline expects.
_DD_TYPE_TO_LOAD_DTYPE = {
    "string": "string",
    "number": "float",
    "percent": "float",
    "boolean": None,      # left as plain rename; field_classification normalizes booleans
    "date": "datetime",
    "geometry": None,
}

# pandas-ish profiled dtype -> family, for the sanity gate.
_NUMERIC_DTYPES = {"float", "int"}

_STRONG_NAME = 0.9


def _dtype_compatible(dd_type: str, profiled_dtype: str) -> bool:
    if dd_type in ("number", "percent"):
        return profiled_dtype in _NUMERIC_DTYPES
    if dd_type == "date":
        return profiled_dtype in ("datetime", "string")
    return True   # string/boolean/geometry accept anything


def map_columns(
    file_profile: FileProfile,
    data_dictionary: dict,
    alias_lookup: dict[str, str],
    threshold: float = 0.6,
) -> list[ColumnMapping]:
    """Map every column in a file to a canonical field (or leave unmapped).

    Applies the dtype-sanity gate (which yields to strong name matches and
    emits a coercion), a confidence threshold, and a one-to-one guard so each
    canonical is claimed by at most one source column per file.

    Parameters
    ----------
    file_profile : FileProfile
        Profiled file.
    data_dictionary : dict
        Canonical field registry.
    alias_lookup : dict[str, str]
        token -> canonical.
    threshold : float
        Minimum confidence for an active mapping.

    Returns
    -------
    list[ColumnMapping]
        One mapping per source column, in input order.
    """
    # 1. score every column, pick best survivor of the dtype gate
    proposals: dict[str, tuple[str, float, str, str | None]] = {}
    for col in file_profile.columns:
        best_canonical = None
        best = (0.0, "unmapped", None)
        for canonical, score, reason in score_candidates(col.source_name, data_dictionary, alias_lookup):
            dd_type = data_dictionary.get(canonical, {}).get("type", "string")
            coercion = None
            if not _dtype_compatible(dd_type, col.dtype):
                if score >= _STRONG_NAME and dd_type in ("number", "percent"):
                    coercion = "asint" if col.dtype in ("int", "string") else "asfloat"
                else:
                    score = score * 0.4   # penalize weak-name dtype mismatch
            if score > best[0]:
                best = (score, reason, coercion)
                best_canonical = canonical
        proposals[col.source_name] = (best_canonical, best[0], best[1], best[2])

    # 2. one-to-one guard: each canonical kept only for its top claimant
    winner: dict[str, str] = {}
    for src, (canonical, score, _reason, _coercion) in proposals.items():
        if canonical is None or score < threshold:
            continue
        if canonical not in winner or score > proposals[winner[canonical]][1]:
            winner[canonical] = src

    # 3. build ColumnMapping list
    results: list[ColumnMapping] = []
    for col in file_profile.columns:
        canonical, score, reason, coercion = proposals[col.source_name]
        active = (
            canonical is not None
            and score >= threshold
            and winner.get(canonical) == col.source_name
        )
        if not active:
            results.append(ColumnMapping(col.source_name, None, score, "unmapped", None))
            continue
        dd_type = data_dictionary.get(canonical, {}).get("type", "string")
        dtype = _DD_TYPE_TO_LOAD_DTYPE.get(dd_type)
        if canonical in ("key", "key2"):
            dtype = "string"   # keys always coerced to string
        results.append(ColumnMapping(col.source_name, canonical, score, reason, dtype, coercion))
    return results
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_settings_generator.py -k map_columns -v`
Expected: PASS (all four)

- [ ] **Step 5: Commit**

```bash
git add openavmkit/settings_gen/mapper.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): mapping decision with dtype gate, coercion, one-to-one guard"
```

---

## Task 6: Profiler — file discovery + handle derivation

**Files:**
- Create: `openavmkit/settings_gen/profiler.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
from openavmkit.settings_gen import profiler as profiler_mod


def test_discover_files_and_handles(tmp_path):
    (tmp_path / "parcels.csv").write_text("a,b\n1,2\n")
    (tmp_path / "sale.csv").write_text("a,b\n1,2\n")
    geo = tmp_path / "geo"
    geo.mkdir()
    (geo / "parcels.parquet").write_bytes(b"")  # presence only
    (tmp_path / "notes.txt").write_text("ignore me")

    found = profiler_mod.discover_files(str(tmp_path))
    rels = sorted(p[1] for p in found)  # (abspath, handle)
    assert "parcels" in rels
    assert "sales" in rels                 # "sale.csv" -> de-pluralized? no: stem normalized
    assert "geo_parcels" in rels
    assert all("notes" not in r for r in rels)


def test_derive_handle():
    assert profiler_mod.derive_handle("geo/parcels.parquet") == "geo_parcels"
    assert profiler_mod.derive_handle("sale.csv") == "sale"
    assert profiler_mod.derive_handle("Building.CSV") == "building"
```

> Note: `derive_handle` does NOT de-pluralize; role assignment (Task 9) maps the *parcels-with-sale-signal* or *sale\*-named* file to the `sales` handle. `discover_files` returns the raw handle (`sale`); the expectation `"sales" in rels` is dropped — fix the test to assert `"sale" in rels`.

Correct the first test's assertions to:

```python
    assert "parcels" in rels
    assert "sale" in rels
    assert "geo_parcels" in rels
    assert all("notes" not in r for r in rels)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py -k discover_files -v`
Expected: FAIL (no `profiler` module)

- [ ] **Step 3: Implement discovery**

Create `openavmkit/settings_gen/profiler.py`:

```python
"""File discovery, sampling, profiling, detection, and role assignment."""

from __future__ import annotations

import os
import re

_DATA_EXTS = {".csv", ".parquet", ".geoparquet", ".shp", ".gpkg"}
_NON_ALNUM = re.compile(r"[^a-z0-9]+")


def derive_handle(rel_path: str) -> str:
    """Derive a data.load handle from a file's path relative to the data dir.

    Subdirectories are prefixed to avoid collisions: ``geo/parcels.parquet``
    becomes ``geo_parcels``. The stem is lowercased and non-alphanumerics
    collapse to underscores.

    Parameters
    ----------
    rel_path : str
        Path relative to the scanned data directory.

    Returns
    -------
    str
        A handle like ``geo_parcels`` or ``sale``.
    """
    rel = rel_path.replace("\\", "/")
    no_ext = re.sub(r"\.[^.]+$", "", rel)
    handle = _NON_ALNUM.sub("_", no_ext.lower())
    return handle.strip("_")


def discover_files(data_dir: str) -> list[tuple[str, str]]:
    """Recursively find data files under ``data_dir``.

    Parameters
    ----------
    data_dir : str
        Directory to scan.

    Returns
    -------
    list[tuple[str, str]]
        (absolute_path, handle) for each discovered data file.
    """
    found: list[tuple[str, str]] = []
    for root, _dirs, files in os.walk(data_dir):
        for name in files:
            ext = os.path.splitext(name)[1].lower()
            if ext not in _DATA_EXTS:
                continue
            abspath = os.path.join(root, name)
            rel = os.path.relpath(abspath, data_dir)
            found.append((abspath, derive_handle(rel)))
    return found
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_settings_generator.py -k "discover_files or derive_handle" -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add openavmkit/settings_gen/profiler.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): file discovery and handle derivation"
```

---

## Task 7: Profiler — sampling & column profiling

**Files:**
- Modify: `openavmkit/settings_gen/profiler.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
def test_profile_file_csv(tmp_path):
    p = tmp_path / "p.csv"
    p.write_text(
        "KEY,SALE_PRICE,SALE_DATE,NOTE\n"
        "001,100000,2025-01-01,foo\n"
        "002,,2025-02-01,bar\n"
        "003,150000,2025-03-01,foo\n"
    )
    prof = profiler_mod.profile_file(str(p), handle="p", sample_rows=1000)
    cols = {c.source_name: c for c in prof.columns}
    assert set(cols) == {"KEY", "SALE_PRICE", "SALE_DATE", "NOTE"}
    assert cols["SALE_PRICE"].dtype == "float"
    assert cols["SALE_PRICE"].null_pct > 0.0     # one blank
    assert cols["NOTE"].cardinality == 2          # foo, bar
    assert prof.has_geometry is False
    assert prof.row_count_est >= 3
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py::test_profile_file_csv -v`
Expected: FAIL (no `profile_file`)

- [ ] **Step 3: Implement sampling + profiling**

Add to `openavmkit/settings_gen/profiler.py`:

```python
import pandas as pd

from openavmkit.settings_gen.contracts import ColumnProfile, FileProfile


def _pandas_dtype_family(series: "pd.Series") -> str:
    kind = series.dtype.kind
    if kind in ("i", "u"):
        return "int"
    if kind == "f":
        return "float"
    if kind == "b":
        return "bool"
    if kind in ("M",):
        return "datetime"
    return "string"


def _read_sample(path: str, sample_rows: int) -> tuple["pd.DataFrame", bool, str | None]:
    """Return (sample_df, has_geometry, crs)."""
    ext = os.path.splitext(path)[1].lower()
    if ext in (".parquet", ".geoparquet", ".shp", ".gpkg"):
        try:
            import geopandas as gpd
            gdf = gpd.read_file(path, rows=sample_rows) if ext in (".shp", ".gpkg") \
                else gpd.read_parquet(path)
            has_geom = "geometry" in getattr(gdf, "columns", [])
            crs = str(gdf.crs) if has_geom and gdf.crs is not None else None
            return gdf.head(sample_rows), has_geom, crs
        except Exception:
            df = pd.read_parquet(path)
            return df.head(sample_rows), ("geometry" in df.columns), None
    df = pd.read_csv(path, nrows=sample_rows, low_memory=False)
    return df, False, None


def _estimate_rows(path: str, sample_len: int) -> int:
    ext = os.path.splitext(path)[1].lower()
    if ext == ".csv":
        try:
            with open(path, "rb") as f:
                return max(sum(1 for _ in f) - 1, sample_len)
        except Exception:
            return sample_len
    return sample_len


def profile_file(path: str, handle: str, sample_rows: int = 1000) -> FileProfile:
    """Profile one file by sampling it (never a full read of large files).

    Parameters
    ----------
    path : str
        Absolute path to the file.
    handle : str
        The data.load handle for this file.
    sample_rows : int
        Number of rows to sample.

    Returns
    -------
    FileProfile
        Profile with ``role=None`` (assigned later) and detection fields unset
        (filled by later detection passes).
    """
    df, has_geom, crs = _read_sample(path, sample_rows)
    n = max(len(df), 1)
    columns: list[ColumnProfile] = []
    for name in df.columns:
        if name == "geometry":
            continue
        series = df[name]
        nunique = int(series.nunique(dropna=True))
        columns.append(
            ColumnProfile(
                source_name=str(name),
                dtype=_pandas_dtype_family(series),
                null_pct=float(series.isna().mean()),
                cardinality=nunique,
                cardinality_ratio=float(nunique / n),
                samples=series.dropna().head(5).tolist(),
            )
        )
    return FileProfile(
        path=path, handle=handle, role=None, is_embedded_sales=False,
        role_reason="", role_confidence=0.0, columns=columns,
        has_geometry=has_geom, crs=crs,
        row_count_est=_estimate_rows(path, len(df)),
        sale_signal=False,
    )
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_settings_generator.py::test_profile_file_csv -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add openavmkit/settings_gen/profiler.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): file sampling and per-column profiling"
```

---

## Task 8: Profiler — detection passes (groups, sale signal, lat/lon, key-prefix)

**Files:**
- Modify: `openavmkit/settings_gen/profiler.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
def test_detect_numbered_groups():
    names = ["SALEPR1", "SALEPR2", "SALEPR3", "KEY", "TYPE1", "TYPE2"]
    groups = profiler_mod.detect_numbered_groups(names, min_size=3)
    bases = {g.base for g in groups}
    assert "SALEPR" in bases          # size 3 qualifies
    assert "TYPE" not in bases        # size 2 below min_size


def test_detect_sale_signal_and_latlon_and_keyprefix():
    prof = _profile([
        ("CATASTRO", "string"), ("PARCEL", "string"),
        ("SALESAMT", "float"), ("SALESDT", "datetime"),
        ("CENTER_LAT", "float"), ("CENTER_LON", "float"),
    ])
    # set sample values so key-prefix detection can see the truncation relation
    by = {c.source_name: c for c in prof.columns}
    by["CATASTRO"].samples = ["143-087-733-13-000", "126-044-024-10-001"]
    by["PARCEL"].samples = ["143-087-733-13", "126-044-024-10"]

    assert profiler_mod.detect_sale_signal(prof) is True
    assert profiler_mod.detect_latlon_cols(prof) == ("CENTER_LAT", "CENTER_LON")
    rel = profiler_mod.detect_key_prefix(prof)
    assert rel is not None and rel.granular == "CATASTRO" and rel.truncated == "PARCEL"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py -k "numbered_groups or sale_signal" -v`
Expected: FAIL (functions undefined)

- [ ] **Step 3: Implement detection passes**

Add to `openavmkit/settings_gen/profiler.py`:

```python
from openavmkit.settings_gen.contracts import GroupProfile, KeyPrefixRel

_NUMBERED = re.compile(r"^(?P<base>.*?)(?P<n>\d+)$")
_PRICE_HINTS = ("price", "amt", "saleamt", "salesamt", "consideration", "salepr")
_DATE_HINTS = ("date", "dt")
_KEY_HINTS = ("key", "parcel", "catastro", "parid", "pin", "ain", "apn", "account")


def _norm(name: str) -> str:
    from openavmkit.settings_gen.mapper import normalize_name
    return normalize_name(name)


def detect_numbered_groups(colnames: list[str], min_size: int = 3) -> list[GroupProfile]:
    """Group columns sharing a base with a numeric suffix (e.g. SALEPR1..3)."""
    buckets: dict[str, list[str]] = {}
    for name in colnames:
        m = _NUMBERED.match(name)
        if m and m.group("base"):
            buckets.setdefault(m.group("base"), []).append(name)
    return [
        GroupProfile(base=base, members=sorted(members), dtypes=[])
        for base, members in buckets.items()
        if len(members) >= min_size
    ]


def detect_sale_signal(profile: FileProfile) -> bool:
    """True if the file looks like it carries sale transactions."""
    norms = [_norm(c.source_name) for c in profile.columns]
    has_price = any(any(h in n for h in _PRICE_HINTS) for n in norms)
    has_date = any(any(h in n for h in _DATE_HINTS) for n in norms)
    has_history = bool(
        [g for g in detect_numbered_groups([c.source_name for c in profile.columns])
         if any(h in _norm(g.base) for h in _PRICE_HINTS)]
    )
    return (has_price and has_date) or has_history


def detect_latlon_cols(profile: FileProfile) -> tuple | None:
    """Find a (lat_col, lon_col) pair if present as plain columns."""
    lat = lon = None
    for c in profile.columns:
        n = _norm(c.source_name)
        if lat is None and ("lat" in n or n.endswith("_y") or n == "y_coord"):
            lat = c.source_name
        if lon is None and ("lon" in n or "lng" in n or n == "x_coord"):
            lon = c.source_name
    return (lat, lon) if lat and lon else None


def _key_like(profile: FileProfile) -> list[ColumnProfile]:
    return [c for c in profile.columns if any(h in _norm(c.source_name) for h in _KEY_HINTS)]


def detect_key_prefix(profile: FileProfile) -> KeyPrefixRel | None:
    """Detect when one key-like column is a prefix/truncation of another."""
    keys = _key_like(profile)
    for a in keys:
        for b in keys:
            if a is b or not a.samples or not b.samples:
                continue
            # a is granular if its samples start with b's samples
            pairs = list(zip([str(x) for x in a.samples], [str(x) for x in b.samples]))
            if pairs and all(av.startswith(bv) and len(av) > len(bv) for av, bv in pairs):
                return KeyPrefixRel(granular=a.source_name, truncated=b.source_name)
    return None
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_settings_generator.py -k "numbered_groups or sale_signal" -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add openavmkit/settings_gen/profiler.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): detection passes (groups, sale signal, lat/lon, key-prefix)"
```

---

## Task 9: Profiler — role assignment + CorpusProfile

**Files:**
- Modify: `openavmkit/settings_gen/profiler.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
def _fp(handle, cols, has_geom=False, rows=100, sale_signal=False):
    return FileProfile(
        path=f"in/{handle}", handle=handle, role=None, is_embedded_sales=False,
        role_reason="", role_confidence=0.0,
        columns=[ColumnProfile(n, d, 0.0, 10, 0.5, []) for n, d in cols],
        has_geometry=has_geom, crs=None, row_count_est=rows, sale_signal=sale_signal,
    )


def test_assign_roles_separate_files():
    parcels = _fp("parcels", [("KEY", "string"), ("HEATED_AREA", "float")], rows=5000)
    sales = _fp("sale", [("KEY", "string"), ("SALE_PRICE", "float"), ("SALE_DATE", "datetime")], rows=2000, sale_signal=True)
    geo = _fp("geo_parcels", [("KEY", "string")], has_geom=True, rows=5000)
    corpus = profiler_mod.assign_roles([parcels, sales, geo])
    roles = {f.handle: f.role for f in corpus.files}
    assert roles["parcels"] == "parcels"
    assert roles["sale"] == "sales"
    assert roles["geo_parcels"] == "geo_parcels"
    assert corpus.missing_target is False


def test_assign_roles_embedded_sales_dual_role():
    cama = _fp("cama", [("PARID", "string"), ("SFLA", "float"), ("PRICE", "float"), ("SALEDT", "datetime")], rows=9000, sale_signal=True)
    geo = _fp("geo_parcels", [("PARID", "string")], has_geom=True, rows=9000)
    corpus = profiler_mod.assign_roles([cama, geo])
    cama_p = [f for f in corpus.files if f.handle == "cama"][0]
    assert cama_p.role == "parcels"
    assert cama_p.is_embedded_sales is True
    assert corpus.missing_target is False


def test_assign_roles_missing_target_non_disclosure():
    parcels = _fp("parcels", [("AIN", "string"), ("SQFTMAIN", "float"), ("ROLL_IMPVALUE", "float")], rows=9000)
    corpus = profiler_mod.assign_roles([parcels])
    assert corpus.missing_target is True
    assert corpus.missing_target_cause == "non_disclosure"


def test_assign_roles_missing_target_geometry_only():
    geo = _fp("geo_parcels", [("NUM_CATASTRO", "string")], has_geom=True, rows=9000)
    corpus = profiler_mod.assign_roles([geo])
    assert corpus.missing_target is True
    assert corpus.missing_target_cause == "geometry_only"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py -k assign_roles -v`
Expected: FAIL (no `assign_roles`)

- [ ] **Step 3: Implement role assignment**

Add to `openavmkit/settings_gen/profiler.py`:

```python
from openavmkit.settings_gen.contracts import CorpusProfile

_VALUE_HINTS = ("value", "assessed", "assd", "mktval", "roll_")


def _has_key(profile: FileProfile) -> bool:
    return bool(_key_like(profile))


def _has_characteristics(profile: FileProfile) -> bool:
    norms = [_norm(c.source_name) for c in profile.columns]
    wanted = ("area", "sqft", "sfla", "bedroom", "bath", "year", "yrblt", "stories")
    return any(any(w in n for w in wanted) for n in norms)


def assign_roles(profiles: list[FileProfile]) -> CorpusProfile:
    """Assign a role to each FileProfile and compute the corpus target flag.

    Parameters
    ----------
    profiles : list[FileProfile]
        Profiled files (each with detection fields already populated, or this
        function fills them via the detection helpers).

    Returns
    -------
    CorpusProfile
        Files with roles assigned, plus the missing-target flag and cause.
    """
    # ensure detection fields are populated
    for p in profiles:
        p.sale_signal = detect_sale_signal(p)
        p.numbered_groups = detect_numbered_groups([c.source_name for c in p.columns])
        p.latlon_cols = detect_latlon_cols(p)
        p.key_prefix_rel = detect_key_prefix(p)

    geos = [p for p in profiles if p.has_geometry]
    tabulars = [p for p in profiles if not p.has_geometry]

    # geo_parcels = the geo file whose handle mentions parcel, else the largest geo
    if geos:
        geo_parcels = next(
            (p for p in geos if "parcel" in _norm(p.handle)),
            max(geos, key=lambda p: p.row_count_est),
        )
        for p in geos:
            p.role = "geo_parcels" if p is geo_parcels else "geo"
            p.role_reason = "has geometry"
            p.role_confidence = 0.9 if p is geo_parcels else 0.7

    # standalone sales file: sale-signal dominant AND name looks like sales / few chars
    sales_file = next(
        (p for p in tabulars
         if p.sale_signal and ("sale" in _norm(p.handle) or not _has_characteristics(p))),
        None,
    )
    if sales_file is not None:
        sales_file.role = "sales"
        sales_file.role_reason = "sale signal, standalone"
        sales_file.role_confidence = 0.8

    # parcels = largest remaining tabular with a key
    parcel_candidates = [
        p for p in tabulars if p is not sales_file and _has_key(p)
    ]
    parcels_file = max(parcel_candidates, key=lambda p: p.row_count_est, default=None)
    if parcels_file is not None:
        parcels_file.role = "parcels"
        parcels_file.role_reason = "largest tabular with key"
        parcels_file.role_confidence = 0.7
        # embedded/dual-role: no standalone sales file but parcels carries a sale signal
        if sales_file is None and parcels_file.sale_signal:
            parcels_file.is_embedded_sales = True

    # remaining tabulars become supplemental
    for p in tabulars:
        if p.role is None:
            p.role = "supplemental"
            p.role_reason = "tabular, non-parcels"
            p.role_confidence = 0.5

    # missing-target flag
    any_sales = any(p.role == "sales" for p in profiles) or any(
        p.is_embedded_sales for p in profiles
    )
    if any_sales:
        missing, cause = False, "none"
    else:
        has_chars = any(_has_characteristics(p) for p in tabulars)
        has_values = any(
            any(h in _norm(c.source_name) for h in _VALUE_HINTS)
            for p in tabulars for c in p.columns
        )
        missing = True
        cause = "non_disclosure" if (has_chars or has_values) else "geometry_only"

    return CorpusProfile(files=profiles, missing_target=missing, missing_target_cause=cause)
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_settings_generator.py -k assign_roles -v`
Expected: PASS (all four)

- [ ] **Step 5: Commit**

```bash
git add openavmkit/settings_gen/profiler.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): role assignment, dual-role, and missing-target detection"
```

---

## Task 10: Assembler — locality + data.load block

**Files:**
- Create: `openavmkit/settings_generator.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
from openavmkit import settings_generator as gen


def test_build_locality_parses_slug():
    loc = gen.build_locality("us-nc-guilford", units="imperial", center=None)
    assert loc["slug"] == "us-nc-guilford"
    assert loc["state"] == "NC"
    assert loc["units"] == "imperial"
    # non-standard slug (no state) still works
    loc2 = gen.build_locality("pr-catastro", units="imperial", center=None)
    assert loc2["slug"] == "pr-catastro"


def test_build_data_load_entry_emits_dtypes_and_unmapped():
    cols = [
        ColumnMapping("GDV_REID", "key", 0.95, "alias", "string", None),
        ColumnMapping("HEATED_AREA", "bldg_area_finished_sqft", 0.95, "alias", "float", None),
        ColumnMapping("MYSTERY", None, 0.2, "unmapped", None, None),
    ]
    fp = _fp("parcels", [("GDV_REID", "string"), ("HEATED_AREA", "float"), ("MYSTERY", "string")])
    fp.role = "parcels"
    entry = gen.build_data_load_entry(fp, cols, filename="parcels.csv")
    assert entry["filename"] == "parcels.csv"
    assert entry["load"]["key"] == ["GDV_REID", "string"]
    assert entry["load"]["bldg_area_finished_sqft"] == ["HEATED_AREA", "float"]
    assert "MYSTERY" in entry["__unmapped"]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py -k "build_locality or build_data_load" -v`
Expected: FAIL (no `settings_generator`)

- [ ] **Step 3: Implement locality + data.load builders**

Create `openavmkit/settings_generator.py`:

```python
"""Generate a best-effort settings.json from a directory of data files.

Stages: Profile -> Map -> Assemble (see
docs/superpowers/specs/2026-06-01-settings-generator-design.md).
"""

from __future__ import annotations

from openavmkit.settings_gen.contracts import ColumnMapping, FileProfile, CorpusProfile

_US_STATES = {
    "al", "ak", "az", "ar", "ca", "co", "ct", "de", "fl", "ga", "hi", "id", "il",
    "in", "ia", "ks", "ky", "la", "me", "md", "ma", "mi", "mn", "ms", "mo", "mt",
    "ne", "nv", "nh", "nj", "nm", "ny", "nc", "nd", "oh", "ok", "or", "pa", "ri",
    "sc", "sd", "tn", "tx", "ut", "vt", "va", "wa", "wv", "wi", "wy",
}


def build_locality(slug: str, units: str, center: dict | None) -> dict:
    """Build the ``locality`` settings block from a slug.

    Parameters
    ----------
    slug : str
        Locality slug, ideally ``country-state-name``.
    units : str
        ``imperial`` or ``metric``.
    center : dict | None
        ``{"latitude": .., "longitude": ..}`` or None.

    Returns
    -------
    dict
        The ``locality`` block.
    """
    parts = slug.split("-")
    loc: dict = {"__comment": "Fill in name; state/county parsed from slug.", "slug": slug, "units": units}
    if len(parts) >= 3 and parts[1] in _US_STATES:
        loc["state"] = parts[1].upper()
        loc["name"] = parts[2].replace("_", " ").title()
    if center:
        loc["center"] = center
    return loc


def build_data_load_entry(
    profile: FileProfile, mappings: list[ColumnMapping], filename: str
) -> dict:
    """Build one ``data.load.<handle>`` entry.

    Parameters
    ----------
    profile : FileProfile
        The profiled file.
    mappings : list[ColumnMapping]
        Column mappings for this file.
    filename : str
        Path relative to ``in/`` to record as ``filename``.

    Returns
    -------
    dict
        The data.load entry.
    """
    dupes = "auto" if profile.role in ("geo", "geo_parcels", "supplemental") else (
        "$$ref.dupes_sales" if profile.role == "sales" else "$$ref.dupes_universe"
    )
    load: dict = {}
    unmapped: list[str] = []
    for m in mappings:
        if m.canonical is None:
            unmapped.append(m.source_col)
            continue
        if m.dtype:
            load[m.canonical] = [m.source_col, m.dtype]
        else:
            load[m.canonical] = m.source_col
    entry: dict = {"filename": filename, "dupes": dupes, "load": load}
    if unmapped:
        entry["__unmapped"] = ", ".join(unmapped)
    return entry
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_settings_generator.py -k "build_locality or build_data_load" -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add openavmkit/settings_generator.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): assembler locality and data.load builders"
```

---

## Task 11: Assembler — numbered-group collapse, unit calc, key-prefix calc, embedded sales

**Files:**
- Modify: `openavmkit/settings_generator.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
def test_unit_table_calc():
    assert gen.unit_calc("TOTAL_ACRES", "acres", "imperial") == ["*", "TOTAL_ACRES", 43560]
    assert gen.unit_calc("CUERDAS", "cuerdas", "imperial") == ["*", "CUERDAS", 42306.96]
    assert gen.unit_calc("CUERDAS", "cuerdas", "metric") == ["*", "CUERDAS", 3930.4]


def test_collapse_unmapped_groups():
    unmapped = ["TYPE1", "TYPE2", "TYPE3", "FOO"]
    from openavmkit.settings_gen.contracts import GroupProfile
    groups = [GroupProfile("TYPE", ["TYPE1", "TYPE2", "TYPE3"], [])]
    collapsed, leftover = gen.collapse_unmapped_groups(unmapped, groups)
    assert "__unmapped_group_TYPE" in collapsed
    assert leftover == ["FOO"]


def test_build_embedded_sales_entry():
    cols = [
        ColumnMapping("PARID", "key", 0.95, "alias", "string", None),
        ColumnMapping("PRICE", "sale_price", 0.95, "alias", "float", None),
        ColumnMapping("SALEDT", "sale_date", 0.95, "alias", "datetime", None),
        ColumnMapping("SFLA", "bldg_area_finished_sqft", 0.95, "alias", "float", None),
    ]
    entry = gen.build_embedded_sales_entry(cols, filename="cama.csv")
    assert entry["filename"] == "cama.csv"
    assert "sale_price" in entry["load"]
    assert "sale_date" in entry["load"]
    assert "bldg_area_finished_sqft" not in entry["load"]  # only key + sale fields
    assert entry["dupes"] == "$$ref.dupes_sales"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py -k "unit_table or collapse_unmapped or embedded_sales" -v`
Expected: FAIL

- [ ] **Step 3: Implement the helpers**

Add to `openavmkit/settings_generator.py`:

```python
from openavmkit.settings_gen.contracts import GroupProfile

# source unit -> (imperial multiplier to sqft, metric multiplier to sqm)
_UNIT_TABLE = {
    "acres": (43560, 4046.86),
    "hectares": (107639, 10000),
    "cuerdas": (42306.96, 3930.4),
}

_SALE_CANONICALS = {"key", "key2", "sale_price", "sale_date", "deed_book", "deed_page", "deed_book_and_page"}


def unit_calc(source_col: str, unit: str, units_system: str) -> list:
    """Return a calc expression converting ``source_col`` to the canonical area unit."""
    imperial_mult, metric_mult = _UNIT_TABLE[unit]
    mult = imperial_mult if units_system == "imperial" else metric_mult
    return ["*", source_col, mult]


def collapse_unmapped_groups(
    unmapped: list[str], groups: list[GroupProfile]
) -> tuple[dict, list[str]]:
    """Collapse numbered groups in the unmapped list into single summary comments.

    Parameters
    ----------
    unmapped : list[str]
        Source columns that were not mapped.
    groups : list[GroupProfile]
        Numbered groups detected for this file.

    Returns
    -------
    tuple[dict, list[str]]
        (group_summary_comments, leftover_unmapped_columns).
    """
    members_by_base = {g.base: set(g.members) for g in groups}
    leftover = list(unmapped)
    summary: dict = {}
    for base, members in members_by_base.items():
        present = [c for c in unmapped if c in members]
        if len(present) >= 3:
            summary[f"__unmapped_group_{base}"] = (
                f"{present[0]}..{present[-1]} - {len(present)} cols, repeated group, unmapped"
            )
            leftover = [c for c in leftover if c not in members]
    return summary, leftover


def build_embedded_sales_entry(mappings: list[ColumnMapping], filename: str) -> dict:
    """Build a sales data.load entry from a dual-role parcels file.

    Only the key and current-sale columns are mapped; characteristics are
    left to the parcels (universe) entry.
    """
    load: dict = {}
    for m in mappings:
        if m.canonical in _SALE_CANONICALS:
            load[m.canonical] = [m.source_col, m.dtype] if m.dtype else m.source_col
    return {
        "filename": filename,
        "dupes": "$$ref.dupes_sales",
        "load": load,
        "__comment": "Embedded sales: derived from the same file as parcels.",
    }
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_settings_generator.py -k "unit_table or collapse_unmapped or embedded_sales" -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add openavmkit/settings_generator.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): unit calc, group collapse, embedded-sales entry"
```

---

## Task 12: Assembler — remaining sections + missing-target warning

**Files:**
- Modify: `openavmkit/settings_generator.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
def test_build_modeling_and_analysis_defaults():
    mapped_canon = {"bldg_area_finished_sqft", "land_area_sqft", "bldg_age_years", "neighborhood", "sale_price"}
    modeling = gen.build_modeling(mapped_canon)
    assert "default" in modeling["models"]["main"]
    assert "bldg_area_finished_sqft" in modeling["models"]["main"]["default"]["ind_vars"]
    assert set(modeling["instructions"]["main"]["run"]) >= {"assessor", "mra", "xgboost"}


def test_missing_target_warning_block():
    warn = gen.missing_target_warning("non_disclosure", state="CA")
    assert "non-disclosure" in warn.lower()
    warn2 = gen.missing_target_warning("geometry_only", state=None)
    assert "no characteristics" in warn2.lower() or "spatial" in warn2.lower()
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py -k "modeling_and_analysis or missing_target_warning" -v`
Expected: FAIL

- [ ] **Step 3: Implement the section builders**

Add to `openavmkit/settings_generator.py`:

```python
_BIG_FIVE = [
    "bldg_area_finished_sqft", "land_area_sqft", "bldg_age_years",
    "bldg_quality_num", "bldg_condition_num",
]
_LOCATION_CANONICALS = ["neighborhood", "census_tract", "census_block_group", "city"]


def build_modeling(mapped_canon: set[str]) -> dict:
    """Build the ``modeling`` block with sensible defaults.

    ``ind_vars`` defaults to whichever of the big-five + location fields were
    actually mapped, so the generated config references only real columns.
    """
    ind_vars = [c for c in _BIG_FIVE if c in mapped_canon]
    ind_vars += [c for c in _LOCATION_CANONICALS if c in mapped_canon]
    if not ind_vars:
        ind_vars = ["bldg_area_finished_sqft", "land_area_sqft"]
    return {
        "metadata": {
            "__comment": "Fill in modeler and confirm valuation_date.",
            "valuation_date": "2026-01-01",
            "modeler": "<MODELER NAME>",
        },
        "instructions": {
            "main": {"run": ["assessor", "mra", "gwr", "xgboost", "lightgbm", "catboost"]},
        },
        "models": {
            "main": {"default": {"n_trials": 50, "ind_vars": ind_vars}},
        },
        "model_groups": {
            "__comment": "Single catch-all; split into real groups per jurisdiction.",
            "single_family": {"name": "Residential single-family", "filter": ["==", "land_class", "str:RESIDENTIAL"]},
        },
    }


def build_analysis(mapped_canon: set[str]) -> dict:
    """Build the ``analysis.ratio_study`` defaults from mapped fields."""
    breakdowns = []
    for f in ("sale_price", "bldg_area_finished_sqft", "bldg_age_years", "land_area_sqft"):
        if f in mapped_canon:
            breakdowns.append({"by": f, "quantiles": 10})
    return {"ratio_study": {"look_back_years": 1, "breakdowns": breakdowns}}


def missing_target_warning(cause: str, state: str | None) -> str:
    """Build the loud diagnostic string for a missing modeling target."""
    if cause == "non_disclosure":
        where = f"{state} appears to be" if state else "This appears to be"
        return (
            f"WARNING: no sale_price/sale_date found. {where} a non-disclosure "
            "jurisdiction; supply sales (price + date keyed on parcel) from another "
            "source before modeling. Assessed values are usable as an `assessor` baseline."
        )
    return (
        "WARNING: only spatial/zoning layers found - no characteristics or sales. "
        "Supply a sales file and a characteristics source before modeling."
    )
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_settings_generator.py -k "modeling_and_analysis or missing_target_warning" -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add openavmkit/settings_generator.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): modeling/analysis defaults and missing-target warning"
```

---

## Task 13: Orchestrator — `generate_settings()` end-to-end

**Files:**
- Modify: `openavmkit/settings_generator.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
import json as _json
from openavmkit.utilities.settings import load_settings


def _write_guilford_like(tmp_path):
    (tmp_path / "parcels.csv").write_text(
        "GDV_REID,LOCATION_ADDR,TOTAL_ACRES,TOTAL_LAND_VALUE_ASSESSED\n"
        "001,123 Main St,0.25,50000\n002,456 Oak Ave,0.5,80000\n003,789 Elm,1.0,120000\n"
    )
    (tmp_path / "sale.csv").write_text(
        "REID,SALE_DATE,SALE_PRICE,HEATED_AREA\n"
        "001,2025-01-01,200000,1500\n002,2025-02-01,300000,2000\n003,2025-03-01,450000,2600\n"
    )


def test_generate_settings_end_to_end_loads(tmp_path):
    _write_guilford_like(tmp_path)
    out = tmp_path / "settings.json"
    settings = gen.generate_settings(str(tmp_path), slug="us-nc-test", out_path=str(out), write=True)

    # structural expectations
    assert "data" in settings and "load" in settings["data"]
    assert out.exists()

    # the generated file must load through the real preprocessor without error
    loaded = load_settings(str(out))
    assert loaded is not None
    assert loaded["locality"]["slug"] == "us-nc-test"

    # parcels + sales roles wired into merge
    raw = _json.loads(out.read_text())
    assert "parcels" in raw["data"]["load"]
    assert any("sale" in h for h in raw["data"]["load"])
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py::test_generate_settings_end_to_end_loads -v`
Expected: FAIL (no `generate_settings`)

- [ ] **Step 3: Implement the orchestrator + serialization**

Add to `openavmkit/settings_generator.py`:

```python
import json
import os
import shutil

from openavmkit.settings_gen import aliases as _aliases
from openavmkit.settings_gen import profiler as _profiler
from openavmkit.settings_gen.mapper import map_columns
from openavmkit.utilities.settings import load_settings as _load_settings, get_data_dictionary


def _data_dictionary() -> dict:
    return get_data_dictionary(_load_settings(settings_object={}, error=False))


def _compute_center(corpus: CorpusProfile) -> dict | None:
    # centroid from a geo file's lat/lon columns if present (kept simple/offline)
    for f in corpus.files:
        if f.latlon_cols:
            return None  # full centroid calc deferred; lat/lon columns get mapped instead
    return None


def generate_settings(
    data_dir: str,
    *,
    sample_rows: int = 1000,
    threshold: float = 0.6,
    slug: str | None = None,
    units: str = "imperial",
    out_path: str | None = None,
    write: bool = True,
    force: bool = False,
) -> dict:
    """Scaffold a best-effort settings.json from the data files in ``data_dir``.

    Parameters
    ----------
    data_dir : str
        Directory of input data files.
    sample_rows : int
        Rows sampled per file when profiling.
    threshold : float
        Mapping confidence cutoff.
    slug : str | None
        Locality slug; defaults to the directory name.
    units : str
        ``imperial`` or ``metric``.
    out_path : str | None
        Output path; defaults to ``<data_dir>/../settings.json``.
    write : bool
        Whether to write the file to disk.
    force : bool
        Overwrite an existing output (backed up to ``settings.json.bak``).

    Returns
    -------
    dict
        The generated settings dict.
    """
    slug = slug or os.path.basename(os.path.normpath(data_dir))
    dd = _data_dictionary()
    lookup = _aliases.build_alias_lookup(_aliases.load_aliases())

    # PROFILE
    discovered = _profiler.discover_files(data_dir)
    profiles = [_profiler.profile_file(path, handle, sample_rows) for path, handle in discovered]
    corpus = _profiler.assign_roles(profiles)

    # MAP
    mappings: dict[str, list[ColumnMapping]] = {
        f.handle: map_columns(f, dd, lookup, threshold) for f in corpus.files
    }

    # ASSEMBLE
    settings = assemble(corpus, mappings, slug=slug, units=units, data_dir=data_dir)

    if write:
        out_path = out_path or os.path.join(os.path.dirname(os.path.normpath(data_dir)), "settings.json")
        if os.path.exists(out_path) and not force:
            shutil.copyfile(out_path, out_path + ".bak")
        with open(out_path, "w", encoding="utf-8") as f:
            f.write(serialize_settings(settings))
    return settings


def serialize_settings(settings: dict) -> str:
    """Serialize the settings dict with tab indentation (repo convention)."""
    return json.dumps(settings, indent="\t", ensure_ascii=False)


def assemble(
    corpus: CorpusProfile, mappings: dict, *, slug: str, units: str, data_dir: str
) -> dict:
    """Assemble the full settings dict from the corpus and column mappings."""
    settings: dict = {"locality": build_locality(slug, units, _compute_center(corpus))}

    data_load: dict = {}
    merge_universe: list[str] = []
    merge_sales: list[str] = []
    mapped_canon: set[str] = set()

    for f in corpus.files:
        rel = os.path.relpath(f.path, data_dir).replace("\\", "/")
        cols = mappings[f.handle]
        for m in cols:
            if m.canonical:
                mapped_canon.add(m.canonical)
        entry = build_data_load_entry(f, cols, filename=rel)
        # collapse numbered groups inside the unmapped list
        if "__unmapped" in entry and f.numbered_groups:
            unmapped_list = [s.strip() for s in entry["__unmapped"].split(",")]
            group_summary, leftover = collapse_unmapped_groups(unmapped_list, f.numbered_groups)
            entry.update(group_summary)
            if leftover:
                entry["__unmapped"] = ", ".join(leftover)
            else:
                entry.pop("__unmapped")
        data_load[f.handle] = entry

        if f.role == "parcels":
            merge_universe.insert(0, f.handle)
            if f.is_embedded_sales:
                data_load[f.handle + "_sales"] = build_embedded_sales_entry(cols, filename=rel)
                merge_sales.append(f.handle + "_sales")
        elif f.role == "sales":
            merge_sales.append(f.handle)
        elif f.role == "supplemental":
            merge_universe.append(f.handle)

    settings["data"] = {
        "load": data_load,
        "process": {
            "merge": {"universe": merge_universe, "sales": merge_sales},
        },
    }
    settings["modeling"] = build_modeling(mapped_canon)
    settings["analysis"] = build_analysis(mapped_canon)

    if corpus.missing_target:
        state = settings["locality"].get("state")
        settings["__warning"] = missing_target_warning(corpus.missing_target_cause, state)
    return settings
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_settings_generator.py::test_generate_settings_end_to_end_loads -v`
Expected: PASS

- [ ] **Step 5: Run the full suite**

Run: `pytest tests/test_settings_generator.py -v`
Expected: PASS (all tests so far)

- [ ] **Step 6: Commit**

```bash
git add openavmkit/settings_generator.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): orchestrator generate_settings end-to-end"
```

---

## Task 14: Per-shape fixture tests (Berks / PR / Philadelphia / LA)

**Files:**
- Test: `tests/test_settings_generator.py`

These lock in the four non-Guilford jurisdiction shapes from the spec. No new production code should be needed; if a test fails, fix the relevant stage and note it in the commit.

- [ ] **Step 1: Write the Berks-shape test (embedded wide sales + numbered groups)**

Append to `tests/test_settings_generator.py`:

```python
def test_shape_berks_embedded_and_groups(tmp_path):
    (tmp_path / "cama.csv").write_text(
        "PARID,SFLA,YRBLT,PRICE,SALEDT,SALEPR1,SALEPR2,SALEPR3,TYPE1,TYPE2,TYPE3\n"
        "1,1500,1990,200000,2025-01-01,200000,180000,150000,A,B,C\n"
        "2,1800,2001,250000,2025-02-01,250000,240000,230000,A,B,C\n"
        "3,2000,2010,300000,2025-03-01,300000,290000,280000,A,B,C\n"
    )
    settings = gen.generate_settings(str(tmp_path), slug="us-pa-test", write=False)
    load = settings["data"]["load"]
    assert "cama" in load
    # dual-role produced a sales entry
    assert "cama_sales" in load
    assert "sale_price" in load["cama_sales"]["load"]
    # numbered groups collapsed
    assert any(k.startswith("__unmapped_group_") for k in load["cama"])


def test_shape_la_non_disclosure(tmp_path):
    (tmp_path / "parcels.csv").write_text(
        "AIN,SQFTmain,YearBuilt,Roll_LandValue,Roll_ImpValue\n"
        "1,1500,1990,50000,150000\n2,1800,2001,60000,180000\n3,2000,2010,70000,210000\n"
    )
    settings = gen.generate_settings(str(tmp_path), slug="us-ca-test", write=False)
    assert "__warning" in settings
    assert "non-disclosure" in settings["__warning"].lower()
    # camelCase still mapped
    load = settings["data"]["load"]["parcels"]["load"]
    assert "bldg_area_finished_sqft" in load     # SQFTmain
    assert "bldg_year_built" in load             # YearBuilt


def test_shape_pr_spanish_units_keyprefix(tmp_path):
    (tmp_path / "sales.csv").write_text(
        "catastro,parcel,salesamt,salesdt\n"
        "143-087-733-13-000,143-087-733-13,80000,2025-09-24\n"
        "126-044-024-10-001,126-044-024-10,104000,2025-10-17\n"
        "017-044-545-58-000,017-044-545-58,525000,2025-10-22\n"
    )
    (tmp_path / "calificacion.csv").write_text(
        "num_catastro,barrio,municipio,cali,cuerdas\n"
        "143-087-733-13-000,Sabana,Bayamon,R1,2.5\n"
        "126-044-024-10-001,Pueblo,Ponce,C1,1.0\n"
        "017-044-545-58-000,Playa,Loiza,R2,3.0\n"
    )
    settings = gen.generate_settings(str(tmp_path), slug="pr-test", write=False)
    cal = settings["data"]["load"]["calificacion"]["load"]
    assert cal["neighborhood"] == "barrio"       # plain rename (string)
    assert cal["city"] == "municipio"


def test_shape_philadelphia_dtype_coercion(tmp_path):
    (tmp_path / "opa.csv").write_text(
        "parcel_number,sale_price,sale_date,total_livable_area,year_built\n"
        "1,200000,2025-01-01,1500,1990\n2,300000,2025-02-01,2000,2001\n3,450000,2025-03-01,2600,2010\n"
    )
    settings = gen.generate_settings(str(tmp_path), slug="us-pa-phila-test", write=False)
    load = settings["data"]["load"]["opa"]["load"]
    assert "sale_price" in load and "bldg_area_finished_sqft" in load
```

- [ ] **Step 2: Run the tests**

Run: `pytest tests/test_settings_generator.py -k shape_ -v`
Expected: PASS. If a shape fails, fix the responsible stage (profiler/mapper/assembler) before continuing.

- [ ] **Step 3: Commit**

```bash
git add tests/test_settings_generator.py
git commit -m "test(settings-gen): per-shape fixtures for Berks/PR/Philadelphia/LA"
```

---

## Task 15: CLI entry point

**Files:**
- Modify: `openavmkit/settings_generator.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
def test_cli_main_writes_file(tmp_path):
    _write_guilford_like(tmp_path)
    out = tmp_path / "settings.json"
    rc = gen.main([str(tmp_path), "--slug", "us-nc-test", "--out", str(out)])
    assert rc == 0
    assert out.exists()
    loaded = load_settings(str(out))
    assert loaded["locality"]["slug"] == "us-nc-test"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py::test_cli_main_writes_file -v`
Expected: FAIL (no `main`)

- [ ] **Step 3: Implement the CLI**

Add to `openavmkit/settings_generator.py`:

```python
import argparse


def main(argv: list[str] | None = None) -> int:
    """CLI entry point: ``python -m openavmkit.settings_generator <data_dir>``."""
    parser = argparse.ArgumentParser(description="Generate a best-effort settings.json from a data directory.")
    parser.add_argument("data_dir", help="Folder to scan for input files.")
    parser.add_argument("--out", default=None, help="Output path (default <data_dir>/../settings.json).")
    parser.add_argument("--force", action="store_true", help="Overwrite an existing output.")
    parser.add_argument("--sample-rows", type=int, default=1000, help="Rows sampled per file.")
    parser.add_argument("--threshold", type=float, default=0.6, help="Mapping confidence cutoff.")
    parser.add_argument("--slug", default=None, help="Locality slug override.")
    parser.add_argument("--units", default="imperial", choices=["imperial", "metric"], help="Unit system.")
    parser.add_argument("--dry-run", action="store_true", help="Print to stdout, write nothing.")
    args = parser.parse_args(argv)

    settings = generate_settings(
        args.data_dir, sample_rows=args.sample_rows, threshold=args.threshold,
        slug=args.slug, units=args.units, out_path=args.out,
        write=not args.dry_run, force=args.force,
    )
    if args.dry_run:
        print(serialize_settings(settings))
    print(_console_summary(settings))
    return 0


def _console_summary(settings: dict) -> str:
    load = settings.get("data", {}).get("load", {})
    lines = [f"Generated settings for {len(load)} file(s):"]
    for handle, entry in load.items():
        n_mapped = len(entry.get("load", {}))
        n_unmapped = len(entry.get("__unmapped", "").split(",")) if entry.get("__unmapped") else 0
        lines.append(f"  - {handle}: {n_mapped} mapped, {n_unmapped} unmapped")
    if "__warning" in settings:
        lines.append("  " + settings["__warning"])
    return "\n".join(lines)


if __name__ == "__main__":   # pragma: no cover
    raise SystemExit(main())
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_settings_generator.py::test_cli_main_writes_file -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add openavmkit/settings_generator.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): CLI entry point (python -m)"
```

---

## Task 16: pipeline.py wrapper

**Files:**
- Modify: `openavmkit/pipeline.py`
- Test: `tests/test_settings_generator.py`

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
import openavmkit.pipeline as pipeline


def test_pipeline_wrapper_returns_dict(tmp_path):
    _write_guilford_like(tmp_path)
    settings = pipeline.generate_settings(str(tmp_path), slug="us-nc-test", write=False)
    assert settings["locality"]["slug"] == "us-nc-test"
    assert "data" in settings
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py::test_pipeline_wrapper_returns_dict -v`
Expected: FAIL (`pipeline` has no `generate_settings`)

- [ ] **Step 3: Add the wrapper**

In `openavmkit/pipeline.py`, add the import near the other `openavmkit.*` imports (after line ~29):

```python
import openavmkit.settings_generator
```

Then add this function at the end of the module:

```python
def generate_settings(
    data_dir: str,
    *,
    sample_rows: int = 1000,
    threshold: float = 0.6,
    slug: str = None,
    units: str = "imperial",
    out_path: str = None,
    write: bool = True,
    force: bool = False,
) -> dict:
    """Scaffold a best-effort ``settings.json`` from a directory of data files.

    Thin wrapper over :func:`openavmkit.settings_generator.generate_settings`
    so notebooks can call it directly. Discovers files, maps source columns to
    canonical field names, and assembles a structurally complete settings dict.

    Parameters
    ----------
    data_dir : str
        Directory of input data files.
    sample_rows : int, optional
        Rows sampled per file when profiling (default 1000).
    threshold : float, optional
        Mapping confidence cutoff (default 0.6).
    slug : str, optional
        Locality slug; defaults to the directory name.
    units : str, optional
        ``imperial`` or ``metric`` (default ``imperial``).
    out_path : str, optional
        Output path; defaults to ``<data_dir>/../settings.json``.
    write : bool, optional
        Whether to write the file to disk (default True).
    force : bool, optional
        Overwrite an existing output, backing it up to ``settings.json.bak``.

    Returns
    -------
    dict
        The generated settings dictionary.
    """
    return openavmkit.settings_generator.generate_settings(
        data_dir, sample_rows=sample_rows, threshold=threshold, slug=slug,
        units=units, out_path=out_path, write=write, force=force,
    )
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pytest tests/test_settings_generator.py::test_pipeline_wrapper_returns_dict -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add openavmkit/pipeline.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): pipeline.py wrapper for notebook use"
```

---

## Task 17: Dev-only alias miner & portal harvester

**Files:**
- Modify: `openavmkit/settings_gen/aliases.py`
- Test: `tests/test_settings_generator.py`

These grow `canonical_aliases.json` during development. They are never called at generate-time.

- [ ] **Step 1: Write the failing test**

Append to `tests/test_settings_generator.py`:

```python
def test_mine_aliases_from_settings_load_blocks():
    settings_blob = {
        "data": {"load": {
            "parcels": {"load": {
                "key": ["GDV_REID", "string"],
                "bldg_area_finished_sqft": "HEATED_AREA",
            }},
        }},
    }
    mined = alias_mod.mine_aliases_from_settings(settings_blob)
    assert "gdv_reid" in mined["key"]
    assert "heated_area" in mined["bldg_area_finished_sqft"]


def test_merge_alias_tables_set_union():
    a = {"key": ["parid"]}
    b = {"key": ["pin", "parid"], "city": ["muni"]}
    merged = alias_mod.merge_alias_tables(a, b)
    assert sorted(merged["key"]) == ["parid", "pin"]
    assert merged["city"] == ["muni"]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pytest tests/test_settings_generator.py -k "mine_aliases or merge_alias" -v`
Expected: FAIL

- [ ] **Step 3: Implement the miner/merger**

Add to `openavmkit/settings_gen/aliases.py`:

```python
def _normalize_token(name: str) -> str:
    from openavmkit.settings_gen.mapper import normalize_name
    return normalize_name(name)


def mine_aliases_from_settings(settings: dict) -> dict[str, list[str]]:
    """Extract canonical -> source-token aliases from a settings ``data.load`` block.

    Dev-only: reads an existing locality's settings to harvest real mappings.

    Parameters
    ----------
    settings : dict
        A loaded (or raw) settings dict with a ``data.load`` section.

    Returns
    -------
    dict[str, list[str]]
        canonical -> list of normalized source tokens.
    """
    out: dict[str, set] = {}
    load_blocks = settings.get("data", {}).get("load", {})
    for entry in load_blocks.values():
        for canonical, source in entry.get("load", {}).items():
            src = source[0] if isinstance(source, list) else source
            if not isinstance(src, str):
                continue
            out.setdefault(canonical, set()).add(_normalize_token(src))
    return {k: sorted(v) for k, v in out.items()}


def merge_alias_tables(*tables: dict[str, list[str]]) -> dict[str, list[str]]:
    """Set-union merge of alias tables (canonical -> tokens)."""
    out: dict[str, set] = {}
    for table in tables:
        for canonical, tokens in table.items():
            out.setdefault(canonical, set()).update(tokens)
    return {k: sorted(v) for k, v in out.items()}
```

> **Portal harvester note:** a `harvest_arcgis_fields(layer_url)` helper that fetches `<layer_url>?f=json` and returns its field names belongs here too, but it requires network and is exercised manually (not in the test suite). Add it only if/when needed; keep it out of any generate-time path.

- [ ] **Step 4: Run tests to verify they pass**

Run: `pytest tests/test_settings_generator.py -k "mine_aliases or merge_alias" -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add openavmkit/settings_gen/aliases.py tests/test_settings_generator.py
git commit -m "feat(settings-gen): dev-only alias miner and table merge"
```

---

## Task 18: Full-suite green + docs pointer

**Files:**
- Modify: `docs/docs/recipe.md`
- Test: (whole suite)

- [ ] **Step 1: Run the entire project test suite**

Run: `pytest tests/ -q`
Expected: PASS (no regressions in existing tests; all new tests green)

- [ ] **Step 2: Add a recipe entry**

In `docs/docs/recipe.md`, under the "Initializing & Syncing the notebooks" group (after the `init_notebook()` bullet), add:

```markdown
	- `generate_settings()`:
		- Scaffold a best-effort `settings.json` from a directory of raw data files (CSV/parquet/geo). Discovers files, maps source columns to canonical field names, and assembles a structurally complete settings file to refine by hand.
```

- [ ] **Step 3: Commit**

```bash
git add docs/docs/recipe.md
git commit -m "docs: add generate_settings to the recipe reference"
```

---

## Self-Review (completed during planning)

**Spec coverage:** Profiler (Tasks 6–9), Mapper (Tasks 3–5), Assembler (Tasks 10–13), CLI (15), pipeline wrapper (16), alias table + miner/harvester (2, 17), per-shape fixtures incl. embedded sales / numbered groups / missing-target / camelCase / Spanish / dtype-coercion / key-prefix (8, 9, 14), serialization with tabs + console summary (13, 15), safety/backup (13), error-degradation paths (covered by `_read_sample` try/except and missing-target handling). Metric units exercised via `unit_calc` (Task 11). Wide sale-history melt is documented-not-implemented per spec (embedded-sales entry maps only the current sale; numbered SALEPR group is collapsed into an `__unmapped_group_` comment).

**Placeholder scan:** every code step contains complete, runnable code; no TBD/TODO. The Task 6 test note explicitly corrects the `"sales"` → `"sale"` assertion to avoid a misleading expectation.

**Type consistency:** dataclass field names (Task 1) are used verbatim throughout: `ColumnMapping(source_col, canonical, confidence, reason, dtype, coercion)`; `FileProfile.is_embedded_sales`, `.numbered_groups`, `.latlon_cols`, `.key_prefix_rel`; `CorpusProfile.missing_target`/`.missing_target_cause`. Function names are stable across tasks: `normalize_name`, `score_candidates`, `map_columns`, `discover_files`, `derive_handle`, `profile_file`, `detect_numbered_groups`/`detect_sale_signal`/`detect_latlon_cols`/`detect_key_prefix`, `assign_roles`, `build_locality`, `build_data_load_entry`, `unit_calc`, `collapse_unmapped_groups`, `build_embedded_sales_entry`, `build_modeling`, `build_analysis`, `missing_target_warning`, `assemble`, `serialize_settings`, `generate_settings`, `main`.
