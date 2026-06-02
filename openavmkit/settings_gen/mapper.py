"""Column -> canonical field matching engine (deterministic, offline)."""

from __future__ import annotations

import re

from openavmkit.settings_gen.contracts import ColumnMapping, FileProfile

try:
    from rapidfuzz import fuzz as _rf_fuzz   # optional, faster/better

    def _ratio(a: str, b: str) -> float:
        return _rf_fuzz.token_set_ratio(a, b) / 100.0
except Exception:   # pragma: no cover - fallback path
    import difflib

    def _ratio(a: str, b: str) -> float:
        return difflib.SequenceMatcher(None, a, b).ratio()

_FUZZY_CEILING = 0.85

# Pass 1: 2+ consecutive uppercase letters directly followed by lowercase
# (e.g. "SQFTmain" -> "SQFT_main").  Must run before the other patterns.
_ALLCAPS_LOWER = re.compile(r"([A-Z]{2,})([a-z])")
# Pass 2: lowercase/digit directly before uppercase (standard camelCase boundary,
# e.g. "YearBuilt" -> "Year_Built").
_CAMEL_1 = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")
# Pass 3: uppercase immediately before an Uppercase+lowercase pair (acronym before
# a CamelCase word, e.g. "SQLDatabase" -> "SQL_Database").
_CAMEL_2 = re.compile(r"(?<=[A-Z])(?=[A-Z][a-z])")
_NON_ALNUM = re.compile(r"[^a-z0-9]+")


def normalize_name(name: str) -> str:
    """Normalize a raw column name for matching.

    Lowercases, splits camelCase, and collapses any run of non-alphanumeric
    characters to a single underscore.  Works across UPPER_SNAKE, UPPERCASE,
    lower_snake, and CamelCase conventions (including acronyms such as SQFT).

    Parameters
    ----------
    name : str
        Raw source column name.

    Returns
    -------
    str
        Normalized token, e.g. ``"SQFTmain"`` -> ``"sqft_main"``.
    """
    s = name.strip()
    # 1) all-caps acronym directly before a lowercase word: "SQFTmain" -> "SQFT_main"
    s = _ALLCAPS_LOWER.sub(lambda m: m.group(1) + "_" + m.group(2), s)
    # 2) camelCase lower/digit -> upper: "YearBuilt" -> "Year_Built"
    s = _CAMEL_1.sub("_", s)
    # 3) acronym before CapWord: "SQLDatabase" -> "SQL_Database"
    s = _CAMEL_2.sub("_", s)
    s = s.lower()
    s = _NON_ALNUM.sub("_", s)
    return s.strip("_")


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
        score = min(_ratio(norm, normalize_name(canonical)), 1.0)
        score = max(
            score,
            _ratio(norm, normalize_name(str(entry.get("name", "")))),
        )
        score = min(score, 1.0) * _FUZZY_CEILING
        if score > 0:
            consider(canonical, round(score, 4), "fuzzy")

    return sorted(
        [(c, s, r) for c, (s, r) in scored.items()],
        key=lambda t: t[1], reverse=True,
    )


# ---------------------------------------------------------------------------
# Decision layer — dtype gate, coercion, one-to-one guard
# ---------------------------------------------------------------------------

# Canonical data-dictionary type -> the load dtype string the pipeline
# expects.
_DD_TYPE_TO_LOAD_DTYPE = {
    "string": None,  # plain rename; no coercion needed for string fields
    "number": "float",
    "percent": "float",
    "boolean": None,  # left as plain rename; field_classification normalizes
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
        for canonical, score, reason in score_candidates(
            col.source_name, data_dictionary, alias_lookup
        ):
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
        # FIX #5: string source -> _num canonical redirects to _txt sibling
        if (
            best_canonical is not None
            and best_canonical.endswith("_num")
            and col.dtype == "string"
        ):
            txt_sibling = best_canonical[:-4] + "_txt"
            if txt_sibling in data_dictionary:
                best_canonical = txt_sibling
                best = (best[0], "num->txt redirect", None)
        proposals[col.source_name] = (best_canonical, best[0], best[1], best[2])

    # 2. one-to-one guard: each canonical kept only for its top claimant
    # FIX #3: on exact score tie, prefer the lower-cardinality source column
    card: dict[str, int] = {
        col.source_name: col.cardinality for col in file_profile.columns
    }
    winner: dict[str, str] = {}
    for src, (canonical, score, _reason, _coercion) in proposals.items():
        if canonical is None or score < threshold:
            continue
        cur = winner.get(canonical)
        if cur is None:
            winner[canonical] = src
        else:
            cur_score = proposals[cur][1]
            if score > cur_score or (
                score == cur_score
                and card.get(src, 1e9) < card.get(cur, 1e9)
            ):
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
            results.append(
                ColumnMapping(col.source_name, None, score, "unmapped", None)
            )
            continue
        dd_type = data_dictionary.get(canonical, {}).get("type", "string")
        dtype = _DD_TYPE_TO_LOAD_DTYPE.get(dd_type)
        if canonical in ("key", "key2"):
            dtype = "string"   # keys always coerced to string
        results.append(
            ColumnMapping(
                col.source_name,
                canonical,
                score,
                reason,
                dtype,
                coercion,
            )
        )
    return results
