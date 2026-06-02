"""Column -> canonical field matching engine (deterministic, offline)."""

from __future__ import annotations

import re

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
        score = max(score, _ratio(norm, normalize_name(str(entry.get("name", "")))))
        score = min(score, 1.0) * _FUZZY_CEILING
        if score > 0:
            consider(canonical, round(score, 4), "fuzzy")

    return sorted(
        [(c, s, r) for c, (s, r) in scored.items()],
        key=lambda t: t[1], reverse=True,
    )
