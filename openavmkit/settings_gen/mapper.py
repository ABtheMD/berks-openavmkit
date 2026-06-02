"""Column -> canonical field matching engine (deterministic, offline)."""

from __future__ import annotations

import re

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
