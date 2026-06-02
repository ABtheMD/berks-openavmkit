"""Generate a best-effort settings.json from a directory of data files.

Stages: Profile -> Map -> Assemble (see
docs/superpowers/specs/2026-06-01-settings-generator-design.md).
"""

from __future__ import annotations

from openavmkit.settings_gen.contracts import (
    ColumnMapping,
    FileProfile,
    GroupProfile,
)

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
    loc: dict = {
        "__comment": "Fill in name; state/county parsed from slug.",
        "slug": slug,
        "units": units,
    }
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


# source unit -> (imperial multiplier to sqft, metric multiplier to sqm)
_UNIT_TABLE = {
    "acres": (43560, 4046.86),
    "hectares": (107639, 10000),
    "cuerdas": (42306.96, 3930.4),
}

_SALE_CANONICALS = {
    "key",
    "key2",
    "sale_price",
    "sale_date",
    "deed_book",
    "deed_page",
    "deed_book_and_page",
}


def unit_calc(source_col: str, unit: str, units_system: str) -> list:
    """Return a calc expression converting ``source_col`` to the canonical area unit.

    Parameters
    ----------
    source_col : str
        Name of the source column to multiply.
    unit : str
        Source unit key — must be a key in ``_UNIT_TABLE``.
    units_system : str
        ``"imperial"`` (result in sqft) or ``"metric"`` (result in sqm).

    Returns
    -------
    list
        A three-element calc expression ``["*", source_col, multiplier]``.
    """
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
                f"{present[0]}..{present[-1]} - {len(present)} cols,"
                " repeated group, unmapped"
            )
            leftover = [c for c in leftover if c not in members]
    return summary, leftover


_BIG_FIVE = [
    "bldg_area_finished_sqft", "land_area_sqft", "bldg_age_years",
    "bldg_quality_num", "bldg_condition_num",
]
_LOCATION_CANONICALS = [
    "neighborhood", "census_tract", "census_block_group", "city",
]


def build_modeling(mapped_canon: set[str]) -> dict:
    """Build the ``modeling`` block with sensible defaults.

    ``ind_vars`` defaults to whichever of the big-five + location fields were
    actually mapped, so the generated config references only real columns.

    Parameters
    ----------
    mapped_canon : set[str]
        Set of canonical field names that were successfully mapped.

    Returns
    -------
    dict
        The ``modeling`` block.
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
            "main": {
                "run": [
                    "assessor", "mra", "gwr",
                    "xgboost", "lightgbm", "catboost",
                ],
            },
        },
        "models": {
            "main": {"default": {"n_trials": 50, "ind_vars": ind_vars}},
        },
        "model_groups": {
            "__comment": (
                "Single catch-all; split into real groups per jurisdiction."
            ),
            "single_family": {
                "name": "Residential single-family",
                "filter": ["==", "land_class", "str:RESIDENTIAL"],
            },
        },
    }


def build_analysis(mapped_canon: set[str]) -> dict:
    """Build the ``analysis.ratio_study`` defaults from mapped fields.

    Parameters
    ----------
    mapped_canon : set[str]
        Set of canonical field names that were successfully mapped.

    Returns
    -------
    dict
        The ``analysis`` block.
    """
    breakdowns = []
    for f in (
        "sale_price", "bldg_area_finished_sqft",
        "bldg_age_years", "land_area_sqft",
    ):
        if f in mapped_canon:
            breakdowns.append({"by": f, "quantiles": 10})
    return {"ratio_study": {"look_back_years": 1, "breakdowns": breakdowns}}


def missing_target_warning(cause: str, state: str | None) -> str:
    """Build the loud diagnostic string for a missing modeling target.

    Parameters
    ----------
    cause : str
        ``"non_disclosure"`` or ``"geometry_only"``.
    state : str | None
        Two-letter state code, or None if unknown.

    Returns
    -------
    str
        Human-readable warning string.
    """
    if cause == "non_disclosure":
        where = f"{state} appears to be" if state else "This appears to be"
        return (
            f"WARNING: no sale_price/sale_date found. {where} a non-disclosure "
            "jurisdiction; supply sales (price + date keyed on parcel) from "
            "another source before modeling. Assessed values are usable as an "
            "`assessor` baseline."
        )
    return (
        "WARNING: only spatial/zoning layers found - no characteristics or "
        "sales. Supply a sales file and a characteristics source before modeling."
    )


def build_embedded_sales_entry(
    mappings: list[ColumnMapping], filename: str
) -> dict:
    """Build a sales data.load entry from a dual-role parcels file.

    Only the key and current-sale columns are mapped; characteristics are
    left to the parcels (universe) entry.

    Parameters
    ----------
    mappings : list[ColumnMapping]
        Column mappings for the dual-role file.
    filename : str
        Path relative to ``in/`` to record as ``filename``.

    Returns
    -------
    dict
        A ``data.load`` entry containing only key and sale-related fields.
    """
    load: dict = {}
    for m in mappings:
        if m.canonical in _SALE_CANONICALS:
            load[m.canonical] = (
                [m.source_col, m.dtype] if m.dtype else m.source_col
            )
    return {
        "filename": filename,
        "dupes": "$$ref.dupes_sales",
        "load": load,
        "__comment": (
            "Embedded sales: derived from the same file as parcels."
        ),
    }
