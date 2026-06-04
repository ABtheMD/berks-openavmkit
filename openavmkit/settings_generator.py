"""Generate a best-effort settings.json from a directory of data files.

Stages: Profile -> Map -> Assemble (see
docs/superpowers/specs/2026-06-01-settings-generator-design.md).
"""

from __future__ import annotations

import argparse
import json
import os
import shutil

from openavmkit.settings_gen.contracts import (
    ColumnMapping,
    CorpusProfile,
    FileProfile,
    GroupProfile,
)
from openavmkit.settings_gen import aliases as _aliases
from openavmkit.settings_gen import profiler as _profiler
from openavmkit.settings_gen.mapper import map_columns, normalize_name
from openavmkit.utilities.settings import (
    load_settings as _load_settings,
    get_data_dictionary,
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
    is_geo_role = profile.role in ("geo", "geo_parcels")
    is_non_sale_role = profile.role in ("geo", "geo_parcels", "supplemental")
    dupes: object = "auto" if is_non_sale_role else (
        "$$ref.dupes_sales" if profile.role == "sales"
        else "$$ref.dupes_universe"
    )
    load: dict = {}
    unmapped: list[str] = []
    for m in mappings:
        if m.canonical is None:
            unmapped.append(m.source_col)
            continue
        # FIX D: drop sale-only fields from geo/supplemental roles
        if is_non_sale_role and m.canonical in _SALE_ONLY_CANONICALS:
            continue
        if m.dtype:
            load[m.canonical] = [m.source_col, m.dtype]
        else:
            load[m.canonical] = m.source_col

    # FIX B: geo roles de-dup on key when key is present
    if is_geo_role and "key" in load:
        dupes = {"subset": ["key"], "sort_by": [["key", "asc"]], "drop": True}

    entry: dict = {"filename": filename, "dupes": dupes, "load": load}
    if unmapped:
        entry["__unmapped"] = ", ".join(unmapped)

    # FIX A: attach required calc block for sales role
    if profile.role == "sales":
        calc = _sales_calc(load)
        if calc:
            entry["calc"] = calc

    return entry


# source unit -> (imperial multiplier to sqft, metric multiplier to sqm)
_UNIT_TABLE = {
    "acres": (43560, 4046.86),
    "hectares": (107639, 10000),
    "cuerdas": (42306.96, 3930.4),
}

_LAND_AREA_UNITS = {
    "acres": "acres", "acreage": "acres", "total_acres": "acres",
    "cuerdas": "cuerdas", "cuerda": "cuerdas",
    "hectares": "hectares", "hectareas": "hectares", "hectare": "hectares",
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

# building-area canonicals used to infer vacant_sale (no building == vacant land)
_VACANCY_AREA_CANONICALS = ("bldg_area_finished_sqft", "bldg_area_finished_sqm")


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


def detect_land_area_unit(profile) -> tuple | None:
    """Find a (source_col, unit) for a land-area column in a non-canonical unit.

    Parameters
    ----------
    profile : FileProfile
        The file profile to inspect.

    Returns
    -------
    tuple or None
        ``(source_col, unit)`` when a land-area column is found, else ``None``.
    """
    for col in profile.columns:
        unit = _LAND_AREA_UNITS.get(normalize_name(col.source_name))
        if unit:
            return col.source_name, unit
    return None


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


_NEVER_FILL = {"key", "key2", "geometry", "sale_price", "sale_date"}


def _strip_sale_group(load: dict, dd: dict) -> None:
    """Remove any dd "sale"-group field from *load* in-place.

    Parameters
    ----------
    load : dict
        The ``entry["load"]`` dict to mutate.
    dd : dict
        Data dictionary mapping canonical names to type/groups metadata.
    """
    for c in [k for k in load if "sale" in dd.get(k, {}).get("groups", [])]:
        del load[c]


_SALE_ONLY_CANONICALS = {
    "sale_price", "sale_date", "key_sale", "valid_sale", "vacant_sale",
    "deed_book", "deed_page", "deed_book_and_page",
}


def _sales_calc(load: dict) -> dict:
    """Calc block for a sales entry.

    The pipeline requires ``key_sale``, ``valid_sale``, and ``vacant_sale``.
    Sensible defaults derived from the mapped sale fields.

    Parameters
    ----------
    load : dict
        The ``load`` dict already built for the entry.

    Returns
    -------
    dict
        Calc expressions; may be empty when sale fields are absent.
    """
    calc: dict = {}
    if "key" in load and "sale_date" in load:
        calc["key_sale"] = [
            "join",
            ["values", "key", ["asstr", "sale_date"]],
            "str:---",
        ]
    if "sale_price" in load:
        calc["valid_sale"] = ["?", [">", "sale_price", 0]]
        # FIX #13: derive vacant_sale from building presence when a building-area
        # field is on the sales entry (a parcel with no building == vacant land).
        # Falls back to the always-false placeholder only when there's nothing to
        # go on — the previous default that silently suppressed every land model.
        area_field = next(
            (f for f in _VACANCY_AREA_CANONICALS if f in load), None
        )
        if area_field is not None:
            calc["__comment_vacant_sale"] = (
                "Vacant = no building on the parcel (current building area == 0). "
                "Refine with sale-time data (year_built vs sale_year) if available."
            )
            calc["vacant_sale"] = ["?", ["==", area_field, 0]]
        else:
            calc["__comment_vacant_sale"] = (
                "No building-area field on the sales entry, so vacancy can't be "
                "inferred — assuming no vacant sales. Refine per jurisdiction."
            )
            calc["vacant_sale"] = ["?", [">", "sale_price", 99999999999]]
    return calc


_BIG_FIVE = [
    "bldg_area_finished_sqft", "land_area_sqft", "bldg_age_years",
    "bldg_quality_num", "bldg_condition_num",
]
_LOCATION_CANONICALS = [
    "neighborhood", "census_tract", "census_block_group", "city",
]

# Canonical fields openavmkit derives during cleaning when a source field is
# mapped — usable as model variables (and requiring a fill method) even though
# no source column maps to them directly. Maps derived canonical -> source that
# triggers it. cleaning.py computes ``bldg_age_years = valuation_year -
# bldg_year_built``; without this, the generator would drop the single most
# predictive residential variable (and a member of its own _BIG_FIVE wishlist)
# whenever the source is a year-built column, which is the common case.
_DERIVED_CANONICALS = {
    "bldg_age_years": "bldg_year_built",
}


def derived_canonicals(mapped_canon) -> set:
    """Canonical fields openavmkit will derive given the mapped source fields.

    For example ``bldg_age_years`` is computed from ``bldg_year_built`` during
    cleaning, so it is a usable (and fillable) model variable even though no
    source column maps to it directly.

    Parameters
    ----------
    mapped_canon : set
        Canonical field names that were successfully mapped.

    Returns
    -------
    set
        Derived canonical names whose source field is present in ``mapped_canon``.
    """
    return {
        derived for derived, source in _DERIVED_CANONICALS.items()
        if source in mapped_canon
    }


def _normalize_field_group(raw_grp: str) -> str | None:
    """Map a data-dictionary group to ``"land"``/``"impr"`` (or ``None``)."""
    if raw_grp == "land":
        return "land"
    if raw_grp in _IMPR_GROUP_ALIASES:
        return "impr"
    return None


def build_fill(mapped_canon: set, dd: dict) -> dict:
    """Bucket mapped fields into fill methods by data-dictionary type/groups.

    Numerics -> ``median_impr``; location strings -> ``unknown``; other
    categoricals -> ``mode_impr``. Keys and sale fields are never filled.

    FIX #12: the ``_impr``/``_vacant`` fill variants partition on
    ``is_vacant``, which openavmkit only creates when a building-area field is
    present. For a land-only jurisdiction (no ``bldg_area_finished_*``) those
    buckets raise ``KeyError: 'is_vacant'``, so fall back to the plain
    ``median``/``mode`` methods that do not require ``is_vacant``.

    Parameters
    ----------
    mapped_canon : set
        Canonical field names that were successfully mapped.
    dd : dict
        Data dictionary mapping canonical names to ``{"type": ..., ...}``.

    Returns
    -------
    dict
        Bucket name -> sorted list of canonical field names.
    """
    has_building = (
        "bldg_area_finished_sqft" in mapped_canon
        or "bldg_area_finished_sqm" in mapped_canon
    )
    numeric_method = "median_impr" if has_building else "median"
    categorical_method = "mode_impr" if has_building else "mode"
    buckets: dict = {}
    for canon in sorted(mapped_canon):
        if canon in _NEVER_FILL:
            continue
        entry = dd.get(canon, {})
        # FIX C: skip sale-group fields (e.g. sale_year, sale_month)
        if "sale" in entry.get("groups", []):
            continue
        ftype = entry.get("type", "string")
        groups = entry.get("groups", [])
        if ftype in ("number", "percent"):
            method = numeric_method
        elif "location" in groups:
            method = "unknown"
        else:
            method = categorical_method
        buckets.setdefault(method, []).append(canon)
    # derived numerics (e.g. bldg_age_years) need a fill method too, or the OLS
    # design matrix gets NaN and modeling crashes (MissingDataError).
    for derived in derived_canonicals(mapped_canon):
        buckets.setdefault(numeric_method, []).append(derived)
    return {method: sorted(fields) for method, fields in buckets.items()}


_IMPR_GROUP_ALIASES = {"impr", "building"}


def build_field_classification(mapped_canon: set, dd: dict) -> dict:
    """Build +-extended land/impr numeric & categorical lists from mapped fields.

    ``"building"`` group aliases to ``"impr"`` so that the real data dictionary
    (which uses ``"building"``) and synthetic DDs (which may use ``"impr"``)
    both work correctly.

    Parameters
    ----------
    mapped_canon : set
        Canonical field names that were successfully mapped.
    dd : dict
        Data dictionary mapping canonical names to ``{"type": ..., ...}``.

    Returns
    -------
    dict
        Nested ``{"+land": {"+numeric": [...], "+categorical": [...]}, ...}``.
    """
    out: dict = {}
    for canon in sorted(mapped_canon):
        entry = dd.get(canon, {})
        groups = entry.get("groups", [])
        ftype = entry.get("type", "string")
        kind = "+numeric" if ftype in ("number", "percent") else "+categorical"
        for raw_grp in groups:
            norm = _normalize_field_group(raw_grp)
            if norm is None:
                continue
            out.setdefault(f"+{norm}", {}).setdefault(kind, []).append(canon)
    # derived numerics inherit their source field's land/impr group.
    for derived, source in _DERIVED_CANONICALS.items():
        if source not in mapped_canon:
            continue
        for raw_grp in dd.get(source, {}).get("groups", []):
            norm = _normalize_field_group(raw_grp)
            if norm is None:
                continue
            out.setdefault(f"+{norm}", {}).setdefault("+numeric", []).append(derived)
    return out


def build_important(mapped_canon: set, dd: dict) -> dict:
    """field_classification.important: location fields actually mapped.

    Parameters
    ----------
    mapped_canon : set
        Canonical field names that were successfully mapped.
    dd : dict
        Data dictionary mapping canonical names to metadata.

    Returns
    -------
    dict
        ``{"locations": [...sorted...], "fields": {}}``.
    """
    locations = [
        c for c in sorted(mapped_canon)
        if "location" in dd.get(c, {}).get("groups", [])
    ]
    return {"locations": locations, "fields": {}}


def build_try_variables(mapped_canon: set, dd: dict) -> dict:
    """Candidate variables for the try_variables experiment.

    Returns mapped numeric features, excluding keys, sale fields, and
    assessor values (which would be circular).

    Parameters
    ----------
    mapped_canon : set
        Canonical field names that were successfully mapped.
    dd : dict
        Data dictionary mapping canonical names to metadata.

    Returns
    -------
    dict
        ``{"variables": [...sorted...], "skip": []}``.
    """
    skip_prefixes = ("assr_",)
    variables = [
        c for c in sorted(mapped_canon)
        if dd.get(c, {}).get("type") in ("number", "percent")
        and "sale" not in dd.get(c, {}).get("groups", [])
        and not c.startswith(skip_prefixes)
        and c not in ("key", "key2")
    ]
    # derived numerics (e.g. bldg_age_years) are valid candidates too.
    variables = sorted(set(variables) | derived_canonicals(mapped_canon))
    return {"variables": variables, "skip": []}


def build_enrich_geometry(corpus) -> list:
    """List geo handles (excluding geo_parcels) for spatial joins.

    Parameters
    ----------
    corpus : CorpusProfile
        Cross-file view produced by the profiler.

    Returns
    -------
    list
        Handles of files with role ``"geo"``.
    """
    return [f.handle for f in corpus.files if f.role == "geo"]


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
    avail = mapped_canon | derived_canonicals(mapped_canon)
    ind_vars = [c for c in _BIG_FIVE if c in avail]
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
        # include sale fields plus a building-area field, so vacant_sale can be
        # inferred from building presence (FIX #13) — characteristics otherwise
        # stay on the parcels (universe) entry.
        if m.canonical in _SALE_CANONICALS or m.canonical in _VACANCY_AREA_CANONICALS:
            load[m.canonical] = (
                [m.source_col, m.dtype] if m.dtype else m.source_col
            )
    entry: dict = {
        "filename": filename,
        "dupes": "$$ref.dupes_sales",
        "load": load,
        "__comment": (
            "Embedded sales: derived from the same file as parcels."
        ),
    }
    calc = _sales_calc(load)
    if calc:
        entry["calc"] = calc
    return entry


def _drop_from_unmapped(entry: dict, cols: list) -> None:
    """Remove given source columns from an entry's __unmapped comment string."""
    if "__unmapped" not in entry:
        return
    remaining = [
        c.strip() for c in entry["__unmapped"].split(",")
        if c.strip() and c.strip() not in cols
    ]
    if remaining:
        entry["__unmapped"] = ", ".join(remaining)
    else:
        entry.pop("__unmapped")


# canonicals that must remain on EVERY universe layer (the join columns)
_JOIN_CANONICALS = {"key", "key2"}

# name tokens that mark a column as an identifier/join key candidate
_KEY_NAME_HINTS = (
    "key", "id", "parid", "pin", "apn", "ain", "gpin", "propid", "catastro",
    "catast", "parcel", "account", "acct", "uid",
)

# internal row ids that are NOT parcel join keys (per-layer feature ids)
_KEY_EXCLUDE = {
    "objectid", "globalid", "fid", "gid", "oid", "cartodbid", "shapeid",
    "id",
}


def _dedup_universe_canonicals(data_load: dict, merge_universe: list) -> None:
    """Keep each non-key canonical on the PRIMARY universe layer only.

    FIX #10: ``_merge_dict_of_dfs`` left-joins the universe layers in order; a
    canonical mapped on more than one layer (e.g. ``land_class`` coming from a
    broad ``CLASS`` on the master file but a fine ``LUC`` on a per-class detail
    file) collides on merge and a later layer can overwrite the primary. The
    first layer to claim a canonical keeps it; later layers have it removed
    (its source column moves to ``__unmapped``). Join keys are exempt — they
    must stay on every layer for the merge to work.

    Parameters
    ----------
    data_load : dict
        ``handle -> entry`` map being assembled (mutated in place).
    merge_universe : list
        Universe handles in merge order (primary first).
    """
    claimed: set[str] = set()
    for handle in merge_universe:
        entry = data_load.get(handle)
        if not entry:
            continue
        load = entry.get("load", {})
        for canon in list(load.keys()):
            if canon in _JOIN_CANONICALS:
                continue
            if canon in claimed:
                src = load.pop(canon)
                src_name = src[0] if isinstance(src, list) else src
                existing = entry.get("__unmapped", "")
                cols = [c.strip() for c in existing.split(",") if c.strip()]
                if src_name not in cols:
                    cols.append(src_name)
                entry["__unmapped"] = ", ".join(cols)
            else:
                claimed.add(canon)


def _key_source(entry: dict, which: str) -> str | None:
    """Return the source-column name behind ``key``/``key2`` in a load entry."""
    val = entry.get("load", {}).get(which)
    if val is None:
        return None
    return val[0] if isinstance(val, list) else val


def _set_key(entry: dict, key_col: str, key2_col: str | None) -> None:
    """Point an entry's ``key`` (and optionally ``key2``) at given source cols."""
    load = entry["load"]
    load["key"] = [key_col, "string"]
    if key2_col is not None:
        load["key2"] = [key2_col, "string"]
    _drop_from_unmapped(entry, [c for c in (key_col, key2_col) if c])


def _norm_name_map(f) -> dict:
    """normalized column name -> original source name, for a FileProfile."""
    return {normalize_name(c.source_name): c.source_name for c in f.columns}


def _repoint_key(entry: dict, name_map: dict, target_norm: str) -> None:
    """Re-key an entry to its column matching ``target_norm`` (demote old key).

    No-op if the entry already keys on that column or lacks it.
    """
    if entry is None or target_norm not in name_map:
        return
    new_col = name_map[target_norm]
    cur = _key_source(entry, "key")
    if cur is not None and normalize_name(cur) == target_norm:
        return
    _set_key(entry, new_col, cur)


def _coordinate_keys(
    corpus: CorpusProfile, data_load: dict, merge_universe: list
) -> None:
    """Make every universe + geometry layer share one parcel join key.

    FIX #9: the profiler picks each file's key independently, so the universe
    layers and the geometry layer can key on different columns that never join
    (e.g. universe ``parcel_number`` vs geo ``pin``, or master ``PARID`` vs a
    detail file that the mapper keyed differently). This finds a single shared
    identifier column — preferring one present in both the universe primary and
    the geometry layer — and repoints the join key of EVERY universe layer, the
    geometry layer, and the embedded-sales sibling to it. When the universe and
    geometry share no column (e.g. a prefix relation like ``PARID`` = ``"01" +
    PIN``), a derived key is needed that the loader can't express, so emit a
    ``__warning`` instead of guessing.

    Parameters
    ----------
    corpus : CorpusProfile
        Cross-file view (provides each file's column names).
    data_load : dict
        ``handle -> entry`` map being assembled (mutated in place).
    merge_universe : list
        Universe handles in merge order (primary first).
    """
    if not merge_universe:
        return
    by_handle = {f.handle: f for f in corpus.files}
    primary_handle = merge_universe[0]
    primary = by_handle.get(primary_handle)
    primary_entry = data_load.get(primary_handle)
    if primary is None or primary_entry is None:
        return
    p_key = _key_source(primary_entry, "key")
    if p_key is None:
        return
    p_norm = normalize_name(p_key)
    pn = _norm_name_map(primary)

    # Only the geo_parcels-role layer key-merges geometry onto the universe;
    # role=="geo" layers are spatial-join enrichments that join by geometry, so
    # their key is irrelevant to the universe join.
    geo = next(
        (
            f for f in corpus.files
            if f.role == "geo_parcels" and f.handle != primary_handle
        ),
        None,
    )

    # Decide the target join-key column (normalized name).
    target = p_norm
    if geo is not None:
        geo_entry = data_load.get(geo.handle)
        gn = _norm_name_map(geo)
        g_key = _key_source(geo_entry, "key") if geo_entry else None
        g_norm = normalize_name(g_key) if g_key else None
        if g_norm == p_norm or p_norm in gn:
            target = p_norm                      # geometry already shares it
        elif g_norm and g_norm in pn:
            target = g_norm                      # universe can adopt geo's key
        else:
            shared = sorted(
                n for n in (set(pn) & set(gn))
                if n not in _KEY_EXCLUDE
                and any(h in n for h in _KEY_NAME_HINTS)
            )
            if shared:
                target = shared[0]
            elif geo_entry is not None and g_key is not None:
                geo_entry["__warning"] = (
                    f"Join-key mismatch: universe keys on '{p_key}' but this "
                    f"geometry layer keys on '{g_key}', which do not share a "
                    f"column. Geometry will NOT join. Add a shared/derived key "
                    f"(e.g. a substring or prefixed value) so both layers key "
                    f"on the same parcel identifier."
                )
                return

    # Repoint every universe layer + the geometry layer to the target column.
    targets = list(merge_universe)
    if geo is not None:
        targets.append(geo.handle)
    for h in targets:
        f = by_handle.get(h)
        if f is not None:
            _repoint_key(data_load.get(h), _norm_name_map(f), target)
    # embedded-sales sibling shares the primary file's columns
    sib = data_load.get(primary_handle + "_sales")
    if sib is not None:
        _repoint_key(sib, pn, target)


def _data_dictionary() -> dict:
    loaded = _load_settings(settings_object={}, error=False)
    return get_data_dictionary(loaded if loaded is not None else {})


def _compute_center(corpus) -> dict | None:
    """Approximate jurisdiction center.

    Prefers a centroid computed from the parcel geometry file; falls back to
    lat/lon attribute columns, but only when values are within real coordinate
    ranges (guards against projected X/Y columns).
    """
    geo_files = sorted(
        (f for f in corpus.files if f.has_geometry),
        key=lambda f: 0 if f.role == "geo_parcels" else 1,
    )
    for f in geo_files:
        c = _centroid_from_geometry(f.path)
        if c:
            return c
    for f in corpus.files:
        if not f.latlon_cols:
            continue
        by = {c.source_name: c for c in f.columns}
        lat_col, lon_col = f.latlon_cols
        lat = [x for x in by[lat_col].samples if isinstance(x, (int, float))]
        lon = [x for x in by[lon_col].samples if isinstance(x, (int, float))]
        if lat and lon:
            la, lo = sum(lat) / len(lat), sum(lon) / len(lon)
            if -90 <= la <= 90 and -180 <= lo <= 180:
                return {"latitude": la, "longitude": lo}
    return None


def _centroid_from_geometry(path: str) -> dict | None:
    """Mean centroid (in WGS84) of a geometry file, or None on any problem."""
    try:
        import geopandas as gpd
        if str(path).lower().endswith((".parquet", ".geoparquet")):
            gdf = gpd.read_parquet(path)
        else:
            gdf = gpd.read_file(path)
        if gdf.empty or "geometry" not in gdf or gdf.geometry.isna().all():
            return None
        if gdf.crs is not None and gdf.crs.to_epsg() != 4326:
            gdf = gdf.to_crs(4326)
        cent = gdf.geometry.centroid
        la, lo = float(cent.y.mean()), float(cent.x.mean())
        if -90 <= la <= 90 and -180 <= lo <= 180:
            return {"latitude": la, "longitude": lo}
    except Exception:
        return None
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
    profiles = [
        _profiler.profile_file(path, handle, sample_rows)
        for path, handle in discovered
    ]
    corpus = _profiler.assign_roles(profiles)

    # MAP
    mappings: dict[str, list[ColumnMapping]] = {
        f.handle: map_columns(f, dd, lookup, threshold)
        for f in corpus.files
    }

    # ASSEMBLE
    settings = assemble(
        corpus, mappings, slug=slug, units=units, data_dir=data_dir, dd=dd
    )

    if write:
        out_path = out_path or os.path.join(
            os.path.dirname(os.path.normpath(data_dir)), "settings.json"
        )
        if os.path.exists(out_path) and not force:
            shutil.copyfile(out_path, out_path + ".bak")
        with open(out_path, "w", encoding="utf-8") as fh:
            fh.write(serialize_settings(settings))
    return settings


def serialize_settings(settings: dict) -> str:
    """Serialize the settings dict with tab indentation (repo convention).

    Parameters
    ----------
    settings : dict
        The settings dict to serialize.

    Returns
    -------
    str
        JSON string with tab indentation.
    """
    return json.dumps(settings, indent="\t", ensure_ascii=False)


def assemble(
    corpus: CorpusProfile,
    mappings: dict,
    *,
    slug: str,
    units: str,
    data_dir: str,
    dd: dict | None = None,
) -> dict:
    """Assemble the full settings dict from the corpus and column mappings.

    Parameters
    ----------
    corpus : CorpusProfile
        Cross-file view produced by the profiler.
    mappings : dict
        ``handle -> list[ColumnMapping]`` from the mapper.
    slug : str
        Locality slug.
    units : str
        ``imperial`` or ``metric``.
    data_dir : str
        Absolute path to the data directory (used to compute relative paths).
    dd : dict | None
        Data dictionary (canonical name -> type/groups metadata). When
        provided, ``fill`` and ``field_classification`` sections are emitted.

    Returns
    -------
    dict
        The assembled settings dict.
    """
    if dd is None:
        dd = {}
    settings: dict = {
        "locality": build_locality(slug, units, _compute_center(corpus))
    }

    settings["ref"] = {
        "dupes_universe": {
            "subset": ["key"],
            "sort_by": [["key", "asc"]],
            "drop": True,
        },
        "dupes_sales": {
            "subset": ["key_sale"],
            "sort_by": [["key_sale", "asc"]],
            "drop": True,
        },
    }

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
        if "__unmapped" in entry and f.numbered_groups:
            unmapped_list = [s.strip() for s in entry["__unmapped"].split(",")]
            group_summary, leftover = collapse_unmapped_groups(
                unmapped_list, f.numbered_groups
            )
            entry.update(group_summary)
            if leftover:
                entry["__unmapped"] = ", ".join(leftover)
            else:
                entry.pop("__unmapped")

        # strip all dd sale-group fields from geo/supplemental entries
        if f.role in ("geo", "geo_parcels", "supplemental"):
            _strip_sale_group(entry["load"], dd)

        # land-area unit conversion calc (acres/cuerdas/hectares -> canonical)
        present = set(entry["load"].keys())
        if "land_area_sqft" not in present and "land_area_sqm" not in present:
            ua = detect_land_area_unit(f)
            if ua:
                src, unit = ua
                target = (
                    "land_area_sqft" if units == "imperial" else "land_area_sqm"
                )
                entry.setdefault("calc", {})[target] = unit_calc(
                    src, unit, units
                )
                _drop_from_unmapped(entry, [src])

        # key-prefix: emit key/key2. The truncated (parcel-level) column is the
        # join key — it matches the parcel id used by geometry/universe layers,
        # while the granular column carries a unit/suffix (KeyPrefixRel contract).
        # This OVERRIDES any key the mapper picked from the granular column, so
        # the join key is always the parcel-level id.
        if f.key_prefix_rel:
            by = {c.source_name: c for c in f.columns}
            g, t = f.key_prefix_rel.granular, f.key_prefix_rel.truncated
            if g in by and t in by:
                # drop any existing mapping of these two columns first
                for canon in [
                    k for k, v in entry["load"].items()
                    if (v[0] if isinstance(v, list) else v) in (g, t)
                ]:
                    del entry["load"][canon]
                entry["load"]["key"] = [t, "string"]
                entry["load"]["key2"] = [g, "string"]
                _drop_from_unmapped(entry, [t, g])

        data_load[f.handle] = entry

        if f.role == "parcels":
            merge_universe.insert(0, f.handle)
            if f.is_embedded_sales:
                sales_handle = f.handle + "_sales"
                data_load[sales_handle] = build_embedded_sales_entry(
                    cols, filename=rel
                )
                merge_sales.append(sales_handle)
        elif f.role == "sales":
            merge_sales.append(f.handle)
        elif f.role == "supplemental":
            merge_universe.append(f.handle)

    # FIX #11: geometry-only corpus (no tabular universe file). Promote the
    # primary geo parcel layer to the universe so merge.universe is non-empty.
    # build_enrich_geometry only lists role=="geo" layers, so the promoted
    # geo_parcels layer is the universe, not a spatial-join enrichment.
    if not merge_universe:
        geo_universe = next(
            (f for f in corpus.files if f.role == "geo_parcels"), None
        )
        if geo_universe is not None:
            merge_universe.append(geo_universe.handle)

    # FIX #10: keep each non-key canonical on the primary universe layer only,
    # so a later universe layer (or the geometry layer, which openavmkit merges
    # onto the universe by key) can't overwrite the primary on merge. Geo layers
    # are appended after the universe layers, deferring to them; a field only
    # the geo layer carries (e.g. PR zoning/class from a calificacion layer) is
    # still kept, since the universe never claimed it.
    geo_handles = [
        f.handle for f in corpus.files
        if f.role in ("geo", "geo_parcels") and f.handle not in merge_universe
    ]
    _dedup_universe_canonicals(data_load, merge_universe + geo_handles)
    # FIX #9: coordinate the universe key with the geo layer's key.
    _coordinate_keys(corpus, data_load, merge_universe)

    process: dict = {
        "merge": {"universe": merge_universe, "sales": merge_sales},
    }
    fill = build_fill(mapped_canon, dd)
    if fill:
        process["fill"] = fill
    geoms = build_enrich_geometry(corpus)
    if geoms:
        process["enrich"] = {"geometry": geoms}
    settings["data"] = {"load": data_load, "process": process}
    settings["modeling"] = build_modeling(mapped_canon)
    settings["modeling"]["try_variables"] = build_try_variables(mapped_canon, dd)
    settings["analysis"] = build_analysis(mapped_canon)
    field_class = build_field_classification(mapped_canon, dd)
    important = build_important(mapped_canon, dd)
    if field_class or important["locations"]:
        field_class = field_class or {}
        field_class["important"] = important
        settings["field_classification"] = field_class

    if corpus.missing_target:
        state = settings["locality"].get("state")
        settings["__warning"] = missing_target_warning(
            corpus.missing_target_cause, state
        )
    return settings


def main(argv: list[str] | None = None) -> int:
    """CLI entry point: ``python -m openavmkit.settings_generator <data_dir>``.

    Parameters
    ----------
    argv : list[str] | None
        Argument vector (defaults to ``sys.argv[1:]`` when ``None``).

    Returns
    -------
    int
        Exit code (0 on success).
    """
    parser = argparse.ArgumentParser(
        description=(
            "Generate a best-effort settings.json from a data directory."
        )
    )
    parser.add_argument(
        "data_dir",
        help="Folder to scan for input files.",
    )
    parser.add_argument(
        "--out",
        default=None,
        help="Output path (default <data_dir>/../settings.json).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Overwrite an existing output.",
    )
    parser.add_argument(
        "--sample-rows",
        type=int,
        default=1000,
        help="Rows sampled per file.",
    )
    parser.add_argument(
        "--threshold",
        type=float,
        default=0.6,
        help="Mapping confidence cutoff.",
    )
    parser.add_argument(
        "--slug",
        default=None,
        help="Locality slug override.",
    )
    parser.add_argument(
        "--units",
        default="imperial",
        choices=["imperial", "metric"],
        help="Unit system.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print to stdout, write nothing.",
    )
    args = parser.parse_args(argv)

    settings = generate_settings(
        args.data_dir,
        sample_rows=args.sample_rows,
        threshold=args.threshold,
        slug=args.slug,
        units=args.units,
        out_path=args.out,
        write=not args.dry_run,
        force=args.force,
    )
    if args.dry_run:
        print(serialize_settings(settings))
    print(_console_summary(settings))
    return 0


def _console_summary(settings: dict) -> str:
    """Build a human-readable one-liner summary of the generated settings.

    Parameters
    ----------
    settings : dict
        The generated settings dict.

    Returns
    -------
    str
        Multi-line summary string.
    """
    load = settings.get("data", {}).get("load", {})
    lines = [f"Generated settings for {len(load)} file(s):"]
    for handle, entry in load.items():
        n_mapped = len(entry.get("load", {}))
        unmapped_str = entry.get("__unmapped", "")
        n_unmapped = (
            len(unmapped_str.split(",")) if unmapped_str else 0
        )
        lines.append(
            f"  - {handle}: {n_mapped} mapped, {n_unmapped} unmapped"
        )
    if "__warning" in settings:
        lines.append("  " + settings["__warning"])
    return "\n".join(lines)


if __name__ == "__main__":   # pragma: no cover
    raise SystemExit(main())
