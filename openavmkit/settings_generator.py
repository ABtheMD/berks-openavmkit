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
        calc["__comment_vacant_sale"] = (
            "Default assumes no vacant sales; refine per jurisdiction."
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


def build_fill(mapped_canon: set, dd: dict) -> dict:
    """Bucket mapped fields into fill methods by data-dictionary type/groups.

    Numerics -> ``median_impr``; location strings -> ``unknown``; other
    categoricals -> ``mode_impr``. Keys and sale fields are never filled.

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
            method = "median_impr"
        elif "location" in groups:
            method = "unknown"
        else:
            method = "mode_impr"
        buckets.setdefault(method, []).append(canon)
    return buckets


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
            if raw_grp == "land":
                norm = "land"
            elif raw_grp in _IMPR_GROUP_ALIASES:
                norm = "impr"
            else:
                continue
            out.setdefault(f"+{norm}", {}).setdefault(kind, []).append(canon)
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

        # key-prefix: emit key/key2 (more-populated column as primary key)
        if f.key_prefix_rel:
            by = {c.source_name: c for c in f.columns}
            g, t = f.key_prefix_rel.granular, f.key_prefix_rel.truncated
            if g in by and t in by:
                primary, secondary = (
                    (g, t) if by[g].null_pct <= by[t].null_pct else (t, g)
                )
                if "key" not in entry["load"] and "key2" not in entry["load"]:
                    entry["load"]["key"] = [primary, "string"]
                    entry["load"]["key2"] = [secondary, "string"]
                    _drop_from_unmapped(entry, [primary, secondary])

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
