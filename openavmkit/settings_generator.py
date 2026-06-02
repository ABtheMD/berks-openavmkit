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
