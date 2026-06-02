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
