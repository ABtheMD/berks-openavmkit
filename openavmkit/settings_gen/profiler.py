"""File discovery, sampling, profiling, detection, and role assignment."""

from __future__ import annotations

import os
import re

import pandas as pd

from openavmkit.settings_gen.contracts import ColumnProfile, FileProfile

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


def _read_sample(path: str, sample_rows: int) -> tuple["pd.DataFrame", bool, "str | None"]:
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
