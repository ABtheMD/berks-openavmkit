"""File discovery, sampling, profiling, detection, and role assignment."""

from __future__ import annotations

import os
import re

import pandas as pd

from openavmkit.settings_gen.contracts import (
    ColumnProfile,
    CorpusProfile,
    FileProfile,
    GroupProfile,
    KeyPrefixRel,
)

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


def _read_sample(path: str, sample_rows: int) -> (
    tuple["pd.DataFrame", bool, "str | None"]
):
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


_NUMBERED = re.compile(r"^(?P<base>.*?)(?P<n>\d+)$")
_PRICE_HINTS = ("price", "amt", "saleamt", "salesamt", "consideration", "salepr")
_DATE_HINTS = ("date", "dt")
_KEY_HINTS = ("key", "parcel", "catastro", "parid", "pin", "ain", "apn", "account")


def _norm(name: str) -> str:
    from openavmkit.settings_gen.mapper import normalize_name
    return normalize_name(name)


def detect_numbered_groups(
    colnames: list[str], min_size: int = 3
) -> list[GroupProfile]:
    """Group columns sharing a base with a numeric suffix (e.g. SALEPR1..3).

    Parameters
    ----------
    colnames : list[str]
        Column names to scan.
    min_size : int
        Minimum number of members required to qualify as a group.

    Returns
    -------
    list[GroupProfile]
        One entry per qualifying base, members sorted alphabetically.
    """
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
    """Return True if the file looks like it carries sale transactions.

    Parameters
    ----------
    profile : FileProfile
        The file profile to inspect.

    Returns
    -------
    bool
        True when a price-like column and a date-like column are both present,
        or when a numbered group with a price-like base is found.
    """
    norms = [_norm(c.source_name) for c in profile.columns]
    has_price = any(any(h in n for h in _PRICE_HINTS) for n in norms)
    has_date = any(any(h in n for h in _DATE_HINTS) for n in norms)
    has_history = bool(
        [g for g in detect_numbered_groups([c.source_name for c in profile.columns])
         if any(h in _norm(g.base) for h in _PRICE_HINTS)]
    )
    return (has_price and has_date) or has_history


def detect_latlon_cols(profile: FileProfile) -> tuple | None:
    """Find a (lat_col, lon_col) pair if present as plain columns.

    Parameters
    ----------
    profile : FileProfile
        The file profile to inspect.

    Returns
    -------
    tuple or None
        ``(lat_col, lon_col)`` when both are found, otherwise ``None``.
    """
    lat = lon = None
    for c in profile.columns:
        n = _norm(c.source_name)
        if lat is None and ("lat" in n or n.endswith("_y") or n == "y_coord"):
            lat = c.source_name
        if lon is None and ("lon" in n or "lng" in n or n == "x_coord"):
            lon = c.source_name
    return (lat, lon) if lat and lon else None


def _key_like(profile: FileProfile) -> list[ColumnProfile]:
    return [
        c
        for c in profile.columns
        if any(h in _norm(c.source_name) for h in _KEY_HINTS)
    ]


def detect_key_prefix(profile: FileProfile) -> KeyPrefixRel | None:
    """Detect when one key-like column is a prefix/truncation of another.

    Parameters
    ----------
    profile : FileProfile
        The file profile to inspect.

    Returns
    -------
    KeyPrefixRel or None
        Relation where ``granular`` starts with ``truncated`` in all sample
        pairs, or ``None`` if no such pair is found.
    """
    def _blank(v: str) -> bool:
        return v == "" or v.lower() in ("nan", "none")

    def _clean(col) -> list[str]:
        return [s for s in (str(x).strip() for x in col.samples) if not _blank(s)]

    # truncated ids must be reasonably long, so short numeric columns
    # (e.g. a 1-digit AIN vs a 4-digit area) can't masquerade as a prefix pair.
    _MIN_TRUNC_LEN = 6

    keys = _key_like(profile)
    for a in keys:
        for b in keys:
            if a is b or not a.samples or not b.samples:
                continue
            a_vals = _clean(a)
            b_set = {v for v in _clean(b) if len(v) >= _MIN_TRUNC_LEN}
            if len(a_vals) < 2 or not b_set:
                continue
            # SET-based prefix test (not positional): column samples are
            # collected per-column with nulls dropped, so two id columns with
            # different gap patterns are NOT row-aligned. For each granular
            # value find a truncated value that is a strict prefix, and track
            # the leftover suffix length — a real truncation removes a
            # consistent suffix (e.g. a 4-char "-000" unit code).
            sample = a_vals[:200]
            suffix_lens: list[int] = []
            for av in sample:
                best = max(
                    (bv for bv in b_set if av.startswith(bv) and len(av) > len(bv)),
                    key=len,
                    default=None,
                )
                if best is not None:
                    suffix_lens.append(len(av) - len(best))
            if len(suffix_lens) / len(sample) < 0.7:
                continue
            # require the removed suffix to be consistent (one dominant length)
            mode_len = max(set(suffix_lens), key=suffix_lens.count)
            consistent = sum(1 for s in suffix_lens if s == mode_len)
            if consistent / len(suffix_lens) >= 0.7:
                return KeyPrefixRel(
                    granular=a.source_name, truncated=b.source_name
                )
    return None


_VALUE_HINTS = ("value", "assessed", "assd", "mktval", "roll_")
_SALES_NAME_HINTS = (
    "sale", "sales", "transaction", "transfer", "conveyance"
)
_DETAIL_NAME_HINTS = (
    "residential", "commercial", "condo", "apartment", "dwelling",
    "improvement", "building",
)
_MASTER_NAME_HINTS = ("master", "parcel", "universe", "fabric")


def _has_key(profile: FileProfile) -> bool:
    return bool(_key_like(profile))


def _has_characteristics(profile: FileProfile) -> bool:
    norms = [_norm(c.source_name) for c in profile.columns]
    wanted = (
        "area", "sqft", "sfla", "bedroom", "bath", "year", "yrblt", "stories"
    )
    return any(any(w in n for w in wanted) for n in norms)


def _looks_like_sales_name(handle: str) -> bool:
    n = _norm(handle)
    return any(t in n for t in _SALES_NAME_HINTS)


def _is_sale_or_key_col(name: str) -> bool:
    n = _norm(name)
    return (
        any(h in n for h in _KEY_HINTS)
        or any(h in n for h in _PRICE_HINTS)
        or any(h in n for h in _DATE_HINTS)
        or any(h in n for h in ("deed", "book", "page", "sale"))
    )


def _sale_dominated(profile: FileProfile) -> bool:
    """A sale-signal file whose columns are almost entirely key + sale fields."""
    if not profile.sale_signal:
        return False
    others = [
        c for c in profile.columns
        if not _is_sale_or_key_col(c.source_name)
    ]
    return len(others) <= 3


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

    # standalone sales file: a sale-ish name, OR a sale-dominated thin
    # extract when another keyed table can serve as the universe. A wide
    # parcel-master file with an embedded sale is NOT a standalone sales file.
    keyed_tabulars = [p for p in tabulars if _has_key(p)]
    sales_file = None
    for p in tabulars:
        if not p.sale_signal:
            continue
        if _looks_like_sales_name(p.handle):
            sales_file = p
            break
        if _sale_dominated(p) and any(q is not p for q in keyed_tabulars):
            sales_file = p
            break
    if sales_file is not None:
        sales_file.role = "sales"
        sales_file.role_reason = "sale signal, standalone"
        sales_file.role_confidence = 0.8

    # parcels = best remaining keyed tabular: prefer a master/parcel-named
    # file, de-prefer per-class detail files, then most rows, then leanest.
    parcel_candidates = [
        p for p in tabulars if p is not sales_file and _has_key(p)
    ]

    def _parcels_rank(p):
        n = _norm(p.handle)
        master = 1 if any(t in n for t in _MASTER_NAME_HINTS) else 0
        detail = 1 if any(t in n for t in _DETAIL_NAME_HINTS) else 0
        return (master, -detail, p.row_count_est, -len(p.columns))

    parcels_file = max(
        parcel_candidates, key=_parcels_rank, default=None
    )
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

    return CorpusProfile(
        files=profiles,
        missing_target=missing,
        missing_target_cause=cause,
    )
