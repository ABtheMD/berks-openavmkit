"""Typed dataclass contracts passed between the generator's stages."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class ColumnProfile:
    """Profile of one source column (from a sampled read)."""

    source_name: str
    # pandas-derived: "string" | "float" | "int" | "bool" | "datetime"
    dtype: str
    null_pct: float
    cardinality: int
    cardinality_ratio: float
    samples: list


@dataclass
class GroupProfile:
    """A numbered repeated-group of columns, e.g. SALEPR1..3."""

    base: str
    members: list[str]
    dtypes: list[str]


@dataclass
class KeyPrefixRel:
    """One key column is a truncation/prefix of another."""

    granular: str    # the longer/more-segmented column (e.g. "catastro")
    truncated: str   # the prefix column used as the join key (e.g. "parcel")


@dataclass
class FileProfile:
    """Everything the Profiler learned about one input file."""

    path: str
    handle: str
    # "parcels"|"sales"|"geo"|"geo_parcels"|"supplemental"|None
    role: Optional[str]
    is_embedded_sales: bool
    role_reason: str
    role_confidence: float
    columns: list[ColumnProfile]
    has_geometry: bool
    crs: Optional[str]
    row_count_est: int
    sale_signal: bool
    numbered_groups: list[GroupProfile] = field(default_factory=list)
    # (lat_col, lon_col) or None
    latlon_cols: Optional[tuple] = None
    key_prefix_rel: Optional[KeyPrefixRel] = None


@dataclass
class ColumnMapping:
    """One source column mapped (or not) to a canonical field."""

    source_col: str
    canonical: Optional[str]     # None => unmapped
    confidence: float
    reason: str
    # load dtype to emit: "string"|"float"|"datetime"|None
    dtype: Optional[str]
    # e.g. "asint" when name match overrides dtype mismatch
    coercion: Optional[str] = None


@dataclass
class CorpusProfile:
    """The orchestrator's cross-file view after role assignment."""

    files: list[FileProfile]
    missing_target: bool
    missing_target_cause: str    # "none" | "non_disclosure" | "geometry_only"
