"""Load and invert the canonical alias table.

The table maps each canonical field name to a list of known *normalized*
source tokens. Loading is offline; the dev-only miner/harvester that grows
this file lives in `refresh_aliases_*` (added in a later task) and is never
called at generate-time.
"""

from __future__ import annotations

import importlib.resources
import json

from openavmkit.settings_gen.mapper import normalize_name


def load_aliases() -> dict[str, list[str]]:
    """Load the canonical alias table (canonical -> list of source tokens).

    Returns
    -------
    dict[str, list[str]]
        Mapping of canonical field name to known normalized source tokens.
    """
    with importlib.resources.open_text(
        "openavmkit.resources.settings", "canonical_aliases.json", encoding="utf-8"
    ) as f:
        return json.load(f)


def _normalize_token(name: str) -> str:
    from openavmkit.settings_gen.mapper import normalize_name
    return normalize_name(name)


def mine_aliases_from_settings(settings: dict) -> dict[str, list[str]]:
    """Extract canonical -> source-token aliases from a settings ``data.load`` block.

    Dev-only: reads an existing locality's settings to harvest real mappings.

    Parameters
    ----------
    settings : dict
        A loaded (or raw) settings dict with a ``data.load`` section.

    Returns
    -------
    dict[str, list[str]]
        canonical -> list of normalized source tokens.
    """
    out: dict[str, set] = {}
    load_blocks = settings.get("data", {}).get("load", {})
    for entry in load_blocks.values():
        for canonical, source in entry.get("load", {}).items():
            src = source[0] if isinstance(source, list) else source
            if not isinstance(src, str):
                continue
            out.setdefault(canonical, set()).add(_normalize_token(src))
    return {k: sorted(v) for k, v in out.items()}


def merge_alias_tables(*tables: dict[str, list[str]]) -> dict[str, list[str]]:
    """Set-union merge of alias tables (canonical -> tokens)."""
    out: dict[str, set] = {}
    for table in tables:
        for canonical, tokens in table.items():
            out.setdefault(canonical, set()).update(tokens)
    return {k: sorted(v) for k, v in out.items()}


def build_alias_lookup(table: dict[str, list[str]]) -> dict[str, str]:
    """Invert the alias table to a token -> canonical lookup.

    When a token appears under multiple canonicals, the first wins (table
    order). Tokens are normalized via ``normalize_name`` so lookups match how
    source columns are normalized.

    Parameters
    ----------
    table : dict[str, list[str]]
        canonical -> list of tokens.

    Returns
    -------
    dict[str, str]
        token -> canonical.
    """
    lookup: dict[str, str] = {}
    for canonical, tokens in table.items():
        for token in tokens:
            lookup.setdefault(normalize_name(token), canonical)
    return lookup
