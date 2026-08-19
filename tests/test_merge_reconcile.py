import numpy as np
import pandas as pd

from openavmkit.data import _merge_dict_of_dfs


def _frames():
    master = pd.DataFrame({"key": ["a", "b", "c", "d"],
                           "bldg_year_built": [1950.0, np.nan, np.nan, 2001.0]})
    resi = pd.DataFrame({"key": ["b", "c"], "bldg_year_built": [1975.0, 1988.0]})
    return {"master": master, "resi": resi}


def test_reconcile_fills_from_single_secondary_source():
    settings = {"data": {"process": {"reconcile": {"bldg_year_built": ["resi"]}}}}
    out = _merge_dict_of_dfs(_frames(), ["master", "resi"], settings, required_key="key")
    got = out.set_index("key")["bldg_year_built"].to_dict()
    assert got == {"a": 1950.0, "b": 1975.0, "c": 1988.0, "d": 2001.0}
    assert "bldg_year_built_resi" not in out.columns


def test_without_reconcile_first_source_wins_and_gaps_fill_from_later_sources():
    # Default conflict handling: the first source owns the column; later sources only
    # fill its gaps, in merge order. (Before the >=1 fix, a single later source was
    # silently dropped while two or more were used — an off-by-one.)
    settings = {"data": {"process": {}}}
    frames = _frames()
    frames["resi"].loc[frames["resi"]["key"] == "b", "bldg_year_built"] = 1975.0
    frames["master"].loc[frames["master"]["key"] == "a", "bldg_year_built"] = 1950.0
    out = _merge_dict_of_dfs(frames, ["master", "resi"], settings, required_key="key")
    got = out.set_index("key")["bldg_year_built"].to_dict()
    assert got == {"a": 1950.0, "b": 1975.0, "c": 1988.0, "d": 2001.0}
    assert "bldg_year_built_resi" not in out.columns


def test_first_source_value_is_not_overwritten_by_later_source():
    frames = _frames()
    frames["resi"] = pd.DataFrame({"key": ["a"], "bldg_year_built": [1999.0]})  # conflicts with master's 1950
    out = _merge_dict_of_dfs(frames, ["master", "resi"], {"data": {"process": {}}}, required_key="key")
    assert out.set_index("key")["bldg_year_built"]["a"] == 1950.0


def test_reconcile_ignores_sources_absent_from_this_merge():
    # data.process.reconcile is global (applies to the universe AND sales merges); a source
    # id that does not participate in a given merge must be skipped, not raise.
    frames = _frames()
    settings = {"data": {"process": {"reconcile": {"bldg_year_built": ["resi"]}}}}
    out = _merge_dict_of_dfs({"master": frames["master"]}, ["master"], settings, required_key="key")
    got = out.set_index("key")["bldg_year_built"]
    assert got["a"] == 1950.0 and np.isnan(got["b"])
