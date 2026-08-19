import os
import numpy as np
import pandas as pd

from openavmkit.utilities import cache as C


def test_unchanged_columns_are_not_written_to_cols_cache(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)  # cache/ is written relative to cwd
    orig = pd.DataFrame({"key": ["a", "b", "c"], "code": pd.Series(["1", "2", None], dtype="string"),
                         "num": [1.0, np.nan, 3.0]})
    new = orig.copy()
    new["added"] = [10, 20, 30]
    out = C.write_cached_df(orig, new, "t/x", key="key")
    cols = pd.read_parquet("cache/t/x.cols.parquet")
    assert set(cols.columns) == {"key", "added"}, cols.columns.tolist()
    assert out["code"].tolist()[:2] == ["1", "2"] and str(out["code"].dtype) == "string"


def test_changed_column_is_detected(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    orig = pd.DataFrame({"key": ["a", "b"], "num": [1.0, 2.0]})
    new = pd.DataFrame({"key": ["a", "b"], "num": [1.0, 5.0]})
    C.write_cached_df(orig, new, "t/y", key="key", check_equal=False)
    cols = pd.read_parquet("cache/t/y.cols.parquet")
    assert "num" in cols.columns
