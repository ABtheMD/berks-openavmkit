import numpy as np
import pandas as pd
from guard_rules import cap_to_assessor


def test_caps_value_above_k_times_assessor_market_level():
    # assessed 32,100 at CLR 0.321 -> market 100,000; 3x cap -> 300,000
    out = cap_to_assessor(pd.Series([1_000_000.0]), pd.Series([32_100.0]), k=3, clr=0.321)
    assert out.tolist() == [300_000.0]


def test_leaves_values_within_the_cap():
    out = cap_to_assessor(pd.Series([250_000.0]), pd.Series([32_100.0]), k=3, clr=0.321)
    assert out.tolist() == [250_000.0]


def test_no_cap_without_an_assessed_value():
    out = cap_to_assessor(pd.Series([5e6, 5e6]), pd.Series([0.0, np.nan]), k=3, clr=0.321)
    assert out.tolist() == [5e6, 5e6]
