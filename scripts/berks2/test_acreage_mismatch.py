import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _acreage_mismatch import mismatch_mask


def test_flags_only_gaps_beyond_the_factor_either_way():
    m = mismatch_mask([10890, 100, 250, 100, 100], [2711174, 100, 100, 201, 199])
    assert m.tolist() == [True, False, True, True, False]


def test_missing_or_zero_areas_are_not_flagged():
    m = mismatch_mask([0, None, 100, 100], [100, 100, 0, None])
    assert not m.any()
