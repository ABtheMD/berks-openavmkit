import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import numpy as np
import pandas as pd

from exempt_rules import alt_use_land, beyond_evidence, exempt_value


def test_land_is_the_larger_of_residential_and_farm_use():
    res = pd.Series([100.0, 50.0, np.nan, np.nan])
    farm = pd.Series([40.0, 90.0, 70.0, np.nan])
    got = alt_use_land(res, farm)
    assert got.iloc[:3].tolist() == [100.0, 90.0, 70.0]
    assert np.isnan(got.iloc[3])


def test_cost_parcels_get_building_cost_plus_land():
    v, how = exempt_value(bldg=pd.Series([500.0]), land=pd.Series([80.0]),
                          mv=pd.Series([999.0]), is_vacant=pd.Series([False]))
    assert v.tolist() == [580.0] and how.tolist() == ["cost"]


def test_cost_parcel_without_land_keeps_its_building_cost():
    v, how = exempt_value(bldg=pd.Series([500.0]), land=pd.Series([np.nan]),
                          mv=pd.Series([999.0]), is_vacant=pd.Series([False]))
    assert v.tolist() == [500.0] and how.tolist() == ["cost"]


def test_vacant_parcels_get_land_and_fall_back_to_the_sales_model():
    v, how = exempt_value(bldg=pd.Series([0.0, 0.0]), land=pd.Series([80.0, np.nan]),
                          mv=pd.Series([300.0, 300.0]), is_vacant=pd.Series([True, True]))
    assert v.tolist() == [80.0, 300.0]
    assert how.tolist() == ["land", "sales model"]


def test_improved_parcels_without_a_priced_building_keep_the_sales_model():
    v, how = exempt_value(bldg=pd.Series([0.0]), land=pd.Series([80.0]),
                          mv=pd.Series([300.0]), is_vacant=pd.Series([False]))
    assert v.tolist() == [300.0] and how.tolist() == ["sales model"]


def test_lots_larger_than_every_sale_are_flagged():
    got = beyond_evidence(pd.Series([10.0, 154.0, 155.0, np.nan]), max_sale=154.0)
    assert got.tolist() == [False, False, True, False]
