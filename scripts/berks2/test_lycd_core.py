"""Unit tests for lycd_core (Berks2 LYCD land values).

Run from repo root:
  python -m pytest scripts/berks2/test_lycd_core.py -q
"""
import numpy as np
import pandas as pd
import pytest

import lycd_core as lc


def _sales(rows):
    return pd.DataFrame(rows, columns=["key", "sale_date", "city", "school_district",
                                       "model_group", "sale_price_time_adj",
                                       "land_area_sqft"])


def _two_town_sales(district_b="01"):
    rows = []
    for i in range(12):  # town A: prices 100..210, lots 1000..2100
        rows.append((f"a{i}", "2023-01-01", "A", "01", "residential",
                     100.0 + 10 * i, 1000.0 + 100 * i))
    for i in range(3):   # town B: thin
        rows.append((f"b{i}", "2023-01-01", "B", district_b, "residential",
                     500.0 + i, 5000.0 + i))
    return _sales(rows)


def _cell(cells, level, area):
    r = cells[(cells["level"] == level) & (cells["area"] == area)
              & (cells["model_group"] == "residential")]
    assert len(r) == 1
    return r.iloc[0]


def test_build_cells_medians():
    cells = lc.build_cells(_two_town_sales())
    a = _cell(cells, "town", "A")
    assert a["T"] == 155.0 and a["L"] == 1550.0 and a["n"] == 12
    assert _cell(cells, "school_district", "01")["n"] == 15
    assert _cell(cells, "county", "county")["n"] == 15


def test_build_cells_uses_latest_sale_per_key():
    s = _sales([("k1", "2020-01-01", "A", "01", "residential", 100.0, 1000.0),
                ("k1", "2023-01-01", "A", "01", "residential", 300.0, 1000.0)])
    a = _cell(lc.build_cells(s), "town", "A")
    assert a["T"] == 300.0 and a["n"] == 1


def _parcels(city, district):
    return pd.DataFrame({"city": [city], "school_district": [district],
                         "model_group": ["residential"]})


def test_resolve_falls_back_to_school_district():
    cells = lc.build_cells(_two_town_sales())
    r = lc.resolve_cells(_parcels("B", "01"), cells).iloc[0]
    assert r["level"] == "school_district" and r["area"] == "01"
    assert r["n"] == 15


def test_resolve_town_with_enough_sales_uses_town():
    cells = lc.build_cells(_two_town_sales())
    r = lc.resolve_cells(_parcels("A", "01"), cells).iloc[0]
    assert r["level"] == "town" and r["T"] == 155.0


def test_resolve_falls_back_to_county():
    cells = lc.build_cells(_two_town_sales(district_b="02"))
    r = lc.resolve_cells(_parcels("B", "02"), cells).iloc[0]
    assert r["level"] == "county" and r["n"] == 15


def test_resolve_unknown_town_uses_district():
    cells = lc.build_cells(_two_town_sales())
    r = lc.resolve_cells(_parcels("Nowhere", "01"), cells).iloc[0]
    assert r["level"] == "school_district"


# ---------------------------------------------------------------- Task 2
def _synthetic(n=500, seed=0, s=0.3, b=0.52):
    rng = np.random.default_rng(seed)
    lot = rng.lognormal(np.log(10000), 0.8, n)
    T, L = 200000.0, 10000.0
    price = s * T * (lot / L) ** b * np.exp(rng.normal(0, 0.2, n))
    return pd.DataFrame({"key": [f"k{i}" for i in range(n)], "price": price,
                         "T": T, "L": L, "lot": lot})


def test_size_curve_recovers_params():
    d = _synthetic()
    s, b = lc.fit_size_curve(d["price"], d["T"], d["L"], d["lot"])
    assert abs(b - 0.52) < 0.05
    assert abs(s - 0.3) < 0.03


def test_size_curve_drops_nonpositive_rows():
    d = _synthetic()
    d.loc[:4, "price"] = 0.0
    d.loc[5:9, "lot"] = -1.0
    s, b = lc.fit_size_curve(d["price"], d["T"], d["L"], d["lot"])
    assert np.isfinite(s) and np.isfinite(b)


def test_fit_oof_is_out_of_fold():
    d = _synthetic()
    est = lc.fit_oof(d)
    assert est.notna().all() and np.isfinite(est).all()
    fold = pd.util.hash_pandas_object(d["key"], index=False) % 5
    i = d.index[fold.eq(0).values][0]
    d2 = d.copy()
    d2.loc[i, "price"] *= 1000
    assert lc.fit_oof(d2)[i] == pytest.approx(est[i])


def test_lycd_land_formula():
    v = lc.lycd_land(pd.Series([20000.0]), pd.Series([200000.0]),
                     pd.Series([10000.0]), 0.3, 0.5)
    assert v.iloc[0] == pytest.approx(0.3 * 200000 * 2 ** 0.5)


def test_lycd_land_nonpositive_lot_is_nan():
    v = lc.lycd_land(pd.Series([0.0, -5.0, np.nan]), pd.Series([1.0] * 3),
                     pd.Series([1.0] * 3), 0.3, 0.5)
    assert v.isna().all()


def test_split_land_clips_to_total():
    land_c, impr = lc.split_land(pd.Series([100.0, 100.0]), pd.Series([150.0, 40.0]))
    assert list(land_c) == [100.0, 40.0]
    assert list(impr) == [0.0, 60.0]


def test_split_land_nan_land_stays_nan():
    land_c, impr = lc.split_land(pd.Series([100.0]), pd.Series([np.nan]))
    assert land_c.isna().all() and impr.isna().all()


def test_ladder_metrics_perfect():
    p = pd.Series([100.0, 200.0, 300.0])
    m = lc.ladder_metrics(p, p)
    assert m["medape"] == 0 and m["cod"] == 0 and m["med_ratio"] == 1
    assert m["n"] == 3


# ------------------------------------------------- residential share anchor
def test_anchor_share_hits_target_without_clipping():
    T = pd.Series([200000.0] * 4); L = pd.Series([10000.0] * 4)
    lot = pd.Series([10000.0] * 4); mv = pd.Series([400000.0] * 4)
    s = lc.anchor_share(T, L, lot, mv, b=0.5, target=0.25)
    # land = s*T = 0.25*mv -> s = 0.5
    assert s == pytest.approx(0.5, rel=1e-6)


def test_anchor_share_accounts_for_clipping():
    T = pd.Series([100.0, 100.0]); L = pd.Series([1.0, 1.0])
    lot = pd.Series([1.0, 1.0]); mv = pd.Series([50.0, 1000.0])
    s = lc.anchor_share(T, L, lot, mv, b=0.5, target=0.30)
    land = np.minimum(s * T, mv)
    assert land.sum() / mv.sum() == pytest.approx(0.30, rel=1e-6)


# ------------------------------------------------------ review minors (M1-M3, M10)
def test_split_land_is_positional_on_misaligned_index():          # M1
    total = pd.Series([100.0, 100.0], index=[10, 11])
    land = pd.Series([150.0, 40.0], index=[0, 1])
    land_c, impr = lc.split_land(total, land)
    assert list(land_c) == [100.0, 40.0] and list(impr) == [0.0, 60.0]
    assert list(land_c.index) == [10, 11]


def test_build_cells_ignores_missing_sale_date():                 # M2
    s = _sales([("k1", "2020-01-01", "A", "01", "residential", 100.0, 1000.0),
                ("k1", None, "A", "01", "residential", 999.0, 1000.0)])
    a = _cell(lc.build_cells(s), "town", "A")
    assert a["T"] == 100.0


def test_build_cells_same_day_tie_breaks_on_key_sale():           # M2
    s = _sales([("k1", "2023-01-01", "A", "01", "residential", 300.0, 1000.0),
                ("k1", "2023-01-01", "A", "01", "residential", 100.0, 1000.0)])
    s["key_sale"] = ["k1---b", "k1---a"]
    assert _cell(lc.build_cells(s), "town", "A")["T"] == 300.0
    s["key_sale"] = ["k1---a", "k1---b"]
    assert _cell(lc.build_cells(s), "town", "A")["T"] == 100.0


def test_missing_district_forms_no_cell_and_resolves_to_county():  # M3
    s = _two_town_sales()
    s.loc[s["city"].eq("A"), "school_district"] = np.nan
    cells = lc.build_cells(s)
    assert not cells["area"].isin(["nan", "None"]).any()
    r = lc.resolve_cells(_parcels("B", np.nan), cells).iloc[0]
    assert r["level"] == "county"


def test_resolve_and_land_work_on_non_default_index():            # M10
    cells = lc.build_cells(_two_town_sales())
    p = _parcels("A", "01"); p.index = ["p9"]
    r = lc.resolve_cells(p, cells)
    assert list(r.index) == ["p9"] and r.loc["p9", "T"] == 155.0
    v = lc.lycd_land(pd.Series([3100.0], index=["p9"]), r["T"], r["L"], 0.3, 0.5)
    assert list(v.index) == ["p9"] and v.iloc[0] == pytest.approx(0.3 * 155 * 2 ** 0.5)


def test_class_without_any_cell_gives_nan_not_crash():            # M10
    cells = lc.build_cells(_two_town_sales())
    p = pd.DataFrame({"city": ["A"], "school_district": ["01"], "model_group": ["farm"]})
    r = lc.resolve_cells(p, cells).iloc[0]
    assert pd.isna(r["T"]) and pd.isna(r["level"])


# ---------------------------------------------------------------- density-split vacant share
def test_count_within_counts_self_and_neighbours():
    # three points ~100 m apart east-west, one ~5 km away
    lat = np.array([40.4, 40.4, 40.4, 40.45])
    dlon = 100 / (111320 * np.cos(np.radians(40.4)))
    lon = np.array([-75.9, -75.9 + dlon, -75.9 + 2 * dlon, -75.9])
    n = lc.count_within(lat, lon, 150.0)
    assert list(n) == [2, 3, 2, 1]


def test_count_within_missing_coordinates_are_nan_and_not_counted():
    lat = np.array([40.4, np.nan, 40.4])
    lon = np.array([-75.9, -75.9, -75.9])
    n = lc.count_within(lat, lon, 50.0)
    assert n[0] == 2 and np.isnan(n[1]) and n[2] == 2


def test_fit_group_shares_recovers_two_levels_at_fixed_b():
    rng = np.random.default_rng(1)
    lot = rng.uniform(1000, 9000, 400)
    T = np.full(400, 200000.0)
    L = np.full(400, 4000.0)
    dense = np.arange(400) % 2 == 0
    s_true = np.where(dense, 0.06, 0.11)
    price = s_true * T * (lot / L) ** 0.5 * np.exp(rng.normal(0, 0.01, 400))
    s0, s1 = lc.fit_group_shares(price, T, L, lot, dense, 0.5)
    assert s0 == pytest.approx(0.11, rel=0.01) and s1 == pytest.approx(0.06, rel=0.01)


def test_fit_group_shares_single_group_matches_size_curve_intercept():
    rng = np.random.default_rng(2)
    lot = rng.uniform(1000, 9000, 200)
    T, L = np.full(200, 3e5), np.full(200, 5000.0)
    price = 0.09 * T * (lot / L) ** 0.45 * np.exp(rng.normal(0, 0.3, 200))
    s, b = lc.fit_size_curve(price, T, L, lot)
    s0, s1 = lc.fit_group_shares(price, T, L, lot, np.zeros(200, bool), b)
    assert s0 == pytest.approx(s, rel=1e-9) and np.isnan(s1)


def test_fit_oof_with_group_uses_group_share():
    rng = np.random.default_rng(3)
    n = 300
    df = pd.DataFrame({"key": [f"k{i}" for i in range(n)],
                       "lot": rng.uniform(1000, 9000, n), "T": 2e5, "L": 4000.0,
                       "dense": np.arange(n) % 3 == 0})
    df["price"] = np.where(df.dense, 0.05, 0.12) * df["T"] * (df.lot / df.L) ** 0.5
    ratio = lc.fit_oof(df, group_col="dense") / df["price"]
    # b comes from the one-curve fit (as in production), so ratios are near 1, not exact;
    # without the group split the two groups would sit ~0.6x and ~1.4x
    assert ratio[df.dense].median() == pytest.approx(1.0, abs=0.05)
    assert ratio[~df.dense].median() == pytest.approx(1.0, abs=0.05)


# ---------------------------------------------------- local price (nearest sales)

def _east(m):
    """Longitude offsets (deg) for points m metres east of 0,0 at Berks' latitude."""
    return np.asarray(m, dtype=float) / (np.cos(np.radians(40.4)) * 111320.0)


def test_local_price_is_median_of_k_nearest_sales():
    s_lat, s_lon = np.full(4, 40.4), _east([0, 100, 200, 300])
    T = lc.local_price([40.4], _east([10]), s_lat, s_lon, [1.0, 2.0, 3.0, 100.0], k=3)
    assert T[0] == pytest.approx(2.0)


def test_local_price_missing_query_coordinate_is_nan():
    s_lat, s_lon = np.full(3, 40.4), _east([0, 100, 200])
    T = lc.local_price([40.4, np.nan], _east([0, 0]), s_lat, s_lon, [1.0, 2.0, 3.0], k=2)
    assert T[0] == pytest.approx(1.5) and np.isnan(T[1])


def test_nearest_sales_skips_sales_without_coordinates_and_maps_back():
    s_lat = np.array([40.4, np.nan, 40.4, 40.4])
    s_lon = _east([0, 0, 100, 5000])
    d, i = lc.nearest_sales([40.4], _east([0]), s_lat, s_lon, k=2)
    assert i[0].tolist() == [0, 2]
    assert d[0][1] == pytest.approx(100.0, rel=1e-3)


def test_nearest_sales_k_larger_than_sales_uses_all():
    s_lat, s_lon = np.full(2, 40.4), _east([0, 100])
    d, i = lc.nearest_sales([40.4], _east([0]), s_lat, s_lon, k=5)
    assert sorted(i[0].tolist()) == [0, 1] and d.shape == (1, 2)


# ---------------------------------------------------------------- land comp grid
def _comps(m, price=None, lot=None, T=None, keys=None, lat=None):
    n = len(m)
    return dict(c_lat=np.full(n, 40.4) if lat is None else np.asarray(lat, float),
                c_lon=_east(m),
                c_price=np.full(n, 10_000.0) if price is None else np.asarray(price, float),
                c_lot=np.full(n, 5_000.0) if lot is None else np.asarray(lot, float),
                c_T=np.full(n, 100_000.0) if T is None else np.asarray(T, float),
                c_key=np.array(keys if keys is not None else [f"c{j}" for j in range(n)]))


def test_adjusted_comps_applies_location_size_and_developed_factors():
    r = lc.adjusted_comps([40.4], _east([0]), [10_000.0], [200_000.0], [2.0], ["s"],
                          **_comps([10]), b=0.5, k=1)
    assert r["loc"][0, 0] == pytest.approx(2.0)
    assert r["size"][0, 0] == pytest.approx(2 ** 0.5)
    assert r["dev"][0, 0] == pytest.approx(2.0)
    assert r["adjusted"][0, 0] == pytest.approx(10_000 * 2 * 2 ** 0.5 * 2)
    assert r["dist"][0, 0] == pytest.approx(10.0, abs=1e-6)


def test_adjusted_comps_excludes_subject_key_and_orders_by_distance():
    r = lc.adjusted_comps([40.4], _east([0]), [5_000.0], [100_000.0], [1.0], ["a"],
                          **_comps([0, 300, 100, 200], keys=["a", "d", "b", "c"]), b=0.5, k=2)
    assert r["pos"][0].tolist() == [2, 3]


def test_adjusted_comps_breaks_distance_ties_by_comp_order():
    r = lc.adjusted_comps([40.4], _east([0]), [5_000.0], [100_000.0], [1.0], ["s"],
                          **_comps([500, 50, 50, 50]), b=0.5, k=2)
    assert r["pos"][0].tolist() == [1, 2]


def test_adjusted_comps_skips_comps_without_coordinates():
    r = lc.adjusted_comps([40.4], _east([0]), [5_000.0], [100_000.0], [1.0], ["s"],
                          **_comps([0, 100], lat=[np.nan, 40.4]), b=0.5, k=1)
    assert r["pos"][0].tolist() == [1]


# ---------------------------------------------------------------- gate mode
def test_gate_mode_holdout_when_test_is_a_subset():
    v = [f"s{i}" for i in range(100)]
    assert lc.gate_mode(v, v[:20]) == "holdout"


def test_gate_mode_oof_when_test_covers_all_sales():
    # openavmkit CV mode: pred_test is out-of-fold for every sale, nothing left to train on
    v = [f"s{i}" for i in range(100)]
    assert lc.gate_mode(v, v) == "oof"


def test_gate_mode_oof_when_too_few_left_to_train():
    v = [f"s{i}" for i in range(100)]
    assert lc.gate_mode(v, v[:80], min_train=30) == "oof"
