"""Tests for the Kolbe-Yatchew semiparametric land value estimator.

Synthetic ground truth: price = land_rate(location) * land_area + beta * bldg_area,
with land_rate a smooth surface. The estimator must recover beta from spatially
differenced sales and reconstruct parcel land values from the residual surface.
"""
import os

import numpy as np
import pandas as pd
import pytest

from openavmkit.modeling import run_kolbe_yatchew_land_analysis

BETA = 120.0


def _make_synthetic(n=1500, seed=42):
    rng = np.random.default_rng(seed)
    lat = 40.3 + rng.uniform(0, 0.2, n)
    lon = -76.0 + rng.uniform(0, 0.2, n)
    land_rate = (
        8.0
        + 6.0 * np.sin((lon + 76.0) * np.pi / 0.2)
        + 4.0 * (lat - 40.3) / 0.2
    )
    land_area = rng.uniform(5_000, 40_000, n)
    bldg_area = rng.uniform(0.05, 0.5, n) * land_area
    true_land = land_rate * land_area
    price = (true_land + BETA * bldg_area) * rng.normal(1, 0.02, n)
    df = pd.DataFrame(
        {
            "key": [f"p{i}" for i in range(n)],
            "latitude": lat,
            "longitude": lon,
            "land_area_sqft": land_area,
            "bldg_area_finished_sqft": bldg_area,
            "sale_price_time_adj": price,
            "model_group": "residential",
            "true_land_value": true_land,
        }
    )
    return df


@pytest.fixture
def synthetic():
    df = _make_synthetic()
    train = df.iloc[: int(len(df) * 0.8)].copy()
    test = df.iloc[int(len(df) * 0.8):].copy()
    univ = df.drop(columns=["sale_price_time_adj"]).copy()
    return train, test, univ


def test_recovers_beta_and_land_values(synthetic, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)  # catch stray file writes
    train, test, univ = synthetic

    df_land, metrics = run_kolbe_yatchew_land_analysis(
        df_sales_train=train,
        df_sales_test=test,
        df_universe=univ,
        settings={},
        bldg_fields=["bldg_area_finished_sqft"],
        log=False,
        plot=False,
    )

    # improvement coefficient recovered from differenced sales
    beta_hat = metrics["params"][0]
    assert beta_hat == pytest.approx(BETA, rel=0.15)

    # universe fully covered, keyed by parcel
    assert set(df_land["key"]) == set(univ["key"])
    assert (df_land["land_value"] > 0).mean() > 0.95

    # land values track the true surface
    m = df_land.merge(univ[["key", "true_land_value"]], on="key")
    corr = m["land_value"].corr(m["true_land_value"])
    assert corr > 0.85

    rel_err = ((m["land_value"] - m["true_land_value"]).abs()
               / m["true_land_value"]).median()
    assert rel_err < 0.20

    # test-set market values are sane (predicted = land + beta*bldg)
    assert metrics["test_r2"] > 0.8

    # no stray parquet dropped in cwd when out_path is None
    assert not os.path.exists("out")


def test_out_path_written(synthetic, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    train, test, univ = synthetic
    out = tmp_path / "ky.parquet"
    run_kolbe_yatchew_land_analysis(
        df_sales_train=train,
        df_sales_test=test,
        df_universe=univ,
        settings={},
        bldg_fields=["bldg_area_finished_sqft"],
        log=False,
        plot=False,
        out_path=str(out),
    )
    saved = pd.read_parquet(out)
    assert "land_value" in saved.columns
    assert len(saved) == len(univ)
