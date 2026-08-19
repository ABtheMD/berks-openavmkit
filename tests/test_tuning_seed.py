import numpy as np
import pandas as pd

from openavmkit.tuning import _tune_lightgbm


def _toy():
    rng = np.random.default_rng(0)
    n = 400
    X = pd.DataFrame(
        {"a": rng.normal(size=n), "b": rng.normal(size=n), "c": rng.integers(0, 5, n)}
    )
    y = 100 + 30 * X["a"] - 20 * X["b"] + 5 * X["c"] + rng.normal(scale=3, size=n)
    sizes = np.ones(n)
    he_ids = np.repeat(np.arange(n // 20), 20)
    return X, y, sizes, he_ids


def test_seeded_lightgbm_tuning_is_reproducible():
    X, y, sizes, he_ids = _toy()
    p1 = _tune_lightgbm(X, y, sizes, he_ids, n_trials=4, n_splits=3, random_state=7)
    p2 = _tune_lightgbm(X, y, sizes, he_ids, n_trials=4, n_splits=3, random_state=7)
    assert p1 == p2
