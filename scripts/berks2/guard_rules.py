"""Rules the prediction guard applies (kept apart so they can be unit-tested)."""
import numpy as np
import pandas as pd


def cap_to_assessor(pred: pd.Series, assr_market_value: pd.Series, k: float, clr: float) -> pd.Series:
    """Cap predictions at k times the assessor's value at market level (assessed / CLR).

    Parcels without a positive assessed value are left alone (no anchor to cap against).
    """
    cap = k * assr_market_value.astype(float) / clr
    has_anchor = assr_market_value.astype(float) > 0
    return pd.Series(np.where(has_anchor & (pred > cap), cap, pred), index=pred.index)
