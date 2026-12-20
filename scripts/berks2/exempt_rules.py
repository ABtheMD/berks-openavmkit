"""Rules for valuing exempt parcels (report section 5c), kept apart for testing.

- Land is valued at its best alternative use: the larger of the parcel as a residential lot
  (LYCD residential vacant curve) and as farmland (LYCD farm curve at its town's rate).
- A parcel with a priced commercial building gets depreciated building cost plus land.
- A vacant parcel gets its land; with no land value it keeps the sales model.
- Any other improved parcel (house-type buildings, which sell like houses) keeps the sales
  model.
"""
import numpy as np
import pandas as pd


def alt_use_land(land_res, land_farm) -> pd.Series:
    """The larger of the residential-use and farm-use land values; NaN only if both are."""
    return pd.Series(np.fmax(np.asarray(land_res, float), np.asarray(land_farm, float)),
                     index=pd.Series(land_res).index)


def exempt_value(bldg, land, mv, is_vacant) -> tuple[pd.Series, pd.Series]:
    """(value, method) per parcel; method is 'cost', 'land' or 'sales model'."""
    bldg, land, mv = (pd.Series(x, dtype=float) for x in (bldg, land, mv))
    vac = pd.Series(is_vacant).astype(bool).values
    cost = bldg.gt(0).values
    use_land = ~cost & vac & land.notna().values
    value = np.where(cost, bldg.values + land.fillna(0).values,
                     np.where(use_land, land.values, mv.values))
    how = np.where(cost, "cost", np.where(use_land, "land", "sales model"))
    return pd.Series(value, index=bldg.index), pd.Series(how, index=bldg.index)


def beyond_evidence(lot, max_sale: float) -> pd.Series:
    """True where the lot is larger than every sale the land curve was fit on."""
    return pd.Series(lot, dtype=float).gt(max_sale)
