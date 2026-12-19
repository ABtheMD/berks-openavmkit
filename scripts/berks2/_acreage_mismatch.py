"""Parcels whose county-file acreage and parcel-map acreage disagree, for the assessor.

The county CAMA Master file carries ACRES; the pipeline takes lot size from the parcel
map (its acreage field, checked against the measured outline). Where the two differ by
more than 2x, one of them is stale (a subdivision, a merged outline) and the parcel's
LYCD land value rests on the map figure.

Run from anywhere:  python scripts/berks2/_acreage_mismatch.py [OUT_DIR]
OUT_DIR defaults to the data folder's out/; pass out_v13_archive to match the published
reports. Writes reports/berks2-acreage-mismatch.csv and prints a summary.
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
import numpy as np
import pandas as pd

BASE = "notebooks/pipeline/data/us-pa-berks2"
OUT = f"{BASE}/{_sys.argv[1] if len(_sys.argv) > 1 else 'out'}"
CSV = "reports/berks2-acreage-mismatch.csv"
FACTOR = 2.0
SQFT_PER_ACRE = 43560.0


def mismatch_mask(map_sqft, county_sqft, factor: float = FACTOR) -> pd.Series:
    """True where both areas are positive and differ by more than `factor` either way."""
    a, c = pd.Series(map_sqft, dtype=float), pd.Series(county_sqft, dtype=float)
    ok = a.gt(0) & c.gt(0)
    r = a / c
    return ok & (r.gt(factor) | r.lt(1 / factor))


def main():
    m = pd.read_csv(f"{BASE}/in/berks-assessment-cama-master.csv", dtype=str, low_memory=False,
                    usecols=["PARID", "MUNI", "CLASS", "ACRES"]).drop_duplicates("PARID")
    m["key"] = m["PARID"].str[2:14]
    m["county_acres"] = pd.to_numeric(m["ACRES"], errors="coerce")
    u = pd.read_parquet(f"{OUT}/look/1-assemble-universe.parquet",
                        columns=["key", "model_group", "is_vacant", "land_area_sqft",
                                 "land_area_gis_sqft"])
    u = u.merge(m[["key", "PARID", "MUNI", "CLASS", "county_acres"]], on="key", how="inner")
    bad = mismatch_mask(u["land_area_sqft"], u["county_acres"] * SQFT_PER_ACRE)
    x = u[bad].copy()

    land = pd.read_parquet(f"{OUT}/land/lycd-land.parquet", columns=["key", "land_value"])
    s = pd.read_parquet(f"{OUT}/look/3-spatial-lag-sales.parquet", columns=["key", "valid_sale"])
    x = x.merge(land, on="key", how="left")
    x["has_valid_sale"] = x["key"].isin(s.loc[s["valid_sale"].eq(True), "key"])
    x["map_acres"] = x["land_area_sqft"] / SQFT_PER_ACRE
    x["outline_acres"] = x["land_area_gis_sqft"] / SQFT_PER_ACRE
    x["map_over_county"] = x["map_acres"] / x["county_acres"]
    out = x.rename(columns={"PARID": "parcel_id", "MUNI": "municipality_code",
                            "CLASS": "county_class", "land_value": "lycd_land_value"})[
        ["parcel_id", "municipality_code", "county_class", "model_group", "is_vacant",
         "county_acres", "map_acres", "outline_acres", "map_over_county", "lycd_land_value",
         "has_valid_sale"]]
    out = out.sort_values("map_over_county", key=lambda r: -np.abs(np.log(r)))
    out.round({"county_acres": 3, "map_acres": 3, "outline_acres": 3, "map_over_county": 3,
               "lycd_land_value": 0}).to_csv(CSV, index=False, lineterminator="\n")

    print(f"parcels compared: {int((u['land_area_sqft'].gt(0) & u['county_acres'].gt(0)).sum()):,}")
    print(f"differ by more than {FACTOR:g}x: {len(out)} "
          f"(map larger {int(out['map_over_county'].gt(1).sum())}, "
          f"map smaller {int(out['map_over_county'].lt(1).sum())})")
    print(f"  with an LYCD land value: {int(out['lycd_land_value'].notna().sum())}, "
          f"total ${out['lycd_land_value'].sum() / 1e6:,.1f}M")
    print(f"  with a valid sale: {int(out['has_valid_sale'].sum())}")
    print("  by class:", out["model_group"].value_counts().to_dict())
    print(f"wrote {CSV}")


if __name__ == "__main__":
    main()
