"""Land sales recorded as improved sales: the BUILT_AFTER_SALE screen (2026-12-16).

A commercial, industrial or apartment sale whose building was finished in a LATER year than the
sale was a land sale: the CAMA record describes a building that did not exist when it sold
(e.g. 63545400968014, sold vacant 09/2021 for $130,000, machine shop built 2022-23). Pairing that
price with today's building is not a valid improved sale. Residential and farm are left alone
(LYCD uses them as lot sales).

Two uses:
  * `python scripts/berks2/built_after_sale.py` adds BUILT_AFTER_SALE to the CAMA master, which
    settings.json's valid_sale excludes on the next full pipeline rebuild;
  * `land_sale_mask(sales)` lets the scorecard leave these sales out of the published ratio study
    without rebuilding the models (retraining without them was tested and did not change
    commercial values; see report section 6).
"""
import os
import sys

import numpy as np
import pandas as pd

_HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(_HERE, "..", ".."))
MASTER = os.path.join(REPO, "notebooks/pipeline/data/us-pa-berks2/in/berks-assessment-cama-master.csv")
CLASSES = {"C", "I", "A"}


def built_after_sale(saledt: pd.Series, yrblt: pd.Series, cls: pd.Series) -> pd.Series:
    """'1' where class is C/I/A and the building's year built is after the sale year, else '0'."""
    sale_year = pd.to_datetime(saledt, errors="coerce", format="mixed").dt.year
    year_built = pd.to_numeric(yrblt, errors="coerce")
    flag = cls.astype(str).str.strip().isin(CLASSES) & (year_built > sale_year)
    return pd.Series(np.where(flag.fillna(False), "1", "0"), index=saledt.index)


def land_sale_mask(sales: pd.DataFrame, master_path: str = MASTER) -> pd.Series:
    """True for sales (columns key, sale_date) matching a flagged master sale on parcel and day."""
    m = pd.read_csv(master_path, dtype=str, keep_default_na=False,
                    usecols=["JOINPIN", "SALEDT", "COM_YRBLT", "CLASS"])
    m = m[built_after_sale(m.SALEDT, m.COM_YRBLT, m.CLASS).eq("1")]
    day = pd.to_datetime(m.SALEDT, errors="coerce", format="mixed").dt.strftime("%Y-%m-%d")
    flagged = set(m.JOINPIN + "|" + day)
    sday = pd.to_datetime(sales.sale_date, errors="coerce").dt.strftime("%Y-%m-%d")
    return (sales.key.astype(str) + "|" + sday).isin(flagged)


if __name__ == "__main__":
    df = pd.read_csv(MASTER, dtype=str, keep_default_na=False)
    df["BUILT_AFTER_SALE"] = built_after_sale(df["SALEDT"], df["COM_YRBLT"], df["CLASS"])
    df.to_csv(MASTER, index=False)
    hit = df["BUILT_AFTER_SALE"] == "1"
    recent = pd.to_datetime(df["SALEDT"], errors="coerce", format="mixed") >= "2021-01-01"
    print(f"BUILT_AFTER_SALE=1 for {hit.sum():,} sales ({(hit & recent).sum():,} in 2021+)", file=sys.stdout)
