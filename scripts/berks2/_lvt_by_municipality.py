"""Pure-LVT (S4L) bill change by municipality, for the LVT summary.

Reads out/lvt/parcel-bills.parquet (run _lvt_shift.py first). Per municipality, over
taxable parcels with a bill today: parcels, median % change, share paying less, and for
approved homesteads the median bill today, under S4L and the median $ change.

Output: out/lvt/lvt-by-municipality.csv
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)

import pandas as pd

BASE = "notebooks/pipeline/data/us-pa-berks2"
b = pd.read_parquet(f"{BASE}/out/lvt/parcel-bills.parquet")
b = b[b.model_group.ne("exempt") & b.bill_S0.gt(0)].copy()
b["pct"] = (b.bill_S4L - b.bill_S0) / b.bill_S0 * 100
b["d"] = b.bill_S4L - b.bill_S0
hs = b[b.hs.eq("homestead")]
t = b.groupby("muni").agg(parcels=("pct", "size"), median_pct=("pct", "median"),
                          share_less=("d", lambda s: (s < 0).mean() * 100))
h = hs.groupby("muni").agg(homesteads=("pct", "size"), hs_today=("bill_S0", "median"),
                           hs_s4l=("bill_S4L", "median"), hs_change=("d", "median"),
                           hs_pct=("pct", "median"))
t = t.join(h).sort_values("parcels", ascending=False).round(1)
t.to_csv(f"{BASE}/out/lvt/lvt-by-municipality.csv")
print(t.to_string())
print(f"\n{len(t)} municipalities; median % change ranges {t.median_pct.min()} to "
      f"{t.median_pct.max()}; homestead median $ change {t.hs_change.min()} to "
      f"{t.hs_change.max()}; {int((t.hs_change < 0).sum())} of {t.hs_change.notna().sum()} "
      f"municipalities' median homestead pays less")
