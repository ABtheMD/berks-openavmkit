"""Shared pure-LVT re-solve on out/lvt/parcel-bills.parquet (no LVTShift needed).

pure_lvt(b, land) reproduces _lvt_shift.py's S4L bills when land = b.land_L: county,
each school district and each municipality raise today's gross levy from land only,
Clean & Green parcels keep today's bill, and each homestead's relief is credited against
its school tax (capped at it).
"""
import numpy as np
import pandas as pd

COUNTY_MILLS = 9.0130


def load_bills(base):
    b = pd.read_parquet(f"{base}/out/lvt/parcel-bills.parquet")
    b = b[b.model_group.ne("exempt")].copy()
    b["cg"] = b.cg_lens.eq("clean&green")
    return b


def pure_lvt(b, land):
    parts = {}
    for name, grp, mills in [("county", pd.Series("county", index=b.index),
                              pd.Series(COUNTY_MILLS, index=b.index)),
                             ("school", b.school_district, b.school_mills),
                             ("muni", b.muni, b.muni_mills)]:
        bill = pd.Series(0.0, index=b.index)
        cur = b.assr_market_value * mills / 1000
        for _, idx in grp.groupby(grp).groups.items():
            ex = b.loc[idx, "cg"]
            l = land[idx].where(~ex, 0.0)
            R = cur[idx][~ex].sum()
            bill[idx] += np.where(ex, cur[idx], R * l / l.sum() if l.sum() > 0 else 0.0)
        parts[name] = bill
    credit = np.minimum(b.hs_relief, parts["school"])
    return parts["county"] + parts["school"] + parts["muni"] - credit


def lens_medians(b, bill):
    """Median % change against today (S0) per lens, over parcels with a bill today."""
    ok = b.bill_S0 > 0
    pct = (bill - b.bill_S0) / b.bill_S0 * 100
    lenses = {"SVI Q5": b.svi_q.eq("Q5 most vuln"), "Reading SD": b.reading.eq("Reading SD"),
              "homestead": b.hs.eq("homestead"), "residential": b.model_group.eq("residential"),
              "commercial": b.model_group.eq("commercial"),
              "industrial": b.model_group.eq("industrial"),
              "apartment": b.model_group.eq("apartment")}
    return {k: round(float(pct[ok & m].median()), 1) for k, m in lenses.items()}
