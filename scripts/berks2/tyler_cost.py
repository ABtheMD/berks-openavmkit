"""Tyler 2022 (Beaver County) cost tables applied to the Berks commercial file.

Shared by the commercial land check (`_ci_land_residual.py`, report section 5b) and the
exempt values (`_exempt_cost.py`, section 5c). Prices every building section in the Berks
CAMA commercial file and its yard items, and depreciates them by age.

Simplifications (see report section 5b): one frame class (CONSTR 2, average of the frame
types) because Berks structure codes don't map to Tyler's; exterior wall priced by wall
area per floor area against a 10,000 sq ft, 14 ft reference; interior component
adjustments ignored; percent good from Tyler's AVCDU chart by actual age (no effective
age); yard items priced where their code is in Tyler's table.

Paths are repo-relative: callers chdir to the repo root first.
"""
import numpy as np
import pandas as pd

import _lycd_land as L

B = L.BASE
TY = f"{B}/in/beaver-county-reassessment-response/Cost_analysis_setup"
YEAR = 2026
_T: dict = {}


def _tables() -> dict:
    """Tyler's cost and depreciation tables, read once."""
    if not _T:
        x = f"{TY}/Beaver_cost_tables.xlsx"
        ci = pd.read_excel(x, "CINTEXT", dtype={"USE": str})
        _T["base_rate"] = ci.set_index(ci["USE"].str.zfill(3))["BASE"].astype(float)
        cb = pd.read_excel(x, "CIBASE", dtype={"BASIC": str, "CONSTR": str})
        cb = cb[cb.BASIC.isin([f"{i:02d}" for i in range(1, 9)]) & cb.CONSTR.eq("2")
                & cb.RATE.gt(0)]
        _T["frame"] = cb.groupby("LVL")["RATE"].mean()                 # B / F / U
        ce = pd.read_excel(x, "CIEXT", dtype={"EXTWALL": str, "BASIC": str})
        _T["ext"] = ce[ce.RATE.gt(0)].groupby("EXTWALL")["RATE"].mean()
        _T["oby"] = pd.read_excel(x, "RCOBY", dtype={"CODE": str}).set_index("CODE")
        dep = pd.read_excel(f"{TY}/DEPRT_(OBY).xlsx", "Chart_OBY_(AVCDU)")
        dep.columns = [str(c) for c in dep.columns]
        _T["dep"] = dep[dep.AGE.lt(999)].set_index("AGE")
    return _T


def pct_good(age, chart, default_chart: str):
    """Percent good (0-1) by age from Tyler's AVCDU chart; unknown age counts as 50."""
    dep = _tables()["dep"]
    a = np.clip(np.nan_to_num(np.asarray(age, dtype=float), nan=50.0), 0, dep.index.max())
    col = dep[str(chart)] if str(chart) in dep.columns else dep[default_chart]
    return np.interp(a, col.index.values, col.values) / 100.0


def floor_no(s):
    s = s.astype(str).str.strip().str.upper()
    n = pd.to_numeric(s.str.replace("B", "", regex=False), errors="coerce")
    return np.where(s.str.startswith("B"), 1 - n, n)  # B1 -> 0, B2 -> -1, 1 -> 1


def building_costs(chart: str) -> tuple[pd.DataFrame, dict]:
    """Replacement cost new (rcn) and depreciated (rcnld) per parcel key.

    Returns (cost, stats): cost has columns rcn, rcnld (buildings), yard_rcn, yard_rcnld
    and rcnld_all (buildings + yard items), indexed by key; stats has the share of
    building sections and yard items whose code Tyler prices.
    """
    t = _tables()
    stats = {}
    cols = (["JOINPIN", "CARD", "CLASS", "YRBLT"]
            + [f"{p}{i}" for p in ["FLRFROM", "FLRTO", "AREA", "USETYPE", "WALLHGT", "EXTWALL"]
               for i in range(1, 9)]
            + [f"{p}{i}" for p in ["CODE", "UNITS", "MEASW", "MEASL", "YRBLT"] for i in range(1, 7)])
    cama = pd.read_csv(f"{B}/in/berks-assessment-cama-commercial-file.csv", dtype=str, usecols=cols)
    cama = cama[cama["USETYPE1"].notna() | cama["CODE1"].notna()].copy()
    cama["key"] = cama["JOINPIN"]
    cama["age"] = YEAR - pd.to_numeric(cama["YRBLT"], errors="coerce")

    # ------------------------------------------------------------ building sections
    sec = pd.concat([cama[["key", "CARD", "age", f"FLRFROM{i}", f"FLRTO{i}", f"AREA{i}",
                           f"USETYPE{i}", f"WALLHGT{i}", f"EXTWALL{i}"]]
                     .set_axis(["key", "card", "age", "ffrom", "fto", "area", "use", "wall_h",
                                "ext"], axis=1) for i in range(1, 9)])
    sec = sec.dropna(subset=["use"])
    sec["area"] = pd.to_numeric(sec["area"], errors="coerce")
    sec = sec[sec["area"].gt(0)].copy()
    sec["f0"] = floor_no(sec["ffrom"])
    sec["f1"] = floor_no(sec["fto"])
    sec["f1"] = np.where(np.isnan(sec["f1"]), sec["f0"], sec["f1"])
    sec["f0"] = np.nan_to_num(sec["f0"], nan=1.0)
    sec["f1"] = np.maximum(np.nan_to_num(sec["f1"], nan=1.0), sec["f0"])
    sec["n_b"] = np.clip(np.minimum(sec.f1, 0) - sec.f0 + 1, 0, None).where(sec.f0 <= 0, 0)
    sec["n_f"] = ((sec.f0 <= 1) & (sec.f1 >= 1)).astype(float)
    sec["n_u"] = np.clip(sec.f1 - np.maximum(sec.f0, 2) + 1, 0, None)
    use = sec["use"].astype(str).str.zfill(3)
    sec["base"] = use.map(t["base_rate"])
    stats["section_use_coverage"] = round(float(sec["base"].notna().mean()), 3)
    sec["base"] = sec["base"].fillna(t["base_rate"].median())
    h = pd.to_numeric(sec["wall_h"], errors="coerce").fillna(12).clip(6, 40)
    wall_factor = np.clip((4 * h / np.sqrt(sec["area"])) / (4 * 14 / np.sqrt(10_000)), 0.3, 3.0)
    ext = sec["ext"].astype(str).str.zfill(2).map(t["ext"]).fillna(0.0) * wall_factor
    fr = t["frame"]
    sec["rcn"] = sec["area"] * (
        sec.n_b * (sec.base + fr["B"])
        + sec.n_f * (sec.base + fr["F"] + ext)
        + sec.n_u * (sec.base + fr["U"] + ext))
    sec["rcnld"] = sec["rcn"] * pct_good(sec["age"], chart, chart)
    bldg = sec.groupby("key")[["rcn", "rcnld"]].sum()

    # ------------------------------------------------------------------- yard items
    oby = pd.concat([cama[["key", f"CODE{i}", f"UNITS{i}", f"MEASW{i}", f"MEASL{i}", f"YRBLT{i}"]]
                     .set_axis(["key", "code", "units", "w", "l", "yr"], axis=1) for i in range(1, 7)])
    oby = oby.dropna(subset=["code"])
    oby = oby.join(t["oby"][["UNITS", "R1", "R2", "R3", "DEPRT"]], on="code", rsuffix="_t")
    stats["yard_item_coverage"] = round(float(oby["R3"].notna().mean()), 3)
    n = pd.to_numeric(oby["units"], errors="coerce").fillna(1)
    size = (pd.to_numeric(oby["w"], errors="coerce").fillna(1)
            * pd.to_numeric(oby["l"], errors="coerce").fillna(0))
    r1, r2, r3 = (pd.to_numeric(oby[c], errors="coerce").fillna(0) for c in ["R1", "R2", "R3"])
    per_unit = pd.to_numeric(oby["UNITS"], errors="coerce").eq(4)  # priced per item
    oby["rcn"] = np.where(per_unit, r3 * size.clip(lower=1),
                          n * (r1 + r2 * np.sqrt(size) + r3 * size)).astype(float)
    oby.loc[oby["R3"].isna(), "rcn"] = 0.0
    oby_age = YEAR - pd.to_numeric(oby["yr"], errors="coerce")
    oby["rcnld"] = [r * pct_good([a], c if pd.notna(c) else chart, chart)[0]
                    for r, a, c in zip(oby["rcn"], oby_age, oby["DEPRT"])]
    yard = oby.groupby("key")[["rcn", "rcnld"]].sum().add_prefix("yard_")
    cost = bldg.join(yard, how="outer").fillna(0.0)
    cost["rcnld_all"] = cost["rcnld"] + cost["yard_rcnld"]
    return cost, stats
