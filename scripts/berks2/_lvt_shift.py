"""Revenue-neutral LVT shift simulation for Berks County (us-pa-berks2).

Engine: LVTShift (github.com/gregmiller00/LVTShift, local clone beside this repo, or set LVTSHIFT_PATH)
-- model_split_rate_tax / model_full_building_abatement solve revenue-neutral rates per
taxing jurisdiction; Act 319 clean & green parcels are held out of the solve via the
library's exclude_mask (bills unchanged), with one sensitivity scenario including them.
County-wide companion to LVTShift/cities/reading/model.ipynb (city full-stack model).
Design doc: docs/superpowers/specs/2026-08-05-berks2-lvt-shift-design.md

Value basis:
  assessed : the 1994 base-year roll (assr_market_value = assr_land + assr_impr)
  modeled  : v6 sales ensemble (residential/farm) + income-approach final roll
             (commercial/industrial/apartment); non-positive/missing predictions
             fall back to assessed / CLR (0.321)

Land split: assessor land fraction applied to modeled value (openavmkit emits no
modeled land decomposition). Vacant parcels forced to land fraction 1.0.

Scenarios, all revenue-neutral PER JURISDICTION (county levy county-wide, each
school levy within its district, each municipal levy within its municipality;
bill = county + school + municipal components):
  S0   assessed, current mills          (status quo baseline)
  S1   modeled,  1:1  (reassessment only -- isolates stale-roll effects)
  S2   modeled,  2:1  | S3 modeled, 5:1 | S4 modeled, land only (pure LVT)
  S4cg modeled,  land only, clean & green NOT held out (sensitivity)
  S5a  assessed, 2:1  | S5b assessed, 5:1 | S5c assessed, land only
       (implementable without reassessment)
  S3v/S4v  vacant-sale model land shares (residential+farm), 5:1 / pure LVT
  S4k  calibrated Kolbe-Yatchew land (residential), pure LVT
  S4L  LYCD land (residential+farm, _lycd_land.py): improved land at s_imp, vacant
       residential+farm parcels valued at their LYCD land (s_vac), pure LVT
  S4Ls as S4L but vacant parcels keep the old modeled value (isolates the land split)

Millage: county 9.0130 (official 2026, per the Reading model's budget-validated
constants) + school FY2025-26 (PDE) + municipal 2026 (county rate sheet
in/ref/berks-2026-millage-by-taxdist.csv, joined by CAMA TAXDIST; added
2026-12-16). Set MUNI=0 in the environment for the old school+county stack.
Homestead exclusions (Act 1): each approved homestead gets its district's PDE
2025-26 estimated school-tax relief per homestead (in/ref/homestead-2026/) as a
fixed credit against its school tax, capped at that tax, in S0 and every
scenario (the state pays it, so levies are solved on gross tax; added
2026-12-16). HS=0 turns it off. Municipal homestead exclusions are not modeled.

Run from repo root:
  python scripts/berks2/_lvt_shift.py
Outputs: out/lvt/parcel-bills.parquet, out/lvt/lycd-lens-summary.csv
(S4 / S4v / S4k / S4L / S4Ls equity lenses, cited by reports/berks2-lycd-land-2026-12.md)
+ printed report tables.
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import sys
import os
import numpy as np
import pandas as pd

sys.path.insert(0, os.environ.get("LVTSHIFT_PATH", os.path.abspath(os.path.join("..", "LVTShift"))))
from lvt.lvt_utils import (
    model_split_rate_tax,
    model_full_building_abatement,
    calculate_category_tax_summary,
    print_category_tax_summary,
)

BASE = "notebooks/pipeline/data/us-pa-berks2"
CLR = 0.321
COUNTY_MILLS = 9.0130  # official 2026 (Reading model provenance); 2025 was 7.657
SCHOOL_MILLS = {  # official SCHDIST codes x PDE FY2025-26 mills (see _income_approach.py)
    "01": 51.3000, "02": 32.6900, "03": 36.9794, "04": 35.8681, "05": 34.2450,
    "06": 37.0024, "07": 36.4090, "08": 33.1200, "09": 26.9600, "10": 32.2428,
    "11": 38.4060, "12": 32.1338, "13": 28.8081, "14": 27.8200, "15": 25.7500,
    "16": 30.0990, "17": 31.8000, "18": 35.3653, "19": 17.9300, "20": 20.5224,
}
MED_MILLS = float(np.median(list(SCHOOL_MILLS.values())))

SCENARIOS = {  # id -> (basis, land:impr ratio | 'lvt', hold out clean&green?)
    "S1": ("model", 1.0, True), "S2": ("model", 2.0, True),
    "S3": ("model", 5.0, True), "S4": ("model", "lvt", True),
    "S4cg": ("model", "lvt", False),
    "S5a": ("assessed", 2.0, True), "S5b": ("assessed", 5.0, True),
    "S5c": ("assessed", "lvt", True),
    # land-basis sensitivity: vacant-sale model land shares (residential+farm)
    # instead of assessor fractions; other groups keep the assessor fraction
    "S3v": ("model_v", 5.0, True), "S4v": ("model_v", "lvt", True),
    # robustness: calibrated Kolbe-Yatchew land for residential (see _ky_land.py),
    # farm keeps the vacant-model share, others the assessor fraction
    "S4k": ("model_k", "lvt", True),
    # LYCD land (_lycd_land.py, 2026-12-14): residential+farm improved land at s_imp,
    # vacant residential+farm valued at their LYCD land (s_vac); S4Ls = same split but
    # vacant parcels keep the old modeled value (isolates the land-split effect)
    "S4L": ("model_L", "lvt", True),
    "S4Ls": ("model_Ls", "lvt", True),
}

# ------------------------------------------------------------------- load data
uni = pd.read_parquet(
    f"{BASE}/out/look/1-assemble-universe.parquet",
    columns=["key", "model_group", "assr_land_value", "assr_impr_value",
             "assr_market_value", "school_district", "city", "svi_overall",
             "homestead", "clean_green", "is_vacant",
             "bldg_area_finished_sqft"]).set_index("key")
uni["model_group"] = uni["model_group"].fillna("UNKNOWN")

# modeled market value: ensemble for residential/farm/exempt, income final roll
# for the thin-sale classes, assessed/CLR for UNKNOWN and any bad prediction
mv = pd.Series(np.nan, index=uni.index, name="mv")
for g in ["residential", "farm", "exempt"]:
    p = pd.read_parquet(f"{BASE}/out/models/{g}/main/ensemble/pred_universe.parquet",
                        columns=["key", "prediction"]).set_index("key")["prediction"]
    mv.loc[mv.index.intersection(p.index)] = p
roll = pd.read_parquet(f"{BASE}/out/income/final-thin-sale-values.parquet",
                       columns=["key", "final_value"]).set_index("key")["final_value"]
mv.loc[mv.index.intersection(roll.index)] = roll

fallback = ~(mv > 0)
mv[fallback] = uni.loc[fallback, "assr_market_value"] / CLR
mv[~(mv > 0)] = 0.0  # zero-assessed oddities: untaxed today, untaxed in sim
uni["mv"] = mv
print("modeled-value fallbacks to assessed/CLR by group:")
print(uni.loc[fallback & uni["assr_market_value"].gt(0), "model_group"]
      .value_counts().to_string())

# ------------------------------------------------------- land fraction & split
lf = np.where(uni["assr_market_value"] > 0,
              uni["assr_land_value"] / uni["assr_market_value"], np.nan)
lf = pd.Series(np.clip(lf, 0, 1), index=uni.index)
# assessor split is degenerate on improved stock when it puts 100% of value on
# land (e.g. 1 Deka Rd: 689k sqft plant at impr=$0) or 100% on improvements
# (condo-style land=$0): treat as unallocated and fill with peer medians below
improved = uni["bldg_area_finished_sqft"].fillna(0).gt(0)
degenerate = improved & (lf.le(0) | lf.ge(1))
print(f"degenerate assessor splits on improved parcels (filled with peer "
      f"median): {degenerate.sum()}")
lf[degenerate] = np.nan
lf[uni["is_vacant"].astype(bool)] = 1.0
med_gd = lf.groupby([uni["model_group"], uni["school_district"]]).transform("median")
med_g = lf.groupby(uni["model_group"]).transform("median")
uni["land_frac"] = lf.fillna(med_gd).fillna(med_g).fillna(lf.median())
uni["land_m"] = uni["mv"] * uni["land_frac"]
uni["impr_m"] = uni["mv"] - uni["land_m"]
zero_land_improved = (~uni["is_vacant"].astype(bool) & uni["mv"].gt(0)
                      & ~uni["land_m"].gt(0)).sum()
print(f"improved parcels with assessor land=0 (pay ~nothing under pure LVT): "
      f"{zero_land_improved}")

# alternative land basis: openavmkit vacant-sale land models (residential+farm
# only -- the groups with enough vacant sales), land share = vacant ensemble /
# main ensemble, clipped to [0,1]; all other parcels keep the assessor fraction
lfv = pd.Series(np.nan, index=uni.index)
for g in ["residential", "farm"]:
    vac = pd.read_parquet(f"{BASE}/out/models/{g}/vacant/ensemble/pred_universe.parquet",
                          columns=["key", "prediction"]).set_index("key")["prediction"]
    main = pd.read_parquet(f"{BASE}/out/models/{g}/main/ensemble/pred_universe.parquet",
                           columns=["key", "prediction"]).set_index("key")["prediction"]
    share = (vac / main).where(vac.gt(0) & main.gt(0)).clip(0, 1)
    lfv.loc[lfv.index.intersection(share.index)] = share
lfv[uni["is_vacant"].astype(bool)] = 1.0
covered = lfv.notna() & uni["model_group"].isin(["residential", "farm"])
uni["land_frac_v"] = lfv.fillna(uni["land_frac"])
uni["land_v"] = uni["mv"] * uni["land_frac_v"]
uni["impr_v"] = uni["mv"] - uni["land_v"]
print(f"vacant-model land shares applied to {covered.sum()} residential/farm "
      f"parcels; aggregate land share {uni['land_v'].sum() / uni['mv'].sum():.3f} "
      f"vs assessor-fraction {uni['land_m'].sum() / uni['mv'].sum():.3f}")

# third basis: calibrated Kolbe-Yatchew land values for residential (validated
# 2nd-best behind the vacant models on held-out vacant sales; _ky_land.py)
ky = pd.read_parquet(f"{BASE}/out/land/ky-residential-cal.parquet").set_index(
    "key")["land_value"]
lfk = (ky / uni["mv"]).where(ky.gt(0) & uni["mv"].gt(0)).clip(0, 1)
lfk[~uni["model_group"].eq("residential")] = np.nan
lfk[uni["is_vacant"].astype(bool) & uni["model_group"].eq("residential")] = 1.0
uni["land_frac_k"] = lfk.fillna(uni["land_frac_v"])
uni["land_k"] = uni["mv"] * uni["land_frac_k"]
uni["impr_k"] = uni["mv"] - uni["land_k"]
print(f"KY-calibrated land shares applied to {lfk.notna().sum()} residential "
      f"parcels; aggregate land share {uni['land_k'].sum() / uni['mv'].sum():.3f}")

# fourth basis: LYCD land for residential + farm (see _lycd_land.py / lycd_core.py)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from lycd_core import split_land  # noqa: E402
_ly = pd.read_parquet(f"{BASE}/out/land/lycd-land.parquet").set_index("key")
# LYCD priced vacant parcels at s_vac and improved at s_imp: a stale file would price a
# newly vacant parcel at the improved-lot share, so stop if vacancy flags disagree
_stale = (_ly["is_vacant"].astype(bool)
          != uni["is_vacant"].astype(bool).reindex(_ly.index)).sum()
if _stale:
    raise SystemExit(f"lycd-land.parquet disagrees with the universe on vacancy for "
                     f"{_stale} parcels: re-run _lycd_land.py first")
lyv = _ly["land_value"].reindex(uni.index)
in_l = uni["model_group"].isin(["residential", "farm"]) & lyv.gt(0) & uni["mv"].gt(0)
vac_l = in_l & uni["is_vacant"].astype(bool)
imp_l = in_l & ~uni["is_vacant"].astype(bool)
land_c, impr_c = split_land(uni["mv"], lyv)
uni["land_L"] = np.where(vac_l, lyv, np.where(imp_l, land_c, uni["land_v"]))
uni["impr_L"] = np.where(vac_l, 0.0, np.where(imp_l, impr_c, uni["impr_v"]))
uni["land_Ls"] = np.where(vac_l, uni["mv"], uni["land_L"])
uni["impr_Ls"] = np.where(vac_l, 0.0, uni["impr_L"])
print(f"LYCD land applied to {int(imp_l.sum())} improved + {int(vac_l.sum())} vacant "
      f"residential/farm parcels; aggregate land share (S4L basis) "
      f"{uni['land_L'].sum() / (uni['land_L'] + uni['impr_L']).sum():.3f}")
_nc = vac_l & ~uni["clean_green"].notna()
print(f"vacant residential+farm tax base (non-C&G): LYCD ${uni.loc[_nc, 'land_L'].sum()/1e6:,.0f}M "
      f"vs old modeled ${uni.loc[_nc, 'mv'].sum()/1e6:,.0f}M")

# --------------------------------------------------------------- current bills
uni["school_mills"] = uni["school_district"].map(SCHOOL_MILLS).fillna(MED_MILLS)
# municipal mills by tax district (county 2026 rate sheet); every parcel joins
MUNI = os.environ.get("MUNI", "1") != "0"
_rate = pd.read_csv(f"{BASE}/in/ref/berks-2026-millage-by-taxdist.csv", dtype={"taxdist": str})
_td = pd.read_csv(f"{BASE}/in/berks-assessment-cama-master.csv", usecols=["JOINPIN", "TAXDIST"],
                  dtype=str).drop_duplicates("JOINPIN").set_index("JOINPIN")["TAXDIST"]
uni["taxdist"] = uni.index.map(_td.str.strip().str.zfill(2))
_r = _rate.set_index("taxdist")
uni["muni"] = uni["taxdist"].map(_r["municipality"])
uni["muni_mills"] = uni["taxdist"].map(_r["muni_mills"]) if MUNI else 0.0
assert uni["muni"].notna().all(), "parcels without a TAXDIST rate row"
assert _rate.groupby("municipality")["muni_mills"].nunique().eq(1).all()  # one rate per muni
print(f"municipal mills: {uni['muni'].nunique()} municipalities, median "
      f"{uni['muni_mills'].median():.2f} mills" + ("" if MUNI else " (MUNI=0: excluded)"))
uni["cg"] = uni["clean_green"].notna()
tax = uni["model_group"].ne("exempt")
# homestead relief (Act 1): PDE 2025-26 estimated $ per approved homestead, by district
HS = os.environ.get("HS", "1") != "0"
SD_AUN = {"01": 114060503, "02": 114060753, "03": 114060853, "04": 114061103,
          "05": 114061503, "06": 114062003, "07": 114062503, "08": 114063003,
          "09": 114063503, "10": 114064003, "11": 114065503, "12": 114066503,
          "13": 123468603, "14": 114067503, "15": 114068003, "16": 114068103,
          "17": 114069103, "18": 114069353, "19": 114067002, "20": 113361303}
_ptr = pd.read_excel(f"{BASE}/in/ref/homestead-2026/pde-2025-26-esttaxreliefperhs.xlsx",
                     header=None, skiprows=1)
_ptr = _ptr[pd.to_numeric(_ptr[0], errors="coerce").notna()]  # drop notes / blank rows
_relief = pd.Series(pd.to_numeric(_ptr[5]).values, index=_ptr[0].astype("int64").values)
assert _relief.index.is_unique, "duplicate AUN in PDE relief file"
assert all(a in _relief.index for a in SD_AUN.values()), "district missing from PDE file"
uni["is_hs"] = uni["homestead"].astype(str).str.startswith("ACCEPTED") & tax
uni["hs_relief"] = (pd.Series(np.where(uni["is_hs"], uni["school_district"].map(SD_AUN)
                                       .map(_relief), 0.0), index=uni.index).fillna(0.0)
                    if HS else 0.0)
uni["gross_S0"] = np.where(
    tax, uni["assr_market_value"] * (uni["school_mills"] + COUNTY_MILLS
                                     + uni["muni_mills"]) / 1000.0, 0.0)
_sch0 = np.where(tax, uni["assr_market_value"] * uni["school_mills"] / 1000.0, 0.0)
uni["bill_S0"] = uni["gross_S0"] - np.minimum(uni["hs_relief"], _sch0)
print(f"homestead relief: {int(uni['is_hs'].sum())} homesteads, "
      f"${np.minimum(uni['hs_relief'], _sch0).sum():,.0f} credited in S0"
      + ("" if HS else " (HS=0: excluded)"))

# ------------------------------------------------- per-jurisdiction LVT solves
def solve_levy(sub, mills, land_col, impr_col, ratio, holdout_cg):
    """Revenue-neutral solve for one levy on `sub`; returns new_tax per parcel."""
    sub = sub.copy()
    sub["current_tax"] = sub["assr_market_value"] * mills / 1000.0
    excl = sub["cg"] if holdout_cg else None
    if ratio == "lvt":
        _, _, out = model_full_building_abatement(
            sub, land_col, impr_col, sub["current_tax"].sum(),
            abatement_percentage=1.0, exclude_mask=excl)
    else:
        _, _, _, out = model_split_rate_tax(
            sub, land_col, impr_col, sub["current_tax"].sum(),
            land_improvement_ratio=ratio, exclude_mask=excl)
    return out["new_tax"]

taxable = uni[tax].copy()
for sid, (basis, ratio, holdout_cg) in SCENARIOS.items():
    land_col, impr_col = {"model": ("land_m", "impr_m"),
                          "model_v": ("land_v", "impr_v"),
                          "model_k": ("land_k", "impr_k"),
                          "model_L": ("land_L", "impr_L"),
                          "model_Ls": ("land_Ls", "impr_Ls"),
                          "assessed": ("assr_land_value", "assr_impr_value")}[basis]
    bills = solve_levy(taxable, COUNTY_MILLS, land_col, impr_col, ratio, holdout_cg)
    sch = pd.Series(0.0, index=taxable.index)
    for sd, sub in taxable.groupby("school_district"):
        sch = sch.add(solve_levy(sub, SCHOOL_MILLS.get(sd, MED_MILLS),
                                 land_col, impr_col, ratio, holdout_cg),
                      fill_value=0.0)
    bills = bills.add(sch, fill_value=0.0)
    for mu, sub in taxable.groupby("muni"):
        mm = float(sub["muni_mills"].iloc[0])
        if mm > 0:
            bills = bills.add(solve_levy(sub, mm, land_col, impr_col, ratio, holdout_cg),
                              fill_value=0.0)
    drift = bills.sum() / uni["gross_S0"].sum() - 1
    assert abs(drift) < 1e-6, (sid, drift)  # revenue neutrality (gross, before relief)
    credit = np.minimum(uni.loc[taxable.index, "hs_relief"], sch.reindex(taxable.index))
    uni[f"bill_{sid}"] = (bills - credit).reindex(uni.index).fillna(0.0)
    uni[f"relief_{sid}"] = credit.reindex(uni.index).fillna(0.0)

# ---------------------------------------------------------------------- lenses
uni["reading"] = np.where(uni["school_district"].eq("19"), "Reading SD", "rest of county")
uni["svi_q"] = pd.qcut(uni["svi_overall"], 5,
                       labels=["Q1 least vuln", "Q2", "Q3", "Q4", "Q5 most vuln"])
uni["hs"] = np.where(uni["homestead"].astype(str).str.startswith("ACCEPTED"),
                     "homestead", "non-homestead")
tf = pd.read_parquet(f"{BASE}/out/income/tenant-flags.parquet").set_index("key")
uni["tenant"] = np.where(uni.index.isin(tf.index[tf["tenant_flag"].astype(bool)]),
                         "tenant-occupied", "other")
uni["cg_lens"] = np.where(uni["cg"], "clean&green", "not enrolled")
uni["vac"] = np.where(uni["is_vacant"].astype(bool), "vacant", "improved")
lsd = uni.loc[tax & uni["mv"].gt(0), "land_frac"]
uni["land_decile"] = pd.qcut(lsd.rank(method="first"), 10,
                             labels=[f"D{i}" for i in range(1, 11)])

# -------------------------------------------------------------------- reports
scen_ids = list(SCENARIOS)
sub = uni[tax & uni["bill_S0"].gt(0)].copy()   # % change defined only where S0>0
newly = uni[tax & ~uni["bill_S0"].gt(0) & uni["mv"].gt(0)]
print(f"\nsim universe: {tax.sum()} taxable | {len(sub)} with S0>0 | "
      f"{len(newly)} newly taxed under market scenarios (assessed 0, modeled >0)")
print(f"S0 revenue ({'county+school+municipal' if MUNI else 'school+county'}): "
      f"${uni['gross_S0'].sum():,.0f} gross (all scenarios match within 1e-6), "
      f"${uni['bill_S0'].sum():,.0f} after homestead relief")
for _sid in scen_ids:
    print(f"  {_sid}: relief credited ${uni[f'relief_{_sid}'].sum():,.0f}, "
          f"net ${uni[f'bill_{_sid}'].sum():,.0f}")

for sid in scen_ids:
    sub[f"d_{sid}"] = sub[f"bill_{sid}"] - sub["bill_S0"]
    sub[f"p_{sid}"] = sub[f"d_{sid}"] / sub["bill_S0"] * 100

# library-standard class impact table for the headline scenario (pure LVT)
sub["current_tax"] = sub["bill_S0"]
sub["new_tax"] = sub["bill_S4"]
cat = calculate_category_tax_summary(sub.reset_index(), category_col="model_group",
                                     current_tax_col="current_tax",
                                     new_tax_col="new_tax")
print_category_tax_summary(cat, title="Berks County -- pure LVT (S4) vs status quo, "
                                      + ("county+school+municipal" if MUNI else
                                         "school+county stack"))


def lens_table(col, min_n=25):
    rows = []
    for val, g in sub.groupby(col, observed=True):
        if len(g) < min_n:
            continue
        row = {"lens": str(val), "n": len(g),
               "S0 med bill": g["bill_S0"].median(),
               "S0 eff%mv": (g["bill_S0"] / g["mv"] * 100).median()}
        for sid in scen_ids:
            row[f"{sid} med%"] = g[f"p_{sid}"].median()
            row[f"{sid} win%"] = (g[f"d_{sid}"] < 0).mean() * 100
        rows.append(row)
    return pd.DataFrame(rows).set_index("lens")


pd.options.display.float_format = "{:,.1f}".format
pd.options.display.width = 250
for col, title in [("model_group", "MODEL GROUP"), ("reading", "READING VS REST"),
                   ("svi_q", "SVI QUINTILE"), ("hs", "HOMESTEAD"),
                   ("tenant", "TENANT-OCCUPIED"), ("cg_lens", "CLEAN & GREEN"),
                   ("vac", "VACANT"), ("land_decile", "LAND-SHARE DECILE")]:
    print(f"\n=== {title} (median %change vs S0 | share paying less) " + "=" * 20)
    print(lens_table(col).to_string())

print("\n=== MUNICIPALITY: biggest median moves under pure LVT (S4), n>=100 ===")
mt = lens_table("city", min_n=100)[["n", "S0 med bill", "S0 eff%mv",
                                    "S1 med%", "S4 med%", "S4 win%"]]
print(pd.concat([mt.nsmallest(12, "S4 med%"), mt.nlargest(12, "S4 med%")]).to_string())

print("\n=== NET $ SHIFT BY GROUP (sum of bill change, S0>0 parcels, $M) ===")
net = sub.groupby("model_group")[[f"d_{s}" for s in scen_ids]].sum()
print((net / 1e6).rename(columns=lambda c: c[2:]).to_string())

# ------------------------------------------------------------------------ save
os.makedirs(f"{BASE}/out/lvt", exist_ok=True)
keep = (["model_group", "city", "school_district", "reading", "svi_q", "hs",
         "tenant", "cg_lens", "vac", "land_decile", "mv", "land_frac",
         "land_frac_v", "land_frac_k", "land_L", "impr_L", "land_Ls", "impr_Ls",
         "assr_market_value", "assr_land_value", "taxdist", "muni", "school_mills",
         "muni_mills", "hs_relief", "gross_S0"] +
        [f"bill_{s}" for s in ["S0"] + scen_ids])
uni.reset_index()[["key"] + keep].to_parquet(f"{BASE}/out/lvt/parcel-bills.parquet")
print(f"\nwrote {BASE}/out/lvt/parcel-bills.parquet")

# compact LYCD comparison table: median % change vs S0 (share paying less), taxable
# parcels with S0 > 0, for the land-basis scenarios side by side
_cmp = ["S4", "S4v", "S4k", "S4L", "S4Ls"]
_lens_rows = []
for col, keep_vals in [("svi_q", ["Q5 most vuln", "Q1 least vuln"]), ("reading", None),
                       ("tenant", ["tenant-occupied"]), ("hs", ["homestead"]),
                       ("vac", None),
                       ("model_group", ["residential", "farm", "commercial",
                                        "industrial", "apartment"])]:
    for val, g in sub.groupby(col, observed=True):
        if keep_vals and str(val) not in keep_vals:
            continue
        row = {"lens": str(val), "n": len(g)}
        for sid in _cmp:
            row[sid] = (f"{g[f'p_{sid}'].median():+.1f}% "
                        f"({(g[f'd_{sid}'] < 0).mean() * 100:.0f}%)")
        _lens_rows.append(row)
pd.DataFrame(_lens_rows).set_index("lens").to_csv(f"{BASE}/out/lvt/lycd-lens-summary.csv")
print(f"wrote {BASE}/out/lvt/lycd-lens-summary.csv")
