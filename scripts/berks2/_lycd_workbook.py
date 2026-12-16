"""Assessor-facing LYCD rate-table workbook: every rate is a live formula.

Sheets: Method, Sales (improved sales with coordinates), RateTable (MEDIAN(IF) per
town / school district / county x class; farm and the county lot size), VacantSales
(residential: median price of the 50 nearest sales by formula; farm: cell lookup),
Calibration (LINEST -> b, s_vac; s_imp stated), Checks, Example (one parcel worked),
Parcels (every residential and farm parcel LYCD values), CompGrid (type a parcel key: its
LYCD land, the 5 nearest vacant sales adjusted to it, and the 50 home sales behind T).

Run from repo root (after _lycd_land.py and _lycd_comp_support.py):
  PYTHONIOENCODING=utf-8 python scripts/berks2/_lycd_workbook.py
Writes reports/berks2-lycd-rate-table.xlsx, re-opens it and checks structure;
with LibreOffice present, also recalculates it and checks formula values
against the Python outputs.
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import json
import os
import shutil
import subprocess
import sys
import tempfile

import numpy as np
import pandas as pd
from openpyxl import Workbook, load_workbook
from openpyxl.styles import Font
from openpyxl.worksheet.formula import ArrayFormula

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _lycd_land as L  # noqa: E402
import lycd_core as lc  # noqa: E402

OUT = "reports/berks2-lycd-rate-table.xlsx"
SOFFICE = r"C:\Program Files\LibreOffice\program\soffice.exe"
BOLD = Font(bold=True)
SALES_CAP = 50000
# equirectangular metres per degree at Berks' latitude (same as lycd_core._xy)
KX = float(np.cos(np.radians(40.4)) * 111320.0)
KY = 110540.0   # Sales formulas cover rows 2..SALES_CAP; blank rows are ignored

METHOD = [
    "Least You Can Do (LYCD) land values -- Berks County, residential and farm",
    "",
    "land = share x T x (lot / L) ^ b",
    "RESIDENTIAL: T = median time-adjusted price of the 50 valid improved residential sales",
    "   nearest the parcel (straight-line distance between parcel centroids). L = median lot",
    "   size (sq ft) of all valid improved residential sales in the county (RateTable county row).",
    "   A neighbourhood price instead of a town price keeps land values from jumping at town",
    "   borders. Those 50 sales are also the parcel's comparables.",
    "FARM: T = median price of valid improved farm sales in the parcel's town (RateTable); L =",
    "   median lot of those sales. A town with fewer than 10 sales uses its school district's",
    "   T and L; failing that, the county's.",
    "b (size exponent) and s_vac (vacant-lot share) are fitted on valid vacant sales by LINEST of",
    "   ln(price / T) on ln(lot / L) (Calibration sheet).",
    "s_imp (land under a house) is set so residential land = 25% of improved market value, a",
    "   judgement inside the 20-30% the evidence spans (vacant-land model on improved parcels",
    "   25%, lots sold then built on ~20%, 1994 split 30%); a developed lot carries utilities,",
    "   septic, driveway and approvals that a raw lot does not. Farm uses one share.",
    "Vacant parcels use s_vac; land under improved parcels uses s_imp, capped at the parcel's",
    "   total value.",
    "",
    "Rebuilding each year:",
    " 1. Sales: clear the old rows, paste ONE row per parcel = its latest valid arm's-length",
    "    IMPROVED sale (time-adjusted price) with the parcel centroid's latitude and longitude.",
    "    Formulas cover rows 2-50,000; blanks are ignored.",
    " 2. VacantSales: keep classes in contiguous blocks (farm first, then residential); the",
    "    Calibration LINEST ranges point at those blocks -- extend them if a block's size changes.",
    " 3. Add a RateTable row for any new town; 'used_for_its_parcels' shows which rows are thick",
    "    enough (>= 10 sales) to set their own parcels' rate.",
    " 4. Open the Checks sheet: every status must read OK before the rates are used.",
    "",
    "CompGrid sheet (land comp grid for one parcel): type a parcel key (as text) in B3.",
    " - The subject block rebuilds that parcel's LYCD land from the sheets above.",
    " - The 5 nearest valid vacant sales of the same class (the parcel's own sale excluded)",
    "   are each adjusted to the parcel: sale price x location (parcel T / comp T) x size",
    "   ((parcel lot / comp lot) ^ b) x developed site (s_imp / s_vac when the parcel has a",
    "   house; 1 for a vacant lot). Vacant sales are noisy (about 45% median error), so",
    "   expect the 5 adjusted values to spread widely; LYCD is fitted on all of them.",
    " - For residential parcels, the 50 home sales whose median price is T are listed.",
    " - Parcels holds every residential and farm parcel with a usable lot: assessor land,",
    "   and Python's LYCD land and median adjusted comp, for checking the formulas.",
]


def _hdr(ws, cols):
    ws.append(cols)
    for c in ws[1]:
        c.font = BOLD


def build(imp_all, vac_all, cells_all, params, example, parcels, subject_key, out=OUT):
    wb = Workbook()
    ws = wb.active
    ws.title = "Method"
    for line in METHOD:
        ws.append([line])
    ws["A1"].font = BOLD

    # ---- Sales
    sa = wb.create_sheet("Sales")
    _hdr(sa, ["key", "city", "school_district", "class", "price", "lot_sqft",
              "latitude", "longitude"])
    for r in imp_all.itertuples(index=False):
        sa.append([str(r.key), str(r.city), str(r.school_district), r.model_group,
                   float(r.sale_price_time_adj), float(r.land_area_sqft),
                   (float(r.latitude) if pd.notna(r.latitude) else None),
                   (float(r.longitude) if pd.notna(r.longitude) else None)])
    assert len(imp_all) + 1 <= SALES_CAP
    rng = {c: f"Sales!${c}$2:${c}${SALES_CAP}" for c in "BCDEFGH"}

    def local_T(lat, lon, cls, k):
        """Median price of the k nearest same-class sales (equirectangular metres)."""
        dist = (f'SQRT((({rng["H"]}-{lon})*{KX!r})^2+(({rng["G"]}-{lat})*{KY!r})^2)')
        use = f'({rng["D"]}={cls})*ISNUMBER({rng["G"]})'
        dk = f'SMALL(IF({use},{dist}),{k})'
        return f'=MEDIAN(IF({use}*({dist}<={dk}),{rng["E"]}))'

    # ---- RateTable (one row per level x area x class)
    rt = wb.create_sheet("RateTable")
    _hdr(rt, ["level", "area", "class", "lookup_key", "n_sales", "T_median_price",
              "L_median_lot", "used_for_its_parcels"])
    cond_col = {"town": "B", "school_district": "C"}
    for i, r in enumerate(cells_all.itertuples(index=False), start=2):
        if r.level == "county":
            cond = f'({rng["D"]}=C{i})'
            n_f = f'=COUNTIFS({rng["D"]},C{i})'
        else:
            cc = cond_col[r.level]
            cond = f'({rng[cc]}=B{i})*({rng["D"]}=C{i})'
            n_f = f'=COUNTIFS({rng[cc]},B{i},{rng["D"]},C{i})'
        rt.append([r.level, str(r.area), r.model_group, f'=A{i}&"|"&B{i}&"|"&C{i}', n_f])
        rt[f"F{i}"] = ArrayFormula(f"F{i}", f'=MEDIAN(IF({cond},{rng["E"]}))')
        rt[f"G{i}"] = ArrayFormula(f"G{i}", f'=MEDIAN(IF({cond},{rng["F"]}))')
        rt[f"H{i}"] = ("yes (last resort)" if r.level == "county" else
                       f'=IF(E{i}>={L.MIN_N},"yes","no - under {L.MIN_N} sales, '
                       f'parcels fall back")')
    n_rt = len(cells_all) + 1
    K, N, T, Lr = (f"RateTable!${c}$2:${c}${n_rt}" for c in "DEFG")

    def level_f(city, sd, cls):
        nt = f'IFERROR(INDEX({N},MATCH("town|"&{city}&"|"&{cls},{K},0)),0)'
        nd = f'IFERROR(INDEX({N},MATCH("school_district|"&{sd}&"|"&{cls},{K},0)),0)'
        return f'=IF({nt}>={L.MIN_N},"town",IF({nd}>={L.MIN_N},"school_district","county"))'

    def county_L(cls_name):
        return f'=INDEX({Lr},MATCH("county|county|{cls_name}",{K},0))'

    def key_f(lvl, city, sd, cls):
        return (f'={lvl}&"|"&IF({lvl}="town",{city},IF({lvl}="school_district",{sd},'
                f'"county"))&"|"&{cls}')

    # ---- VacantSales (sorted by class so LINEST ranges are contiguous)
    vs = wb.create_sheet("VacantSales")
    _hdr(vs, ["key", "city", "school_district", "class", "price", "lot_sqft",
              "cell_level", "cell_key", "T_used", "L_used", "y=ln(price/T)",
              "x=ln(lot/L)", "resid_parcels_within_250m", "built_up (1/0)",
              "y - b*x", "latitude", "longitude"])
    vac_all = vac_all.sort_values(["model_group", "key"]).reset_index(drop=True)
    blocks = {}
    cls_row = {c: j for j, c in enumerate(sorted(vac_all["model_group"].unique()), start=2)}
    for i, r in enumerate(vac_all.itertuples(index=False), start=2):
        k = L.LOCAL_T.get(r.model_group)
        if k:
            cells_ = [f"local (nearest {k} sales)", "",
                      ArrayFormula(f"I{i}", local_T(f"P{i}", f"Q{i}", f"D{i}", k)),
                      county_L(r.model_group)]
        else:
            cells_ = [level_f(f"B{i}", f"C{i}", f"D{i}"),
                      key_f(f"G{i}", f"B{i}", f"C{i}", f"D{i}"),
                      f"=INDEX({T},MATCH(H{i},{K},0))", f"=INDEX({Lr},MATCH(H{i},{K},0))"]
        vs.append([str(r.key), str(r.city), str(r.school_district), r.model_group,
                   float(r.sale_price_time_adj), float(r.land_area_sqft), *cells_,
                   f"=LN(E{i}/I{i})", f"=LN(F{i}/J{i})",
                   (float(r.n_nearby) if pd.notna(r.n_nearby) else None),
                   (f"=IF(AND(D{i}=\"residential\",M{i}>{L.DENSE_MIN}),1,0)"),
                   f"=K{i}-Calibration!$C${cls_row[r.model_group]}*L{i}",
                   (float(r.latitude) if pd.notna(r.latitude) else None),
                   (float(r.longitude) if pd.notna(r.longitude) else None)])
        lo, hi = blocks.get(r.model_group, (i, i))
        blocks[r.model_group] = (min(lo, i), max(hi, i))

    # ---- Calibration
    ca = wb.create_sheet("Calibration")
    _hdr(ca, ["class", "n_vacant_sales", "b (size exponent)", "s_vac (vacant lot, other)",
              "s_vac (vacant lot, built-up)", "s_imp (land under a house)", "Python b",
              "Python s_vac", "Python s_vac built-up", "Python s_imp"])
    cal_row = {}
    for j, (cls, (lo, hi)) in enumerate(sorted(blocks.items()), start=2):
        assert cls_row[cls] == j
        y, x = f"VacantSales!$K${lo}:$K${hi}", f"VacantSales!$L${lo}:$L${hi}"
        bu, rs = f"VacantSales!$N${lo}:$N${hi}", f"VacantSales!$O${lo}:$O${hi}"
        p = params[cls]
        if cls in L.DENSE_SPLIT:
            s_o, s_d = f"=EXP(AVERAGEIFS({rs},{bu},0))", f"=EXP(AVERAGEIFS({rs},{bu},1))"
        else:
            s_o, s_d = f"=EXP(INDEX(LINEST({y},{x}),1,2))", f"=D{j}"
        s_imp = (float(p["s_imp"]) if p.get("imp_share_target") else f"=D{j}")
        ca.append([cls, hi - lo + 1, f"=INDEX(LINEST({y},{x}),1,1)", s_o, s_d, s_imp,
                   p["b"], p["s_vac"], p["s_vac_dense"], p["s_imp"]])
        cal_row[cls] = j
    ca.append([])
    ca.append(["s_imp for residential is a stated input: the share that makes residential "
               "land 25% of improved market value (solved in _lycd_land.py; clipping at "
               "each parcel's total moves it by <1%)."])

    # ---- Checks (rebuild guards; every status must read OK)
    ck = wb.create_sheet("Checks")
    _hdr(ck, ["check", "value", "status"])
    ck.append(["Sales rows present (must be <= 49,999)", "=COUNTA(Sales!A:A)-1",
               f'=IF(B2<={SALES_CAP - 1},"OK","EXTEND RANGES")'])
    for cls, (lo, hi) in sorted(blocks.items()):
        r = ck.max_row + 1
        ck.append([f"VacantSales {cls} rows all inside its LINEST block (rows {lo}-{hi})",
                   f'=COUNTIF(VacantSales!$D:$D,"{cls}")',
                   f'=IF(AND(B{r}={hi - lo + 1},COUNTIF(VacantSales!$D${lo}:$D${hi},'
                   f'"{cls}")=B{r}),"OK","EXTEND LINEST BLOCK")'])
    r = ck.max_row + 1
    ck.append(["Every vacant sale finds a rate cell", "=SUMPRODUCT(--ISNA(VacantSales!$I$2:"
               f"$I${len(vac_all) + 1}))", f'=IF(B{r}=0,"OK","MISSING RATE ROWS")'])

    # ---- Example (rows addressed by label)
    ex = wb.create_sheet("Example")
    e = example
    j = cal_row[e["model_group"]]
    k = L.LOCAL_T.get(e["model_group"])
    labels = ["key", "city", "school_district", "class", "lot_sqft", "vacant? (TRUE/FALSE)",
              "latitude", "longitude", "residential parcels within 250 m", "built-up (1/0)",
              "cell_level", "cell_key", "T", "L", "b", "share", "land value",
              "Python land value (before cap at total)"]
    R = {lab: f"B{n}" for n, lab in enumerate(labels, start=2)}
    cls_c, lot_c = R["class"], R["lot_sqft"]
    vals = {
        "key": str(e["key"]), "city": str(e["city"]),
        "school_district": str(e["school_district"]), "class": e["model_group"],
        "lot_sqft": float(e["lot"]), "vacant? (TRUE/FALSE)": bool(e["is_vacant"]),
        "latitude": float(e["latitude"]), "longitude": float(e["longitude"]),
        "residential parcels within 250 m": float(e["n_nearby"]),
        "built-up (1/0)": f'=IF(AND({cls_c}="residential",{R["residential parcels within 250 m"]}>{L.DENSE_MIN}),1,0)',
        "b": f"=Calibration!C{j}",
        "share": (f'=IF({R["vacant? (TRUE/FALSE)"]},IF({R["built-up (1/0)"]}=1,'
                  f'Calibration!E{j},Calibration!D{j}),Calibration!F{j})'),
        "land value": f'={R["share"]}*{R["T"]}*({lot_c}/{R["L"]})^{R["b"]}',
        "Python land value (before cap at total)": float(e["land_value"]),
    }
    if k:
        vals["cell_level"] = f"local (nearest {k} sales)"
        vals["cell_key"] = ""
        vals["T"] = ArrayFormula(R["T"], local_T(R["latitude"], R["longitude"], cls_c, k))
        vals["L"] = county_L(e["model_group"])
    else:
        vals["cell_level"] = level_f(R["city"], R["school_district"], cls_c)
        vals["cell_key"] = key_f(R["cell_level"], R["city"], R["school_district"], cls_c)
        vals["T"] = f'=INDEX({T},MATCH({R["cell_key"]},{K},0))'
        vals["L"] = f'=INDEX({Lr},MATCH({R["cell_key"]},{K},0))'
    _hdr(ex, ["item", "value"])
    for lab in labels:
        ex.append([lab, None])
        ex[R[lab]] = vals[lab]

    _comp_grid(wb, parcels, subject_key, len(imp_all), len(vac_all), T, K, Lr,
               local_T, level_f, key_f, county_L)
    wb.save(out)
    return blocks


# CompGrid layout (fixed rows; helper columns on Sales and VacantSales point at them)
G_KEY, G_ROW = "B3", 5
G_LABELS = ["Parcels row", "class", "city", "school_district", "lot_sqft",
            "vacant? (TRUE/FALSE)", "latitude", "longitude", "assessor land (assessed value)",
            f"assessor land at market level (assessed / CLR {L.CLR})", "price basis",
            "cell_key", "T", "L", "b", "share", "developed-site factor (s_imp / s_vac; 1 if vacant)",
            "LYCD land value", "Python LYCD land value (before cap at total)"]
GR = {lab: f"$B${n}" for n, lab in enumerate(G_LABELS, start=G_ROW)}
N_COMP, COMP_HDR = 5, 26          # comp rows 27..31
SUM_ROW = COMP_HDR + N_COMP + 2   # 33..37
N_HOME, HOME_HDR = 50, 40         # home-sale rows 41..90
PARCEL_COLS = ["key", "class", "city", "school_district", "lot_sqft", "vacant",
               "latitude", "longitude", "assessor_land_assessed",
               "python_lycd_land_before_cap", "python_median_adjusted_comp"]


def _comp_grid(wb, parcels, subject_key, n_sales, n_vac, T, K, Lr, local_T, level_f,
               key_f, county_L):
    assert L.LOCAL_T == {"residential": 50}, "CompGrid assumes residential = nearest 50"
    pa = wb.create_sheet("Parcels")
    _hdr(pa, PARCEL_COLS)
    for r in parcels.itertuples(index=False):
        pa.append([str(r.key), r.model_group, str(r.city), str(r.school_district),
                   float(r.lot), bool(r.is_vacant), float(r.latitude), float(r.longitude),
                   (float(r.assr_land_value) if pd.notna(r.assr_land_value) else None),
                   float(r.land_value),
                   (float(r.comp_median) if pd.notna(r.comp_median) else None)])
    npa = len(parcels) + 1
    P = {c: f"Parcels!${col}$2:${col}${npa}" for c, col in zip(PARCEL_COLS, "ABCDEFGHIJK")}

    g = wb.create_sheet("CompGrid")
    g["A1"] = "Land comp grid -- type a parcel key (as text) in B3"
    g["A1"].font = BOLD
    g["A3"], g[G_KEY] = "parcel key", str(subject_key)
    g["A3"].font = BOLD
    cls, vac = GR["class"], GR["vacant? (TRUE/FALSE)"]
    lat, lon, lot = GR["latitude"], GR["longitude"], GR["lot_sqft"]
    row_ = GR["Parcels row"]
    look = lambda col: f"=INDEX({P[col]},{row_})"  # noqa: E731
    cal = lambda col: (f"INDEX(Calibration!${col}$2:${col}$3,"  # noqa: E731
                       f"MATCH({cls},Calibration!$A$2:$A$3,0))")
    loc_T = local_T(lat, lon, '"residential"', 50)[1:]
    vals = {
        "Parcels row": f"=MATCH({G_KEY},{P['key']},0)",
        "class": look("class"), "city": look("city"),
        "school_district": look("school_district"), "lot_sqft": look("lot_sqft"),
        "vacant? (TRUE/FALSE)": look("vacant"), "latitude": look("latitude"),
        "longitude": look("longitude"),
        "assessor land (assessed value)": look("assessor_land_assessed"),
        f"assessor land at market level (assessed / CLR {L.CLR})":
            f'={GR["assessor land (assessed value)"]}/{L.CLR}',
        "price basis": (f'=IF({cls}="residential","local (nearest 50 sales)",'
                        f'{level_f(GR["city"], GR["school_district"], cls)[1:]})'),
        "cell_key": (f'=IF({cls}="residential","",'
                     f'{key_f(GR["price basis"], GR["city"], GR["school_district"], cls)[1:]})'),
        "T": ArrayFormula(GR["T"].replace("$", ""),
                          f'=IF({cls}="residential",{loc_T},'
                          f'INDEX({T},MATCH({GR["cell_key"]},{K},0)))'),
        "L": (f'=IF({cls}="residential",{county_L("residential")[1:]},'
              f'INDEX({Lr},MATCH({GR["cell_key"]},{K},0)))'),
        "b": "=" + cal("C"),
        "share": f'=IF({vac},{cal("D")},{cal("F")})',
        "developed-site factor (s_imp / s_vac; 1 if vacant)": f'=IF({vac},1,{cal("F")}/{cal("D")})',
        "LYCD land value": f'={GR["share"]}*{GR["T"]}*({lot}/{GR["L"]})^{GR["b"]}',
        "Python LYCD land value (before cap at total)": look("python_lycd_land_before_cap"),
    }
    for n, lab in enumerate(G_LABELS, start=G_ROW):
        g[f"A{n}"] = lab
        g[f"B{n}"] = vals[lab]

    # helper distance columns (blank unless the row is a candidate comp for the subject)
    vs, sa = wb["VacantSales"], wb["Sales"]
    vs["R1"] = "distance to CompGrid parcel (m; tie-broken by row)"
    vs["R1"].font = BOLD
    for i in range(2, n_vac + 2):
        vs[f"R{i}"] = (f'=IF(AND(D{i}={cls.replace("$B", "CompGrid!$B")},'
                       f'A{i}<>CompGrid!{G_KEY.replace("B", "$B$")},ISNUMBER(P{i})),'
                       f'SQRT(((Q{i}-CompGrid!{lon})*{KX!r})^2+((P{i}-CompGrid!{lat})*{KY!r})^2)'
                       f'+ROW()*0.000001,"")')
    sa["I1"] = "distance to CompGrid parcel (m; residential parcel only)"
    sa["I1"].font = BOLD
    for i in range(2, n_sales + 2):
        sa[f"I{i}"] = (f'=IF(AND(CompGrid!{cls}="residential",D{i}="residential",'
                       f'ISNUMBER(G{i})),SQRT(((H{i}-CompGrid!{lon})*{KX!r})^2'
                       f'+((G{i}-CompGrid!{lat})*{KY!r})^2)+ROW()*0.000000001,"")')

    Rv = f"VacantSales!$R$2:$R${n_vac + 1}"
    V = lambda c: f"VacantSales!${c}$2:${c}${n_vac + 1}"  # noqa: E731
    g[f"A{COMP_HDR - 1}"] = ("The 5 nearest valid vacant sales of the same class, each "
                             "adjusted to this parcel")
    g[f"A{COMP_HDR - 1}"].font = BOLD
    for c, h in zip("ABCDEFGHIJKL", ["rank", "key", "city", "distance_m",
                                    "sale price (time-adjusted)", "lot_sqft", "comp T",
                                    "location factor", "size factor", "developed-site factor",
                                    "adjusted value", "VacantSales row"]):
        g[f"{c}{COMP_HDR}"] = h
        g[f"{c}{COMP_HDR}"].font = BOLD
    for j in range(1, N_COMP + 1):
        r = COMP_HDR + j
        idx = f"$L{r}"
        pick = lambda col: f'=IF({idx}="","",INDEX({V(col)},{idx}))'  # noqa: E731
        g[f"A{r}"] = j
        g[f"L{r}"] = f"=IFERROR(MATCH(SMALL({Rv},A{r}),{Rv},0),"")"
        g[f"B{r}"], g[f"C{r}"] = pick("A"), pick("B")
        g[f"D{r}"] = f'=IF({idx}="","",INDEX({Rv},{idx}))'
        g[f"E{r}"], g[f"F{r}"], g[f"G{r}"] = pick("E"), pick("F"), pick("I")
        g[f"H{r}"] = f'=IF({idx}="","",{GR["T"]}/G{r})'
        g[f"I{r}"] = f'=IF({idx}="","",({lot}/F{r})^{GR["b"]})'
        g[f"J{r}"] = f'=IF({idx}="","",{GR["developed-site factor (s_imp / s_vac; 1 if vacant)"]})'
        g[f"K{r}"] = f'=IF({idx}="","",E{r}*H{r}*I{r}*J{r})'
    a0, a1 = COMP_HDR + 1, COMP_HDR + N_COMP
    summ = [("median adjusted comp value", f"=MEDIAN(K{a0}:K{a1})"),
            ("lowest adjusted comp", f"=MIN(K{a0}:K{a1})"),
            ("highest adjusted comp", f"=MAX(K{a0}:K{a1})"),
            ("LYCD land / median adjusted comp", f'={GR["LYCD land value"]}/B{SUM_ROW}'),
            ("Python median adjusted comp", look("python_median_adjusted_comp"))]
    for n, (lab, f_) in enumerate(summ, start=SUM_ROW):
        g[f"A{n}"], g[f"B{n}"] = lab, f_

    Rs = f"Sales!$I$2:$I${n_sales + 1}"
    S = lambda c: f"Sales!${c}$2:${c}${n_sales + 1}"  # noqa: E731
    g[f"A{HOME_HDR - 1}"] = ("The 50 nearest valid home sales whose median price is T "
                             "(residential parcels only)")
    g[f"A{HOME_HDR - 1}"].font = BOLD
    for c, h in zip("ABCDEFG", ["rank", "key", "city", "distance_m",
                               "sale price (time-adjusted)", "lot_sqft", "Sales row"]):
        g[f"{c}{HOME_HDR}"] = h
        g[f"{c}{HOME_HDR}"].font = BOLD
    for j in range(1, N_HOME + 1):
        r = HOME_HDR + j
        idx = f"$G{r}"
        pick = lambda col: f'=IF({idx}="","",INDEX({S(col)},{idx}))'  # noqa: E731
        g[f"A{r}"] = j
        g[f"G{r}"] = f"=IFERROR(MATCH(SMALL({Rs},A{r}),{Rs},0),"")"
        g[f"B{r}"], g[f"C{r}"], g[f"E{r}"], g[f"F{r}"] = (pick("A"), pick("B"), pick("E"),
                                                          pick("F"))
        g[f"D{r}"] = f'=IF({idx}="","",INDEX({Rs},{idx}))'
    h0, h1 = HOME_HDR + 1, HOME_HDR + N_HOME
    g[f"A{h1 + 1}"] = "median of these 50 prices (equals T for a residential parcel)"
    g[f"B{h1 + 1}"] = f'=IF(COUNT(E{h0}:E{h1})={N_HOME},MEDIAN(E{h0}:E{h1}),"")'
    g.column_dimensions["A"].width = 52
    g.column_dimensions["B"].width = 26


def verify_structure(imp_all, vac_all, example):
    wb = load_workbook(OUT)
    assert wb.sheetnames == ["Method", "Sales", "RateTable", "VacantSales",
                             "Calibration", "Checks", "Example", "Parcels",
                             "CompGrid"], wb.sheetnames
    assert wb["Sales"].max_row - 1 == len(imp_all), "Sales row count"
    assert wb["VacantSales"].max_row - 1 == len(vac_all), "VacantSales row count"
    exr = {r[0].value: r[1] for r in wb["Example"].iter_rows(min_row=2)}
    assert abs(exr["Python land value (before cap at total)"].value
               - float(example["land_value"])) < 1e-6
    print(f"structure OK: {len(imp_all)} sales, {len(vac_all)} vacant sales")


def recalc(path):
    """LibreOffice-recalculated copy of the workbook (values only), or None without it."""
    if not os.path.exists(SOFFICE):
        return None
    tmp = tempfile.mkdtemp()
    try:
        subprocess.run([SOFFICE, "--headless", "--calc", "--convert-to", "xlsx",
                        "--outdir", tmp, os.path.abspath(path)], check=True,
                       capture_output=True, timeout=1800)
        return load_workbook(os.path.join(tmp, os.path.basename(path)), data_only=True)
    finally:
        # the recalculated copy is fully loaded into memory; always remove it,
        # including when LibreOffice or a check below fails
        shutil.rmtree(tmp, ignore_errors=True)


def grid_expected(subject_key, land, vac_by_cls, geo, params):
    """Python's comp grid for one parcel (the workbook's CompGrid must reproduce it)."""
    s = land[land["key"].astype(str).eq(str(subject_key))].merge(geo, on="key").iloc[0]
    p = params[s["model_group"]]
    v = vac_by_cls[s["model_group"]]
    dev = 1.0 if s["is_vacant"] else p["s_imp"] / p["s_vac"]
    r = lc.adjusted_comps([s["latitude"]], [s["longitude"]], [s["lot"]], [s["T"]], [dev],
                          [str(s["key"])], v["latitude"], v["longitude"],
                          v["sale_price_time_adj"], v["land_area_sqft"], v["T"], v["key"],
                          b=p["b"], k=N_COMP)
    pos = r["pos"][0]
    return {"key": str(s["key"]), "class": s["model_group"], "T": float(s["T"]),
            "land": float(s["land_value"]),
            "comp_keys": [str(v["key"].iloc[q]) for q in pos if q >= 0],
            "adjusted": [float(x) for x in r["adjusted"][0] if np.isfinite(x)]}


def verify_grid(wb, exp):
    """CompGrid (recalculated) against Python for one subject parcel."""
    g = wb["CompGrid"]
    lab = {g[f"A{n}"].value: g[f"B{n}"].value for n in range(G_ROW, G_ROW + len(G_LABELS))}
    assert str(g["B3"].value) == exp["key"]
    assert abs(lab["T"] - exp["T"]) <= 1.0, (lab["T"], exp["T"])
    assert abs(lab["LYCD land value"] - exp["land"]) <= 1.0, (lab["LYCD land value"], exp["land"])
    rows = range(COMP_HDR + 1, COMP_HDR + N_COMP + 1)
    keys = [str(g[f"B{r}"].value) for r in rows]
    adj = [g[f"K{r}"].value for r in rows]
    assert keys == exp["comp_keys"], (keys, exp["comp_keys"])
    assert np.allclose(adj, exp["adjusted"], rtol=1e-6), (adj, exp["adjusted"])
    med, py_med = g[f"B{SUM_ROW}"].value, g[f"B{SUM_ROW + 4}"].value
    assert abs(med - float(np.median(exp["adjusted"]))) <= 1.0
    assert abs(med - py_med) <= 1.0, (med, py_med)
    t50 = g[f"B{HOME_HDR + N_HOME + 1}"].value
    if exp["class"] == "residential":
        assert abs(t50 - exp["T"]) <= 1.0, (t50, exp["T"])
    else:
        assert t50 in ("", None)
    print(f"  CompGrid {exp['class']} parcel {exp['key']}: LYCD ${lab['LYCD land value']:,.0f}"
          f", T ${lab['T']:,.0f}, comps {keys}, median adjusted ${med:,.0f}"
          f" (Python ${py_med:,.0f})" + (f", 50-sale median ${t50:,.0f}"
                                          if exp["class"] == "residential" else ""))


def verify_values(params, example, wb):
    """Compare recalculated formula results with Python."""
    ca = wb["Calibration"]
    for row in ca.iter_rows(min_row=2, max_row=3, values_only=True):
        cls, _, b, s_vac, s_vd, s_imp, pb, ps_vac, ps_vd, ps_imp = row
        print(f"  {cls}: Excel b={b:.4f} s_vac={s_vac:.4f} built-up={s_vd:.4f} s_imp={s_imp:.4f}"
              f" | Python b={pb:.4f} s_vac={ps_vac:.4f} built-up={ps_vd:.4f} s_imp={ps_imp:.4f}")
        assert (abs(b - pb) < 1e-3 and abs(s_vac - ps_vac) < 1e-3 and abs(s_vd - ps_vd) < 1e-3
                and abs(s_imp - ps_imp) < 1e-3)
    exr = {r[0].value: r[1].value for r in wb["Example"].iter_rows(min_row=2)}
    xl, py = exr["land value"], exr["Python land value (before cap at total)"]
    print(f"  Example land: Excel ${xl:,.2f} vs Python ${py:,.2f}")
    assert abs(xl - py) <= 1.0
    # rebuild guards: every check row on the Checks sheet must read OK
    ck = wb["Checks"]
    checks = [r for r in ck.iter_rows(min_row=2, values_only=True) if r[0]]
    for r in checks:
        print(f"  check: {r[0]} -> {r[-1]}")
    assert checks and all(r[-1] == "OK" for r in checks), "rebuild checks failed"
    # resolved-level column on RateTable: town rows say whether they are used
    rt = wb["RateTable"]
    assert rt["H1"].value == "used_for_its_parcels"
    print("values OK: workbook formulas reproduce the Python rate table")


def load_parcels(uni, land):
    sup = pd.read_parquet(f"{L.BASE}/out/land/lycd-comp-support.parquet")
    p = land[land["lot_valid"]].merge(uni[["key", "latitude", "longitude", "assr_land_value"]],
                                      on="key", how="left")
    p = p.merge(sup[["key", "comp_median"]], on="key", how="left")
    p = p[p["latitude"].notna() & p["longitude"].notna()]
    return p.sort_values(["model_group", "key"]).reset_index(drop=True)


def main():
    uni = L.load_universe()
    sales = L.load_sales(uni)
    params = json.load(open(f"{L.BASE}/out/land/lycd-params.json"))
    imps, vacs, cells = [], [], []
    for cls in L.CLASSES:
        imp = L.filter_improved(sales, cls)
        vac = L.filter_vacant(sales, cls)
        vac = vac[vac["land_area_sqft"].gt(0)]
        c = lc.build_cells(imp)
        imps.append(imp)
        vacs.append(vac)
        cells.append(c[c["model_group"].eq(cls)])
    geo = uni[["key", "latitude", "longitude"]]
    imp_all = pd.concat(imps, ignore_index=True).merge(geo, on="key", how="left")
    vac_all = pd.concat(vacs, ignore_index=True)
    vac_all = vac_all.merge(uni[["key", "n_nearby", "latitude", "longitude"]],
                            on="key", how="left")
    cells_all = pd.concat(cells, ignore_index=True)

    land = pd.read_parquet(f"{L.BASE}/out/land/lycd-land.parquet")
    cand = land[land["model_group"].eq("residential") & ~land["is_vacant"]
                & land["level"].eq("local")].merge(geo, on="key")
    example = cand.iloc[len(cand) // 2].to_dict()

    from _lycd_comp_support import comp_inputs
    parcels = load_parcels(uni, land)
    vac_by_cls = {c: comp_inputs(land, geo, sales, c) for c in L.CLASSES}
    fcand = parcels[parcels["model_group"].eq("farm") & parcels["is_vacant"]
                    & parcels["level"].eq("town")]
    farm_key = str(fcand.iloc[len(fcand) // 2]["key"])
    exps = {"residential": grid_expected(example["key"], land, vac_by_cls, geo, params),
            "farm": grid_expected(farm_key, land, vac_by_cls, geo, params)}

    build(imp_all, vac_all, cells_all, params, example, parcels, example["key"])
    print(f"wrote {OUT} ({os.path.getsize(OUT) / 1e6:.1f} MB, {len(parcels)} parcels)")
    verify_structure(imp_all, vac_all, example)
    wb = recalc(OUT)
    if wb is None:
        print("LibreOffice not found: open the workbook in Excel and check the Example "
              "'land value' vs 'Python land value' rows, Calibration C:F vs G:J, and the "
              "CompGrid median vs 'Python median adjusted comp'")
        return
    verify_values(params, example, wb)
    verify_grid(wb, exps["residential"])
    del wb
    tmp = tempfile.mkdtemp()
    try:  # same workbook with a farm parcel in B3
        path = os.path.join(tmp, "farm-grid.xlsx")
        build(imp_all, vac_all, cells_all, params, example, parcels, farm_key, out=path)
        verify_grid(recalc(path), exps["farm"])
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print("CompGrid OK: formulas reproduce Python's comp grid for a residential and a "
          "farm parcel")


if __name__ == "__main__":
    main()
