"""Out-of-time test: score FROZEN land/total values on sales recorded after the data pull.

Sales after 2026-06-26 come from a fresh CAMA Master pull (in/refresh-2026-12/, Nov 9
county refresh). STEB validation codes for those months are not published yet, so a
stand-in screen is used and is first checked on Jan-Jun 2026 sales, where STEB is known.
Run from repo root.
"""
import os as _os, sys as _sys  # noqa: E401
_HERE = _os.path.dirname(_os.path.abspath(__file__))
_os.chdir(_os.path.abspath(_os.path.join(_HERE, "..", "..")))  # repo root: paths below are repo-relative
_sys.path.insert(0, _HERE)
import re, sys, json
import numpy as np, pandas as pd
BASE = "notebooks/pipeline/data/us-pa-berks2"
import lycd_core as lc

CLR = 0.321
CUTOFF = pd.Timestamp("2026-06-27")   # first day after the last sale in the modeled data
NONARMS = re.compile(r"\b(?:BANK|MORTGAGE|FEDERAL|FANNIE|FREDDIE|HOUSING AND URBAN|SECRETARY OF|"
                     r"VETERANS|SHERIFF|COUNTY OF|CITY OF|TOWNSHIP|BOROUGH|REDEVELOPMENT|"
                     r"AUTHORITY|COMMONWEALTH|SCHOOL DIST|LAND BANK|CONSERVANCY|LAND TRUST|"
                     r"CHURCH|U S |UNITED STATES|NATIONAL ASSOCIATION|N A\b|LOAN|FINANCIAL|"
                     r"CREDIT UNION|SERVICING)\b")

def screen(df: pd.DataFrame) -> pd.Series:
    """Stand-in validity: price >= 1000, single-parcel deed, buyer not government/lender/
    conservation, and price >= 5% of the town-class median (drops family $1-type deeds).
    Uses no assessed or modeled value, so it cannot favour either estimator."""
    inst = df["INSTRUNO"].fillna("").astype(str).str.strip()
    bp = df["BOOK"].fillna("").astype(str) + "/" + df["PAGE"].fillna("").astype(str)
    deed = inst.where(inst.ne("") & inst.ne("0"), bp)
    multi = deed.map(deed.value_counts()).gt(1) & deed.ne("/")
    buyer = df["OWN1"].fillna("").astype(str).str.upper()
    med = df.groupby(["MUNI", "vac"])["PRICE"].transform("median")
    return (df["PRICE"].ge(1000) & ~multi & ~buyer.str.contains(NONARMS)
            & df["PRICE"].ge(0.05 * med))

uni = pd.read_parquet(f"{BASE}/out/look/1-assemble-universe.parquet",
                      columns=["key", "key2", "model_group", "is_vacant", "assr_land_value",
                               "assr_market_value"])
lyc = pd.read_parquet(f"{BASE}/out/land/lycd-land.parquet", columns=["key", "land_value", "dense"])
gr = pd.read_parquet(f"{BASE}/out/models/residential/main/ensemble/pred_universe_guarded.parquet",
                     columns=["key", "prediction_guarded"])
vm = pd.concat([pd.read_parquet(f"{BASE}/out/models/{g}/vacant/ensemble/pred_universe.parquet",
                                columns=["key", "prediction"]) for g in ("residential", "farm")])
vm = vm.rename(columns={"prediction": "vac_model"}).drop_duplicates("key")
cols = ["PARID", "MUNI", "CLASS", "INSTRUNO", "BOOK", "PAGE", "PRICE", "SALEDT", "OWN1",
        "BLDG_VALUE"]

def attach(df):
    df = df.assign(key=df["PARID"].astype(str).str[2:14]).merge(uni, on="key", how="inner")
    df = df.merge(lyc, on="key", how="left").merge(gr, on="key", how="left").merge(vm, on="key", how="left")
    df["vac"] = df["is_vacant"].fillna(False).astype(bool)
    return df

# ---------------------------------------------------------------- calibration: Jan-Jun 2026
old = pd.read_csv(f"{BASE}/in/berks-assessment-cama-master.csv", usecols=cols + ["STEB_VALID"],
                  dtype={"PARID": str, "INSTRUNO": str, "BOOK": str, "PAGE": str}, low_memory=False)
old["SALEDT"] = pd.to_datetime(old["SALEDT"], format="%m/%d/%Y %I:%M:%S %p", errors="coerce").dt.normalize()
old = attach(old[old["SALEDT"].ge("2026-01-01") & old["SALEDT"].lt(CUTOFF)].copy())
old["screen"] = screen(old)
old["steb"] = old["STEB_VALID"].eq(1) & old["PRICE"].ge(1000)
ct = pd.crosstab(old["steb"], old["screen"])
print("Jan-Jun 2026 calibration (rows: STEB valid, cols: screen valid)\n", ct)

def score(df, label):
    out = {}
    imp = df[~df["vac"] & df["model_group"].eq("residential")]
    vac = df[df["vac"] & df["model_group"].isin(["residential", "farm"])]
    out["improved residential: model"] = lc.ladder_metrics(imp["prediction_guarded"], imp["PRICE"])
    out["improved residential: assessor"] = lc.ladder_metrics(imp["assr_market_value"] / CLR, imp["PRICE"])
    for g in ("residential", "farm"):
        v = vac[vac["model_group"].eq(g)]
        out[f"vacant {g}: LYCD"] = lc.ladder_metrics(v["land_value"], v["PRICE"])
        out[f"vacant {g}: vacant model"] = lc.ladder_metrics(v["vac_model"], v["PRICE"])
        out[f"vacant {g}: assessor"] = lc.ladder_metrics(v["assr_land_value"] / CLR, v["PRICE"])
    vr = vac[vac["model_group"].eq("residential")]
    for d, name in ((True, "built-up"), (False, "other")):
        x = vr[vr["dense"].eq(d)]
        out[f"vacant residential {name}: LYCD"] = lc.ladder_metrics(x["land_value"], x["PRICE"])
    # side lots and nominal deeds sit at the cheap end; the state codes usually void them
    x = vr[vr["PRICE"].ge(20000)]
    out["vacant residential $20k+: LYCD"] = lc.ladder_metrics(x["land_value"], x["PRICE"])
    print(f"\n=== {label}")
    for k, m in out.items():
        print(f"  {k:42s} n={m['n']:5d}  err {m['medape']:6.1f}%  ratio {m['med_ratio']:.2f}"
              f"  COD {m['cod']:5.1f}  corr {m['logcorr']:.3f}")
    return out

res = {"calib_steb": score(old[old["steb"]], "Jan-Jun 2026, STEB-valid (known truth)"),
       "calib_screen": score(old[old["screen"]], "Jan-Jun 2026, stand-in screen")}

# ---------------------------------------------------------------- out-of-time: after the pull
new = pd.read_parquet(f"{BASE}/in/refresh-2026-12/cama-master-sales-after-2026-06-26.parquet")
new["SALEDT"] = new["SALEDT"].dt.tz_localize("UTC").dt.tz_convert("America/New_York").dt.tz_localize(None).dt.normalize()
new = new[new["SALEDT"].ge(CUTOFF)].copy()
new = attach(new)
new["screen"] = screen(new)
# a lot that was vacant in July but now carries a building is new construction: not a land sale
# Also: new houses are not assessed for months, so a builder's finished-home sale still shows
# no building. A "vacant" sale priced at or above the town's median home sale is treated as one.
town_med = new[new["screen"] & ~new["vac"]].groupby("MUNI")["PRICE"].median()
newc = new["vac"] & (new["BLDG_VALUE"].fillna(0).gt(0)
                     | new["PRICE"].ge(new["MUNI"].map(town_med).fillna(np.inf)))
print(f"\nnew sales {len(new)}, pass screen {int(new['screen'].sum())}, "
      f"vacant-in-July now built or sold as a house {int(newc.sum())} (dropped)")
# seller = owner on the July snapshot; drop same-surname (family), estate and same-owner transfers
july = pd.read_csv(f"{BASE}/in/berks-assessment-cama-master.csv", usecols=["PARID", "OWN1"],
                   dtype=str).rename(columns={"OWN1": "SELLER"})
new = new.merge(july, on="PARID", how="left")
STOP = {"LLC", "INC", "THE", "AND", "OF", "TRUST", "TRUSTEE", "TR", "JR", "SR", "II", "III",
        "LP", "CO", "CORP", "ESTATE", "EST", "HOMES", "REALTY", "PROPERTIES", "GROUP", "HOLDINGS"}
def toks(s):
    return {w for w in re.findall(r"[A-Z]{3,}", str(s).upper()) if w not in STOP}
seller = new["SELLER"].fillna("")
related = [bool(toks(a) & toks(b)) for a, b in zip(new["OWN1"], seller)]
estate = seller.str.upper().str.contains(r"\bESTATE\b|\bEST OF\b|\bEXEC|\bADMIN")
new["related"] = pd.Series(related, index=new.index) | estate
print(f"seller check drops {int((new['screen'] & new['related']).sum())} more")
res["out_of_time_basic"] = score(new[new["screen"] & ~newc], f"Sales {CUTOFF.date()} to {new['SALEDT'].max().date()}, stand-in screen")
res["out_of_time"] = score(new[new["screen"] & ~newc & ~new["related"]],
                           "Same, plus seller check (no shared surname, no estate)")
# the new-construction drop above removes only expensive "vacant" sales; apply it to Jan-Jun
# too, to see how much that one-sided rule alone lifts the vacant ratios
_tm = old[old["screen"] & ~old["vac"]].groupby("MUNI")["PRICE"].median()
oldc = old["vac"] & (old["BLDG_VALUE"].fillna(0).gt(0)
                     | old["PRICE"].ge(old["MUNI"].map(_tm).fillna(np.inf)))
res["calib_screen_drop"] = score(old[old["screen"] & ~oldc],
                                 "Jan-Jun 2026, stand-in screen + the same new-construction drop")
json.dump(res, open(f"{BASE}/out/land/fresh-sales-test.json", "w"), indent=1)
print("wrote out/land/fresh-sales-test.json")
# per-sale rows behind the out-of-time vacant residential/farm lines (for inspection)
_v = new[new["screen"] & ~newc & ~new["related"] & new["vac"]
         & new["model_group"].isin(["residential", "farm"])]
_v[["key", "PARID", "MUNI", "model_group", "PRICE", "SALEDT", "OWN1", "SELLER", "dense",
    "land_value", "vac_model", "assr_land_value"]].to_parquet(
    f"{BASE}/out/land/fresh-sales-vacant.parquet", index=False)
