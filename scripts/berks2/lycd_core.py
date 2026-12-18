"""LYCD ("Least You Can Do") land values for us-pa-berks2 -- pure functions.

land = s_c * T[cell] * (lot / L[cell]) ** b_c

  T, L  median time-adjusted price / median lot of valid IMPROVED sales in the
        parcel's cell (town -> school district -> county fallback, min 10 sales)
  s, b  county land share and size exponent per class, fit on VACANT sales by
        OLS of ln(P / T) on ln(lot / L)

Spec: docs/superpowers/specs/2026-12-14-berks2-lycd-land-design.md
"""
import numpy as np
import pandas as pd

LEVELS = [("town", "city"), ("school_district", "school_district"), ("county", None)]


def latest_sale_per_key(sales: pd.DataFrame) -> pd.DataFrame:
    """Most recent sale per key. Rows with an unparseable/missing sale_date are
    dropped (never "latest"); same-day ties break on key_sale when present."""
    s = sales.copy()
    s["_d"] = pd.to_datetime(s["sale_date"], errors="coerce")
    s = s[s["_d"].notna()]
    by = ["_d", "key_sale"] if "key_sale" in s.columns else ["_d"]
    s = s.sort_values(by, kind="stable")
    return s.drop_duplicates("key", keep="last").drop(columns="_d")


def _area(x: pd.Series) -> pd.Series:
    """Area codes as strings; missing stays missing (never the string 'nan')."""
    return x.astype(object).where(x.isna(), x.astype(str))


def build_cells(imp: pd.DataFrame) -> pd.DataFrame:
    """Median price (T), median lot (L) and sale count (n) per (level, area, class).

    `imp` holds valid improved sales; only the latest sale per key counts.
    Sales with a missing town/district form no cell at that level.
    """
    s = latest_sale_per_key(imp)
    s["city"] = _area(s["city"])
    s["school_district"] = _area(s["school_district"])
    s["county"] = "county"
    out = []
    for level, col in LEVELS:
        col = col or "county"
        g = (s[s[col].notna()].groupby([col, "model_group"])
             .agg(T=("sale_price_time_adj", "median"),
                  L=("land_area_sqft", "median"),
                  n=("key", "size"))
             .reset_index()
             .rename(columns={col: "area"}))
        g["level"] = level
        out.append(g)
    cells = pd.concat(out, ignore_index=True)
    cells["area"] = cells["area"].astype(str)
    return cells[["level", "area", "model_group", "T", "L", "n"]]


def resolve_cells(parcels: pd.DataFrame, cells: pd.DataFrame,
                  min_n: int = 10) -> pd.DataFrame:
    """Pick each parcel's cell: town, else school district, else county.

    A level is used when its cell has n >= min_n; county is unconditional.
    Returns T, L, n, level, area aligned to parcels.index.
    """
    p = parcels[["model_group"]].copy()
    p["town_area"] = _area(parcels["city"])
    p["school_district_area"] = _area(parcels["school_district"])
    p["county_area"] = "county"
    res = pd.DataFrame(index=parcels.index,
                       columns=["T", "L", "n", "level", "area"], dtype=object)
    done = pd.Series(False, index=parcels.index)
    for level, _ in LEVELS:
        c = cells[cells["level"] == level][["area", "model_group", "T", "L", "n"]]
        # cells are unique per (area, class) within a level, so a left merge
        # keeps row order and length; re-attach the parcels' index
        m = p[[f"{level}_area", "model_group"]].merge(
            c, left_on=[f"{level}_area", "model_group"],
            right_on=["area", "model_group"], how="left")
        m.index = parcels.index
        ok = ~done & m["n"].notna()
        if level != "county":
            ok &= m["n"].ge(min_n)
        res.loc[ok, ["T", "L", "n", "area"]] = m.loc[ok, ["T", "L", "n", "area"]].values
        res.loc[ok, "level"] = level
        done |= ok
    for c in ["T", "L", "n"]:
        res[c] = pd.to_numeric(res[c])
    return res


def _pos(*xs):
    """Mask of rows where every input is finite and > 0."""
    m = None
    for x in xs:
        x = pd.Series(x, dtype=float)
        ok = np.isfinite(x) & x.gt(0)
        m = ok if m is None else m & ok.values
    return m


def fit_size_curve(price, T, L, lot) -> tuple[float, float]:
    """(s, b) from OLS of ln(price / T) on ln(lot / L); non-positive rows dropped."""
    price, T, L, lot = (pd.Series(x, dtype=float).reset_index(drop=True)
                        for x in (price, T, L, lot))
    ok = _pos(price, T, L, lot)
    b, a = np.polyfit(np.log(lot[ok] / L[ok]), np.log(price[ok] / T[ok]), 1)
    return float(np.exp(a)), float(b)


def fold_of(keys, n_folds: int = 5) -> np.ndarray:
    """Deterministic fold id per key (same hash rule as _ky_land.py)."""
    return (pd.util.hash_pandas_object(pd.Series(keys), index=False) % n_folds).values


def fit_oof(df: pd.DataFrame, n_folds: int = 5, group_col: str | None = None) -> pd.Series:
    """Out-of-fold LYCD land estimates for df (columns key, price, T, L, lot).

    With group_col (a boolean column), each fold fits b by the one-curve fit and then
    one share per group at that b (fit_group_shares), as production does."""
    fold = fold_of(df["key"].values, n_folds)
    out = pd.Series(np.nan, index=df.index)
    for f in range(n_folds):
        tr, te = df[fold != f], df[fold == f]
        if te.empty:
            continue
        s, b = fit_size_curve(tr["price"], tr["T"], tr["L"], tr["lot"])
        if group_col is None:
            sh = np.full(len(te), s)
        else:
            s0, s1 = fit_group_shares(tr["price"], tr["T"], tr["L"], tr["lot"],
                                      tr[group_col], b)
            sh = np.where(te[group_col].astype(bool).values, s1, s0)
        out[te.index] = lycd_land(te["lot"], te["T"], te["L"], 1.0, b).values * sh
    return out


def gate_mode(sale_keys, test_keys, min_train: int = 30) -> str:
    """How to score LYCD on the vacant ensemble's test sales.

    "holdout": openavmkit held back a test split, so refit LYCD without those sales.
    "oof": openavmkit's CV mode scores every sale out of fold, leaving (almost) nothing
    to refit on; compare against LYCD's own out-of-fold estimates instead."""
    left = len(set(map(str, sale_keys)) - set(map(str, test_keys)))
    return "holdout" if left >= min_train else "oof"


def fit_group_shares(price, T, L, lot, group, b: float) -> tuple[float, float]:
    """(share where group is False, share where group is True) at a fixed size exponent b.

    Each share is exp(mean(ln(price/T) - b * ln(lot/L))) over that group's positive rows,
    i.e. the OLS intercept of the size curve with the slope held at b. NaN for an empty
    group."""
    price, T, L, lot = (pd.Series(x, dtype=float).reset_index(drop=True)
                        for x in (price, T, L, lot))
    g = pd.Series(np.asarray(group, dtype=bool))
    ok = _pos(price, T, L, lot)
    y = np.log(price[ok] / T[ok]) - b * np.log(lot[ok] / L[ok])
    gk = g[np.asarray(ok)]
    out = []
    for flag in (False, True):
        sel = y[gk.values == flag]
        out.append(float(np.exp(sel.mean())) if len(sel) else float("nan"))
    return out[0], out[1]


def count_within(lat, lon, radius_m: float) -> np.ndarray:
    """For each point, how many points (itself included) lie within radius_m.

    Equirectangular metres at Berks' latitude (40.4 N); accurate to well under 1% at
    a few hundred metres. Rows with a missing coordinate get NaN and are not counted."""
    from scipy.spatial import cKDTree
    lat = np.asarray(lat, dtype=float)
    lon = np.asarray(lon, dtype=float)
    ok = np.isfinite(lat) & np.isfinite(lon)
    xy = np.c_[lon[ok] * np.cos(np.radians(40.4)) * 111320.0, lat[ok] * 110540.0]
    out = np.full(len(lat), np.nan)
    if ok.any():
        tree = cKDTree(xy)
        out[ok] = [len(i) for i in tree.query_ball_point(xy, radius_m)]
    return out


def _xy(lat, lon) -> np.ndarray:
    """Equirectangular metres at Berks' latitude (40.4 N), as in count_within."""
    return np.c_[np.asarray(lon, dtype=float) * np.cos(np.radians(40.4)) * 111320.0,
                 np.asarray(lat, dtype=float) * 110540.0]


def nearest_sales(q_lat, q_lon, s_lat, s_lon, k: int) -> tuple[np.ndarray, np.ndarray]:
    """(distance m, sale position) of the k nearest sales to each query point.

    Sales without coordinates are skipped; positions index the ORIGINAL sales arrays.
    k is capped at the number of located sales. Query rows without coordinates get
    distance NaN and position -1."""
    from scipy.spatial import cKDTree
    q, s = _xy(q_lat, q_lon), _xy(s_lat, s_lon)
    s_ok = np.flatnonzero(np.isfinite(s).all(axis=1))
    q_ok = np.isfinite(q).all(axis=1)
    k = int(min(k, len(s_ok)))
    d = np.full((len(q), k), np.nan)
    i = np.full((len(q), k), -1, dtype=int)
    if k and q_ok.any():
        dd, ii = cKDTree(s[s_ok]).query(q[q_ok], k=k)
        d[q_ok] = np.asarray(dd).reshape(-1, k)
        i[q_ok] = s_ok[np.asarray(ii).reshape(-1, k)]
    return d, i


def local_price(q_lat, q_lon, s_lat, s_lon, price, k: int) -> np.ndarray:
    """Median price of the k nearest sales to each query point (NaN without coordinates)."""
    price = np.asarray(price, dtype=float)
    _, i = nearest_sales(q_lat, q_lon, s_lat, s_lon, k)
    out = np.full(len(i), np.nan)
    ok = (i >= 0).all(axis=1) & (i.shape[1] > 0)
    out[ok] = np.median(price[i[ok]], axis=1)
    return out


def adjusted_comps(q_lat, q_lon, q_lot, q_T, q_dev, q_key, c_lat, c_lon, c_price, c_lot,
                   c_T, c_key, b: float, k: int = 5, pool: int = 10) -> dict:
    """The k nearest comparable sales to each subject, adjusted to the subject.

    adjusted = price x (subject T / comp T) x (subject lot / comp lot)^b x dev, where dev is
    the subject's developed-site factor (s_imp / s_vac for an improved subject, else 1).
    A comp whose key equals the subject's is skipped; comps without coordinates are skipped;
    distance ties go to the earlier comp (the workbook breaks them the same way, by row).
    Returns (n x k) arrays: pos (comp position, -1 if none), dist (m), loc, size, dev,
    adjusted."""
    c_price, c_lot, c_T = (np.asarray(x, dtype=float) for x in (c_price, c_lot, c_T))
    c_key = np.asarray(c_key).astype(str)
    q_lot, q_T, q_dev = (np.asarray(x, dtype=float) for x in (q_lot, q_T, q_dev))
    q_key = np.asarray(q_key).astype(str)
    d, i = nearest_sales(q_lat, q_lon, c_lat, c_lon, k + pool)
    n = len(q_key)
    out = {"pos": np.full((n, k), -1, dtype=int)}
    out.update({c: np.full((n, k), np.nan) for c in ("dist", "loc", "size", "dev", "adjusted")})
    for r in range(n):
        ok = (i[r] >= 0) & (c_key[np.maximum(i[r], 0)] != q_key[r])
        cand_i, cand_d = i[r][ok], d[r][ok]
        order = np.argsort(cand_d + cand_i * 1e-6, kind="stable")[:k]
        m = len(order)
        p = cand_i[order]
        out["pos"][r, :m] = p
        out["dist"][r, :m] = cand_d[order]
        out["loc"][r, :m] = q_T[r] / c_T[p]
        out["size"][r, :m] = (q_lot[r] / c_lot[p]) ** b
        out["dev"][r, :m] = q_dev[r]
    out["adjusted"] = np.where(out["pos"] >= 0,
                               c_price[np.maximum(out["pos"], 0)] * out["loc"] * out["size"]
                               * out["dev"], np.nan)
    return out


def lycd_land(lot, T, L, s: float, b: float) -> pd.Series:
    """s * T * (lot / L) ** b; NaN where lot, T or L is not > 0."""
    lot, T, L = (pd.Series(x, dtype=float) for x in (lot, T, L))
    ok = _pos(lot, T, L)
    v = pd.Series(np.nan, index=lot.index)
    v[ok] = s * T.values[ok] * (lot.values[ok] / L.values[ok]) ** b
    return v


def split_land(total, land) -> tuple[pd.Series, pd.Series]:
    """(min(land, total), total - that); NaN where land is NaN.

    Positional like lycd_land: `land` is matched to `total` by row order, and the
    result carries total's index."""
    total = pd.Series(total, dtype=float)
    land = pd.Series(np.asarray(land, dtype=float), index=total.index)  # positional
    land_c = np.minimum(land, total)
    return land_c, total - land_c


def ladder_metrics(est, price) -> dict:
    """medAPE %, COD, median ratio and log-corr of est vs price (est > 0 only)."""
    est = pd.Series(est, dtype=float).reset_index(drop=True)
    price = pd.Series(price, dtype=float).reset_index(drop=True)
    ok = _pos(est, price)
    e, p = est[ok], price[ok]
    ratio = e / p
    return {"n": int(ok.sum()),
            "med_ratio": float(ratio.median()),
            "medape": float(((e - p).abs() / p).median() * 100),
            "cod": float((ratio / ratio.median() - 1).abs().median() * 100),
            "logcorr": float(np.corrcoef(np.log(e), np.log(p))[0, 1]) if len(e) > 2 else np.nan}


def anchor_share(T, L, lot, mv, b: float, target: float) -> float:
    """Land share s such that sum(min(lycd_land(s), mv)) / sum(mv) == target.

    Used to set the IMPROVED-parcel land level from improved-sale evidence
    (user decision 2026-12-14: residential anchored at 25%). Clipping at the
    parcel's total makes the aggregate monotone but nonlinear in s -> bisection.
    """
    base = lycd_land(lot, T, L, 1.0, b).values  # land per unit of s
    mv = pd.Series(mv, dtype=float).values
    ok = np.isfinite(base) & np.isfinite(mv) & (mv > 0)
    base, mv = base[ok], mv[ok]
    total = mv.sum()

    def share(s):
        return np.minimum(s * base, mv).sum() / total

    lo, hi = 0.0, 1.0
    while share(hi) < target:
        hi *= 2
        if hi > 1e6:
            raise ValueError(f"target {target} unreachable")
    for _ in range(200):
        mid = (lo + hi) / 2
        lo, hi = (mid, hi) if share(mid) < target else (lo, mid)
    return float((lo + hi) / 2)
