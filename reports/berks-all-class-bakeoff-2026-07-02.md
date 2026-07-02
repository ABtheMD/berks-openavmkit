# Berks County (PA) — All-Land-Class Model Bake-Off

**Generated:** 2026-07-02
**Locality:** `us-pa-berks` (Berks County, Pennsylvania)
**Build:** `feature/settings-generator` @ `d688646` (openavmkit **v0.6.0** + cherry-picked
VEI degenerate-group fix, upstream PR #369)
**Valuation date:** 2026-01-01
**Companion to:** `reports/berks-model-bakeoff-2026-06-05.md` (residential-only bake-off)

The residential bake-off showed gradient-boosted trees beat the linear MRA. This extends the
**same 7-engine bake-off to every modelable land class** in Berks — residential, farm,
tax-exempt, commercial, industrial, apartment — to see where a model helps and where it
doesn't. Goal remains **lowest COD** on the holdout set.

---

## 1. Setup

- **Engines (per class):** `assessor` (existing roll, baseline), `mra`, `multi_mra`,
  `xgboost`, `lightgbm`, `ngboost`, `lcomp` + an optimized `ensemble`. (`catboost` was
  dropped — it deadlocks at `n_trials=25` on Windows; `gwr` was dropped — ill-conditioned
  on this one-hot-heavy feature set.)
- **Per-class tuning:** residential `n_trials=25`; all other classes `n_trials=10` (they're
  data-limited and don't benefit from more search).
- **Per-class variables:** residential uses the full enriched set; the others use
  class-appropriate variables (farm = land-area/use/location-driven; commercial/industrial =
  area+land+age; apartment adds `bldg_units`).
- **Two fixes made this run possible** (both hit here for the first time):
  - **VEI crash** on the tax-exempt group ($0 assessed values → degenerate market proxy) —
    fixed via upstream **PR #369** (guard + `qcut(duplicates="drop")`).
  - **`∞` print crash** — Windows cp1252 stdout can't encode the `∞` in a degenerate group's
    benchmark table; run with **`PYTHONUTF8=1`**.
- Comparison basis: ratio study, `max_trim = 0.1`, ratios vs time-adjusted sale price;
  **holdout** COD is the honest number.

## 2. Coverage

The six groups cover **150,610 of 150,989 parcels (99.7%)**; only 379 fall to `UNKNOWN`
(utility, farm-commercial, and other ≤3-sale classes that can't be modeled).

| Class | Parcels | Holdout sales | Modeled? |
|---|---|---|---|
| Residential | 130,122 | 3,933 | ✅ strong |
| Commercial | 7,785 | 213 | ✅ but weak (income property) |
| Farm | 7,084 | ~100 | ✅ real win |
| Exempt | 4,447 | ~41 | ✅ novel (see §3) |
| Industrial | 926 | 19 | ✗ unusable (thin + income) |
| Apartment | 246 | <20 | ✗ below ratio-study floor |

---

## 3. Results by class (holdout)

### Residential — models win big
| Engine | median | COD | PRD |
|---|---|---|---|
| **ensemble** | 0.98 | **12.9** | 1.01 |
| ngboost | 0.98 | 13.1 | 1.01 |
| xgboost | 0.98 | 13.2 | 1.02 |
| lightgbm | 0.98 | 13.4 | 1.01 |
| lcomp | 0.98 | 14.1 | 1.02 |
| multi_mra | 0.98 | 15.8 | 1.02 |
| mra | 0.98 | 16.3 | 1.02 |
| *assessor* | 0.31 | 18.8 | 0.98 |

Ensemble/trees at **COD ~13**, re-leveled to full market (0.98), under the IAAO ≤15 target —
and well below the county's own roll (18.8).

### Farm — a genuine new win
| Engine | median | COD |
|---|---|---|
| **ensemble** | 1.06 | **28.1** |
| mra | 0.96 | 28.9 |
| lcomp | 1.05 | 29.2 |
| xgboost | 0.96 | 30.7 |
| *assessor* | 0.16 | 54.9 |

Farmland (7,084 parcels) modeled on land area + use + location lands at **COD ~28, median
~1.0–1.06 — half the dispersion of the county's farm roll (55)**. A legitimate, usable model.

### Exempt — the model values what the roll books at $0
| Engine | median | COD |
|---|---|---|
| **ngboost** | 1.02 | **21.9** |
| ensemble | 1.02 | 22.7 |
| xgboost | 1.03 | 27.6 |
| lcomp | 0.99 | 30.3 |
| *assessor* | **0.00** | **∞** |

Tax-exempt parcels are carried at **$0** (median ratio 0.00, COD ∞ — literally the value
that crashed the run before the fixes). Yet the **model estimates their market value from
characteristics at COD ~22, median ~1.0** — OpenAVMKit can put a defensible value on
properties the assessor books at zero (useful for PILOT / exemption-impact analysis).
*Caveat: n≈41 holdout sales — directional, not production-grade; `lightgbm` went degenerate
here (PRD 5.6), so use the ngboost/ensemble figure.*

### Commercial — the roll beats the models
| Engine | median | COD |
|---|---|---|
| *assessor* | 0.27 | **40.7** |
| ngboost | 1.04 | 54.1 |
| ensemble | 1.04 | 56.5 |
| lcomp | 1.14 | 57.1 |
| mra | 0.75 | 256 |

Unlike residential, **no model beats the county's commercial roll** (COD 41 vs best-model
54). Commercial is income-driven property; the county roll (however under-leveled at 0.27)
is more uniform than a characteristics model can achieve without rents/income. The trees at
least tame the broken linear MRA (COD 256 → ~55).

### Industrial & Apartment — not modelable here
Industrial (19 holdout sales): every model is unusable (COD 104–354, medians 1.3–5.5×) — thin
*and* income property. Apartment (246 parcels, <20 valid holdout sales) falls below the
ratio-study floor and produces no study. Both are honestly "coverage attempted, not achieved."

---

## 4. Headline findings

1. **Models help where value is characteristics-driven, not where it's income-driven.**
   Residential (COD 13) and farm (COD 28) — big wins over the roll. Commercial/industrial —
   the roll wins or nothing works, because those need income data we don't have. This is the
   same lesson as Berks-vs-Philadelphia, now *within* one county across classes.
2. **The ensemble is the most reliable pick** where a class is modelable (best or tied-best on
   residential, farm; strong on exempt) and it stays well-leveled. Per-class engine winners
   vary (ngboost edges exempt/commercial), so an ensemble hedges.
3. **Exempt valuation is a novel capability** — market values for $0-booked properties.
4. **Thin classes are noise.** Below ~100 sales, individual engines throw wild medians
   (industrial xgboost 5.5×, exempt lightgbm PRD 5.6); their numbers shouldn't be trusted.

## 5. Caveats & reproducibility

- **Sample sizes:** only residential (3.9k) and commercial (213) have robust holdout sets;
  farm (~100), exempt (~41), industrial (19) are small — treat as directional.
- **Two engines excluded:** CatBoost (Windows deadlock at 25 trials) and GWR (ill-conditioned
  on one-hot-heavy features).
- **Run:** `notebooks/pipeline/_run_berks_models.py` (stage-3-only, reuses the 2-clean
  checkpoint), engines in `modeling.instructions.main.run`, per-group `n_trials`/`ind_vars`.
  **Must run with `PYTHONUTF8=1`** and on a build carrying the PR #369 VEI fix.
- Per-engine outputs under `out/models/<class>/main/<engine>/`. Figures depend on the split
  seed and `n_trials`; class rankings (residential/farm win, commercial/industrial don't) are
  the robust result.
