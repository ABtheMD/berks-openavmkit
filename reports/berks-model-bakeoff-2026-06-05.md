# Berks County (PA) — Model Bake-Off (Residential)

**Generated:** 2026-06-05
**Locality:** `us-pa-berks` (Berks County, Pennsylvania)
**Build:** `feature/settings-generator` @ merge `0df1e63` (openavmkit **v0.6.0**)
**Valuation date:** 2026-01-01
**Companion to:** `reports/berks-county-ratio-study-2026-06-03.md`

We had reported Berks on the **MRA** (linear) model only. openavmkit v0.6.0 exposes a
fuller menu of model engines, so this is a head-to-head **bake-off** on the same data,
features, and train/test split — **goal: lowest COD** (uniformity). The enriched residential
feature set is unchanged from the main report (16 characteristics + `school_district` +
collapsed land-use); only the model *engine* varies.

---

## 1. Setup

- **Engines compared:** `assessor` (the county's existing roll, as baseline), `mra` (linear
  OLS, our prior production model), `multi_mra` (local OLS per location + global fallback),
  `xgboost` / `lightgbm` / `catboost` (gradient-boosted trees), `ngboost` (probabilistic
  gradient boosting), `lcomp` (layered/bagged comparable-sales, new in v0.6.0), and an
  optimized `ensemble` blend.
- **`gwr` (geographically weighted regression) was dropped.** On this feature set (78
  one-hot land-use levels + 20 school districts + condition/exterior/etc.), GWR's
  per-location regressions are singular — it produced 100k+ "ill-conditioned matrix"
  warnings and unreliable local fits. *Finding: GWR is a poor fit for a high-cardinality
  one-hot feature set.*
- **Comparison basis:** ratio study, `max_trim = 0.1`, ratios vs time-adjusted sale price.
  The **holdout** COD is the honest accuracy number (study COD is shown to expose
  overfitting). Same canonical train/test split across all engines.
- Run as a stage-3-only pass (`_run_berks_models.py`) reusing the 2-clean checkpoint.

---

## 2. Results — Berks residential

Ranked by holdout COD (best first):

| Engine | COD study / **holdout** | Median | PRD | RMSE | VEI |
|---|---|---|---|---|---|
| **XGBoost** | 10.7 / **13.1** | 0.98 | 1.01 | $52.8k | −15.3 |
| **LightGBM** | 11.4 / **13.1** | 0.98 | 1.01 | $53.4k | −17.3 |
| NGBoost | 9.7 / **13.2** | 0.98 | 1.01 | $53.5k | −13.5 |
| Ensemble (optimized blend) | 7.6 / **13.5** | 0.98 | 1.01 | $54.0k | −8.6 |
| lcomp (layered comparables) | 11.7 / **14.1** | 0.98 | 1.02 | $57.6k | −21.4 |
| CatBoost | 5.4 / **15.0** | 0.99 | 1.01 | $59.0k | +2.6 |
| multi-MRA (spatial) | 12.9 / **15.8** | 0.98 | 1.02 | $64.4k | −12.4 |
| **MRA** (prior production) | 15.7 / **16.3** | 0.98 | 1.02 | $66.8k | −11.2 |
| *assessor (existing roll)* | 17.7 / **18.8** | 0.31 | 0.98 | $242k | +43.2 |

*IAAO single-family targets: median 0.90–1.10; COD ≤ 15; PRD 0.98–1.03. VEI: 0 = perfect
vertical equity (openavmkit-scale, directionally consistent with PRD).*

---

## 3. Findings

**1. Gradient-boosted trees win.** XGBoost and LightGBM tie at **holdout COD ~13.1**, a
**~20% improvement over MRA (16.3)** and comfortably under the IAAO ≤15 target on *both*
study and holdout. RMSE falls from $66.8k (MRA) to ~$53k. Trees capture the
non-linearities and interactions (size × district × condition) that a linear model cannot.

**2. NGBoost matches the trees and adds uncertainty.** At COD 13.2 it is statistically tied
with XGBoost/LightGBM, and as a probabilistic model it yields a prediction *distribution*
(confidence intervals) per parcel — useful for flagging low-confidence valuations.

**3. The ensemble is now usable — the earlier level problem is gone.** It posts COD 13.5 at
**median 0.98** (not the under-leveled 0.65 we flagged when MRA was the only good component).
With seven well-leveled models in the blend, openavmkit's ensemble optimizer down-weights
the stale `assessor` leg, so the blend is both tight and correctly leveled.

**4. CatBoost overfits at these settings.** Study COD 5.4 but holdout 15.0 — a large gap.
Its 5.4 is memorization, not skill; it needs more tuning trials / stronger regularization
before it competes. (It does post the best VEI, +2.6, i.e. the most vertically equitable.)

**5. Spatial linear (multi-MRA) barely helps.** 15.8 vs MRA's 16.3 — local-OLS adds little
here; the trees extract far more from the same location fields.

**6. All modeled engines are well-leveled and in PRD spec** (median ~0.98, PRD ~1.01) and
all dramatically beat the county roll on every metric — including vertical equity, where the
roll's VEI of **+43.2** dwarfs every model's |VEI| (≤21).

---

## 4. The trade-off: accuracy vs interpretability

The trees win on accuracy but lose **interpretability**. The MRA gives transparent
per-feature dollar weights (e.g. "+$103/sqft", the +$109k school-district spread) that an
assessor can defend in an appeal. A tree model has no such coefficients — its explanations
come from SHAP (v0.6.0 writes a `contributions_map`), which is directional and per-parcel,
not a simple rate card.

**Recommendation:**
- Use **XGBoost (or the ensemble)** when the goal is the most accurate, uniform roll —
  holdout COD ~13, under the IAAO target.
- Keep **MRA** when transparent, defensible weights matter more than the last few COD points.
- A practical hybrid (common in mass appraisal): value with the tree/ensemble, **explain**
  with MRA + comparables. NGBoost is worth carrying for its uncertainty estimates.
- Before trusting CatBoost, re-tune it (more trials, regularization) to close the
  study↔holdout gap.

---

## 5. Reproducibility

- Engines set in `modeling.instructions.main.run`; run via
  `notebooks/pipeline/_run_berks_models.py` (stage-3-only, reuses the 2-clean checkpoint),
  `run_ensemble=True`, `do_shaps=False`/`do_plots=False` (speed; SHAP available separately).
- Per-engine outputs under `out/models/residential/main/<engine>/`
  (`pred_sales`/`pred_test`, params/contributions where applicable).
- Figures depend on the train/test split seed, `n_trials` (10 here), and trimming settings;
  absolute COD will move modestly on re-tune. The **ranking** (trees < ensemble < lcomp <
  catboost < multi-MRA < MRA < assessor) is the robust result.
