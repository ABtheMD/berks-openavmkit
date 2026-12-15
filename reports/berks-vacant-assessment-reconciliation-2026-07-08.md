# Berks County (PA) — Vacant-Land Assessment-Level Reconciliation

**Generated:** 2026-07-08
**Locality:** `us-pa-berks` (Berks County, Pennsylvania)
**Purpose:** Reconcile two Berks vacant-land assessment-level estimates produced on
different openavmkit configurations — **~3%** (Richie, `philly-patches-0.6.0`) vs
**~26%** (this project, `feature/settings-generator`) — and establish the defensible figure.

---

## 1. The headline

Both numbers are internally consistent. They differ because they measure vacant land
against **different denominators**, and one denominator is inflated by an over-fit model.

| Estimate | Denominator | Vacant assessed % of market |
|---|---|---|
| Richie ~3% | **modeled** value (his `vacant` LightGBM) | 2.5% median / 3.1% ratio-of-medians |
| This project ~26% | actual **sale price** (non-exempt vacant) | 25.6% median-of-ratios |
| **Reconciled (corrected)** | modeled value, **calibrated to out-of-sample sales** | **~8–10% median / ~27% value-weighted** |

**Defensible statement:** Berks assesses vacant land at roughly **a tenth of market on a
per-parcel basis (~8–10%)**, with agricultural / preferential-assessment (Act 319 "Clean &
Green") parcels in the low single digits. The flat **3% is directionally correct (severe
under-assessment) but overstated ~3×** by a vacant model that over-predicts on a thin sample.

---

## 2. Where the 3% comes from

Source: `us-pa-berksRichie/out/reassessment_parcels.parquet`, `category == "Vacant Land"`
(n = 11,140). The metric is **`cama` (current assessed) ÷ `prediction` (his modeled value)**:

- median `cama/prediction` = **2.5%**
- ratio-of-medians = **3.1%**
- median `prediction/cama` (`pr`) = **39×** — his model says vacant land is worth ~39× its
  current assessment.

## 3. Why it reads 3× too low: the vacant model over-predicts

Checked against his own vacant sales (`out/models/vacant/main/ensemble/`):

| Set | n | median `prediction / sale` |
|---|---|---|
| Training sales (`pred_sales`) | 77 | **1.04** (near-perfect fit) |
| Holdout sales (`pred_test`) | 16 | **3.20** (over-predicts 3.2×) |

The 1.04-fit / 3.20-out-of-sample gap is a **textbook overfit signature** — expected when a
single LightGBM is trained on only **77 vacant sales**. His `prediction` denominator is
therefore ~3.2× too high on unseen parcels, which deflates the assessed-% metric by the same
factor.

**Calibration re-run** (divide his vacant predictions by the out-of-sample factor, recompute):

| Vacant Land (n = 11,140) | median | ratio-of-medians | aggregate (value-weighted) |
|---|---|---|---|
| Raw (his prediction) | 2.5% | 3.1% | 8.6% |
| **Calibrated ÷3.20 (holdout level)** | **8.2%** | **9.8%** | **27.5%** |

After correction the figure lands on high single digits per parcel / ~27% value-weighted —
consistent with this project's sale-based estimates.

## 4. Why the two configs produce different numbers

Structural `settings.json` differences (both configs value the same county):

| Dimension | This project | Richie |
|---|---|---|
| Grouping field | `land_class` | `category_code` |
| Model groups | 6 by land class; **vacant folded into each class** | `residential_sf`/`residential_mf`, `commercial` (C+I+A), `farm` (vacant-farm), **standalone `vacant` = all `is_vacant`** |
| Engines (main) | assessor, mra, multi_mra, xgboost, lightgbm, ngboost, lcomp + ensemble | **lightgbm only** |
| Vacant valuation | assessor + mra; skipped for comm/ind/exempt/apt | **lightgbm only**, all groups |
| Land pathway | none (valued in-group) | **hedonic / allocation** land pathway |
| Time adjustment | default | monthly |

The three choices that create the 3%:
1. **A dedicated `vacant` model group** fits one model to ~77 vacant sales.
2. **Single-engine LightGBM** (no ensemble/assessor baseline) leaves the tree's
   extrapolation untempered → 3.2× over-prediction.
3. **A modeled denominator** (hedonic/allocation land value), inflated by (1) and (2),
   instead of actual sale price.

## 5. The genuinely true picture (both configs agree once aligned)

Berks under-assesses vacant land badly, but the honest figure depends on the yardstick:

- **~3%** — vs his uncalibrated model → **overstated** (over-fit denominator).
- **~8–10%** — per-parcel, corrected for out-of-sample over-prediction.
- **~27%** — value-weighted (large parcels assessed nearer market than small ones).
- **~14–26%** — vs actual sale prices (agricultural/Clean-&-Green raw land at the low end;
  residential vacant at the high end).

## 6. Recommendation for the vacant model

The vacant group is below a reliable modeling floor (77 training sales, 16 holdout). To make
a vacant valuation defensible:
- **Add an ensemble / assessor baseline** rather than lone LightGBM, to temper extrapolation.
- **Report the out-of-sample (holdout) ratio** alongside any assessment-level claim, so
  over-prediction is visible.
- **Separate agricultural (Act 319) vacant** from ordinary vacant land — they are assessed on
  entirely different bases (use-value vs market) and blend into a misleading single number.

---

## Reproducibility

- His figure: `us-pa-berksRichie/out/reassessment_parcels.parquet`, `category=="Vacant Land"`,
  `cama / prediction`.
- Over-prediction factor: `us-pa-berksRichie/out/models/vacant/main/ensemble/pred_test.parquet`
  (holdout) and `pred_sales.parquet` (train), `prediction / sale_price_time_adj`.
- Sale-based figures: `us-pa-berks/out/2-clean-sup.pickle` universe, `is_vacant==True`,
  `assr_market_value / sale_price`, and per-group `out/models/<group>/reports/ratio_study.md`.
- All computations run with `PYTHONUTF8=1`.
