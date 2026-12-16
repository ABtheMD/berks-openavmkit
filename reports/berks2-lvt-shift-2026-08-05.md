# Berks County LVT Shift Analysis — Revenue-Neutral Scenarios on the openavmkit v6 Roll

**Date:** 2026-08-05
**Engine:** [LVTShift](https://github.com/gregmiller00/LVTShift) (`model_split_rate_tax` /
`model_full_building_abatement`, local clone `..\LVTShift`, beside this repo), driven by
`notebooks/pipeline/data/us-pa-berks2/_lvt_shift.py`
**Values:** openavmkit v6 sales ensemble (residential/farm) + income-approach final roll
(commercial/industrial/apartment); assessor land fraction for the land/improvement split
**Companion:** city-scope full-stack model in `LVTShift/cities/reading/model.ipynb`
**Design doc:** `docs/superpowers/specs/2026-08-05-berks2-lvt-shift-design.md`

## Setup

150,985 parcels; 146,526 taxable (exempt group excluded). Levy simulated = school
(FY2025-26 PDE mills, 20 districts) + county (9.0130 mills, official 2026) =
**$774.7M**, revenue-neutral **per taxing jurisdiction** in every scenario (county levy
re-rated county-wide; each school district levy re-rated within its district; solver
residual < $1 per levy). Municipal mills are not modeled (DCED postback-only) — all
results are the school+county share of the stack.

Act 319 **clean & green parcels (7,365) are held out** of the solve via the library's
`exclude_mask` — their bills stay at status quo, reflecting preferential use-value
assessment under state law — with one sensitivity (S4cg) including them.

| ID | Basis | Land:impr ratio | Meaning |
|----|-------|------|---------|
| S0 | assessed (1994 roll) | current mills | status quo |
| S1 | modeled market | 1:1 | reassessment only |
| S2 / S3 | modeled market | 2:1 / 5:1 | split-rate |
| S4 | modeled market | land only | pure LVT |
| S4cg | modeled market | land only | C&G not held out |
| S5a/b/c | assessed | 2:1 / 5:1 / land only | implementable without reassessment |
| S3v / S4v | modeled market | 5:1 / land only | land-basis sensitivity: vacant-model land shares |

## Headlines

**1. Owner-occupied homes break even or win under pure LVT.** Residential homesteads
(70,199): median bill $4,592; under pure LVT the median change is **−$3/yr** (50.1%
pay less) on the assessor land basis, and **−$429/yr** (61.9% pay less) on the
market-derived land basis (see the land-basis sensitivity section). The
scary-sounding "+6% median residential increase" is a *reassessment* effect (S1
alone: +$162 median), not an LVT effect — going from reassessed 1:1 to pure land
does not hurt, and likely helps, the median homestead.

**2. Reassessment does half the work.** Gross redistribution is $99.8M under
reassessment-only (S1) and $193.9M under pure LVT (S4). At CLR 0.321 the 1994 roll is
so stale that any modernization — with or without LVT — reshuffles bills of similar
magnitude to the LVT shift itself. Analyses that skip the S1 baseline conflate the two.

**3. Class winners and losers (S4 vs S0, net $M, S0>0 parcels):**

| Class | S1 reassess-only | S4 pure LVT | S4 median % | share paying less (S4) |
|---|---|---|---|---|
| apartment (246) | −$6.8M | **−$11.2M** | −46.7% | 70% |
| industrial (923) | −$2.9M | **−$12.6M** | +1.7% (median), −35% of class total | 48% |
| residential (130k) | +$12.6M | −$4.7M | +6.1% | 44% |
| commercial (7.8k) | −$7.3M | **+$15.0M** | +60.6% | 30% |
| farm non-C&G | +$3.0M | **+$11.4M** | 0% median (89% held out) | — |

Apartments win twice: they are currently over-assessed (0.342 vs CLR 0.321 → S1 −5%)
*and* improvement-heavy. Industrial's total falls 35% but its median parcel is flat —
the cut concentrates in big improvement-heavy plants. Commercial's increase concentrates
in land-heavy strips and severely under-assessed parcels; improvement-heavy malls win
big (the county's largest assessed commercial parcel, a Wyomissing mall at $2.5M/yr,
drops to $116k under S4 — its modeled value is ~$8.8M against a ~$55M-equivalent
assessment; mall-value collapse is real and reassessment would recognize it).

**4. Vacant land is the payer.** Median vacant bill $345 → **$1,744 (~5×)** under S4;
92% of the top land-share decile pays more. That is the intended LVT incentive:
holding land idle stops being nearly free.

**5. Clean & green is the fulcrum for farms.** With Act 319 held out, farms shift
+$11.4M (all borne by the ~11% not enrolled). If C&G lost preferential treatment
(S4cg), farms would absorb **+$51.2M (+134% median for enrolled parcels)** and
residential county-wide would drop −$38.4M. Any real-world LVT design for a PA county
must decide what happens to Act 319 — it moves more money than the class shift itself.

**6. The 1 Deka Rd finding.** East Penn Manufacturing's battery plant (689,057 sqft
finished area, 11.83 acres, LUC 2410) is carried on the roll at **$21,200 total
($0 improvements)** and pays **$875/yr** school+county. The income approach values it
at **$36.4M**; reassessment-only implies ~**$465k/yr**, pure LVT ~**$321k/yr** (using
the peer-median land fraction, since the assessor's 100%-land split is degenerate).
Whether this is a KOZ/LERTA abatement or a roll artifact needs verification before
citing — but it is the single largest under-taxation the simulation surfaced. 41 other
parcels with $0 assessed but positive modeled value (mostly large commercial) would
pick up $1.3M under reassessment; some may be abated or exempt-in-practice.

**7. The equity verdict depends on the land basis — and the market basis favors the
vulnerable.** On the assessor's 1994 land fractions, pure LVT looks regressive at the
margins: SVI Q5 +12.5% median, tenant-occupied +21.2%, Reading SD +9.8%. On the
market-derived land basis (S4v), every one of those reverses: **Q5 −21.6% (64% pay
less), tenant-occupied 0.0%, Reading SD −24.9% (67% pay less)**, while Q1 stays flat.
The mechanism: the 1994 roll still prices Reading-area land as if it were 1994 —
today's vacant-lot market says urban land under rowhouses is nearly worthless while
suburban land appreciated, so market-based shares shift the land levy outward and
dense urban housing (high improvement share) wins. Reassessment alone (S1, basis-
invariant) still raises Q5/Reading bills modestly (+8.8% / +9.4% median) by correcting
under-assessment; it is the LVT component that turns progressive on the better basis.
Note also the statutory-vs-economic caveat: land tax incidence cannot be passed
through to tenants in theory; we report statutory bills only.

**8. Municipal extremes (S4 median, n≥100):** improvement-heavy suburbs win — Lower
Heidelberg −26%, Maidencreek −24%, South Heidelberg −16%; land-heavy and stale-assessed
municipalities pay — Robeson +25%, Sinking Spring +24%, Richmond +23%, Wyomissing +20%
(its residential base is land-expensive even as its mall wins).

**9. Implementable-today two-rate (S5, assessed basis, no reassessment):** directions
match the modeled scenarios — apartments/industrial win, vacant land pays (+210%
median under S5c) — but magnitudes are muted and inherit every 1994 inequity (the
assessed land share is 29.5% vs 32.2% modeled). A two-rate ordinance without
reassessment moves real money in the right direction while leaving stale-roll
winners/losers untouched.

**Rate context:** the pure-LVT levy implies an average **4.15%/yr tax on market land
value** (vs 1.34% uniform on total market value under S1). PA rate caps and Act 1
index limits are out of scope but would bind long before full LVT in some districts.

## Land-basis sensitivity (S4 vs S4v)

The v6 pipeline already contains openavmkit's vacant-sale land models for residential
and farm (`out/models/{residential,farm}/vacant/ensemble/`, trained on 1,619 + 320
vacant sales since 2020, clamped to [0, total]). S4v reruns pure LVT with land share =
vacant ensemble / main ensemble for the 136,790 covered residential/farm parcels
(assessor fraction elsewhere).

- **Class totals are basis-robust**: residential −$4.7M → −$5.1M, commercial +$15.0M →
  +$16.0M, apartment/industrial essentially unchanged. Parcel bill correlation 0.984.
- **The within-residential geography is not**: 36% of parcels (52,818 residential)
  flip winner/loser status. Median residential: +6.1% (S4) → **−9.6%** (S4v).
  Municipal winners become the dense rowhouse boroughs — Bechtelsville, Boyertown,
  Shillington, Kenhorst, Laureldale, Mount Penn all around −25 to −30% median.
- **Aggregate land shares**: residential nearly identical (30.6% modeled vs 30.2%
  assessor) — but parcel-level correlation of shares is only 0.42, and 30% of
  residential parcels differ by >15 points. Farm land share 51.5% modeled vs 28.3%
  assessed (the assessor badly understates farmland's land component).
- **Vacant-land bills are basis-invariant** (+271% vs +276% median) — the core LVT
  incentive does not depend on the split source.

## Resolving the land basis: what we tried and what won (2026-08-06)

Follow-up work attacked the land-basis question from two directions.

**Commercial vacant models: attempted, failed validation.** Commercial's vacant-model
skip in settings was config, not a data floor — 71 valid vacant commercial sales clear
openavmkit's 15-sale minimum. The run works mechanically
(`notebooks/pipeline/_run_berks2_vacant_commercial.py`, outputs under
`out/models/commercial/vacant/`) but the land predictions aggregate to **5.3× the
total-value predictions** (MRA component alone 10.5×) with share correlation ~0.00
against the assessor. 71 small vacant lots cannot price land under improved commercial
stock. The settings skip is restored; commercial keeps the assessor fraction.

**Kolbe–Yatchew: wired into openavmkit, works on its assumptions, needs calibration
at county scale.** The dormant estimator is now a public API —
`openavmkit.modeling.run_kolbe_yatchew_land_analysis` (plot/output made optional, a
universe-coverage bug fixed, unit-tested on synthetic data in
`tests/test_kolbe_yatchew.py`, where it recovers the building coefficient and land
surface as designed). On real county data, raw K-Y fails: it assumes land value is
linear in lot area, and Berks vacant sales say the true size elasticity is ~0.52 —
so raw output runs ~5–6× actual vacant prices. A log-log calibration on vacant sales
(out-of-fold; same trick as the income-approach location factors) fixes scale and
elasticity while keeping K-Y's all-sales spatial pattern (`_ky_land.py`,
`out/land/ky-residential-cal.parquet`).

**Validation ladder** — median absolute % error predicting held-out vacant sale
prices (residential, canonical test parcels only, n≈85–100):

| Land basis | medAPE | COD | log-corr |
|---|---|---|---|
| vacant-sale ensemble (S4v basis) | **44.4%** | **44.9** | **0.720** |
| calibrated Kolbe–Yatchew | 47.9% | 52.2 | 0.589 |
| assessor fraction / CLR | 65.4% | 64.9 | 0.677 |

For commercial (71 vacant sales), the **assessor fraction wins outright** (medAPE
54.3%, log-corr 0.840) — the 1994 commercial land tables hold up better than
anything the thin sales can build.

**Robustness of the equity flip (S4k scenario).** Rerunning pure LVT with calibrated
K-Y residential land (farm keeps vacant-model, rest assessor):

| Lens (median, % paying less) | S4 assessor | S4v vacant-model | S4k KY-calibrated |
|---|---|---|---|
| SVI Q5 most vulnerable | +12.5% (38%) | −21.6% (64%) | −15.6% (60%) |
| Reading SD | +9.8% (41%) | −24.9% (67%) | −12.3% (58%) |
| tenant-occupied | +21.2% (30%) | 0.0% (44%) | 0.0% (49%) |
| residential homesteads | 0.0% (49%) | −8.8% (60%) | −37.9% (84%) |
| vacant land | +271% (5%) | +276% (5%) | +591% (3%) |

Both market-derived bases agree on **direction** for every lens: the regressive
appearance of pure LVT was an artifact of the 1994 land fractions. Magnitudes differ
because K-Y-calibrated implies a lower aggregate land share (25.2% vs
37.7%; correction 2026-12-15: both figures are land shares across all property classes,
not residential ones; on homes alone K-Y-calibrated gives about 10%); the S4v basis remains the best-validated and is the reference. Bottom line:
the best available land basis is now chosen empirically per class — vacant-sale
ensemble for residential/farm, assessor fraction for commercial/industrial/apartment
— and the LVT equity conclusions survive every basis that beats the assessor.

## Limitations

- **Municipal mills missing** county-wide (school+county stack only). Reading city's
  full stack (46.16 mills incl. city 19.217) is covered by the separate Reading model.
- **Assessor land fractions** (1994) misallocate land across parcels (share
  correlation with the vacant-model basis only 0.42) even though the residential
  aggregate is right — measured, not just asserted, by the S4v sensitivity. 292
  improved parcels had degenerate splits (100% land or 100% improvement) and received
  peer-median fractions; 49 condo-style parcels with land=$0 still pay ~nothing under
  S4 (allocation artifact). C/I/A groups have no vacant models — assessor fractions
  in all scenarios.
- **C&G parcels' held-out bills** are computed from base-year market value, not their
  true (lower) use-value bills — their S0 baseline is overstated, which slightly
  overstates the revenue absorbed by everyone else in all scenarios equally.
- **Homestead exclusion amounts** not modeled county-wide (flag used as a lens);
  ~1,000 income-roll parcels are assessor/CLR fallback values; 383 UNKNOWN-group
  parcels likewise.
- Modeled values are AVM outputs (residential COD ~12; commercial/industrial income
  hybrid at assessor parity) — parcel-level bills are scenario estimates, not appraisals.

## Reproduce

```
python notebooks/pipeline/data/us-pa-berks2/_lvt_shift.py
```
Outputs: `out/lvt/parcel-bills.parquet` (per-parcel bills, all scenarios, all lenses),
`out/lvt/run.log` (full solver log + lens tables).
