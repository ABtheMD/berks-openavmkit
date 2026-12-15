"""Stage-3-only model bake-off for us-pa-berks on openavmkit v0.6.0.

Reuses the existing 2-clean checkpoint (assemble/clean unchanged) and re-runs
modeling with the expanded engine list in settings (assessor, mra, multi_mra,
gwr, xgboost, lightgbm, catboost, ngboost, lcomp + ensemble). Goal: compare
ratio-study metrics (COD/PRD/VEI) across engines.

Run from notebooks/pipeline/:  python _run_berks_models.py
"""
import init_notebooks
init_notebooks.setup_environment()

from openavmkit.pipeline import (
    init_notebook, from_checkpoint, delete_checkpoints, load_settings,
    load_cleaned_data_for_modeling, write_canonical_splits, enrich_sup_spatial_lag,
    write_parquet, try_variables, try_models, identify_outliers, finalize_models,
    run_and_write_ratio_study_breakdowns,
)

LOC = "us-pa-berks"
V = False
init_notebook(LOC)

print("=" * 70, flush=True)
print("BERKS MODEL BAKE-OFF (stage 3 only, reusing 2-clean checkpoint)", flush=True)
print("=" * 70, flush=True)

delete_checkpoints("3-model")
settings = load_settings()
sup = load_cleaned_data_for_modeling(settings)
write_canonical_splits(sup, load_settings(), verbose=V)
sup = from_checkpoint("3-model-00-enrich-spatial-lag", enrich_sup_spatial_lag,
    {"sup": sup, "settings": load_settings(), "verbose": V})
write_parquet(sup.universe, "out/look/3-spatial-lag-universe.parquet")
write_parquet(sup.sales, "out/look/3-spatial-lag-sales.parquet")
try_variables(sup, load_settings(), V, plot=False)
try_models(sup=sup, settings=load_settings(), save_params=True, verbose=V,
           run_main=True, run_vacant=True, run_ensemble=True, do_shaps=False, do_plots=False)
identify_outliers(sup=sup, settings=load_settings())
results = from_checkpoint("3-model-02-finalize-models", finalize_models,
    {"sup": sup, "settings": load_settings(), "save_params": True,
     "use_saved_params": True, "verbose": V})
run_and_write_ratio_study_breakdowns(load_settings())
print("BAKE-OFF DONE -- ALL COMPLETE", flush=True)
