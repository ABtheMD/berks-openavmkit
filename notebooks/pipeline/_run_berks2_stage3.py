"""Headless full nb1->nb3 run for us-pa-berks2 (replicates _run_berks_01/02/03).

Run from notebooks/pipeline/:  python _run_all_berks.py
Skips the interactive locality prompt and cloud_sync; disables SHAP/plots for speed
(we only need ratio studies + MRA params). Clears all three stage checkpoints.
"""
import sys
import init_notebooks
init_notebooks.setup_environment()

from openavmkit.pipeline import (
    init_notebook, from_checkpoint, delete_checkpoints, read_pickle,
    load_settings, load_dataframes, process_dataframes, enrich_sup_streets,
    tag_model_groups_sup, write_notebook_output_sup,
    fill_unknown_values_sup, mark_horizontal_equity_clusters_per_model_group_sup,
    process_sales, run_sales_scrutiny, collapse_sparse_categories_sup,
    load_cleaned_data_for_modeling, write_canonical_splits, enrich_sup_spatial_lag,
    write_parquet, try_variables, try_models, identify_outliers, finalize_models,
    run_and_write_ratio_study_breakdowns,
)

LOC = "us-pa-berks2"
V = False
init_notebook(LOC)


def banner(t):
    print(f"\n{'='*70}\n{t}\n{'='*70}", flush=True)


# ===== STAGE 3 ONLY (resume; reuses out/2-clean + existing checkpoints) =====

banner("STAGE 3: MODEL")
# checkpoints kept for resume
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
print("STAGE 3 DONE -- ALL COMPLETE", flush=True)
