"""Headless full nb1->nb3 run for us-pa-berks2 (replicates _run_berks_01/02/03).

Run from notebooks/pipeline/:  python _run_all_berks.py
Skips the interactive locality prompt and cloud_sync; disables SHAP/plots for speed
(we only need ratio studies + MRA params). Clears all three stage checkpoints.
"""
import sys
import os
from pathlib import Path
_envfile = Path(__file__).resolve().parents[1] / ".env"
if _envfile.exists():
    for _line in _envfile.read_text().splitlines():
        if "=" in _line and not _line.strip().startswith("#"):
            _k, _v = _line.split("=", 1)
            os.environ.setdefault(_k.strip(), _v.strip())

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


# ===================== STAGE 1: ASSEMBLE =====================
banner("STAGE 1: ASSEMBLE")
delete_checkpoints("1-assemble")
dataframes = from_checkpoint("1-assemble-01-load_dataframes", load_dataframes,
    {"settings": load_settings(), "verbose": V})
sup = from_checkpoint("1-assemble-02-process_data", process_dataframes,
    {"dataframes": dataframes, "settings": load_settings(), "verbose": V})
sup = from_checkpoint("1-assemble-03-enrich_streets", enrich_sup_streets,
    {"sup": sup, "settings": load_settings(), "verbose": V})
sup = from_checkpoint("1-assemble-04-tag_modeling_groups", tag_model_groups_sup,
    {"sup": sup, "settings": load_settings(), "verbose": V})
write_notebook_output_sup(sup, "1-assemble", parquet=True, gpkg=False, shp=False)
print("STAGE 1 DONE", flush=True)

# ===================== STAGE 2: CLEAN =====================
banner("STAGE 2: CLEAN")
delete_checkpoints("2-clean")
settings = load_settings()
sup = read_pickle("out/1-assemble-sup")
sup = fill_unknown_values_sup(sup, settings)
sup = from_checkpoint("2-clean-00-horizontal-equity",
    mark_horizontal_equity_clusters_per_model_group_sup,
    {"sup": sup, "settings": settings, "verbose": V,
     "do_land_clusters": True, "do_impr_clusters": True})
sup = from_checkpoint("2-clean-01-process_sales", process_sales,
    {"sup": sup, "settings": load_settings(), "verbose": V})
sup = from_checkpoint("2-clean-02-sales-scrutiny", run_sales_scrutiny,
    {"sup": sup, "settings": load_settings(),
     "drop_cluster_outliers": True, "drop_heuristic_outliers": True, "verbose": V})
sup = collapse_sparse_categories_sup(sup, load_settings())
write_notebook_output_sup(sup, "2-clean")
print("STAGE 2 DONE", flush=True)

# ===================== STAGE 3: MODEL =====================
banner("STAGE 3: MODEL")
delete_checkpoints("3-model")
settings = load_settings()
sup = load_cleaned_data_for_modeling(settings)
write_canonical_splits(sup, load_settings(), verbose=V)
sup = from_checkpoint("3-model-00-enrich-spatial-lag", enrich_sup_spatial_lag,
    {"sup": sup, "settings": load_settings(), "verbose": V})
write_parquet(sup.universe, "out/look/3-spatial-lag-universe.parquet")
write_parquet(sup.sales, "out/look/3-spatial-lag-sales.parquet")
try_variables(sup, load_settings(), V, plot=False)
# use_saved_params=True: hyperparameters frozen across runs so data/feature changes are
# attributable on the holdout (v8/v9). A re-tune run (v10) sets this to False once, then
# re-freezes with the newly saved params.
try_models(sup=sup, settings=load_settings(), save_params=True, use_saved_params=True, verbose=V,
           run_main=True, run_vacant=True, run_ensemble=True, do_shaps=False, do_plots=False)
identify_outliers(sup=sup, settings=load_settings())
results = from_checkpoint("3-model-02-finalize-models", finalize_models,
    {"sup": sup, "settings": load_settings(), "save_params": True,
     "use_saved_params": True, "verbose": V})
run_and_write_ratio_study_breakdowns(load_settings())
print("STAGE 3 DONE -- ALL COMPLETE", flush=True)
