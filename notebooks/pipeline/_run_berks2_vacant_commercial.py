"""Run VACANT (land) models for the commercial group only, us-pa-berks2.

Commercial was skipped in the original v6 run (settings vacant.skip); that skip
is now removed. 71 valid vacant commercial sales clear the modeling floor.
Scopes run_models to the commercial group in-memory so residential/farm vacant
models are not re-run. Reuses the existing spatial-lag checkpoint and canonical
splits; writes out/models/commercial/vacant/ like the other groups.

Run from notebooks/pipeline/:  python _run_berks2_vacant_commercial.py
"""
import init_notebooks
init_notebooks.setup_environment()

import openavmkit.benchmark
from openavmkit.pipeline import (
    init_notebook, from_checkpoint, load_settings,
    load_cleaned_data_for_modeling, enrich_sup_spatial_lag,
)

LOC = "us-pa-berks2"
V = True
init_notebook(LOC)

settings = load_settings()
settings["modeling"]["instructions"]["model_groups"] = ["commercial"]

sup = load_cleaned_data_for_modeling(settings)
sup = from_checkpoint("3-model-00-enrich-spatial-lag", enrich_sup_spatial_lag,
    {"sup": sup, "settings": load_settings(), "verbose": False})

openavmkit.benchmark.run_models(
    sup, settings,
    save_params=True, use_saved_params=True, save_results=True,
    verbose=V, run_main=False, run_vacant=True, run_ensemble=True,
    do_shaps=False, do_plots=False,
)
print("COMMERCIAL VACANT DONE", flush=True)
