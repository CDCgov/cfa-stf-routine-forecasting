"""Builder fits through publication using the integration surveillance providers."""

import json

import polars as pl
import pytest
from tests.integration.model_test_utils import (
    FORECAST_DIR_NAME,
    assert_model_outputs,
    configure_data_mode,
    run_pyrenew,
)

from cfa.stf.routine.run_storage import find_fits


@pytest.mark.model_integration
def test_pyrenew_forecast(pipeline_workspace, monkeypatch, request):
    disease = request.config.getoption("--model-test-disease")
    location = request.config.getoption("--model-test-location")
    warmup = request.config.getoption("--pyrenew-warmup")
    samples = request.config.getoption("--pyrenew-samples")
    configure_data_mode(request, monkeypatch)
    for variant in ("h", "e", "he"):
        run_pyrenew(
            pipeline_workspace,
            disease,
            location,
            variant=variant,
            num_warmup=warmup,
            num_samples=samples,
            max_tree_depth=request.config.getoption("--pyrenew-max-tree-depth"),
        )
    models = ["pyrenew_h", "pyrenew_e", "pyrenew_he"]
    assert_model_outputs(pipeline_workspace, disease, location, models)
    fits = find_fits(pipeline_workspace / FORECAST_DIR_NAME)
    for model in models:
        directory = fits[(location, disease, model)]
        assert not (directory / "data/data_for_model_fit.json").exists()
        config = json.loads((directory / "model_config.json").read_text())
        assert config["sampling"]["num_warmup"] == warmup
        assert config["retained_samples"]["draws_per_chain"] == samples
        rows = pl.read_parquet(directory / "samples.parquet")
        assert set(rows[".draw"]) == set(range(1, 2 * samples + 1))
        assert rows[".value"].is_finite().all()
        assert len(list((directory / "figures").glob("*.pdf"))) == (
            4 if model == "pyrenew_he" else 2
        )
