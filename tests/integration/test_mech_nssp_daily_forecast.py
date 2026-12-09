import tomllib

import polars as pl
import pytest
from tests.integration.generate_test_data import FORECAST_DATE
from tests.integration.model_test_utils import (
    FORECAST_DIR_NAME,
    MECH_REVISION_MARGIN_DAYS,
    assert_model_outputs,
    build_mech_nssp_daily_filter_state,
    configure_data_mode,
    run_mech_nssp_daily,
)

from cfa.stf.routine.run_storage import find_fits


@pytest.mark.model_integration
def test_mech_nssp_daily_forecast(pipeline_workspace, monkeypatch, request):
    disease = request.config.getoption("--model-test-disease")
    location = request.config.getoption("--model-test-location")
    if disease != "covid":
        pytest.skip("The mechanistic daily NSSP model is fitted for covid only")
    configure_data_mode(request, monkeypatch)
    filter_state_root = build_mech_nssp_daily_filter_state(
        pipeline_workspace, disease, location
    )

    run_mech_nssp_daily(
        pipeline_workspace, disease, location, filter_state_root=filter_state_root
    )

    assert_model_outputs(pipeline_workspace, disease, location, ["mech_nssp_daily"])
    model_dir = find_fits(pipeline_workspace / FORECAST_DIR_NAME)[
        (location, disease, "mech_nssp_daily")
    ]
    samples = pl.read_parquet(model_dir / "samples.parquet")
    # Draws cover the forecast only; the saved state holds the fitted history.
    assert samples.get_column("date").min() == FORECAST_DATE
    assert samples.get_column(".variable").unique().to_list() == ["observed_ed_visits"]
    assert samples.get_column("geo_value").unique().to_list() == [location]
    assert samples.get_column(".value").is_finite().all()

    with (model_dir / "resume_diagnostics.toml").open("rb") as file:
        diagnostics = tomllib.load(file)
    assert diagnostics["forecast_date"] == FORECAST_DATE
    # The filter state stopped short of the settled days, so the restored filter
    # assimilates those before the fork takes the provisional days.
    assert diagnostics["newly_settled_days"] == MECH_REVISION_MARGIN_DAYS
    assert diagnostics["provisional_days"] > 0
    assert list(model_dir.glob("figures/*.pdf"))
