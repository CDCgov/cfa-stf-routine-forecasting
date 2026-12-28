import datetime as dt
import tomllib
from dataclasses import replace

import polars as pl
import pytest
from tests.integration.generate_test_data import FORECAST_DATE
from tests.integration.model_test_utils import (
    FORECAST_DIR_NAME,
    MECH_REVISION_MARGIN_DAYS,
    assert_model_outputs,
    build_mech_nssp_daily_filter_state,
    configure_data_mode,
    patch_dataops_with_mock_data,
    run_mech_nssp_daily,
)

from cfa.stf.routine import forecast_pipeline
from cfa.stf.routine.AlgebraicEpiModels.mech_nssp_daily_covid import (
    fit_mech_nssp_daily_filter_state as fit_module,
)
from cfa.stf.routine.AlgebraicEpiModels.mech_nssp_daily_covid.filter_state import (
    resolve_filter_state,
)
from cfa.stf.routine.run_storage import find_fits


@pytest.mark.model_integration
@pytest.mark.parametrize("reports", ["available", "excluded", "settled"])
def test_mech_nssp_daily_forecast(pipeline_workspace, monkeypatch, request, reports):
    disease = request.config.getoption("--model-test-disease")
    location = request.config.getoption("--model-test-location")
    if disease != "covid":
        pytest.skip("The mechanistic daily NSSP model is fitted for covid only")
    if reports == "settled":
        patch_dataops_with_mock_data(monkeypatch)
        monkeypatch.setattr(
            fit_module, "get_nnh_right_truncation_pmf", lambda **kwargs: [1.0]
        )
    else:
        configure_data_mode(request, monkeypatch)
    filter_state_root = build_mech_nssp_daily_filter_state(
        pipeline_workspace,
        disease,
        location,
        revision_margin_days=0 if reports == "settled" else MECH_REVISION_MARGIN_DAYS,
    )
    state = resolve_filter_state(filter_state_root, loc=location, disease=disease)
    if reports == "excluded":
        load_surveillance_inputs = forecast_pipeline.load_surveillance_inputs

        def without_recent_reports(**kwargs):
            surveillance = load_surveillance_inputs(**kwargs)
            nssp = surveillance.nssp
            data = nssp.data.filter(pl.col("date") <= state.filter_state_date)
            return replace(surveillance, nssp=replace(nssp, data=data))

        monkeypatch.setattr(
            forecast_pipeline, "load_surveillance_inputs", without_recent_reports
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
    assert diagnostics["newly_settled_days"] == (
        MECH_REVISION_MARGIN_DAYS if reports == "available" else 0
    )
    if reports == "settled":
        assert state.filter_state_date == FORECAST_DATE - dt.timedelta(days=1)
        assert diagnostics["provisional_days"] == 0
    else:
        assert diagnostics["provisional_days"] > 0
    assert list(model_dir.glob("figures/*.pdf"))
