import datetime as dt
from random import Random

import polars as pl
import pytest
from tests.integration.model_test_utils import (
    FORECAST_DIR_NAME,
    MOCK_DATA_MODE,
    assert_model_outputs,
    configure_data_mode,
    patch_mock_nssp_with_missing_values,
    run_fable,
)
from tests.integration.reviewed_nssp import ReviewedNSSP, assert_forecast_dates

from cfa.stf.routine.fable.forecast_fable import (
    FablePipeline,
    fable_e_other_forecasts,
)
from cfa.stf.routine.run_storage import find_fits


@pytest.mark.model_integration
@pytest.mark.parametrize(
    "missing_training_data", [False, True], ids=["complete", "missing"]
)
def test_fable_forecast(
    pipeline_workspace, monkeypatch, request, missing_training_data
):
    disease = request.config.getoption("--model-test-disease")
    location = request.config.getoption("--model-test-location")
    data_mode = configure_data_mode(request, monkeypatch)
    if missing_training_data:
        if data_mode != MOCK_DATA_MODE:
            pytest.skip("Missing training data is only injected into mock data")
        null_dates, dropped_date = patch_mock_nssp_with_missing_values(monkeypatch)

    run_fable(pipeline_workspace, disease, location)
    run_fable(
        pipeline_workspace,
        disease,
        location,
        ed_visit_input_resolution="epiweekly",
    )

    if missing_training_data:
        combined_data = pl.read_csv(
            find_fits(pipeline_workspace / FORECAST_DIR_NAME)[
                (location, disease, "daily_fable_e_other")
            ]
            / "data"
            / "combined_data.tsv",
            separator="\t",
            null_values=["NA"],
            try_parse_dates=True,
        )
        dates = combined_data.get_column("date")
        null_value_dates = dates.filter(combined_data.get_column(".value").is_null())
        assert sorted(null_value_dates.unique()) == null_dates
        assert dropped_date not in dates

    assert_model_outputs(
        pipeline_workspace,
        disease,
        location,
        ["daily_fable_e_other", "epiweekly_fable_e_other"],
    )


@pytest.mark.model_integration
@pytest.mark.parametrize("resolution,step", [("daily", 1), ("epiweekly", 7)])
def test_fable_reviewed_nssp(tmp_path, request, monkeypatch, resolution, step):
    reviewed = ReviewedNSSP(monkeypatch, request)
    pipeline = FablePipeline(
        **reviewed.pipeline_args(tmp_path),
        ed_visit_input_resolution=resolution,
        n_samples=40,
    )
    run, training = reviewed.prepare_and_check_inputs(
        pipeline, minimum_reporting_age_days=4
    )
    pipeline.run_model(run)
    assert_forecast_dates(run.model_dir, "other_ed_visits", max(training), step)


@pytest.mark.model_integration
def test_fable_weekly_gap_preserves_forecast_scale(tmp_path):
    model_dir = tmp_path / "MI" / "covid" / "epiweekly_fable_e_other"
    data_dir = model_dir / "data"
    data_dir.mkdir(parents=True)
    dates = pl.date_range(
        dt.date(2026, 7, 25), dt.date(2026, 12, 12), interval="1w", eager=True
    )
    rng = Random(1)
    training = pl.DataFrame(
        {
            "date": dates,
            "geo_value": "MI",
            "disease": "covid",
            ".variable": "other_ed_visits",
            ".value": [round(rng.gauss(90_000, 1_500)) for _ in dates],
            "resolution": "epiweekly",
        }
    )
    training.filter(pl.col("date") != dt.date(2026, 11, 28)).write_csv(
        data_dir / "combined_data.tsv", separator="\t"
    )

    fable_e_other_forecasts(model_dir, n_forecast_days=28, n_samples=200)

    intervals = (
        pl.read_parquet(model_dir / "samples.parquet")
        .group_by("date")
        .agg(lower=pl.col(".value").quantile(0.1), upper=pl.col(".value").quantile(0.9))
    )
    # A single missing week should leave this stable series near 90,000 visits.
    assert intervals.height == 4
    assert intervals["lower"].min() > 80_000
    assert intervals["upper"].max() < 100_000
