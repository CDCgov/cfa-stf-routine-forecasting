import datetime as dt
from unittest.mock import patch

import pytest

from cfa.stf.routine.fable.forecast_fable import FablePipeline
from tests.factories import make_test_forecast_run


def _common_kwargs(tmp_path):
    return {
        "disease": "covid",
        "loc": "CA",
        "output_dir": tmp_path,
        "n_lookback_days": 90,
        "forecast_date": dt.date(2024, 12, 20),
    }


@pytest.mark.parametrize(
    "resolution",
    ["daily", "epiweekly"],
)
def test_fable_pipeline_declares_ed_visit_input_resolution(tmp_path, resolution):
    pipeline = FablePipeline(
        **_common_kwargs(tmp_path),
        n_samples=10,
        ed_visit_input_resolution=resolution,
    )
    assert pipeline.ed_visit_input_resolution == resolution
    assert pipeline.model_name == f"{resolution}_fable_e_other"
    assert pipeline.minimum_reporting_age_days == 4


@patch("cfa.stf.routine.fable.forecast_fable.fable_e_other_forecasts")
def test_fable_pipeline_forecasts_through_excluded_tail(mock_forecast, tmp_path):
    pipeline = FablePipeline(
        **_common_kwargs(tmp_path),
        n_samples=10,
    )
    run = make_test_forecast_run(
        output_dir=tmp_path,
        model_name=pipeline.model_name,
        minimum_reporting_age_days=4,
        last_training_date=dt.date(2024, 12, 14),
        sources=("nssp",),
    )

    pipeline.run_model(run)

    mock_forecast.assert_called_once_with(run.model_dir, 28, 10)


def test_run_config_preserves_structure_and_round_trips(tmp_path):
    from yaml12 import format_yaml, parse_yaml

    from cfa.stf.routine.nowcastautogp.forecast_nowcastautogp import (
        NowcastAutoGPPipeline,
    )

    pipelines = [
        FablePipeline(**_common_kwargs(tmp_path), n_samples=10),
        NowcastAutoGPPipeline(
            **_common_kwargs(tmp_path),
            target="nssp",
            frequency="daily",
        ),
    ]
    for pipeline in pipelines:
        config = pipeline.run_config()
        assert parse_yaml(format_yaml(config)) == config
        assert "logger" not in config
        assert config["output_dir"] == str(tmp_path)
        assert config["forecast_date"] == "2024-12-20"
        assert config["n_lookback_days"] == 90
    assert pipelines[0].run_config()["n_samples"] == 10
    assert pipelines[1].run_config()["timeout_seconds"] == 7200
    assert pipelines[1].run_config()["config"] == {
        "target": "nssp",
        "frequency": "daily",
        "ed_visit_type": "observed",
    }
