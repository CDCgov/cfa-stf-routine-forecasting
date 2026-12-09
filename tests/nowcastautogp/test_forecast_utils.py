import datetime as dt
import json
import logging
import subprocess
import sys
from dataclasses import replace
from unittest.mock import Mock, patch

import polars as pl
import pytest
from tests.factories import make_test_forecast_run

from cfa.stf.routine.data import data_access
from cfa.stf.routine.data.hubverse_nowcast import HubverseNowcast
from cfa.stf.routine.nowcastautogp.config import NowcastAutoGPConfig
from cfa.stf.routine.nowcastautogp.forecast_nowcastautogp import (
    NowcastAutoGPPipeline,
    _resolve_nowcast_source,
    run_nowcastautogp_forecast,
)
from cfa.stf.routine.nowcastautogp.reporting_delay_nowcast import ReportingDelayNowcast
from cfa.stf.routine.utils import language_utils
from cfa.stf.routine.utils.cli_utils import run_command


def _run(tmp_path, *, sources=("nssp", "nhsn")):
    return make_test_forecast_run(
        output_dir=tmp_path,
        model_name="nowcastautogp_nssp_daily",
        sources=sources,
    )


def _pipeline(tmp_path, **overrides):
    kwargs = {
        "disease": "covid",
        "loc": "CA",
        "target": "nssp",
        "frequency": "daily",
        "ed_visit_type": "observed",
        "output_dir": tmp_path,
        "n_lookback_days": 90,
        "forecast_date": dt.date(2024, 12, 20),
        "logger": logging.getLogger("test-nowcastautogp-pipeline"),
    }
    kwargs.update(overrides)
    return NowcastAutoGPPipeline(**kwargs)


@pytest.mark.parametrize(
    ("target", "frequency", "ed_visit_type", "expected"),
    [
        ("nssp", "daily", "observed", "nowcastautogp_nssp_daily"),
        ("nssp", "epiweekly", "pct", "nowcastautogp_nssp_epiweekly_pct"),
        ("nssp", "daily", "other", "nowcastautogp_nssp_daily_other"),
        ("nhsn", "epiweekly", "observed", "nowcastautogp_nhsn_epiweekly"),
    ],
)
def test_pipeline_declares_model_name_and_source(
    tmp_path, target, frequency, ed_visit_type, expected
):
    pipeline = _pipeline(
        tmp_path,
        target=target,
        frequency=frequency,
        ed_visit_type=ed_visit_type,
    )

    assert pipeline.model_name == expected
    assert pipeline.sources == {target}
    assert pipeline.ed_visit_input_resolution == frequency


def test_pipeline_validates_configuration_before_loading(tmp_path):
    pipeline = _pipeline(tmp_path, target="nhsn", frequency="daily")
    with pytest.raises(ValueError, match="only available in epiweekly"):
        pipeline.validate_configuration()


@pytest.mark.parametrize("timeout_seconds", [0, -1, float("inf"), float("nan")])
def test_pipeline_rejects_invalid_timeout(tmp_path, timeout_seconds):
    with pytest.raises(ValueError, match="timeout_seconds must be finite and positive"):
        _pipeline(tmp_path, timeout_seconds=timeout_seconds).validate_configuration()


def test_timeout_leaves_fit_incomplete_and_skips_publication(monkeypatch, tmp_path):
    pipeline = _pipeline(tmp_path, timeout_seconds=0.1)
    run = _run(tmp_path)
    run.model_dir.mkdir(parents=True)
    marker = run.model_dir / "_COMPLETE"
    marker.touch()
    monkeypatch.setattr(pipeline, "build_forecast_run", lambda: run)
    monkeypatch.setattr(pipeline, "prepare_input_artifacts", Mock())
    publish = Mock()
    monkeypatch.setattr(pipeline, "publish_outputs", publish)

    def run_sleeping_process(executable, args, **kwargs):
        assert executable == "julia"
        assert kwargs["timeout"] == 0.1
        return run_command(
            sys.executable, ["-c", "import time; time.sleep(60)"], **kwargs
        )

    monkeypatch.setattr(language_utils, "run_command", run_sleeping_process)
    with pytest.raises(subprocess.TimeoutExpired):
        pipeline.execute()

    assert not marker.exists()
    publish.assert_not_called()


@patch("cfa.stf.routine.forecast_pipeline.ForecastPipeline.publish_outputs")
@patch(
    "cfa.stf.routine.nowcastautogp.forecast_nowcastautogp.run_nowcastautogp_forecast"
)
def test_forecast_with_nssp_vintage_one_day_before_forecast_date(
    mock_forecast, mock_publish, monkeypatch, tmp_path, caplog
):
    forecast_date = dt.date(2026, 11, 3)
    version = dt.datetime(2026, 11, 2, 12)
    dates = [dt.date(2026, 10, 30), dt.date(2026, 10, 31), dt.date(2026, 11, 1)]
    monkeypatch.setattr(data_access, "resolve_nssp_version", lambda **kwargs: version)

    def get_nssp(**kwargs):
        assert kwargs["as_of"] == version
        assert kwargs["get_exclusions"] is True
        assert kwargs["lazy"] is True
        return (
            pl.DataFrame(
                {
                    "date": date,
                    "state_abb": "CA",
                    "disease": disease,
                    "value": value,
                    "exclude": False,
                }
                for date in dates
                for disease, value in [("covid", 10), ("total", 100)]
            )
            .lazy()
            .filter(pl.col("date").is_between(kwargs["start_date"], kwargs["end_date"]))
        )

    monkeypatch.setattr(data_access, "get_nssp", get_nssp)
    monkeypatch.setattr(
        data_access,
        "get_us_loc_pop_tbl",
        lambda: pl.DataFrame({"abbr": ["CA"], "population": [39_000_000]}),
    )
    pipeline = _pipeline(
        tmp_path,
        forecast_date=forecast_date,
        nowcast_source_name="reporting-delay",
        reporting_delay_pmf=[0.25, 0.5, 0.25],
    )

    pipeline.execute()

    mock_forecast.assert_called_once()
    model_input = json.loads(
        mock_forecast.call_args.kwargs["json_input_path"].read_text()
    )
    assert model_input["dates"] == [date.isoformat() for date in dates]
    assert model_input["forecast_through"] == "2026-11-28"
    assert model_input["nowcast_dates"] == ["2026-10-31", "2026-11-01"]
    # Reporting fractions are 0.75 and 0.25 at the actual Nov 2 vintage.
    # Using the Nov 3 forecast date would incorrectly treat Oct 31 as complete.
    assert model_input["nowcast_reports"][0] == pytest.approx([41 / 3, 43])
    run = mock_publish.call_args.args[0]
    assert run.forecast_date == forecast_date
    assert run.nssp.freshness.selected_version_date == version.date()
    assert run.is_stale
    assert run.right_truncation_offset == 0
    assert run.n_forecast_days == 27
    assert "Stale input data" in caplog.text


@pytest.mark.parametrize(
    ("nowcast_source_name", "expected"),
    [("none", 3), ("reporting-delay", 0), ("hubverse", 0)],
)
def test_pipeline_declares_reporting_maturity(tmp_path, nowcast_source_name, expected):
    pipeline = _pipeline(tmp_path, nowcast_source_name=nowcast_source_name)

    assert pipeline.minimum_reporting_age_days == expected


@patch(
    "cfa.stf.routine.nowcastautogp.forecast_nowcastautogp.convert_to_nowcastautogp_json"
)
def test_prepare_model_artifacts_resolves_nowcast_without_mutating_state(
    mock_convert,
    tmp_path,
):
    pipeline = _pipeline(
        tmp_path,
        nowcast_source_name="reporting-delay",
        reporting_delay_pmf=[1.0],
    )
    run = _run(tmp_path)

    pipeline.prepare_model_artifacts(run)

    assert mock_convert.call_args.kwargs["forecast_run"] is run
    assert mock_convert.call_args.kwargs["config"] is pipeline.config
    assert isinstance(
        mock_convert.call_args.kwargs["nowcast_source"],
        ReportingDelayNowcast,
    )
    assert not hasattr(pipeline, "nowcast_source")


@patch(
    "cfa.stf.routine.nowcastautogp.forecast_nowcastautogp.run_nowcastautogp_forecast"
)
def test_run_model_passes_prepared_input_and_model_options(
    mock_forecast,
    tmp_path,
):
    pipeline = _pipeline(
        tmp_path,
        ed_visit_type="pct",
        n_particles=2,
        n_mcmc=3,
        n_hmc=4,
        n_forecast_draws=5,
        smc_data_proportion=0.2,
        n_threads=6,
        timeout_seconds=1800,
    )
    run = _run(tmp_path)

    pipeline.run_model(run)

    assert mock_forecast.call_args.kwargs == {
        "json_input_path": run.model_dir / f"{run.model_name}_input.json",
        "model_dir": run.model_dir,
        "n_particles": 2,
        "n_mcmc": 3,
        "n_hmc": 4,
        "n_forecast_draws": 5,
        "transformation": "percentage",
        "smc_data_proportion": 0.2,
        "n_threads": 6,
        "timeout_seconds": 1800,
    }


def test_epiweekly_input_includes_forecast_through(tmp_path):
    pipeline = _pipeline(tmp_path, frequency="epiweekly")
    run = make_test_forecast_run(
        output_dir=tmp_path,
        forecast_date=dt.date(2026, 9, 8),
        model_name=pipeline.model_name,
        sources=("nssp",),
    )
    weekly_data = run.nssp.data.with_columns(
        date=pl.lit(dt.date(2026, 8, 29)),
        resolution=pl.lit("epiweekly"),
    )
    run = replace(
        run,
        surveillance=replace(
            run.surveillance,
            nssp=replace(run.nssp, data=weekly_data, resolution="epiweekly"),
        ),
    )

    pipeline.prepare_model_artifacts(run)

    assert run.last_training_date == dt.date(2026, 8, 29)
    assert run.forecast_through == dt.date(2026, 10, 3)
    input_path = run.model_dir / f"{run.model_name}_input.json"
    assert json.loads(input_path.read_text())["forecast_through"] == "2026-10-03"


@patch("cfa.stf.routine.nowcastautogp.forecast_nowcastautogp.run_julia_script")
@pytest.mark.parametrize(
    "options,expected_timeout", [({}, 7200), ({"timeout_seconds": None}, None)]
)
def test_runner_builds_explicit_julia_command(
    mock_run_julia, tmp_path, options, expected_timeout
):
    input_path = tmp_path / "input.json"
    model_dir = tmp_path / "model"

    run_nowcastautogp_forecast(
        input_path,
        model_dir,
        n_particles=2,
        n_mcmc=3,
        n_hmc=4,
        n_forecast_draws=5,
        transformation="boxcox",
        smc_data_proportion=0.25,
        n_threads=6,
        **options,
    )

    assert model_dir.is_dir()
    assert mock_run_julia.call_args.args[1] == [
        f"--json-input={input_path}",
        f"--output-dir={model_dir}",
        "--n-particles=2",
        "--n-mcmc=3",
        "--n-hmc=4",
        "--n-forecast-draws=5",
        "--transformation=boxcox",
        "--smc-data-proportion=0.25",
    ]
    assert mock_run_julia.call_args.kwargs["executor_flags"][1] == "--threads=6"
    assert mock_run_julia.call_args.kwargs["timeout"] == expected_timeout


def test_reporting_delay_fetches_pmf_from_run(tmp_path):
    get_pmf = patch(
        "cfa.stf.routine.nowcastautogp.forecast_nowcastautogp.get_nnh_right_truncation_pmf",
        return_value=[0.25, 0.75],
    )
    with get_pmf as mock_get_pmf:
        source = _resolve_nowcast_source(
            forecast_run=_run(tmp_path),
            config=NowcastAutoGPConfig("nssp", "daily", "observed"),
            nowcast_source_name="reporting-delay",
        )

    assert isinstance(source, ReportingDelayNowcast)
    assert source.reporting_delay_pmf == [0.25, 0.75]
    mock_get_pmf.assert_called_once_with(
        state_abb="CA",
        disease="covid",
        as_of=dt.date(2024, 12, 20),
        reference_date=dt.date(2024, 12, 20),
    )


def test_direct_reporting_delay_pmf_skips_fetch(tmp_path):
    with patch(
        "cfa.stf.routine.nowcastautogp.forecast_nowcastautogp.get_nnh_right_truncation_pmf"
    ) as mock_get_pmf:
        source = _resolve_nowcast_source(
            forecast_run=_run(tmp_path),
            config=NowcastAutoGPConfig("nssp", "daily", "other"),
            nowcast_source_name="reporting-delay",
            reporting_delay_pmf=[0.4, 0.6],
        )

    assert isinstance(source, ReportingDelayNowcast)
    assert source.reporting_delay_pmf == [0.4, 0.6]
    mock_get_pmf.assert_not_called()


def test_reporting_delay_rejects_percentage_target(tmp_path):
    with pytest.raises(ValueError, match="not applicable"):
        _resolve_nowcast_source(
            forecast_run=_run(tmp_path),
            config=NowcastAutoGPConfig("nssp", "daily", "pct"),
            nowcast_source_name="reporting-delay",
            reporting_delay_pmf=[1.0],
        )


def test_reporting_delay_warns_for_non_daily_frequency(caplog, tmp_path):
    with caplog.at_level(logging.WARNING):
        source = _resolve_nowcast_source(
            forecast_run=_run(tmp_path),
            config=NowcastAutoGPConfig("nssp", "epiweekly", "observed"),
            nowcast_source_name="reporting-delay",
            reporting_delay_pmf=[1.0],
        )

    assert isinstance(source, ReportingDelayNowcast)
    assert "PMF support matches the model cadence" in caplog.text


def test_hubverse_resolution_uses_run_and_config(tmp_path):
    run = _run(tmp_path)
    config = NowcastAutoGPConfig("nhsn", "epiweekly", "observed")
    source = _resolve_nowcast_source(
        forecast_run=run,
        config=config,
        nowcast_source_name="hubverse",
        hubverse_nowcast_dir=tmp_path,
    )

    assert isinstance(source, HubverseNowcast)
    assert source.containing_dir == tmp_path
    assert source.forecast_run is run
    assert source.config is config


@pytest.mark.parametrize(
    "config",
    [
        NowcastAutoGPConfig("nssp", "epiweekly", "observed"),
        NowcastAutoGPConfig("nhsn", "daily", "observed"),
        NowcastAutoGPConfig("nhsn", "epiweekly", "pct"),
    ],
)
def test_hubverse_resolution_propagates_applicability_errors(tmp_path, config):
    with pytest.raises(ValueError, match="only applicable"):
        _resolve_nowcast_source(
            forecast_run=_run(tmp_path),
            config=config,
            nowcast_source_name="hubverse",
            hubverse_nowcast_dir=tmp_path,
        )


def test_hubverse_resolution_requires_containing_directory(tmp_path):
    with pytest.raises(ValueError, match="hubverse_nowcast_dir is required"):
        _resolve_nowcast_source(
            forecast_run=_run(tmp_path),
            config=NowcastAutoGPConfig("nhsn", "epiweekly", "observed"),
            nowcast_source_name="hubverse",
        )


def test_nowcast_resolution_rejects_mutually_exclusive_inputs(tmp_path):
    with pytest.raises(ValueError, match="mutually exclusive"):
        _resolve_nowcast_source(
            forecast_run=_run(tmp_path),
            config=NowcastAutoGPConfig("nhsn", "epiweekly", "observed"),
            nowcast_source_name="hubverse",
            reporting_delay_pmf=[0.5, 0.5],
            hubverse_nowcast_dir=tmp_path,
        )


def test_none_and_invalid_nowcast_names(tmp_path):
    run = _run(tmp_path)
    config = NowcastAutoGPConfig("nssp", "daily", "observed")
    assert (
        _resolve_nowcast_source(
            forecast_run=run,
            config=config,
            nowcast_source_name="none",
        )
        is None
    )
    with pytest.raises(ValueError, match="must be one of"):
        _resolve_nowcast_source(
            forecast_run=run,
            config=config,
            nowcast_source_name="auto",
        )
