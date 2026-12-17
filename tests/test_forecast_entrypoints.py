import datetime as dt
import logging
from pathlib import Path

import pytest

from cfa.stf.routine.fable import forecast_fable
from cfa.stf.routine.nowcastautogp import forecast_nowcastautogp
from cfa.stf.routine.pyrenew_builder import forecast_pyrenew


@pytest.mark.parametrize(
    ("module", "pipeline_class_name", "main_kwargs", "expected_pipeline_kwargs"),
    [
        pytest.param(
            forecast_pyrenew,
            "PyRenewPipeline",
            {
                "variant": "he",
                "disease": "flu",
                "loc": "CA",
                "forecast_date": dt.date(2026, 1, 7),
                "output_dir": Path("builder-output"),
                "n_lookback_days": 90,
                "num_warmup": 10,
                "num_samples": 20,
                "seed": 42,
                "nuts_args": {"max_tree_depth": 3},
                "mcmc_args": {"num_chains": 2, "chain_method": "sequential"},
                "reporting_cutoff_dates": {"ed": dt.date(2026, 1, 5)},
                "fail_on_stale_data": True,
            },
            {
                "variant": "he",
                "disease": "flu",
                "loc": "CA",
                "forecast_date": dt.date(2026, 1, 7),
                "output_dir": Path("builder-output"),
                "n_lookback_days": 90,
                "num_warmup": 10,
                "num_samples": 20,
                "seed": 42,
                "nuts_args": {"max_tree_depth": 3},
                "mcmc_args": {"num_chains": 2, "chain_method": "sequential"},
                "reporting_cutoff_dates": {"ed": dt.date(2026, 1, 5)},
                "fail_on_stale_data": True,
            },
            id="pyrenew-builder",
        ),
        pytest.param(
            forecast_nowcastautogp,
            "NowcastAutoGPPipeline",
            {
                "disease": "covid",
                "forecast_date": dt.date(2026, 1, 7),
                "loc": "CA",
                "output_dir": Path("nowcastautogp-output"),
                "n_lookback_days": 91,
                "target": "nssp",
                "frequency": "epiweekly",
                "ed_visit_type": "other",
                "n_particles": 11,
                "n_mcmc": 12,
                "n_hmc": 13,
                "n_forecast_draws": 14,
                "smc_data_proportion": 0.25,
                "n_threads": 3,
                "timeout_seconds": 1800,
                "nowcast_source_name": "reporting-delay",
                "reporting_delay_pmf": [0.25, 0.75],
                "fail_on_stale_data": True,
            },
            {
                "disease": "covid",
                "loc": "CA",
                "target": "nssp",
                "frequency": "epiweekly",
                "ed_visit_type": "other",
                "output_dir": Path("nowcastautogp-output"),
                "n_lookback_days": 91,
                "nowcast_source_name": "reporting-delay",
                "reporting_delay_pmf": [0.25, 0.75],
                "hubverse_nowcast_dir": None,
                "forecast_date": dt.date(2026, 1, 7),
                "fail_on_stale_data": True,
                "n_particles": 11,
                "n_mcmc": 12,
                "n_hmc": 13,
                "n_forecast_draws": 14,
                "smc_data_proportion": 0.25,
                "n_threads": 3,
                "timeout_seconds": 1800,
            },
            id="nowcastautogp",
        ),
        pytest.param(
            forecast_fable,
            "FablePipeline",
            {
                "disease": "covid",
                "loc": "CA",
                "output_dir": Path("fable-output"),
                "n_lookback_days": 92,
                "n_samples": 15,
                "forecast_date": dt.date(2026, 1, 7),
                "ed_visit_input_resolution": "epiweekly",
                "fail_on_stale_data": True,
            },
            {
                "disease": "covid",
                "loc": "CA",
                "output_dir": Path("fable-output"),
                "n_lookback_days": 92,
                "forecast_date": dt.date(2026, 1, 7),
                "fail_on_stale_data": True,
                "n_samples": 15,
                "ed_visit_input_resolution": "epiweekly",
            },
            id="fable",
        ),
    ],
)
def test_entrypoint_forwards_all_pipeline_options(
    monkeypatch,
    module,
    pipeline_class_name,
    main_kwargs,
    expected_pipeline_kwargs,
):
    captured = {}
    logger = logging.getLogger(f"test-{module.__name__}")

    class PipelineSpy:
        def __init__(self, **kwargs):
            captured["kwargs"] = kwargs

        def execute(self):
            captured["executed"] = True

    def fail_if_called(**kwargs):
        pytest.fail(f"basicConfig called with an injected logger: {kwargs}")

    monkeypatch.setattr(module, pipeline_class_name, PipelineSpy)
    monkeypatch.setattr(module.logging, "basicConfig", fail_if_called)

    module.main(**main_kwargs, logger=logger)

    assert captured["kwargs"] == {
        **expected_pipeline_kwargs,
        "logger": logger,
    }
    assert captured["executed"] is True
