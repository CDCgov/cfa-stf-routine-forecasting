import datetime as dt

import numpy as np
import pytest
import xarray as xr
from pyrenew_multisignal.hew import PyrenewHEWData
from tests.integration.model_test_utils import (
    assert_model_outputs,
    configure_data_mode,
    run_pyrenew,
)
from tests.integration.reviewed_nssp import (
    DAY,
    VINTAGE,
    ReviewedNSSP,
    assert_forecast_dates,
)

from cfa.stf.routine._paths import PRODUCTION_PRIORS
from cfa.stf.routine.pyrenew_hew.forecast_pyrenew import PyRenewPipeline


@pytest.mark.model_integration
def test_pyrenew_forecast(pipeline_workspace, monkeypatch, request):
    disease = request.config.getoption("--model-test-disease")
    location = request.config.getoption("--model-test-location")
    configure_data_mode(request, monkeypatch)

    model_letters = ("h", "e", "he")
    for letters in model_letters:
        run_pyrenew(
            pipeline_workspace,
            disease,
            location,
            model_letters=letters,
        )

    assert_model_outputs(
        pipeline_workspace,
        disease,
        location,
        [f"pyrenew_{letters}" for letters in model_letters],
    )


@pytest.mark.model_integration
@pytest.mark.parametrize("joint", [False, True], ids=["ed", "ed-and-hospital"])
def test_pyrenew_reviewed_nssp(tmp_path, monkeypatch, request, joint):
    reviewed = ReviewedNSSP(monkeypatch, request)
    pipeline = PyRenewPipeline(
        **reviewed.pipeline_args(tmp_path),
        priors_path=PRODUCTION_PRIORS,
        fit_ed_visits=True,
        forecast_ed_visits=True,
        fit_hospital_admissions=joint,
        forecast_hospital_admissions=joint,
        n_chains=1,
        n_warmup=40,
        n_samples=40,
        rng_key=12345,
    )
    run, training = reviewed.prepare_and_check_inputs(
        pipeline,
        minimum_reporting_age_days=1,
        model_artifacts=("data/model_params.json", "priors.py"),
    )
    data = PyrenewHEWData.from_json(
        run.data_dir / "data_for_model_fit.json",
        fit_ed_visits=True,
        fit_hospital_admissions=joint,
    )
    first = data.first_data_date_overall.astype(dt.date)
    assert data.model_t_obs_ed_visits.tolist() == [
        (date - first).days for date in training
    ]
    if joint:
        assert run.nhsn.last_training_date == VINTAGE - DAY > max(training)
    pipeline.run_model(run)
    for filename in ("original_inference_data.nc", "inference_data.nc"):
        with xr.open_dataset(
            run.model_dir / "mcmc_output" / filename,
            group="observed_data",
            engine="h5netcdf",
        ) as observed:
            np.testing.assert_array_equal(
                observed["observed_ed_visits_time"].values.astype("datetime64[D]"),
                np.array(list(training), dtype="datetime64[D]"),
                err_msg=filename,
            )
            if joint:
                np.testing.assert_array_equal(
                    observed["observed_hospital_admissions_time"].values.astype(
                        "datetime64[D]"
                    ),
                    data.dates_observed_hospital_admissions,
                    err_msg=filename,
                )
    assert_forecast_dates(run.model_dir, "observed_ed_visits", max(training), 1)
    if joint:
        assert_forecast_dates(
            run.model_dir, "observed_hospital_admissions", VINTAGE - DAY, 7
        )
