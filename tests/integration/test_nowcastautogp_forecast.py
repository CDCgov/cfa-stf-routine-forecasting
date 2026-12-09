import json

import pytest
from tests.integration.generate_test_data import (
    HUBVERSE_N_SAMPLES,
    HUBVERSE_NOWCAST_DIR_NAME,
    REPORTING_DELAY_PMF,
    REPORTING_FRACTIONS,
    write_hubverse_nowcast,
)
from tests.integration.model_test_utils import (
    assert_model_outputs,
    configure_data_mode,
    run_nowcastautogp,
    selected_nhsn_observations,
)
from tests.integration.reviewed_nssp import VINTAGE, ReviewedNSSP, assert_forecast_dates

from cfa.stf.routine.nowcastautogp.forecast_nowcastautogp import NowcastAutoGPPipeline

NOWCASTAUTOGP_CONFIGURATIONS = (
    (
        "nhsn",
        "epiweekly",
        "observed",
        "hubverse",
        "nowcastautogp_nhsn_epiweekly",
    ),
    ("nssp", "epiweekly", "pct", "none", "nowcastautogp_nssp_epiweekly_pct"),
    (
        "nssp",
        "daily",
        "observed",
        "reporting-delay",
        "nowcastautogp_nssp_daily",
    ),
    (
        "nssp",
        "daily",
        "other",
        "none",
        "nowcastautogp_nssp_daily_other",
    ),
)


@pytest.mark.model_integration
def test_nowcastautogp_forecast(pipeline_workspace, monkeypatch, request):
    disease = request.config.getoption("--model-test-disease")
    location = request.config.getoption("--model-test-location")
    configure_data_mode(request, monkeypatch)
    write_hubverse_nowcast(
        pipeline_workspace,
        disease=disease,
        location=location,
        nhsn_observations=selected_nhsn_observations(disease, location),
    )
    hubverse_nowcast_dir = (
        pipeline_workspace / "private_data" / HUBVERSE_NOWCAST_DIR_NAME / disease
    )

    for (
        target,
        frequency,
        ed_visit_type,
        nowcast_source_name,
        _,
    ) in NOWCASTAUTOGP_CONFIGURATIONS:
        run_nowcastautogp(
            pipeline_workspace,
            disease,
            location,
            target=target,
            frequency=frequency,
            ed_visit_type=ed_visit_type,
            nowcast_source_name=nowcast_source_name,
            hubverse_nowcast_dir=(
                hubverse_nowcast_dir if nowcast_source_name == "hubverse" else None
            ),
            n_forecast_draws=(
                HUBVERSE_N_SAMPLES if nowcast_source_name == "hubverse" else 40
            ),
        )

    assert_model_outputs(
        pipeline_workspace,
        disease,
        location,
        [model_name for *_, model_name in NOWCASTAUTOGP_CONFIGURATIONS],
    )


@pytest.mark.model_integration
@pytest.mark.parametrize(
    "frequency,target,source,mature_tail",
    [
        ("daily", "observed", "reporting-delay", False),
        ("daily", "observed", "reporting-delay", True),
        ("daily", "other", "none", False),
        ("epiweekly", "pct", "none", False),
    ],
)
def test_nowcastautogp_reviewed_nssp(
    tmp_path, request, monkeypatch, frequency, target, source, mature_tail
):
    reviewed = ReviewedNSSP(monkeypatch, request, mature_tail=mature_tail)
    pipeline = NowcastAutoGPPipeline(
        **reviewed.pipeline_args(tmp_path),
        target="nssp",
        frequency=frequency,
        ed_visit_type=target,
        nowcast_source_name=source,
        reporting_delay_pmf=REPORTING_DELAY_PMF.tolist()
        if source == "reporting-delay"
        else None,
        n_particles=2,
        n_mcmc=2,
        n_hmc=2,
        n_forecast_draws=40,
        n_threads=2,
    )
    run, training = reviewed.prepare_and_check_inputs(
        pipeline,
        minimum_reporting_age_days=4 if source == "none" else 1,
        model_artifacts=(f"{pipeline.model_name}_input.json",),
    )
    payload = json.loads((run.model_dir / f"{run.model_name}_input.json").read_text())
    assert payload["dates"] == [date.isoformat() for date in training]
    reports = {
        "observed": [p[0] for p in training.values()],
        "other": [p[1] for p in training.values()],
        "pct": [100 * obs / (obs + other) for obs, other in training.values()],
    }
    assert payload["reports"] == pytest.approx(reports[target])
    expected = {}
    if source == "reporting-delay":
        for date, (observed, _) in training.items():
            age = (VINTAGE - date).days - 1
            if age < len(REPORTING_FRACTIONS) - 1:
                fraction = REPORTING_FRACTIONS[age]
                expected[date.isoformat()] = (observed + 1) / fraction - 1
    assert payload["nowcast_dates"] == list(expected)
    if expected:
        assert len(payload["nowcast_reports"]) == 1
        assert payload["nowcast_reports"][0] == pytest.approx(list(expected.values()))
    else:
        assert payload["nowcast_reports"] == []
    pipeline.run_model(run)
    variable = {
        "observed": "observed_ed_visits",
        "other": "other_ed_visits",
        "pct": "prop_disease_ed_visits",
    }[target]
    assert_forecast_dates(
        run.model_dir, variable, max(training), 1 if frequency == "daily" else 7
    )
