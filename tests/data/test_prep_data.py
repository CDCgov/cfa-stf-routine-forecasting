import datetime as dt
import json
from dataclasses import replace

import polars as pl
import pytest
from polars.testing import assert_frame_equal
from tests.factories import make_test_forecast_run

from cfa.stf.routine.data import prep_data
from cfa.stf.routine.data.prep_data import serialize_data
from cfa.stf.routine.utils.data_utils import aggregate_nssp_to_epiweekly


@pytest.mark.parametrize(
    ("sources", "expected_variables"),
    [
        pytest.param(
            ("nssp",),
            {
                "observed_ed_visits",
                "other_ed_visits",
                "prop_disease_ed_visits",
            },
            id="nssp-only",
        ),
        pytest.param(
            ("nhsn",),
            {"observed_hospital_admissions"},
            id="nhsn-only",
        ),
        pytest.param(
            ("nssp", "nhsn"),
            {
                "observed_ed_visits",
                "other_ed_visits",
                "observed_hospital_admissions",
                "prop_disease_ed_visits",
            },
            id="both",
        ),
    ],
)
def test_serialize_data_handles_present_sources(
    monkeypatch,
    tmp_path,
    sources,
    expected_variables,
):
    def fail_if_called(**kwargs):
        pytest.fail(f"basicConfig called from serialize_data: {kwargs}")

    monkeypatch.setattr(prep_data.logging, "basicConfig", fail_if_called)
    forecast_run = make_test_forecast_run(
        output_dir=tmp_path,
        sources=sources,
    )

    serialize_data(forecast_run=forecast_run)

    with open(forecast_run.data_dir / "data_for_model_fit.json") as file:
        model_data = json.load(file)
    assert (model_data["nssp_training_data"] is not None) == ("nssp" in sources)
    assert (model_data["nhsn_training_data"] is not None) == ("nhsn" in sources)
    assert model_data["nssp_step_size"] == (1 if "nssp" in sources else None)
    assert model_data["nhsn_step_size"] == (7 if "nhsn" in sources else None)
    assert model_data["right_truncation_offset"] == 0
    provenance = json.loads((forecast_run.data_dir / "surveillance.json").read_text())
    assert set(provenance["sources"]) == set(sources)
    for source in sources:
        assert (
            provenance["sources"][source]["freshness"]["selected_version_date"]
            == "2024-12-20"
        )
    if "nhsn" in sources:
        assert provenance["sources"]["nhsn"]["prelim"] is False
    if "nssp" in sources:
        assert set(model_data["nssp_training_data"]) == {
            "date",
            "geo_value",
            "observed_ed_visits",
            "other_ed_visits",
        }
    if "nhsn" in sources:
        assert set(model_data["nhsn_training_data"]) == {
            "weekendingdate",
            "jurisdiction",
            "hospital_admissions",
        }

    combined_data = pl.scan_csv(
        forecast_run.data_dir / "combined_data.tsv", separator="\t"
    )
    assert "data_type" not in combined_data.collect_schema()
    assert (
        set(combined_data.select(pl.col(".variable").unique()).collect().to_series())
        == expected_variables
    )


def test_serialize_data_uses_run_ed_visits_for_both_artifacts(tmp_path):
    forecast_run = make_test_forecast_run(
        output_dir=tmp_path,
        sources=("nssp",),
    )
    dates = pl.date_range(dt.date(2025, 1, 5), dt.date(2025, 1, 11), eager=True)
    variables = ("observed_ed_visits", "other_ed_visits")
    observed_ed_visits = range(1, len(dates) + 1)
    other_ed_visits = 9
    nssp_data = pl.DataFrame(
        {
            "date": [date for date in dates for _variable in variables],
            "state_abb": [forecast_run.loc for _date in dates for _ in variables],
            ".variable": list(variables) * len(dates),
            ".value": [
                value
                for observed in observed_ed_visits
                for value in (observed, other_ed_visits)
            ],
            "resolution": ["daily" for _date in dates for _ in variables],
        }
    )
    nssp_data = aggregate_nssp_to_epiweekly(nssp_data)
    surveillance = replace(
        forecast_run.surveillance,
        nssp=replace(
            forecast_run.nssp,
            data=nssp_data,
            resolution="epiweekly",
        ),
    )
    forecast_run = replace(forecast_run, surveillance=surveillance)

    serialize_data(forecast_run=forecast_run)

    with open(forecast_run.data_dir / "data_for_model_fit.json") as file:
        model_data = json.load(file)
    assert model_data["nssp_step_size"] == 7
    assert model_data["nssp_training_data"] == {
        "date": ["2025-01-11"],
        "geo_value": ["CA"],
        "observed_ed_visits": [28],
        "other_ed_visits": [63],
    }

    weekly_ed_data = (
        pl.scan_csv(
            forecast_run.data_dir / "combined_data.tsv",
            separator="\t",
            try_parse_dates=True,
        )
        .select("date", ".variable", ".value")
        .collect()
    )
    expected = pl.DataFrame(
        {
            "date": [dt.date(2025, 1, 11)] * 3,
            ".variable": [
                "observed_ed_visits",
                "other_ed_visits",
                "prop_disease_ed_visits",
            ],
            ".value": [28.0, 63.0, 28 / 91],
        }
    )
    assert_frame_equal(weekly_ed_data, expected)


def test_common_artifacts_do_not_require_legacy_input(monkeypatch, tmp_path):
    """Skipping legacy JSON avoids its pivot and reporting-offset assumptions."""
    run = make_test_forecast_run(output_dir=tmp_path)

    def unexpected_legacy(*args, **kwargs):
        pytest.fail("Legacy JSON must not be prepared")

    monkeypatch.setattr(prep_data, "serialize_model_fit_data", unexpected_legacy)
    serialize_data(run, include_model_fit_json=False)
    assert not (run.data_dir / "data_for_model_fit.json").exists()
    assert (run.data_dir / "combined_data.tsv").exists()
    assert (run.data_dir / "surveillance.json").exists()
