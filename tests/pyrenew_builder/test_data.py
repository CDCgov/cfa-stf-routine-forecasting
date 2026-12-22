"""Regression coverage for feed selection, calendars, and reporting ages."""

from dataclasses import replace
from datetime import date, timedelta

import numpy as np
import polars as pl
import pytest

from cfa.stf.routine.pyrenew_builder import prepare_data


def test_prepared_dates_and_reporting_age(model, surveillance):
    data = prepare_data(model, surveillance, location="CA")
    assert data.population_size == surveillance.loc_pop
    assert data.model_kwargs["population_size"] == surveillance.loc_pop
    assert (
        data.prepare_prediction().model_kwargs["population_size"]
        == surveillance.loc_pop
    )
    assert (
        data.prepare_prediction(end_date=date(2024, 12, 28)).population_size
        == surveillance.loc_pop
    )
    has_hospital = "hospital" in model.observations
    assert data.training_start == date(2024, 12, 1 if has_hospital else 2)
    assert data.training_end == date(2024, 12, 14 if has_hospital else 12)
    expected_init = 13 if has_hospital else 4
    assert model.latent.n_initialization_points == expected_init
    assert data.daily_dates[0] == data.training_start - timedelta(days=expected_init)
    rows = data.aligned_observations
    if has_hospital:
        observed = rows.filter(
            (pl.col("observation") == "hospital") & pl.col("used_in_likelihood")
        )
        assert observed["period_start"].to_list() == [
            date(2024, 12, 1),
            date(2024, 12, 8),
        ]
        assert observed["value"].to_list() == [20, 25]
    if "ed" in model.observations:
        assert data.model_kwargs["ed"]["right_truncation_offset"] == (
            -2 if has_hospital else 0
        )
        ed = rows.filter(pl.col("observation") == "ed")
        assert ed.filter(pl.col("used_in_likelihood")).height == 10
        zero = ed.filter(pl.col("period_end") == date(2024, 12, 2)).row(0, named=True)
        assert zero["value"] == 0 and zero["used_in_likelihood"]
        assert not ed.filter(pl.col("period_end") == date(2024, 12, 4))[
            "used_in_likelihood"
        ].item()
        prediction = data.prepare_prediction(end_date=date(2024, 12, 28))
        assert prediction.model_kwargs["ed"]["right_truncation_offset"] is None
        assert prediction.model_kwargs["ed"]["obs"] is None


def test_missing_required_source(model, surveillance):
    missing = (
        replace(surveillance, nhsn=None)
        if "hospital" in model.observations
        else replace(surveillance, nssp=None)
    )
    with pytest.raises(ValueError, match="require.*observations"):
        prepare_data(model, missing, location="CA")


def test_wrong_location(model, surveillance):
    with pytest.raises(ValueError, match="only NY"):
        prepare_data(model, surveillance, location="NY")


def test_weekly_nssp_rejected(model, surveillance):
    if "ed" not in model.observations:
        return
    inputs = replace(
        surveillance, nssp=replace(surveillance.nssp, resolution="epiweekly")
    )
    with pytest.raises(ValueError, match="daily NSSP"):
        prepare_data(model, inputs, location="CA")


def test_invalid_hospital_week_end(model, surveillance):
    if "hospital" not in model.observations:
        return
    nhsn = replace(
        surveillance.nhsn,
        data=surveillance.nhsn.data.with_columns(pl.col("date") + pl.duration(days=1)),
    )
    with pytest.raises(ValueError, match="week-ending"):
        prepare_data(model, replace(surveillance, nhsn=nhsn), location="CA")


def test_reporting_cutoff_before_ed_endpoint(model, surveillance):
    if "ed" not in model.observations:
        return
    nssp = replace(
        surveillance.nssp,
        freshness=replace(
            surveillance.nssp.freshness, selected_version_date=date(2024, 12, 10)
        ),
    )
    data = prepare_data(model, replace(surveillance, nssp=nssp), location="CA")
    after_cutoff = data.aligned_observations.filter(
        (pl.col("observation") == "ed") & (pl.col("period_end") > date(2024, 12, 9))
    )
    assert not after_cutoff["used_in_likelihood"].any()
    assert np.isfinite(after_cutoff["value"].drop_nulls().to_numpy()).all()


@pytest.mark.parametrize("cutoff", [date(2024, 12, 10), date(2024, 12, 16)])
def test_explicit_reporting_cutoff(model, surveillance, cutoff):
    if "ed" not in model.observations:
        with pytest.raises(ValueError, match="unconfigured observations.*ed"):
            prepare_data(
                model,
                surveillance,
                location="CA",
                reporting_cutoff_dates={"ed": cutoff},
            )
        return
    default = prepare_data(model, surveillance, location="CA")
    data = prepare_data(
        model, surveillance, location="CA", reporting_cutoff_dates={"ed": cutoff}
    )
    assert (
        data.model_kwargs["ed"]["right_truncation_offset"]
        == (cutoff - data.training_end).days
    )
    assert data.training_start == default.training_start
    assert data.training_end == default.training_end
    assert surveillance.nssp.freshness.selected_version_date == date(2024, 12, 13)
    ed = data.aligned_observations.filter(pl.col("observation") == "ed")
    after_cutoff = ed.filter(pl.col("period_end") > cutoff)
    assert not after_cutoff["used_in_likelihood"].any()
    if cutoff == date(2024, 12, 10):
        # PMF[0] > 0 means the cutoff day itself still enters the likelihood.
        assert ed.filter(pl.col("period_end") == cutoff)["used_in_likelihood"].item()
        assert after_cutoff["value"].drop_nulls().to_list() == [9, 8]
    else:
        assert ed.filter(pl.col("used_in_likelihood")).height == 10
    if "hospital" in model.observations:
        hospital = pl.col("observation") == "hospital"
        assert data.aligned_observations.filter(hospital).equals(
            default.aligned_observations.filter(hospital)
        )
    prediction = data.prepare_prediction(end_date=date(2024, 12, 28))
    assert prediction.model_kwargs["ed"]["right_truncation_offset"] is None
    assert (
        date(2024, 12, 12)
        in prediction.output_rows.filter(pl.col("observation") == "ed")["period_end"]
    )


def test_unknown_reporting_cutoff(model, surveillance):
    with pytest.raises(ValueError, match="unconfigured observations.*nssp"):
        prepare_data(
            model,
            surveillance,
            location="CA",
            reporting_cutoff_dates={"nssp": date(2024, 12, 10)},
        )


def test_hospital_cutoff_requires_reporting_adjustment(model, surveillance):
    message = (
        "requires reporting adjustment"
        if "hospital" in model.observations
        else "unconfigured observations"
    )
    with pytest.raises(ValueError, match=message):
        prepare_data(
            model,
            surveillance,
            location="CA",
            reporting_cutoff_dates={"hospital": date(2024, 12, 7)},
        )


@pytest.mark.parametrize("population", [0, -1, float("nan"), float("inf")])
def test_invalid_population(model, surveillance, population):
    with pytest.raises(ValueError, match="population_size"):
        prepare_data(model, replace(surveillance, loc_pop=population), location="CA")
