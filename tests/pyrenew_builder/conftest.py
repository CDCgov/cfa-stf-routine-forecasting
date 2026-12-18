"""Small dated surveillance feeds and PMFs for builder model tests."""

from datetime import date, timedelta

import polars as pl
import pytest

from cfa.stf.routine.data.data_access import (
    DataFreshness,
    NHSNData,
    NSSPData,
    SurveillanceInputs,
)
from cfa.stf.routine.pyrenew_builder import (
    build_e_model,
    build_h_model,
    build_he_model,
)


@pytest.fixture(params=["he", "h", "e"])
def model(request):
    """Build each selected model with short delay distributions."""
    kwargs = {"generation_interval_pmf": [0.1, 0.3, 0.4, 0.2]}
    if request.param in {"he", "h"}:
        kwargs["hospital_delay_pmf"] = [0.0, 0.2, 0.5, 0.3]
    if request.param in {"he", "e"}:
        kwargs["ed_delay_pmf"] = [0.0, 0.2, 0.5, 0.3]
        kwargs["ed_right_truncation_pmf"] = [0.2, 0.3, 0.5]
    return {"he": build_he_model, "h": build_h_model, "e": build_e_model}[
        request.param
    ](**kwargs)


@pytest.fixture
def surveillance():
    """Include zeros, missing ED values, and a newer NHSN endpoint."""
    dates = [date(2024, 12, 2) + timedelta(days=i) for i in range(11)]
    nssp = NSSPData(
        data=pl.DataFrame(
            {
                "date": dates + [dates[0]],
                "state_abb": ["CA"] * 12,
                ".variable": ["observed_ed_visits"] * 11 + ["other_ed_visits"],
                ".value": [0, 8, None, 10, 9, 11, 7, 8, 10, 9, 8, 999],
            }
        ),
        freshness=DataFreshness(
            "nssp", date(2024, 12, 13), date(2024, 12, 16), True, "test"
        ),
        resolution="daily",
    )
    nhsn = NHSNData(
        data=pl.DataFrame(
            {
                "date": [date(2024, 12, 7), date(2024, 12, 14)],
                "state_abb": ["CA", "CA"],
                "value": [20, 25],
            }
        ),
        freshness=DataFreshness(
            "nhsn", date(2024, 12, 16), date(2024, 12, 16), False, "test"
        ),
        prelim=False,
    )
    return SurveillanceInputs(loc_pop=100_000, nssp=nssp, nhsn=nhsn)
