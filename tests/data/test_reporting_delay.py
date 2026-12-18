import datetime as dt

import pytest

from cfa.stf.routine.data.reporting_delay import (
    reporting_fractions,
    reporting_inflation_factors,
)

AS_OF = dt.date(2026, 11, 4)
PMF = [0.25, 0.5, 0.25]


def test_reporting_fractions_follow_the_cdf_by_age_then_settle():
    dates = [AS_OF - dt.timedelta(days=age) for age in (4, 3, 2, 1)]

    assert reporting_fractions(dates, as_of=AS_OF, pmf=PMF) == [1.0, 1.0, 0.75, 0.25]


def test_reporting_fractions_match_the_inflation_factors():
    dates = [AS_OF - dt.timedelta(days=age) for age in (1, 2)]

    assert reporting_fractions(
        dates, as_of=AS_OF, pmf=PMF
    ) == reporting_inflation_factors(PMF)


def test_reporting_fractions_reject_a_date_on_or_after_the_vintage():
    with pytest.raises(ValueError, match="must precede as_of"):
        reporting_fractions([AS_OF], as_of=AS_OF, pmf=PMF)


def test_reporting_fractions_of_a_complete_pmf_are_all_one():
    dates = [AS_OF - dt.timedelta(days=1)]

    assert reporting_fractions(dates, as_of=AS_OF, pmf=[1.0]) == [1.0]
