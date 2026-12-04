"""Reporting-delay arithmetic shared by models that correct recent daily counts.

A reporting-delay PMF gives the share of a day's final count that arrives at each
delay. Its running sum is the fraction of the final count expected to have been
reported by each age, oldest delay first: the day before the report vintage has
age one and takes the first entry.
"""

import datetime as dt
from itertools import accumulate

REPORTING_FRACTION_TOL = 1e-9


def reporting_inflation_factors(pmf: list[float]) -> list[float]:
    """Return incomplete reporting CDF entries, ordered oldest first."""
    return [
        fraction
        for fraction in accumulate(pmf)
        if fraction < 1.0 - REPORTING_FRACTION_TOL
    ]


def inflate_report(report: float, fraction: float) -> float:
    """Inflate one partial report using its expected reporting fraction."""
    if fraction < 0.0:
        raise ValueError(f"Reporting fraction must be nonnegative: {fraction}")
    if fraction == 0.0:
        if report == 0.0:
            return 0.0
        raise ValueError(
            "Cannot inflate a positive report with zero reporting fraction"
        )
    return (report + 1.0 - fraction) / fraction


def reporting_fractions(
    dates: list[dt.date],
    *,
    as_of: dt.date,
    pmf: list[float],
) -> list[float]:
    """
    Return the expected reported fraction of each date's final count.

    ``as_of`` is the reporting vintage, so every date must precede it. Dates older
    than the incomplete part of the reporting CDF are fully reported (1.0).
    """
    incomplete_fractions = reporting_inflation_factors(pmf)
    fractions = []
    for date in dates:
        offset = (as_of - date).days - 1
        if offset < 0:
            raise ValueError("Observation dates must precede as_of")
        fractions.append(
            incomplete_fractions[offset] if offset < len(incomplete_fractions) else 1.0
        )
    return fractions
