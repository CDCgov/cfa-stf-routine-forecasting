"""Date boundaries and output identity for a routine forecast."""

import datetime as dt
from dataclasses import dataclass

from cfa.stf.forecasttools import ceiling_mmwr_epiweek

EARLIEST_TRAINING_DATE = dt.date(2022, 3, 1)


@dataclass(frozen=True)
class ForecastWindow:
    """Forecast-anchored training and forecast boundaries."""

    forecast_date: dt.date
    n_lookback_days: int | None = None
    minimum_reporting_age_days: int = 0

    def __post_init__(self) -> None:
        if self.n_lookback_days is not None and self.n_lookback_days <= 0:
            raise ValueError("n_lookback_days must be positive.")
        if self.minimum_reporting_age_days < 0:
            raise ValueError("minimum_reporting_age_days must be nonnegative.")
        if (
            self.n_lookback_days is not None
            and self.minimum_reporting_age_days >= self.n_lookback_days
        ):
            raise ValueError(
                "minimum_reporting_age_days must be less than n_lookback_days."
            )

    @property
    def min_allowed_training_date(self) -> dt.date:
        """Earliest date that may be retained for training."""
        requested_start = (
            dt.date.min
            if self.n_lookback_days is None
            else self.forecast_date - dt.timedelta(days=self.n_lookback_days)
        )
        return max(requested_start, EARLIEST_TRAINING_DATE)

    @property
    def max_allowed_training_date(self) -> dt.date:
        """Latest date that may be retained for training."""
        # Age zero is the day immediately before the forecast date.
        return self.forecast_date - dt.timedelta(
            days=self.minimum_reporting_age_days + 1
        )

    @property
    def forecast_through(self) -> dt.date:
        """Last target date, three MMWR epiweeks beyond the forecast date."""
        return ceiling_mmwr_epiweek(self.forecast_date + dt.timedelta(weeks=3))
