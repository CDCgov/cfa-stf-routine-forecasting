"""Fixed reviewed NSSP vintage shared by the three model demonstrations."""

import datetime as dt
import json
from pathlib import Path

import polars as pl
import pytest
from tests.integration.model_test_utils import patch_model_pmfs

from cfa.stf.routine.data import data_access

DAY = dt.timedelta(days=1)
VINTAGE = dt.date(2026, 11, 1)  # Sunday, immediately after the NHSN week end.
LOOKBACK = 112
THROUGH = dt.date(2026, 11, 28)


def daily_counts(age):
    """Known disease and other counts at reporting age (vintage − date − 1)."""
    return 120 + age % 7 + age // 10, 900 + age % 9 + age // 8


class ReviewedNSSP:
    def __init__(self, monkeypatch, request, *, mature_tail=False):
        self.disease = request.config.getoption("--model-test-disease")
        self.loc = request.config.getoption("--model-test-location")
        # Age 2 survives between gaps. Ages 3 and 7 remove the newest
        # otherwise eligible daily report and complete week for mature fits.
        self.excluded = {LOOKBACK - 1, LOOKBACK - 2, 54, 55, 7, 3, 1, 0}
        if mature_tail:
            self.excluded.add(2)
        self.flagged_increment = 0
        version = dt.datetime.combine(VINTAGE, dt.time())
        monkeypatch.setattr(data_access, "resolve_latest_nssp_version", lambda: version)
        monkeypatch.setattr(data_access, "get_nssp", self.get_nssp)
        monkeypatch.setattr(
            data_access, "resolve_latest_nhsn_release", lambda: (False, version)
        )
        monkeypatch.setattr(data_access, "get_nhsn_hrd", self.get_nhsn)
        patch_model_pmfs(monkeypatch)

    def pipeline_args(self, output_dir):
        return dict(
            disease=self.disease,
            loc=self.loc,
            output_dir=output_dir,
            forecast_date=VINTAGE,
            n_lookback_days=LOOKBACK,
        )

    def get_nssp(self, *, start_date, end_date, get_exclusions, lazy, **kwargs):
        """Simulate the flagged table returned by get_nssp(get_exclusions=True)."""
        assert get_exclusions and lazy
        rows = []
        for age in reversed(range(LOOKBACK)):
            date = VINTAGE - (age + 1) * DAY
            observed, other = daily_counts(age)
            flagged = age in self.excluded
            for disease, value in [
                (self.disease, observed),
                ("total", observed + other),
            ]:
                rows.append(
                    (
                        date,
                        self.loc,
                        disease,
                        value + self.flagged_increment * flagged,
                        flagged,
                    )
                )
        return (
            pl.DataFrame(
                rows,
                schema=["date", "state_abb", "disease", "value", "exclude"],
                orient="row",
            )
            .lazy()
            .filter(pl.col("date").is_between(start_date, end_date))
        )

    def get_nhsn(self, *, start_date, end_date, lazy, **kwargs):
        assert lazy
        return (
            pl.DataFrame(
                {
                    "date": [VINTAGE - age * DAY for age in range(106, 0, -7)],
                    "state_abb": self.loc,
                    "value": list(range(100, 116)),
                }
            )
            .lazy()
            .filter(pl.col("date").is_between(start_date, end_date))
        )

    def expected_counts(self, resolution, minimum_reporting_age_days):
        """Compute sums from the calendar, independently of Polars aggregation."""
        counts = {}
        cutoff = VINTAGE - dt.timedelta(days=minimum_reporting_age_days)
        for age in reversed(range(LOOKBACK)):
            date = VINTAGE - (age + 1) * DAY
            if date > cutoff:
                continue
            if resolution == "epiweekly":
                if date.weekday() != 5 or age + 6 >= LOOKBACK:
                    continue
                ages = range(age, age + 7)
            else:
                ages = [age]
            if self.excluded.intersection(ages):
                continue
            observed, other = zip(*(daily_counts(a) for a in ages))
            counts[date] = sum(observed), sum(other)
        return counts

    def prepare_and_check_inputs(self, pipeline, *, minimum_reporting_age_days):
        """Check both serializations before invoking the model executable."""
        run = pipeline.build_forecast_run()
        pipeline.prepare_input_artifacts(run)
        paths = list(run.data_dir.glob("*.json"))
        paths.append(run.data_dir / "combined_data.tsv")
        paths.extend(run.model_dir.glob("*_input.json"))
        original = {
            path.relative_to(run.model_dir): path.read_bytes() for path in paths
        }
        self.flagged_increment = 10000
        run = pipeline.build_forecast_run()
        pipeline.prepare_input_artifacts(run)
        for path, contents in original.items():
            assert (run.model_dir / path).read_bytes() == contents, (
                f"Flagged counts changed {path}"
            )

        counts = self.expected_counts(run.nssp.resolution, minimum_reporting_age_days)
        combined = pl.scan_csv(
            run.data_dir / "combined_data.tsv", separator="\t", try_parse_dates=True
        )
        assert "data_type" not in combined.collect_schema()
        variables = {
            "observed_ed_visits": 0,
            "other_ed_visits": 1,
            "prop_disease_ed_visits": 2,
        }
        series = {
            row[".variable"]: row
            for row in combined.filter(pl.col(".variable").is_in(list(variables)))
            .sort("date")
            .group_by(".variable")
            .agg("date", ".value")
            .collect()
            .iter_rows(named=True)
        }
        for variable, index in variables.items():
            assert series[variable]["date"] == list(counts)
            expected = [
                (obs, other, obs / (obs + other))[index]
                for obs, other in counts.values()
            ]
            assert series[variable][".value"] == pytest.approx(expected)

        fit = json.loads((run.data_dir / "data_for_model_fit.json").read_text())[
            "nssp_training_data"
        ]
        assert fit["date"] == [d.isoformat() for d in counts]
        assert fit["observed_ed_visits"] == [obs for obs, _ in counts.values()]
        assert fit["other_ed_visits"] == [other for _, other in counts.values()]
        return run, counts


def assert_forecast_dates(model_dir: Path, variable, last_date, step):
    draws = (
        pl.scan_parquet(model_dir / "samples.parquet")
        .filter(pl.col(".variable") == variable, pl.col("date") > last_date)
        .group_by(".draw")
        .agg(
            pl.col("date").sort(),
            all_finite=pl.col(".value").is_finite().fill_null(False).all(),
        )
        .collect()
    )
    expected = pl.date_range(
        last_date + step * DAY, THROUGH, interval=f"{step}d", eager=True
    )
    assert draws.height
    assert draws["all_finite"].all()
    expected_dates = expected.to_list()
    assert all(dates == expected_dates for dates in draws["date"].to_list())
