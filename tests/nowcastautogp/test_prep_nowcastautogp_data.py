"""Tests for NowcastAutoGP input serialization."""

import datetime as dt
import json
from dataclasses import replace

import polars as pl
import pytest
from tests.factories import make_test_forecast_run

from cfa.stf.routine.data.nowcast import NowcastData
from cfa.stf.routine.nowcastautogp.config import NowcastAutoGPConfig
from cfa.stf.routine.nowcastautogp.prep_nowcastautogp_data import (
    convert_to_nowcastautogp_json,
)


class FakeNowcastSource:
    """Small test nowcast source that records the model series it receives."""

    def __init__(self):
        self.dates = None
        self.reports = None

    def get_nowcast_data(
        self,
        *,
        dates: list[dt.date],
        reports: list[float],
    ) -> NowcastData:
        self.dates = dates
        self.reports = reports
        return NowcastData(dates=[dates[-1]], reports=[[reports[-1] + 1.0]])


def _nowcastautogp_run(tmp_path):
    forecast_date = dt.date(2024, 1, 3)
    run = make_test_forecast_run(
        output_dir=tmp_path,
        forecast_date=forecast_date,
        n_lookback_days=2,
        first_training_date=dt.date(2024, 1, 1),
        max_allowed_training_date=dt.date(2024, 1, 2),
        model_name="test_model",
        sources=("nssp",),
    )
    dates = pl.date_range(run.first_training_date, forecast_date, eager=True)
    variables = ("observed_ed_visits", "other_ed_visits")
    values_by_date = ((10.0, 90.0), (20.0, 80.0), (999.0, 1.0))
    nssp_data = pl.DataFrame(
        {
            "date": date,
            "state_abb": run.loc,
            "data_type": "train" if date <= run.last_training_date else "eval",
            "resolution": run.nssp.resolution,
            ".variable": variable,
            ".value": value,
        }
        for date, daily_values in zip(dates, values_by_date, strict=True)
        for variable, value in zip(variables, daily_values, strict=True)
    )
    surveillance = replace(
        run.surveillance,
        nssp=replace(run.nssp, data=nssp_data),
    )
    return replace(run, surveillance=surveillance)


class TestConvertToNowcastAutoGPJson:
    """Tests for NowcastAutoGP JSON serialization."""

    def test_only_training_rows_are_serialized_without_nowcast_source(self, tmp_path):
        """Test converter excludes evaluation rows from model input."""
        forecast_run = _nowcastautogp_run(tmp_path)

        output_path = convert_to_nowcastautogp_json(
            forecast_run=forecast_run,
            config=NowcastAutoGPConfig("nssp", "daily", "observed"),
        )

        output = json.loads(output_path.read_text())
        assert output["dates"] == ["2024-01-01", "2024-01-02"]
        assert output["reports"] == [10.0, 20.0]
        assert output["forecast_through"] == forecast_run.forecast_through.isoformat()
        assert output["nowcast_dates"] == []
        assert output["nowcast_reports"] == []
        assert not (forecast_run.data_dir / "combined_data.tsv").exists()

    @pytest.mark.parametrize(
        ("ed_visit_type", "expected"),
        [
            ("other", [90.0, 80.0]),
            ("pct", [10.0, 20.0]),
        ],
    )
    def test_selects_requested_nssp_series(
        self,
        tmp_path,
        ed_visit_type,
        expected,
    ):
        output_path = convert_to_nowcastautogp_json(
            forecast_run=_nowcastautogp_run(tmp_path),
            config=NowcastAutoGPConfig("nssp", "daily", ed_visit_type),
        )

        assert json.loads(output_path.read_text())["reports"] == expected

    def test_reads_nhsn_series_from_shared_run(self, tmp_path):
        forecast_run = make_test_forecast_run(
            output_dir=tmp_path,
            model_name="nowcastautogp_nhsn_epiweekly",
            sources=("nhsn",),
        )

        output_path = convert_to_nowcastautogp_json(
            forecast_run=forecast_run,
            config=NowcastAutoGPConfig("nhsn", "epiweekly", "observed"),
        )

        output = json.loads(output_path.read_text())
        assert output["dates"] == [
            forecast_run.first_training_date.isoformat(),
            forecast_run.last_training_date.isoformat(),
        ]
        assert output["reports"] == [5.0, 5.0]

    def test_rejects_mismatched_nssp_resolution(self, tmp_path):
        with pytest.raises(ValueError, match="does not match NowcastAutoGP frequency"):
            convert_to_nowcastautogp_json(
                forecast_run=_nowcastautogp_run(tmp_path),
                config=NowcastAutoGPConfig("nssp", "epiweekly", "observed"),
            )

    @pytest.mark.parametrize(
        ("target", "sources", "message"),
        [
            ("nssp", ("nhsn",), "does not contain NSSP"),
            ("nhsn", ("nssp",), "does not contain NHSN"),
        ],
    )
    def test_rejects_missing_shared_source(self, tmp_path, target, sources, message):
        forecast_run = make_test_forecast_run(
            output_dir=tmp_path,
            sources=sources,
        )

        with pytest.raises(ValueError, match=message):
            convert_to_nowcastautogp_json(
                forecast_run=forecast_run,
                config=NowcastAutoGPConfig(target, "epiweekly", "observed"),
            )

    def test_nowcast_source_serializes_nowcast_data(self, tmp_path):
        """Test converter writes nowcast data supplied by the context source."""
        forecast_run = _nowcastautogp_run(tmp_path)
        source = FakeNowcastSource()

        output_path = convert_to_nowcastautogp_json(
            forecast_run=forecast_run,
            config=NowcastAutoGPConfig("nssp", "daily", "observed"),
            nowcast_source=source,
        )

        output = json.loads(output_path.read_text())
        assert source.dates == [dt.date(2024, 1, 1), dt.date(2024, 1, 2)]
        assert source.reports == [10.0, 20.0]
        assert output["nowcast_dates"] == ["2024-01-02"]
        assert output["nowcast_reports"] == [[21.0]]
