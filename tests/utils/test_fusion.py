"""Fusion outcomes and their inclusion in batch summaries."""

import datetime as dt
import json
import logging
from unittest.mock import Mock

import polars as pl

from cfa.stf.routine import fusion
from cfa.stf.routine.forecast_window import ForecastWindow
from cfa.stf.routine.run_storage import FitKey, find_fits, write_json
from cfa.stf.routine.utils import postprocess_forecast_batches as postprocess


def test_fusion_run_skips_whole_pair_after_one_invalid_sample(
    tmp_path, monkeypatch, caplog
):
    partition = "2026-09-09"
    window = ForecastWindow(dt.date.fromisoformat(partition))
    spec = fusion.PYRENEW_E_FABLE
    base = tmp_path / f"{partition}_forecasts"
    earlier = base / "2026-09-09-08-00-00_earlier"
    execution = base / "2026-09-09-09-00-00_execution"
    dates = pl.date_range(window.forecast_date, window.forecast_through, eager=True)

    def write_hubverse_fixture(directory, value):
        pl.DataFrame({"value": [value]}).write_parquet(
            directory / "hubverse_table.parquet"
        )

    skipped_key = FitKey("FL", "covid", spec.model_name)
    older_fusion = skipped_key.directory(earlier)
    older_fusion.mkdir(parents=True)
    write_hubverse_fixture(older_fusion, 0.9)
    write_json(
        older_fusion / "metadata.json",
        {
            "sources": [
                str(key.directory(earlier)) for key in spec.input_keys("FL", "covid")
            ]
        },
    )
    (older_fusion / "_COMPLETE").touch()

    for location in ("FL", "US"):
        for model, variable, value in (
            (spec.numerator, "observed_ed_visits", 2),
            (spec.other, "other_ed_visits", 8),
        ):
            directory = FitKey(location, "covid", model).directory(execution)
            (directory / "data").mkdir(parents=True)
            samples = pl.DataFrame(
                {
                    "date": [date for date in dates for _ in (1, 2)],
                    ".draw": [1, 2] * len(dates),
                    ".value": [0 if location == "FL" else value]
                    + [value] * (2 * len(dates) - 1),
                    "geo_value": location,
                    "disease": "covid",
                    "resolution": "daily",
                    ".variable": variable,
                }
            )
            samples.write_parquet(directory / "samples.parquet")
            (
                samples.lazy()
                .head(1)
                .drop(".draw")
                .with_columns(
                    pl.lit(window.forecast_date - dt.timedelta(days=1)).alias("date"),
                    pl.lit(value).alias(".value"),
                )
                .sink_csv(directory / "data/combined_data.tsv", separator="\t")
            )
            write_json(
                directory / "metadata.json",
                {
                    "forecast_date": window.forecast_date,
                    "forecast_through": window.forecast_through,
                },
            )
            (directory / "_COMPLETE").touch()
            write_hubverse_fixture(directory, float(value))

    skipped = skipped_key.directory(execution)
    skipped.mkdir(parents=True)
    (skipped / "_COMPLETE").touch()
    publish = Mock(
        side_effect=lambda path, *, forecast_date: write_hubverse_fixture(path, 0.2)
    )
    monkeypatch.setattr(fusion, "postprocess_model_fit_dir", publish)

    skip_warning_prefix = (
        f"Skipping fusion for location=FL, disease=covid, model={spec.model_name}:"
    )
    inputs = find_fits(base)
    with caplog.at_level(logging.WARNING):
        for location in ("FL", "US"):
            fusion.materialize_fusion(spec, inputs, execution, location, "covid")
    skip_warnings = [
        record.message
        for record in caplog.records
        if record.message.startswith(skip_warning_prefix)
    ]

    assert len(skip_warnings) == 1
    assert "1 invalid rows" in skip_warnings[0]
    assert not (skipped / "_COMPLETE").exists()
    assert not (skipped / "samples.parquet").exists()
    skip_record = json.loads((skipped / "_SKIPPED").read_text())
    assert skip_record["sources"] == [
        str(key.directory(execution)) for key in spec.input_keys("FL", "covid")
    ]
    assert "1 invalid rows" in skip_record["reason"]

    completed = FitKey("US", "covid", spec.model_name).directory(execution)
    assert (completed / "_COMPLETE").is_file()
    assert pl.read_parquet(completed / "samples.parquet")[".value"].to_list() == [
        0.2
    ] * (2 * len(dates))
    publish.assert_called_once_with(completed, forecast_date=window.forecast_date)

    postprocess.main(base, forecast_date=window.forecast_date, execution_dir=execution)
    summary = execution / "00_summary"
    sources = pl.read_csv(summary / "sources.tsv", separator="\t")
    assert sources.filter(pl.col("model") == spec.model_name).rows() == [
        (
            "FL",
            "covid",
            spec.model_name,
            str(skipped),
            "skipped",
            skip_record["reason"],
        ),
        ("US", "covid", spec.model_name, str(completed), "complete", None),
    ]
    hub_table = pl.read_parquet(
        summary / "hub_tables" / f"{window.forecast_date}-covid-hubverse-table.parquet"
    )
    assert sorted(hub_table["value"].to_list()) == [0.2, 2.0, 2.0, 8.0, 8.0]
