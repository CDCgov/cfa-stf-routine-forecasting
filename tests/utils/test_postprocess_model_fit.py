"""Forecast summaries, sample export, and publication failure handling."""

import datetime as dt
from unittest.mock import Mock

import polars as pl
import pytest
from cfa.stf.forecasttools import read_tabular, write_tabular
from polars.testing import assert_frame_equal

from cfa.stf.routine import fusion
from cfa.stf.routine.run_storage import FitKey, write_json
from cfa.stf.routine.utils import forecast_plots as plots
from cfa.stf.routine.utils import language_utils
from cfa.stf.routine.utils import postprocess_model_fit as postprocess

ORIGIN = dt.date(2026, 9, 2)


@pytest.fixture
def samples():
    return (
        pl.DataFrame({"date": [ORIGIN + dt.timedelta(days=i) for i in (-4, 0, 3)]})
        .join(
            pl.DataFrame({".draw": [1, 2, 3, 4], ".value": [0.0, 1.0, 1.0, 9.0]}),
            how="cross",
        )
        .join(
            pl.DataFrame(
                {
                    ".variable": [
                        "observed_hospital_admissions",
                        "observed_ed_visits",
                        "other_ed_visits",
                        "prop_disease_ed_visits",
                    ],
                    "disease": ["covid", "flu", "rsv", "covid"],
                }
            ),
            how="cross",
        )
        .join(pl.DataFrame({"resolution": ["daily", "epiweekly"]}), how="cross")
        .with_columns(
            pl.lit("US").alias("geo_value"),
            pl.col(".draw").cast(pl.Int32),
            ((pl.col(".draw") - 1) // 2 + 1).cast(pl.Int32).alias(".chain"),
            ((pl.col(".draw") - 1) % 2 + 1).cast(pl.Int32).alias(".iteration"),
            pl.when(pl.col(".variable") == "prop_disease_ed_visits")
            .then(pl.col(".value") * 0.01)
            .otherwise(pl.col(".value"))
            .alias(".value"),
        )
    )


def test_hubverse_export_preserves_sample_identity_and_target_meaning(tmp_path):
    historical_date = dt.date(2026, 8, 29)
    future_date = dt.date(2026, 9, 5)
    samples = pl.DataFrame(
        {
            "date": [historical_date, ORIGIN, ORIGIN, future_date],
            ".draw": [1, 2, 3, 4],
            ".value": [11.0, 13.0, 97.0, 0.09],
            "geo_value": ["CA", "US", "NY", "WA"],
            "disease": ["covid", "flu", "rsv", "covid"],
            "resolution": ["epiweekly", "daily", "daily", "epiweekly"],
            ".variable": [
                "observed_hospital_admissions",
                "observed_ed_visits",
                "other_ed_visits",
                "prop_disease_ed_visits",
            ],
        }
    )
    directory = tmp_path / "test_model"
    directory.mkdir()
    write_tabular(samples, directory / "samples.parquet")

    postprocess.model_fit_dir_to_hub_tbl(directory, ORIGIN)

    actual = read_tabular(directory / "hubverse_table.parquet")
    expected = pl.DataFrame(
        {
            "model_id": ["test_model"] * 4,
            "output_type": ["sample"] * 4,
            "output_type_id": pl.Series([1, 2, 3, 4], dtype=pl.Int32),
            "value": [11.0, 13.0, 97.0, 0.09],
            "reference_date": [ORIGIN] * 4,
            "target": [
                "wk inc covid hosp",
                "inc flu ed visits",
                "inc other ed visits",
                "wk inc covid prop ed visits",
            ],
            "horizon": [-4.0, 0.0, 0.0, 3.0],
            "target_end_date": [historical_date, ORIGIN, ORIGIN, future_date],
            "location": ["CA", "US", "NY", "WA"],
            "horizon_timescale": ["days"] * 4,
            "resolution": ["epiweekly", "daily", "daily", "epiweekly"],
            "disease": ["covid", "flu", "rsv", "covid"],
        }
    )
    assert_frame_equal(
        actual,
        expected,
        check_exact=True,
        check_row_order=False,
        check_column_order=False,
    )


def test_intervals_use_linear_quantiles_and_pool_chains(samples):
    samples = samples.filter(
        (pl.col("date") == ORIGIN)
        & (pl.col("resolution") == "daily")
        & (pl.col(".variable") == "observed_hospital_admissions")
    )
    expected = pl.DataFrame(
        {
            ".width": [0.5, 0.8, 0.95],
            ".value": [1.0, 1.0, 1.0],
            ".lower": [0.75, 0.3, 0.075],
            ".upper": [3.0, 6.6, 8.4],
            ".point": "median",
            ".interval": "qi",
        }
    )
    actual = plots.summarize_intervals(samples).select(expected.columns)
    assert_frame_equal(actual.sort(".width"), expected, rel_tol=1e-12, abs_tol=1e-14)


@pytest.mark.parametrize("missing", [None, float("nan")])
def test_missing_draws_propagate_to_intervals_and_hub_samples(samples, missing):
    samples = samples.with_columns(
        pl.when(pl.col(".draw") == 1)
        .then(pl.lit(missing))
        .otherwise(pl.col(".value"))
        .alias(".value")
    )
    ci = plots.summarize_intervals(samples)
    assert ci.select(pl.col(".value", ".lower", ".upper").is_null().all()).row(0) == (
        True,
        True,
        True,
    )
    hub = postprocess.samples_to_hubverse(samples, "test", ORIGIN)
    assert hub.height == samples.height
    assert_frame_equal(
        hub.select(pl.col("value").alias(".value")), samples.select(".value")
    )


@pytest.mark.parametrize("missing", [None, float("nan")])
def test_intervals_retain_all_missing_groups_and_null_keys(samples, missing):
    samples = samples.with_columns(
        pl.lit(missing).alias(".value"),
        pl.lit(None, dtype=pl.String).alias("geo_value"),
    )
    ci = plots.summarize_intervals(samples)
    assert ci.height == 24 * len(plots.CI_WIDTHS)
    assert ci["geo_value"].is_null().all()
    for column in (".value", ".lower", ".upper"):
        assert ci.schema[column] == pl.Float64
        assert ci[column].is_null().all()


def test_intervals_preserve_empty_sample_schema(samples):
    ci = plots.summarize_intervals(samples.clear())
    assert ci.is_empty()
    assert ci.schema == plots.summarize_intervals(samples).schema


def test_integer_samples_and_single_draw_groups(samples):
    samples = samples.filter(pl.col(".draw") == 1).with_columns(
        pl.col(".value").cast(pl.Int32)
    )
    ci = plots.summarize_intervals(samples)
    assert ci[".value"].to_list() == ci[".lower"].to_list() == ci[".upper"].to_list()
    hub = postprocess.samples_to_hubverse(samples, "test", ORIGIN)
    assert hub.schema["value"] == pl.Float64
    assert hub.schema["output_type_id"] == pl.Int32


def test_forecast_figures_render_from_retained_observations(samples, tmp_path):
    ed_draws = samples.lazy().filter(
        pl.col(".variable") == "observed_ed_visits",
        pl.col("resolution") == "daily",
    )
    observations = ed_draws.filter(pl.col(".draw") == 4).drop(
        ".draw", ".chain", ".iteration"
    )
    ed_draws, observations = pl.collect_all([ed_draws, observations])
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    write_tabular(observations, data_dir / "combined_data.tsv")

    plots.write_forecast_figures(tmp_path, plots.summarize_intervals(ed_draws))

    for scale in ("identity", "log10"):
        figure = (
            tmp_path / "figures" / f"{tmp_path.name}_observed_ed_visits_{scale}.pdf"
        )
        assert figure.read_bytes().startswith(b"%PDF")


@pytest.mark.parametrize("resolution", ["daily", "epiweekly"])
@pytest.mark.parametrize("failure_stage", [None, "ci", "figures", "hubverse"])
def test_real_fusion_publication_without_r(
    tmp_path, monkeypatch, resolution, failure_stage
):
    def no_r(*args, **kwargs):
        pytest.fail("Shared postprocessing must not invoke R")

    monkeypatch.setattr(language_utils, "run_r_script", no_r)
    monkeypatch.setattr(language_utils, "run_r_code", no_r)
    monkeypatch.setattr(postprocess, "write_forecast_figures", lambda *args: None)
    spec = (
        fusion.FusionSpec("pyrenew_e", "daily_other")
        if resolution == "daily"
        else fusion.PYRENEW_E_FABLE_EPIWEEKLY
    )
    dates = pl.date_range(
        ORIGIN if resolution == "daily" else dt.date(2026, 9, 5),
        dt.date(2026, 9, 26),
        interval="1d" if resolution == "daily" else "1w",
        eager=True,
    )
    inputs = {}
    for model, variable, value in (
        (spec.numerator, "observed_ed_visits", 2),
        (spec.other, "other_ed_visits", 8),
    ):
        key = FitKey("CA", "covid", model)
        directory = key.directory(tmp_path / "inputs")
        (directory / "data").mkdir(parents=True)
        daily_numerator = resolution == "epiweekly" and model == spec.numerator
        input_dates = (
            pl.date_range(dt.date(2026, 8, 30), dates[-1], eager=True)
            if daily_numerator
            else dates
        )
        if resolution == "epiweekly" and not daily_numerator:
            value *= 7
        frame = pl.DataFrame(
            {
                "date": input_dates,
                ".draw": pl.Series([1] * len(input_dates), dtype=pl.Int32),
                ".value": value,
                "geo_value": "CA",
                "disease": "covid",
                "resolution": "daily" if daily_numerator else resolution,
                ".variable": variable,
            }
        )
        write_tabular(frame, directory / "samples.parquet")
        write_tabular(
            frame.lazy().drop(".draw").collect(),
            directory / "data/combined_data.tsv",
        )
        write_json(
            directory / "metadata.json",
            {"forecast_date": ORIGIN, "forecast_through": dt.date(2026, 9, 26)},
        )
        inputs[key] = directory

    read = Mock(wraps=postprocess.read_tabular)
    monkeypatch.setattr(postprocess, "read_tabular", read)
    destination = FitKey("CA", "covid", spec.model_name).directory(tmp_path / "output")
    destination.mkdir(parents=True)
    write_tabular(pl.DataFrame({".value": [0.9]}), destination / "ci.parquet")
    skip_marker = destination / "_SKIPPED"
    if failure_stage:
        (destination / "_COMPLETE").touch()
    else:
        write_json(skip_marker, {"reason": "previous fusion had invalid samples"})

    def fail(*args, **kwargs):
        raise OSError("publication failed")

    if failure_stage == "figures":
        monkeypatch.setattr(postprocess, "write_forecast_figures", fail)
    elif failure_stage:
        write = postprocess.write_tabular

        def fail_write(table, path):
            if path.stem == {"ci": "ci", "hubverse": "hubverse_table"}[failure_stage]:
                fail()
            write(table, path)

        monkeypatch.setattr(postprocess, "write_tabular", fail_write)
    if failure_stage:
        with pytest.raises(OSError, match="publication failed"):
            fusion.materialize_fusion(spec, inputs, tmp_path / "output", "CA", "covid")
        assert not (destination / "_COMPLETE").exists()
        return
    fusion.materialize_fusion(spec, inputs, tmp_path / "output", "CA", "covid")
    read.assert_called_once_with(destination / "samples.parquet")
    assert (destination / "_COMPLETE").is_file()
    assert not skip_marker.exists()
    ci = read_tabular(destination / "ci.parquet")
    assert ci[".value"].to_list() == pytest.approx(
        [0.2] * len(dates) * len(plots.CI_WIDTHS)
    )
    hub = read_tabular(destination / "hubverse_table.parquet")
    assert hub["value"].to_list() == pytest.approx([0.2] * len(dates))
