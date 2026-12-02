"""Forecast summaries, plotting, and publication without an R subprocess."""

import datetime as dt
from io import BytesIO
from unittest.mock import Mock

import polars as pl
import pytest
from cfa.stf.forecasttools import read_tabular, write_tabular
from plotnine import ggplot
from polars.testing import assert_frame_equal
from pypdf import PdfReader

from cfa.stf.routine import fusion
from cfa.stf.routine.run_storage import FitKey, write_json
from cfa.stf.routine.utils import forecast_plots as plots
from cfa.stf.routine.utils import language_utils
from cfa.stf.routine.utils import postprocess_model_fit as postprocess
from cfa.stf.routine.utils.collate_plots import merge_pdfs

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


@pytest.mark.parametrize("output_type", ["samples", "quantiles", "both"])
def test_hubverse_output_modes(samples, tmp_path, output_type):
    directory = tmp_path / "test_model"
    directory.mkdir()
    write_tabular(samples, directory / "samples.parquet")
    postprocess.model_fit_dir_to_hub_tbl(directory, ORIGIN, output_type)
    actual = read_tabular(directory / "hubverse_table.parquet")
    assert actual.schema["output_type_id"] == (
        pl.Int32 if output_type == "samples" else pl.Float64
    )
    assert actual.schema["value"] == pl.Float64
    assert actual.schema["horizon"] == pl.Float64
    assert actual.schema["reference_date"] == pl.Date
    assert actual.schema["target_end_date"] == pl.Date
    assert set(actual["reference_date"]) == {ORIGIN}
    assert set(actual["horizon"]) == {-4.0, 0.0, 3.0}
    draws = actual.filter(pl.col("output_type") == "sample")
    quantiles = actual.filter(pl.col("output_type") == "quantile")
    assert draws.height == (0 if output_type == "quantiles" else samples.height)
    assert quantiles.height == (0 if output_type == "samples" else 24 * 23)
    if output_type != "samples":
        assert set(quantiles.filter(pl.col("output_type_id") == 0.25)["value"]) == {
            0.75,
            0.0075,
        }
    if output_type == "both":
        assert actual["output_type"].to_list() == (
            ["quantile"] * quantiles.height + ["sample"] * draws.height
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
def test_missing_draws_propagate_to_intervals_and_reject_hub_quantiles(
    samples, missing
):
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
    with pytest.raises(ValueError, match="missing values"):
        postprocess.samples_to_hubverse(samples, "test", ORIGIN, "quantiles")
    assert (
        postprocess.samples_to_hubverse(samples, "test", ORIGIN).height
        == samples.height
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


def test_hubverse_rejects_invalid_mode(samples):
    with pytest.raises(ValueError, match="output_type"):
        postprocess.samples_to_hubverse(samples, "test", ORIGIN, "invalid")


def test_integer_samples_and_single_draw_groups(samples):
    samples = samples.filter(pl.col(".draw") == 1).with_columns(
        pl.col(".value").cast(pl.Int32)
    )
    ci = plots.summarize_intervals(samples)
    assert ci[".value"].to_list() == ci[".lower"].to_list() == ci[".upper"].to_list()
    hub = postprocess.samples_to_hubverse(samples, "test", ORIGIN)
    assert hub.schema["value"] == pl.Float64
    assert hub.schema["output_type_id"] == pl.Int32


def test_get_ci_reuses_cache_and_save_flags(samples, tmp_path):
    write_tabular(samples, tmp_path / "samples.parquet")
    plots.make_figures_from_model_fit_dir(tmp_path, save_ci=False, save_figs=False)
    assert not (tmp_path / "ci.parquet").exists()
    plots.make_figures_from_model_fit_dir(tmp_path, save_ci=True, save_figs=False)
    cached = read_tabular(tmp_path / "ci.parquet")
    (tmp_path / "samples.parquet").unlink()
    assert_frame_equal(plots.get_ci(tmp_path, save=True), cached)
    assert not (tmp_path / "figures").exists()


def test_figures_keep_variables_and_observations_separate(samples, tmp_path):
    directory = tmp_path / "test_model"
    (directory / "data").mkdir(parents=True)
    samples = samples.filter(pl.col("resolution") == "daily")
    write_tabular(samples, directory / "samples.parquet")
    write_tabular(
        samples.filter(pl.col(".draw") == 1)
        .drop(".draw", ".chain", ".iteration")
        .with_columns(pl.lit("train").alias("data_type")),
        directory / "data/combined_data.tsv",
    )
    plots.make_figures_from_model_fit_dir(directory)
    assert not (directory / "ci.parquet").exists()
    pdfs = sorted((directory / "figures").glob("*.pdf"))
    assert {pdf.name for pdf in pdfs} == {
        f"test_model_{variable}_{transform}.pdf"
        for variable in samples[".variable"].unique()
        for transform in ("identity", "log10")
    }
    for pdf in pdfs:
        text = PdfReader(pdf).pages[0].extract_text()
        assert "Date" in text
        assert "Train" in text
        assert "Credible Interval Width" in text


@pytest.mark.parametrize(
    "variable,prefix,y_label",
    [
        (
            "prop_disease_ed_visits",
            "COVID-19",
            "Proportion of Emergency Department Visits",
        ),
        ("other_ed_visits", "Other", "Emergency Department Visits"),
        ("observed_hospital_admissions", "COVID-19", "Hospital Admissions"),
    ],
)
@pytest.mark.parametrize("transform", ["identity", "log10"])
def test_plot_content(samples, variable, prefix, y_label, transform):
    samples = samples.filter(
        (pl.col(".variable") == variable) & (pl.col("resolution") == "daily")
    )
    ci = plots.summarize_intervals(samples)
    dat = samples.filter(pl.col(".draw") == 1).with_columns(
        pl.when(pl.col("date") < ORIGIN)
        .then(pl.lit("train"))
        .otherwise(pl.lit("eval"))
        .alias("data_type")
    )
    original = ci.clone()
    plot = plots.make_forecast_figure(ci, dat, transform)
    assert isinstance(plot, ggplot)
    assert plot.labels.title.startswith(prefix)
    assert plot.scales.y.name == y_label
    assert plot.scales.x.name == "Date"
    assert plot.scales.y.trans == transform
    labels = plot.scales.y.labels([0, 0.5, 1])
    if variable.startswith("prop"):
        assert all("%" in label for label in labels)
    else:
        assert labels[1] == "0.5"
        assert plot.scales.y.labels([1000, 2000])[0] == "1,000"
    observations = plot.layers[-1].geom.data
    assert observations.height == dat.height
    if transform == "log10":
        assert observations[".value"].is_null().all()
    svg = BytesIO()
    plot.save(svg, format="svg", verbose=False)
    rendered = svg.getvalue().decode()
    for label in (prefix, y_label, "Date", "50%", "80%", "95%", "Train", "Eval"):
        assert label in rendered
    assert_frame_equal(ci, original)


def test_ribbon_steps_use_date_midpoints(samples):
    samples = samples.filter(
        (pl.col(".variable") == "prop_disease_ed_visits")
        & (pl.col("resolution") == "daily")
    )
    ci = plots.summarize_intervals(samples)
    dat = samples.with_columns(pl.lit("train").alias("data_type"))
    plot = plots.make_forecast_figure(ci, dat)
    ribbon = plot.layers[0].geom.data
    assert ribbon["date"].to_list() == [
        dt.datetime(2026, 8, 29),
        dt.datetime(2026, 8, 31),
        dt.datetime(2026, 8, 31),
        dt.datetime(2026, 9, 3, 12),
        dt.datetime(2026, 9, 3, 12),
        dt.datetime(2026, 9, 5),
    ]
    assert ribbon[".lower"].to_list() == [
        value
        for value in ci.filter(pl.col(".width") == 0.95).sort("date")[".lower"]
        for _ in range(2)
    ]


@pytest.mark.parametrize("resolution", ["daily", "epiweekly"])
@pytest.mark.parametrize("failure_stage", [None, "ci", "figures", "hubverse"])
def test_real_fusion_publication_without_r(
    tmp_path, monkeypatch, resolution, failure_stage
):
    def no_r(*args, **kwargs):
        pytest.fail("Shared postprocessing must not invoke R")

    monkeypatch.setattr(language_utils, "run_r_script", no_r)
    monkeypatch.setattr(language_utils, "run_r_code", no_r)
    spec = fusion.FUSION_SPECS[0] if resolution == "daily" else fusion.FUSION_SPECS[1]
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
            frame.drop(".draw").with_columns(pl.lit("train").alias("data_type")),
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
    (destination / "_COMPLETE").touch()

    def fail(*args, **kwargs):
        raise OSError("publication failed")

    if failure_stage == "ci":
        monkeypatch.setattr(plots, "write_tabular", fail)
    elif failure_stage == "figures":
        monkeypatch.setattr(postprocess, "write_forecast_figures", fail)
    elif failure_stage == "hubverse":
        write = postprocess.write_tabular

        def fail_hub(table, path):
            if path.name == "hubverse_table.parquet":
                fail()
            write(table, path)

        monkeypatch.setattr(postprocess, "write_tabular", fail_hub)
    if failure_stage:
        with pytest.raises(OSError, match="publication failed"):
            fusion.materialize_fusion(spec, inputs, tmp_path / "output", "CA", "covid")
        assert not (destination / "_COMPLETE").exists()
        return
    fusion.materialize_fusion(spec, inputs, tmp_path / "output", "CA", "covid")
    read.assert_called_once_with(destination / "samples.parquet")
    assert (destination / "_COMPLETE").is_file()
    assert (destination / "ci.parquet").is_file()
    hub = read_tabular(destination / "hubverse_table.parquet")
    assert hub["value"].to_list() == pytest.approx([0.2] * len(dates))
    pdfs = sorted((destination / "figures").glob("*.pdf"))
    assert {p.name for p in pdfs} == {
        f"{spec.model_name}_prop_disease_ed_visits_{scale}.pdf"
        for scale in ("identity", "log10")
    }
    for pdf in pdfs:
        assert len(PdfReader(pdf).pages) == 1
    merged = tmp_path / "merged.pdf"
    merge_pdfs(pdfs, merged)
    assert len(PdfReader(merged).pages) == 2
