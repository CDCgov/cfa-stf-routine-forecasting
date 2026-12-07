"""Tests for proportion fusion model utilities."""

import datetime as dt
import re

import polars as pl
import pytest
from cfa.stf.forecasttools import read_tabular, write_tabular
from polars.testing import assert_frame_equal

from cfa.stf.routine.utils.prop_utils import (
    InvalidFusionSamplesError,
    append_prop_ed_data,
    create_prop_fusion,
)


@pytest.mark.parametrize(
    "present_var",
    [
        "observed_ed_visits",
        "other_ed_visits",
    ],
)
def test_append_prop_ed_data_rejects_incomplete_nssp(present_var):
    data = pl.DataFrame(
        {
            "date": ["2024-01-01"],
            "location": ["US"],
            ".variable": [present_var],
            ".value": [5],
        }
    )

    with pytest.raises(ValueError, match="incomplete NSSP data"):
        append_prop_ed_data(data)


def test_append_prop_ed_data_appends_proportions():
    data = pl.DataFrame(
        {
            "date": ["2024-01-01", "2024-01-01"],
            "location": ["US", "US"],
            ".variable": ["observed_ed_visits", "other_ed_visits"],
            ".value": [2, 8],
        }
    )

    result = append_prop_ed_data(data)
    expected = pl.DataFrame(
        {
            "date": ["2024-01-01", "2024-01-01", "2024-01-01"],
            "location": ["US", "US", "US"],
            ".variable": [
                "observed_ed_visits",
                "other_ed_visits",
                "prop_disease_ed_visits",
            ],
            ".value": [2.0, 8.0, 0.2],
        }
    )
    assert_frame_equal(result, expected)


def test_append_prop_ed_data_allows_variable_names():
    data = pl.DataFrame(
        {
            "date": ["2024-01-01", "2024-01-01"],
            "location": ["US", "US"],
            ".variable": ["num_visits", "denom_other_visits"],
            ".value": [3, 7],
        }
    )

    result = append_prop_ed_data(
        data,
        observed_var="num_visits",
        other_var="denom_other_visits",
        prop_var="prop_num_visits",
    )

    expected = pl.DataFrame(
        {
            "date": ["2024-01-01", "2024-01-01", "2024-01-01"],
            "location": ["US", "US", "US"],
            ".variable": [
                "denom_other_visits",
                "num_visits",
                "prop_num_visits",
            ],
            ".value": [7.0, 3.0, 0.3],
        }
    )
    assert_frame_equal(result, expected)


def _model_frame(
    dates,
    values,
    *,
    variable: str,
    draws=None,
    resolution: str = "daily",
    data_type="forecast",
) -> pl.DataFrame:
    columns = {"date": dates, ".value": values, "data_type": data_type}
    if draws is not None:
        columns[".draw"] = draws
    return pl.DataFrame(columns).with_columns(
        pl.lit("CA").alias("geo_value"),
        pl.lit("flu").alias("disease"),
        pl.lit(variable).alias(".variable"),
        pl.lit(resolution).alias("resolution"),
    )


def _write_model_outputs(
    model_dir,
    samples: pl.DataFrame,
    data: pl.DataFrame,
) -> None:
    (model_dir / "data").mkdir(parents=True)
    write_tabular(samples, model_dir / "samples.parquet")
    write_tabular(data, model_dir / "data" / "combined_data.tsv")


def test_create_prop_fusion_aggregates_with_forecasttools(tmp_path):
    daily_dates = pl.date_range(dt.date(2025, 1, 5), dt.date(2025, 1, 18), eager=True)
    num_samples = (
        _model_frame(
            daily_dates,
            pl.int_range(1, 15, eager=True),
            variable="observed_ed_visits",
            draws=1,
        )
        .with_row_index(".iteration", offset=1)
        .with_columns(pl.lit(1).alias(".chain"))
    )
    num_data = num_samples.drop(".draw", ".chain", ".iteration").with_columns(
        pl.lit("train").alias("data_type")
    )
    weekly_dates = [dt.date(2025, 1, 11), dt.date(2025, 1, 18)]
    other_samples = _model_frame(
        weekly_dates,
        [63, 70],
        variable="other_ed_visits",
        draws=[1, 1],
        resolution="epiweekly",
    )
    other_data = other_samples.drop(".draw").with_columns(
        pl.lit("train").alias("data_type")
    )
    _write_model_outputs(tmp_path / "num_model", num_samples, num_data)
    _write_model_outputs(tmp_path / "other_model", other_samples, other_data)

    create_prop_fusion(
        numerator_dir=tmp_path / "num_model",
        other_dir=tmp_path / "other_model",
        destination_dir=tmp_path / "prop_epiweekly_aggregated_num_model_other_model",
        aggregate_num=True,
        augment_other_with_obs=False,
    )

    output_dir = tmp_path / "prop_epiweekly_aggregated_num_model_other_model"
    samples = read_tabular(output_dir / "samples.parquet").sort("date")
    data = read_tabular(output_dir / "data" / "combined_data.tsv").sort("date")
    expected = pl.DataFrame(
        {
            "date": weekly_dates,
            "resolution": ["epiweekly"] * 2,
            ".variable": ["prop_disease_ed_visits"] * 2,
            ".value": [28 / (28 + 63), 77 / (77 + 70)],
        }
    )
    assert_frame_equal(samples.select(expected.columns), expected, check_exact=False)
    assert ".chain" not in samples.columns
    assert ".iteration" not in samples.columns
    assert_frame_equal(data.select(expected.columns), expected, check_exact=False)


def test_create_prop_fusion_augments_samples_with_observations(tmp_path):
    training_date = dt.date(2025, 1, 1)
    forecast_date = dt.date(2025, 1, 2)
    num_samples = _model_frame(
        [training_date] * 2 + [forecast_date] * 2,
        [2, 3, 4, 5],
        variable="observed_ed_visits",
        draws=[1, 2, 1, 2],
        data_type=["train", "train", "forecast", "forecast"],
    )
    other_samples = _model_frame(
        [forecast_date] * 2,
        [5, 6],
        variable="other_ed_visits",
        draws=[2, 1],
    )
    num_data = num_samples.filter(pl.col("date") == training_date).drop(".draw")
    other_data = _model_frame(
        [training_date],
        [8],
        variable="other_ed_visits",
        data_type="train",
    )
    _write_model_outputs(tmp_path / "num_model", num_samples, num_data)
    _write_model_outputs(tmp_path / "other_model", other_samples, other_data)

    create_prop_fusion(
        numerator_dir=tmp_path / "num_model",
        other_dir=tmp_path / "other_model",
        destination_dir=tmp_path / "prop_num_model_other_model",
    )

    samples = read_tabular(tmp_path / "prop_num_model_other_model" / "samples.parquet")
    expected = pl.DataFrame(
        {
            "date": [training_date] * 2 + [forecast_date] * 2,
            ".draw": [1, 2, 1, 2],
            ".value": [2 / 10, 3 / 11, 4 / 10, 5 / 10],
        }
    )
    assert_frame_equal(samples.select(expected.columns), expected, check_exact=False)


@pytest.mark.parametrize(
    ("other_data_type", "expected_data_type"),
    [
        (
            ["train", "eval", "eval", "eval"],
            ["train", "train", "train", "eval"],
        ),
        (
            ["eval", "train", "train", "eval"],
            ["train", "train", "train", "eval"],
        ),
        (
            ["train", "train", "train", "train"],
            ["train", "train", "train", "train"],
        ),
    ],
    ids=["other-earlier", "disagreement", "other-later"],
)
def test_create_prop_fusion_requires_inputs_to_agree_on_evaluation(
    tmp_path,
    other_data_type,
    expected_data_type,
):
    dates = pl.date_range(dt.date(2025, 1, 1), dt.date(2025, 1, 4), eager=True)
    num_data_type = ["train", "train", "train", "eval"]
    num_samples = _model_frame(
        dates,
        [2, 3, 4, 5],
        variable="observed_ed_visits",
        draws=[1] * 4,
        data_type=num_data_type,
    )
    other_samples = _model_frame(
        dates,
        [8, 7, 6, 5],
        variable="other_ed_visits",
        draws=[1] * 4,
        data_type=other_data_type,
    )
    _write_model_outputs(
        tmp_path / "num_model",
        num_samples,
        num_samples.drop(".draw"),
    )
    _write_model_outputs(
        tmp_path / "other_model",
        other_samples,
        other_samples.drop(".draw"),
    )

    create_prop_fusion(
        numerator_dir=tmp_path / "num_model",
        other_dir=tmp_path / "other_model",
        destination_dir=tmp_path / "prop_num_model_other_model",
        augment_other_with_obs=False,
    )

    output_dir = tmp_path / "prop_num_model_other_model"
    samples = read_tabular(output_dir / "samples.parquet").sort("date")
    data = read_tabular(output_dir / "data" / "combined_data.tsv").sort("date")
    assert samples.height == 4
    assert "data_type" not in samples.columns
    assert data.height == 4
    assert data.get_column("data_type").to_list() == expected_data_type


@pytest.mark.parametrize("short_other", [False, True])
def test_cross_run_fusion_intersects_dates(tmp_path, short_other):
    numerator = tmp_path / "first/CA/flu/num"
    other = tmp_path / "second/CA/flu/other"
    destination = tmp_path / "third/CA/flu/fusion"
    dates = [dt.date(2025, 1, day) for day in range(1, 5)]
    num = _model_frame(dates, [2] * 4, variable="observed_ed_visits", draws=1)
    other_dates = dates[1:-1] if short_other else dates[1:]
    den = _model_frame(
        other_dates, [8] * len(other_dates), variable="other_ed_visits", draws=1
    )
    _write_model_outputs(numerator, num, num.drop(".draw"))
    _write_model_outputs(other, den, den.drop(".draw"))
    samples = create_prop_fusion(
        numerator_dir=numerator,
        other_dir=other,
        destination_dir=destination,
        augment_other_with_obs=False,
    )
    assert_frame_equal(
        samples.select("date", ".value"),
        read_tabular(destination / "samples.parquet").select("date", ".value"),
    )
    assert samples["date"].to_list() == other_dates
    assert samples[".value"].to_list() == [0.2] * len(other_dates)


def test_epiweekly_fusion_without_aggregation(tmp_path):
    dates = [dt.date(2025, 1, 11), dt.date(2025, 1, 18)]
    for model, variable, value in [
        ("num", "observed_ed_visits", 2),
        ("other", "other_ed_visits", 8),
    ]:
        samples = _model_frame(
            dates, [value, value], variable=variable, draws=1, resolution="epiweekly"
        )
        _write_model_outputs(tmp_path / model, samples, samples.drop(".draw"))
    create_prop_fusion(
        numerator_dir=tmp_path / "num",
        other_dir=tmp_path / "other",
        destination_dir=tmp_path / "fusion",
        augment_other_with_obs=False,
    )
    assert read_tabular(tmp_path / "fusion/samples.parquet")["date"].to_list() == dates


@pytest.mark.parametrize(
    ("num_value", "invalid_count", "example_draws"),
    [
        pytest.param(0, 7, [2, 3, 4, 5, 6], id="zero-with-bounded-examples"),
        pytest.param(float("nan"), 1, [2], id="nan"),
        pytest.param(None, 1, [2], id="null"),
    ],
)
def test_create_prop_fusion_reports_undefined_proportions(
    tmp_path, num_value, invalid_count, example_draws
):
    date = dt.date(2026, 12, 8)
    sample_count = invalid_count + 2
    for model, variable, values in [
        ("num", "observed_ed_visits", [2] + [num_value] * invalid_count + [2]),
        ("other", "other_ed_visits", [8] + [0] * invalid_count + [8]),
    ]:
        samples = _model_frame(
            [date] * sample_count,
            pl.Series(values, dtype=pl.Float64),
            variable=variable,
            draws=list(range(1, sample_count + 1)),
        )
        _write_model_outputs(tmp_path / model, samples, samples.drop(".draw"))

    with pytest.raises(
        InvalidFusionSamplesError, match="missing or nonfinite proportions"
    ) as exc:
        create_prop_fusion(
            numerator_dir=tmp_path / "num",
            other_dir=tmp_path / "other",
            destination_dir=tmp_path / "fusion",
            augment_other_with_obs=False,
        )

    message = str(exc.value)
    assert f"{invalid_count} invalid rows" in message
    assert f"numerator={tmp_path / 'num'}" in message
    assert f"other={tmp_path / 'other'}" in message
    assert "2026, 12, 8" in message
    assert "'geo_value': 'CA'" in message
    assert "'disease': 'flu'" in message
    assert [
        int(draw) for draw in re.findall(r"'\.draw': (\d+)", message)
    ] == example_draws
    assert "zero denominators" in message
    assert not (tmp_path / "fusion" / "samples.parquet").exists()
    assert not (tmp_path / "fusion" / "data" / "combined_data.tsv").exists()


def test_coverage_requires_every_draw_to_cover_forecast():
    from cfa.stf.routine.utils.prop_utils import validate_forecast_date_coverage

    first, last = dt.date(2025, 1, 1), dt.date(2025, 1, 2)
    samples = _model_frame(
        [first, last, first], [2, 2, 2], variable="observed_ed_visits", draws=[1, 1, 2]
    )
    with pytest.raises(ValueError, match="required forecast dates"):
        validate_forecast_date_coverage(samples, first, last)
