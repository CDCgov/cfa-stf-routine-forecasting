"""Builder publication lifecycle with synthetic feeds and optional small NUTS fits."""

import json
from dataclasses import replace
from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock

import numpy as np
import polars as pl
import pytest
import xarray as xr

from cfa.stf.routine import forecast_pipeline
from cfa.stf.routine.data import data_access, prep_data
from cfa.stf.routine.forecast_run import ForecastRun
from cfa.stf.routine.pyrenew_builder import FitResult, InvalidPredictiveCountsError
from cfa.stf.routine.pyrenew_builder import forecast_pyrenew as builder
from cfa.stf.routine.run_storage import FitKey, find_fits

FORECAST_DATE = date(2024, 12, 16)


@pytest.fixture
def inputs(monkeypatch, surveillance):
    """Use the real data-access freshness policy with fixed feeds and PMFs."""
    nssp = replace(
        surveillance.nssp,
        data=surveillance.nssp.data.with_columns(resolution=pl.lit("daily")),
    )
    nhsn = replace(
        surveillance.nhsn,
        data=surveillance.nhsn.data.with_columns(resolution=pl.lit("epiweekly")),
    )
    loads = {"nssp": Mock(return_value=nssp), "nhsn": Mock(return_value=nhsn)}
    monkeypatch.setattr(data_access, "_load_dataops_nssp", loads["nssp"])
    monkeypatch.setattr(data_access, "_load_dataops_nhsn", loads["nhsn"])
    monkeypatch.setattr(
        data_access,
        "get_us_loc_pop_tbl",
        lambda: pl.DataFrame({"abbr": ["CA"], "population": [100_000]}),
    )

    def pmfs(*, variant, **kwargs):
        values = {"generation_interval_pmf": [0.1, 0.3, 0.4, 0.2]}
        if variant in {"h", "he"}:
            values["hospital_delay_pmf"] = [0.0, 0.2, 0.5, 0.3]
        if variant in {"e", "he"}:
            values["ed_delay_pmf"] = [0.0, 0.2, 0.5, 0.3]
            values["ed_right_truncation_pmf"] = [0.2, 0.3, 0.5]
        return values

    pmf_loader = Mock(side_effect=pmfs)
    monkeypatch.setattr(builder, "load_pmfs", pmf_loader)
    return loads, pmf_loader


def _pipeline(tmp_path, variant="he", **kwargs):
    """Use the shared execution layout and small, sequential sampler settings."""
    return builder.PyRenewPipeline(
        variant=variant,
        disease="flu",
        loc="CA",
        forecast_date=FORECAST_DATE,
        output_dir=tmp_path / f"{FORECAST_DATE}_forecasts",
        n_lookback_days=21,
        **{
            "num_warmup": 5,
            "num_samples": 3,
            "seed": 42,
            "nuts_args": {"max_tree_depth": 2},
            "mcmc_args": {
                "num_chains": 2,
                "chain_method": "sequential",
                "progress_bar": False,
            },
            **kwargs,
        },
    )


def _fake_fit(model, data, *, end_date, num_samples, mcmc_args, nuts_args, **kwargs):
    """Supply valid noisy-count-shaped results without fitting in unit tests."""
    n_chains = mcmc_args.get("num_chains", 1)
    sites = {}
    for name in model.observations:
        dim = "date" if name == "ed" else "hospital_period_end"
        step = 1 if name == "ed" else 7
        start = np.datetime64(data.training_start)
        if name == "hospital":
            start += np.timedelta64((5 - data.training_start.weekday()) % 7, "D")
        dates = np.arange(
            start,
            np.datetime64(end_date) + np.timedelta64(1, "D"),
            np.timedelta64(step, "D"),
        )
        shape = (n_chains, num_samples, len(dates))
        site = f"{name}_obs"
        sites[site] = xr.DataArray(
            np.arange(np.prod(shape)).reshape(shape),
            dims=("chain", "draw", dim),
            coords={
                "chain": np.arange(n_chains),
                "draw": np.arange(num_samples),
                dim: dates,
                f"{site}__valid": (("chain", "draw", dim), np.ones(shape, dtype=bool)),
            },
        )
    # Mimic PyRenew's in-place default insertion, including a non-JSON value.
    nuts_args["init_strategy"] = object()
    model.mcmc = SimpleNamespace(chain_method="sequential", thinning=1)
    return FitResult(
        model,
        data,
        data.prepare_prediction(end_date=end_date),
        xr.DataTree.from_dict({"predictions": xr.Dataset(sites)}),
    )


@pytest.mark.parametrize("variant", ["h", "e", "he"])
@pytest.mark.parametrize(
    "inference",
    ["synthetic", pytest.param("nuts", marks=pytest.mark.model_integration)],
)
def test_complete_publication(monkeypatch, tmp_path, inputs, variant, inference):
    """Publish each model through real sample export, plots, Hubverse, and discovery."""
    loads, pmf_loader = inputs
    pipeline = _pipeline(tmp_path, variant)
    base = pipeline.output_dir
    fit = Mock(wraps=builder.fit_and_predict if inference == "nuts" else _fake_fit)
    monkeypatch.setattr(builder, "fit_and_predict", fit)

    def unexpected_legacy(*args, **kwargs):
        pytest.fail("Builder execution must not use legacy JSON or reporting offsets")

    monkeypatch.setattr(prep_data, "serialize_model_fit_data", unexpected_legacy)
    monkeypatch.setattr(
        ForecastRun, "right_truncation_offset", property(unexpected_legacy)
    )
    pipeline.execute()
    key = FitKey("CA", "flu", f"pyrenew_{variant}")
    directory = key.directory(pipeline.output_dir)
    assert find_fits(base) == {key: directory}
    assert (directory / "_COMPLETE").is_file()
    for name in (
        "metadata.json",
        "model_config.json",
        "samples.parquet",
        "ci.parquet",
        "hubverse_table.parquet",
        "data/combined_data.tsv",
        "data/surveillance.json",
        "data/aligned_observations.parquet",
    ):
        assert (directory / name).is_file(), name
    assert not (directory / "data/data_for_model_fit.json").exists()
    config = json.loads((directory / "model_config.json").read_text())
    provenance = json.loads((directory / "data/surveillance.json").read_text())
    metadata = json.loads((directory / "metadata.json").read_text())
    observations = {"h": {"hospital"}, "e": {"ed"}, "he": {"hospital", "ed"}}[variant]
    assert config["model"] == key.model
    assert config["variant"] == variant
    assert config["constructor"].endswith(".build_model")
    assert config["pyrenew"]["version"]
    assert config["pmf_as_of"] == str(FORECAST_DATE)
    assert set(config["pmfs"]) == {"generation_interval_pmf"} | (
        {"hospital_delay_pmf"} if "hospital" in observations else set()
    ) | ({"ed_delay_pmf", "ed_right_truncation_pmf"} if "ed" in observations else set())
    assert config["reporting_cutoff_dates"] == (
        {"ed": "2024-12-12"} if "ed" in observations else {}
    )
    assert config["training_calendar"]["start"] == (
        "2024-12-01" if "hospital" in observations else "2024-12-02"
    )
    assert config["training_calendar"]["end"] == (
        "2024-12-14" if "hospital" in observations else "2024-12-12"
    )
    assert metadata["first_training_date"] == (
        "2024-12-07" if variant == "h" else "2024-12-02"
    )
    assert provenance["min_allowed_training_date"] == "2024-11-25"
    assert provenance["max_allowed_training_date"] == "2024-12-15"
    assert config["forecast_through"] == metadata["forecast_through"] == "2025-01-11"
    assert (
        config["sampling"]["nuts_args"] == pipeline.nuts_args == {"max_tree_depth": 2}
    )
    assert config["sampling"]["mcmc_args"] == pipeline.mcmc_args
    assert config["sampling"]["seed"] == 42
    assert config["retained_samples"] == {
        "num_chains": 2,
        "draws_per_chain": 3,
        "chain_method": "sequential",
        "thinning": 1,
    }
    assert set(config["output_selection"]["prediction_sites"]) == {
        f"{name}_obs" for name in observations
    }
    assert config["output_selection"]["posterior_sites"] == []
    assert pipeline.run_config()["nuts_args"] == {"max_tree_depth": 2}
    for source, load in loads.items():
        if source not in pipeline.sources:
            load.assert_not_called()
            continue
        load.assert_called_once()
        assert load.call_args.kwargs["min_allowed_training_date"] == date(2024, 11, 25)
        assert load.call_args.kwargs["max_allowed_training_date"] == date(2024, 12, 15)
        assert provenance["sources"][source]["freshness"]["selected_version_date"] == (
            "2024-12-13" if source == "nssp" else "2024-12-16"
        )
    pmf_loader.assert_called_once_with(
        variant=variant, disease="flu", location="CA", forecast_date=FORECAST_DATE
    )
    fit.assert_called_once()
    assert fit.call_args.kwargs["end_date"] == date(2025, 1, 11)
    assert fit.call_args.kwargs["posterior_sites"] == []
    samples = pl.read_parquet(directory / "samples.parquet")
    assert samples["date"].max() == date(2025, 1, 11)
    assert set(samples[".draw"]) == set(range(1, 7))
    assert samples[".value"].is_finite().all()
    hub = pl.read_parquet(directory / "hubverse_table.parquet")
    assert hub.height == samples.height
    assert hub["model_id"].unique().to_list() == [pipeline.model_name]
    figures = list((directory / "figures").glob("*.pdf"))
    assert len(figures) == 2 * len(observations)
    assert all(path.read_bytes().startswith(b"%PDF") for path in figures)


def test_cutoff_override_is_recorded_and_used(monkeypatch, tmp_path, inputs):
    """Reporting cutoffs change likelihood participation, not the fitting calendar."""
    monkeypatch.setattr(builder, "fit_and_predict", _fake_fit)
    pipeline = _pipeline(tmp_path, reporting_cutoff_dates={"ed": date(2024, 12, 10)})
    pipeline.execute()
    directory = FitKey("CA", "flu", "pyrenew_he").directory(pipeline.output_dir)
    config = json.loads((directory / "model_config.json").read_text())
    assert config["reporting_cutoff_dates"] == {"ed": "2024-12-10"}
    assert config["training_calendar"]["end"] == "2024-12-14"
    rows = pl.read_parquet(directory / "data/aligned_observations.parquet")
    excluded = rows.filter(
        (pl.col("observation") == "ed")
        & pl.col("period_end").is_between(date(2024, 12, 11), date(2024, 12, 12))
    )
    assert excluded["value"].to_list() == [9.0, 8.0]
    assert not excluded["used_in_likelihood"].any()


def test_stale_inputs_stop_before_fitting(monkeypatch, tmp_path, inputs):
    """The builder uses the existing freshness rejection policy."""
    fit = Mock()
    monkeypatch.setattr(builder, "fit_and_predict", fit)
    pipeline = _pipeline(tmp_path, fail_on_stale_data=True)
    with pytest.raises(RuntimeError, match="Stale input data"):
        pipeline.execute()
    fit.assert_not_called()
    assert not pipeline.output_dir.exists()


@pytest.mark.parametrize("failure", ["fit", "counts", "publication"])
def test_failed_rerun_is_not_discoverable(monkeypatch, tmp_path, inputs, failure):
    """A failed retry clears completion even when old output files are present."""
    monkeypatch.setattr(builder, "fit_and_predict", _fake_fit)
    pipeline = _pipeline(tmp_path, "e")
    base = pipeline.output_dir
    pipeline.execute()
    directory = FitKey("CA", "flu", "pyrenew_e").directory(pipeline.output_dir)
    original = (directory / "samples.parquet").read_bytes()

    def fail(*args, **kwargs):
        raise RuntimeError("injected failure")

    def invalid(*args, **kwargs):
        result = _fake_fit(*args, **kwargs)
        result.results["predictions"]["ed_obs"].values[1, 2, 0] = -1
        return result

    if failure == "fit":
        monkeypatch.setattr(builder, "fit_and_predict", fail)
    elif failure == "counts":
        monkeypatch.setattr(builder, "fit_and_predict", invalid)
    else:
        monkeypatch.setattr(forecast_pipeline, "postprocess_model_fit_dir", fail)
    with pytest.raises(
        InvalidPredictiveCountsError if failure == "counts" else RuntimeError
    ):
        pipeline.execute()
    assert not (directory / "_COMPLETE").exists()
    assert find_fits(base) == {}
    if failure != "publication":
        assert (directory / "samples.parquet").read_bytes() == original


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"variant": "hew"}, "variant"),
        ({"num_warmup": -1}, "num_warmup"),
        ({"num_samples": 0}, "num_samples"),
        ({"mcmc_args": {"num_chains": 0}}, "num_chains"),
        ({"mcmc_args": {"num_samples": 10}}, "directly"),
        ({"reporting_cutoff_dates": {"hospital": date(2024, 12, 10)}}, "cutoff"),
    ],
)
def test_invalid_config_does_not_load_data(monkeypatch, tmp_path, kwargs, message):
    """Configuration errors should fail before accessing surveillance services."""
    load = Mock(side_effect=AssertionError("must not load data"))
    monkeypatch.setattr(forecast_pipeline, "load_surveillance_inputs", load)
    with pytest.raises(ValueError, match=message):
        _pipeline(tmp_path, **kwargs).execute()
    load.assert_not_called()
