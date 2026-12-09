import datetime as dt
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import dagster as dg
import pytest

from cfa.stf.routine.dagster.defs import asset_config, asset_helpers, assets


def _model_base_config(
    override_fields: dict[str, object],
    *,
    fail_on_stale_data: bool = True,
) -> asset_config.ModelBaseConfig:
    config = asset_config.ModelBaseConfig(
        fail_on_stale_data=fail_on_stale_data,
        config_overrides=[
            asset_config.ConfigOverride(
                location="CA",
                **override_fields,
            ).as_dict()
        ],
    )
    config.diseases._current_value = "covid"
    config.locations._current_value = "CA"
    return config


def test_launchpad_has_model_defaults_and_shared_location_override():
    base_fields = asset_config.ModelBaseConfig.model_fields
    override_fields = asset_config.ConfigOverride.model_fields

    assert "exclude_last_n_days" not in base_fields
    assert "exclude_last_n_days" not in override_fields
    assert "n_lookback_days" not in base_fields
    assert "n_lookback_days" in override_fields
    assert "fail_on_stale_data" in base_fields
    assert "fail_on_stale_data" not in override_fields
    assert "output_basedir" not in override_fields
    assert "output_basedir" not in base_fields
    assert "fable_pyrenew_n_lookback_days" not in override_fields
    assert "nowcastautogp_n_lookback_days" not in override_fields
    assert "fable_pyrenew_n_lookback_days" not in base_fields
    assert "nowcastautogp_n_lookback_days" not in base_fields
    assert asset_config.FableEOtherConfig().n_lookback_days == 150
    assert asset_config.NowcastAutoGPEPctEpiweeklyConfig().timeout_seconds == 7200
    expected_nowcastautogp = None if asset_config.is_prod() else 150
    assert (
        asset_config.NowcastAutoGPEPctEpiweeklyConfig().n_lookback_days
        == expected_nowcastautogp
    )


@pytest.mark.parametrize("fail_on_stale_data", [False, True])
def test_location_lookback_override_preserves_other_locations_and_model_config(
    fail_on_stale_data,
):
    base = _model_base_config(
        {"n_lookback_days": None}, fail_on_stale_data=fail_on_stale_data
    )
    model = asset_config.FableEOtherConfig(n_lookback_days=120)

    assert base.apply_location_overrides("CA", model).n_lookback_days is None
    assert base.apply_location_overrides("US", model).n_lookback_days == 120
    assert model.n_lookback_days == 120


@pytest.mark.parametrize("output_root", [None, "custom-output"])
def test_postprocess_uses_executing_run(monkeypatch, output_root):
    monkeypatch.setattr(
        assets, "dagster_execution_directory", lambda context, base: base / "run"
    )
    postprocess = Mock()
    monkeypatch.setattr(assets, "_throw_if_backfill", Mock())
    monkeypatch.setattr(assets, "postprocess", postprocess)

    output_config = (
        asset_config.OutputConfig()
        if output_root is None
        else asset_config.OutputConfig(output_basedir=output_root)
    )
    with dg.build_asset_context(partition_key="2026-09-09") as context:
        assets.postprocess_forecasts(
            context,
            output_config,
        )

    daily_output = Path(output_config.output_basedir) / "2026-09-09_forecasts"
    postprocess.assert_called_once_with(
        base_forecast_dir=daily_output,
        forecast_date=dt.date(2026, 9, 9),
        execution_dir=daily_output / "run",
    )


@pytest.mark.parametrize(
    ("override_fields", "expected_lookbacks"),
    [
        pytest.param(
            {},
            (100, 200),
            id="omitted-retains-model-defaults",
        ),
        pytest.param(
            {"n_lookback_days": 101},
            (101, 101),
            id="value-applies-to-all-models",
        ),
        pytest.param(
            {"n_lookback_days": None},
            (None, None),
            id="explicit-null-applies-to-all-models",
        ),
    ],
)
@pytest.mark.parametrize("output_root", [None, "custom-output"])
def test_model_runners_use_per_model_lookbacks_and_location_overrides(
    monkeypatch,
    override_fields: dict[str, object],
    expected_lookbacks: tuple[int | None, int | None],
    output_root,
):
    monkeypatch.setattr(
        asset_helpers, "dagster_execution_directory", lambda context, base: base / "run"
    )
    context = SimpleNamespace(
        partition_key="2026-09-09",
        log=Mock(),
    )
    model_base_config = _model_base_config(override_fields)
    output_config = (
        asset_config.OutputConfig()
        if output_root is None
        else asset_config.OutputConfig(output_basedir=output_root)
    )
    forecast_fable = Mock()
    forecast_nowcastautogp = Mock()

    monkeypatch.setattr(asset_helpers, "_throw_if_backfill", Mock())
    monkeypatch.setattr(asset_helpers, "forecast_fable", forecast_fable)
    monkeypatch.setattr(asset_helpers, "forecast_nowcastautogp", forecast_nowcastautogp)

    asset_helpers._run_fable_e_other(
        context,
        asset_config.FableEOtherConfig(n_lookback_days=100),
        model_base_config,
        output_config,
        ed_visit_input_resolution="daily",
    )
    asset_helpers._run_nowcastautogp_e_pct_epiweekly(
        context,
        asset_config.NowcastAutoGPEPctEpiweeklyConfig(
            n_lookback_days=200, timeout_seconds=None
        ),
        model_base_config,
        output_config,
    )

    shared_arguments = {
        "output_dir": Path(output_config.output_basedir) / "2026-09-09_forecasts/run",
        "fail_on_stale_data": True,
    }
    assert forecast_nowcastautogp.call_args.kwargs["timeout_seconds"] is None
    for forecast, expected_lookback in zip(
        (forecast_fable, forecast_nowcastautogp),
        expected_lookbacks,
        strict=True,
    ):
        for name, expected in shared_arguments.items():
            assert forecast.call_args.kwargs[name] == expected
        assert forecast.call_args.kwargs["n_lookback_days"] == expected_lookback


def test_reduced_dagster_definitions_resolve():
    """Load the real definitions and resolve execution selections without running jobs."""
    from cfa.stf.routine.dagster.definitions import defs

    definitions = defs()
    dg.Definitions.validate_loadable(definitions)
    graph = definitions.resolve_asset_graph()
    models = {
        dg.AssetKey("fable_e_other"),
        dg.AssetKey("epiweekly_fable_e_other"),
        dg.AssetKey("nowcastautogp_e_pct_epiweekly"),
    }
    postprocess_key = dg.AssetKey("postprocess_forecasts")
    expected = models | {postprocess_key}
    assert graph.materializable_asset_keys == expected
    assert assets.postprocess_forecasts.asset_deps[postprocess_key] == models
    job = definitions.resolve_job_def("end_to_end")
    assert job.asset_layer.executable_asset_keys == expected
    sensors = definitions.sensors
    assert {sensor.name for sensor in sensors} == {
        "Fable",
        "NowcastAutoGP",
        "Postprocess",
    }
    assert (
        set().union(*(sensor.asset_selection.resolve(graph) for sensor in sensors))
        == expected
    )
    expected_root = (
        "output" if asset_config.is_prod() else "test-output/pyrenew-builder"
    )
    assert definitions.resources["output_config"].output_basedir == expected_root
