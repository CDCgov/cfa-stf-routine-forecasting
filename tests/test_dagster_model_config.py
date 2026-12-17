import datetime as dt
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import ANY, Mock, call

import dagster as dg
import pytest

from cfa.stf.routine.dagster.defs import asset_config, asset_helpers, assets
from cfa.stf.routine.run_storage import FitKey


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


def test_dagster_definitions_resolve():
    """Load the real definitions and resolve execution selections without running jobs."""
    from cfa.stf.routine.dagster.definitions import defs

    definitions = defs()
    dg.Definitions.validate_loadable(definitions)
    graph = definitions.resolve_asset_graph()
    models = {
        dg.AssetKey("fable_e_other"),
        dg.AssetKey("epiweekly_fable_e_other"),
        dg.AssetKey("nowcastautogp_e_pct_epiweekly"),
        dg.AssetKey("pyrenew_h"),
        dg.AssetKey("pyrenew_e"),
        dg.AssetKey("pyrenew_he"),
    }
    postprocess_key = dg.AssetKey("postprocess_forecasts")
    fusions = {
        dg.AssetKey(name)
        for name in (
            "fuse_pyrenew_e_fable",
            "fuse_pyrenew_e_fable_epiweekly",
            "fuse_pyrenew_he_fable",
            "fuse_pyrenew_he_fable_epiweekly",
        )
    }
    expected = models | fusions | {postprocess_key}
    assert graph.materializable_asset_keys == expected
    assert assets.postprocess_forecasts.asset_deps[postprocess_key] == models | fusions
    job = definitions.resolve_job_def("end_to_end")
    assert job.asset_layer.executable_asset_keys == expected
    sensors = definitions.sensors
    assert {sensor.name for sensor in sensors} == {
        "Fable",
        "Pyrenew",
        "Fusion",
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


@pytest.mark.parametrize("production", [False, True])
def test_pyrenew_sampler_defaults(monkeypatch, production):
    monkeypatch.setattr(asset_config, "is_prod", lambda: production)
    config = asset_config.PyrenewConfig()
    assert config.n_warmup == (1000 if production else 200)
    assert config.n_samples == (500 if production else 200)
    assert config.n_chains == (4 if production else 2)
    assert config.n_samples * config.n_chains == (2000 if production else 400)
    assert config.thinning == 1
    assert config.rng_key == 12345
    assert config.chain_method == "sequential"


@pytest.mark.parametrize("variant", ["h", "e", "he"])
@pytest.mark.parametrize(
    "override, lookback",
    [({}, 120), ({"n_lookback_days": 90}, 90), ({"n_lookback_days": None}, None)],
)
@pytest.mark.parametrize("root", [None, "custom-output"])
def test_builder_runner_forwards_settings(
    monkeypatch, variant, override, lookback, root
):
    context = SimpleNamespace(partition_key=daily_partition(), log=Mock())
    base = _model_base_config(override)
    output = asset_config.OutputConfig(**({"output_basedir": root} if root else {}))
    run = Mock()
    monkeypatch.setattr(asset_helpers, "forecast_pyrenew", run)
    monkeypatch.setattr(
        asset_helpers, "dagster_execution_directory", lambda ctx, path: path / "run"
    )
    config = asset_config.PyrenewConfig(
        n_lookback_days=120,
        n_warmup=17,
        n_samples=12,
        n_chains=3,
        rng_key=42,
        thinning=2,
        max_tree_depth=4,
        target_accept_prob=0.9,
        ed_reporting_cutoff_date="2026-09-08",
    )
    asset_helpers._run_pyrenew_model(context, config, base, output, variant)
    run.assert_called_once_with(
        variant=variant,
        disease="covid",
        loc="CA",
        forecast_date=dt.date.fromisoformat(context.partition_key),
        output_dir=Path(output.output_basedir)
        / f"{context.partition_key}_forecasts/run",
        n_lookback_days=lookback,
        fail_on_stale_data=True,
        num_warmup=17,
        num_samples=12,
        seed=42,
        nuts_args={"max_tree_depth": 4, "target_accept_prob": 0.9},
        mcmc_args={
            "num_chains": 3,
            "chain_method": "sequential",
            "thinning": 2,
            "progress_bar": False,
        },
        reporting_cutoff_dates={"ed": dt.date(2026, 9, 8)} if variant != "h" else None,
        logger=context.log,
    )


def daily_partition():
    return asset_config.daily_partitions_def.get_last_partition_key()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"n_warmup": -1},
        {"n_samples": 0},
        {"n_chains": 0},
        {"thinning": 0},
        {"n_lookback_days": 0},
        {"max_tree_depth": 0},
        {"target_accept_prob": 1.0},
        {"ed_reporting_cutoff_date": "bad-date"},
        {"chain_method": "invalid"},
    ],
)
def test_invalid_pyrenew_config(kwargs):
    with pytest.raises(ValueError):
        asset_config.PyrenewConfig(**kwargs)


def test_builder_runner_rejects_backfills(monkeypatch):
    run = Mock()
    monkeypatch.setattr(asset_helpers, "forecast_pyrenew", run)
    context = SimpleNamespace(partition_key="2020-01-01", log=Mock())
    with pytest.raises(RuntimeError, match="backfills"):
        asset_helpers._run_pyrenew_model(
            context,
            asset_config.PyrenewConfig(),
            _model_base_config({}),
            asset_config.OutputConfig(),
            "h",
        )
    run.assert_not_called()


def test_parallel_chains_require_worker_devices(monkeypatch):
    import jax

    monkeypatch.setattr(jax, "local_device_count", lambda: 1)
    run = Mock()
    monkeypatch.setattr(asset_helpers, "forecast_pyrenew", run)
    with pytest.raises(ValueError, match="JAX devices"):
        asset_helpers._run_pyrenew_model(
            SimpleNamespace(partition_key=daily_partition(), log=Mock()),
            asset_config.PyrenewConfig(chain_method="parallel", n_chains=2),
            _model_base_config({}),
            asset_config.OutputConfig(),
            "e",
        )
    run.assert_not_called()


def test_pyrenew_dependencies_and_selection_tags():
    for variant, upstream in {
        "e": {"comprehensive_nssp_gold"},
        "h": {"nhsn_hrd_prelim"},
        "he": {"comprehensive_nssp_gold", "nhsn_hrd_prelim"},
    }.items():
        asset = getattr(assets, f"pyrenew_{variant}")
        key = dg.AssetKey(f"pyrenew_{variant}")
        assert asset.asset_deps[key] == {dg.AssetKey(name) for name in upstream}
        assert asset.group_names_by_key[key] == "Pyrenew"
        assert {
            "pyrenew_config",
            "model_base_config",
            "output_config",
        } <= asset.required_resource_keys
    assert (
        assets.pyrenew_e.tags_by_key[dg.AssetKey("pyrenew_e")]
        == assets.E_ONLY_MODEL_SELECTION_TAGS
    )
    assert (
        assets.pyrenew_he.tags_by_key[dg.AssetKey("pyrenew_he")]
        == assets.HE_MODEL_SELECTION_TAGS
    )


@pytest.mark.parametrize(
    "name,numerator,other,weekly",
    [
        ("fuse_pyrenew_e_fable", "pyrenew_e", "fable_e_other", False),
        (
            "fuse_pyrenew_e_fable_epiweekly",
            "pyrenew_e",
            "epiweekly_fable_e_other",
            True,
        ),
        ("fuse_pyrenew_he_fable", "pyrenew_he", "fable_e_other", False),
        (
            "fuse_pyrenew_he_fable_epiweekly",
            "pyrenew_he",
            "epiweekly_fable_e_other",
            True,
        ),
    ],
)
@pytest.mark.parametrize("pairs_present", [False, True])
def test_fusion_assets_discover_pairs_without_model_configuration(
    tmp_path, monkeypatch, name, numerator, other, weekly, pairs_present
):
    from cfa.stf.routine.fusion import FUSION_SPECS

    asset = getattr(assets, name)
    key = dg.AssetKey(name)
    assert asset.asset_deps[key] == {dg.AssetKey(numerator), dg.AssetKey(other)}
    assert asset.group_names_by_key[key] == "Fusion"
    assert isinstance(asset.node_def, dg.OpDefinition)
    assert "model_base_config" not in asset.required_resource_keys
    assert "output_config" in asset.required_resource_keys
    assert (
        key
        in assets.postprocess_forecasts.asset_deps[dg.AssetKey("postprocess_forecasts")]
    )
    spec = next(
        spec
        for spec in FUSION_SPECS
        if spec.numerator == numerator and spec.aggregate_num == weekly
    )
    partition = asset_config.daily_partitions_def.get_last_partition_key()
    base = tmp_path / f"{partition}_forecasts"
    older = base / "2026-09-09-08-00-00_first"
    newer = base / "2026-09-09-09-00-00_second"
    entries = [
        (older, FitKey("CA", "rsv", spec.numerator)),
        (older, FitKey("US", "covid", spec.other)),
    ]
    pairs = [("CA", "covid"), ("US", "flu")] if pairs_present else []
    for location, disease in pairs:
        entries.extend((older, source) for source in spec.input_keys(location, disease))
    if pairs_present:
        entries.append((newer, FitKey("CA", "covid", spec.other)))
    snapshot = {}
    for execution, source in entries:
        path = source.directory(execution)
        path.mkdir(parents=True, exist_ok=True)
        (path / "_COMPLETE").touch()
        snapshot[source] = path
    # An unfinished newer input must not displace a completed source.
    unfinished = FitKey("CA", "covid", spec.numerator).directory(newer)
    unfinished.mkdir(parents=True, exist_ok=True)
    runner = Mock()
    monkeypatch.setattr(asset_helpers, "_throw_if_backfill", Mock())
    monkeypatch.setattr(
        asset_helpers,
        "dagster_execution_directory",
        lambda ctx, base: base / "execution",
    )
    monkeypatch.setattr(asset_helpers, "materialize_fusion", runner)
    result = dg.materialize(
        [asset, dg.AssetSpec(numerator), dg.AssetSpec(other)],
        partition_key=partition,
        resources={"output_config": asset_config.OutputConfig()},
        run_config={
            "resources": {
                "output_config": {"config": {"output_basedir": str(tmp_path)}}
            }
        },
    )
    assert result.success
    assert runner.call_args_list == [
        call(spec, snapshot, base / "execution", location, disease, logger=ANY)
        for location, disease in pairs
    ]
