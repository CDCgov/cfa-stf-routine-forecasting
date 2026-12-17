"""Regression tests for weekly model requests and partial-suite publication."""

import datetime as dt

import dagster as dg
import pytest
from dagster._core.storage.dagster_run import DagsterRunStatus

from cfa.stf.routine.dagster.defs import assets
from cfa.stf.routine.dagster.defs.asset_config import (
    ModelBaseConfig,
    OutputConfig,
    PyrenewConfig,
    daily_partitions_def,
)
from cfa.stf.routine.dagster.defs.assets import postprocess_forecasts
from cfa.stf.routine.dagster.defs.automation import NEW_YORK


@pytest.mark.parametrize("terminal_status", ["failed", "canceled"])
@pytest.mark.parametrize("has_completed_input", [False, True])
@pytest.mark.parametrize("upstream", ["nowcastautogp_e_pct_epiweekly", "pyrenew_he"])
def test_postprocess_after_model_terminates(
    terminal_status, has_completed_input, upstream
):
    # Simulate the upstream run lifecycle without fitting every location/disease.
    @dg.asset(name=upstream, partitions_def=daily_partitions_def)
    def pending_gp():
        pass

    key = dg.AssetKey("postprocess_forecasts")
    gp_key = pending_gp.key
    deps = postprocess_forecasts.asset_deps[key]
    defs = dg.Definitions(
        assets=[
            postprocess_forecasts,
            pending_gp,
            *[
                dg.AssetSpec(dep, partitions_def=daily_partitions_def)
                for dep in deps - {gp_key}
            ],
        ],
        jobs=[dg.define_asset_job("gp", selection=dg.AssetSelection.assets(gp_key))],
        resources={"output_config": OutputConfig()},
    )
    partition = daily_partitions_def.get_last_partition_key()

    with dg.DagsterInstance.ephemeral() as instance:
        cursor = None

        def tick():
            nonlocal cursor
            result = dg.evaluate_automation_conditions(
                defs,
                instance=instance,
                asset_selection=dg.AssetSelection.assets(key),
                cursor=cursor,
            )
            cursor = result.cursor
            return result.get_requested_partitions(key)

        assert tick() == set()
        run = instance.create_run_for_job(
            defs.resolve_job_def("gp"),
            status=DagsterRunStatus.STARTED,
            tags={"dagster/partition": partition},
            asset_selection={gp_key},
        )
        if has_completed_input:
            instance.report_runless_asset_event(
                dg.AssetMaterialization(asset_key="fable_e_other", partition=partition)
            )
        assert tick() == set()

        if terminal_status == "failed":
            instance.report_run_failed(run)
        else:
            instance.report_run_canceled(run)

        assert tick() == ({partition} if has_completed_input else set())


@pytest.mark.parametrize("variant", ["h", "e", "he"])
@pytest.mark.parametrize("weekday", [2, 3])
@pytest.mark.parametrize("running", [False, True])
def test_pyrenew_automation_requires_inputs_wednesday_and_no_active_run(
    variant, weekday, running
):
    asset = getattr(assets, f"pyrenew_{variant}")
    key = dg.AssetKey(f"pyrenew_{variant}")
    dependencies = asset.asset_deps[key]
    today = dt.datetime.now(NEW_YORK).replace(
        hour=12, minute=0, second=0, microsecond=0
    )
    evaluation = today + dt.timedelta(days=(weekday - today.weekday()) % 7)
    partition = evaluation.date().isoformat()
    defs = dg.Definitions(
        assets=[
            asset,
            *[
                dg.AssetSpec(dep, partitions_def=daily_partitions_def)
                for dep in dependencies
            ],
        ],
        resources={
            "pyrenew_config": PyrenewConfig(),
            "model_base_config": ModelBaseConfig(),
            "output_config": OutputConfig(),
        },
        jobs=[dg.define_asset_job("model", selection=dg.AssetSelection.assets(key))],
    )
    with dg.DagsterInstance.ephemeral() as instance:
        cursor = None

        def tick():
            nonlocal cursor
            result = dg.evaluate_automation_conditions(
                defs,
                instance=instance,
                evaluation_time=evaluation,
                asset_selection=dg.AssetSelection.assets(key),
                cursor=cursor,
            )
            cursor = result.cursor
            return result.get_requested_partitions(key)

        assert tick() == set()
        if running:
            instance.create_run_for_job(
                defs.resolve_job_def("model"),
                status=DagsterRunStatus.STARTED,
                tags={"dagster/partition": partition},
                asset_selection={key},
            )
        for index, dep in enumerate(sorted(dependencies, key=str)):
            instance.report_runless_asset_event(
                dg.AssetMaterialization(asset_key=dep, partition=partition)
            )
            if index < len(dependencies) - 1:
                assert tick() == set()
        assert tick() == ({partition} if weekday == 2 and not running else set())
