"""Fit and publish the CA COVID filter state through Dagster and Azure Batch."""

import argparse
import json
import os
import subprocess

import dagster as dg
from cfa_dagster import GraphDimension
from setup_test_pool import DEFAULT_POOL


def launch(asset: str, description: str | None) -> int:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("result_set", help="Name of the smoke-test filter-state set")
    parser.add_argument("--pool-name", default=DEFAULT_POOL)
    args = parser.parse_args()

    os.environ["CFA_DAGSTER_ENV"] = "dev"
    from cfa.stf.routine.dagster.defs.asset_config import (
        MechNSSPDailyConfig,
        ModelBaseConfig,
        OutputConfig,
        daily_partitions_def,
    )
    from cfa.stf.routine.dagster.defs.execution import azure_batch_4cpu_execution_config

    execution = azure_batch_4cpu_execution_config.to_run_config()
    batch_config = execution["config"]["executor"]["azure_batch_executor"]
    batch_config["pool_name"] = args.pool_name
    resources = {
        "model_base_config": ModelBaseConfig(
            locations=GraphDimension(["CA"]),
            diseases=GraphDimension(["covid"]),
        ),
        "mech_nssp_daily_config": MechNSSPDailyConfig(
            filter_state_root="test-filter-states",
            result_set=args.result_set,
        ),
    }
    if asset == "mech_nssp_daily":
        resources["output_config"] = OutputConfig(output_basedir="test-output")
    config = dg.RunConfig(resources=resources, execution=execution).to_config_dict()
    partition = daily_partitions_def.get_last_partition_key()
    if partition is None:
        parser.error("The Dagster definitions have no daily partition to launch.")
    result = subprocess.run(
        [
            "cfa-dg",
            "launch",
            "-m",
            "cfa.stf.routine.dagster.definitions",
            "--assets",
            asset,
            "--partition",
            partition,
            "--config-json",
            json.dumps(config),
        ],
        check=False,
    )
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(launch("mech_nssp_daily_filter_state", __doc__))
