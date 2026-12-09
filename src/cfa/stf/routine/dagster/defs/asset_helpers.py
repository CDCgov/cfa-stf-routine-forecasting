"Internal helper functions called by our dagster assets."

import datetime as dt
from pathlib import Path

import dagster as dg

from cfa.stf.routine.dagster.defs.asset_config import (
    FableEOtherConfig,
    ModelBaseConfig,
    NowcastAutoGPEPctEpiweeklyConfig,
    OutputConfig,
    daily_partitions_def,
)
from cfa.stf.routine.data.data_access import DataResolution
from cfa.stf.routine.fable.forecast_fable import main as forecast_fable
from cfa.stf.routine.nowcastautogp.forecast_nowcastautogp import (
    main as forecast_nowcastautogp,
)
from cfa.stf.routine.run_storage import dagster_execution_directory

# Utility Functions


def _throw_if_backfill(
    context: dg.OpExecutionContext | dg.AssetExecutionContext,
    partition_def: dg.PartitionsDefinition,
):
    current_partition = context.partition_key
    latest_partition = partition_def.get_last_partition_key()
    if current_partition != latest_partition:
        raise RuntimeError("STF forecast models do not support backfills")


# Model Runner functions


def _run_fable_e_other(
    context: dg.OpExecutionContext,
    fable_e_other_config: FableEOtherConfig,
    model_base_config: ModelBaseConfig,
    output_config: OutputConfig,
    ed_visit_input_resolution: DataResolution,
) -> str | None:
    """Run a Fable E-other model at the requested ED-visit resolution."""
    _throw_if_backfill(context, daily_partitions_def)

    disease = model_base_config.diseases.current_value
    location = model_base_config.locations.current_value
    forecast_date = dt.datetime.strptime(context.partition_key, "%Y-%m-%d").date()

    fable_e_other_config = model_base_config.apply_location_overrides(
        location, fable_e_other_config
    )

    # We let the user potentially override the basedir, but the subdirectory is
    # locked to the partition date.
    daily_forecast_output_dir: Path = Path(
        output_config.output_basedir,
        f"{context.partition_key}_forecasts",
    )

    context.log.info(f"fable_e_other_config: '{fable_e_other_config}'")
    daily_forecast_output_dir = dagster_execution_directory(
        context, daily_forecast_output_dir
    )
    context.log.info(f"Will write to: {daily_forecast_output_dir}")
    forecast_fable(
        disease=disease,
        loc=location,
        output_dir=daily_forecast_output_dir,
        n_lookback_days=fable_e_other_config.n_lookback_days,
        n_samples=fable_e_other_config.n_samples,
        ed_visit_input_resolution=ed_visit_input_resolution,
        forecast_date=forecast_date,
        fail_on_stale_data=model_base_config.fail_on_stale_data,
    )


def _run_nowcastautogp_e_pct_epiweekly(
    context: dg.OpExecutionContext,
    nowcastautogp_e_pct_epiweekly_config: NowcastAutoGPEPctEpiweeklyConfig,
    model_base_config: ModelBaseConfig,
    output_config: OutputConfig,
) -> None:
    """Run NowcastAutoGP directly on epiweekly NSSP percentage data."""
    _throw_if_backfill(context, daily_partitions_def)

    disease = model_base_config.diseases.current_value
    location = model_base_config.locations.current_value
    forecast_date = dt.datetime.strptime(context.partition_key, "%Y-%m-%d").date()
    nowcastautogp_e_pct_epiweekly_config = model_base_config.apply_location_overrides(
        location, nowcastautogp_e_pct_epiweekly_config
    )
    daily_forecast_output_dir = Path(
        output_config.output_basedir,
        f"{context.partition_key}_forecasts",
    )
    context.log.info(
        f"nowcastautogp_e_pct_epiweekly_config: '{nowcastautogp_e_pct_epiweekly_config}'"
    )
    daily_forecast_output_dir = dagster_execution_directory(
        context, daily_forecast_output_dir
    )
    context.log.info(f"Will write to: {daily_forecast_output_dir}")

    forecast_nowcastautogp(
        disease=disease,
        loc=location,
        output_dir=daily_forecast_output_dir,
        n_lookback_days=nowcastautogp_e_pct_epiweekly_config.n_lookback_days,
        target="nssp",
        frequency="epiweekly",
        ed_visit_type="pct",
        n_particles=nowcastautogp_e_pct_epiweekly_config.n_particles,
        n_mcmc=nowcastautogp_e_pct_epiweekly_config.n_mcmc,
        n_hmc=nowcastautogp_e_pct_epiweekly_config.n_hmc,
        n_forecast_draws=nowcastautogp_e_pct_epiweekly_config.n_forecast_draws,
        smc_data_proportion=nowcastautogp_e_pct_epiweekly_config.smc_data_proportion,
        n_threads=nowcastautogp_e_pct_epiweekly_config.n_threads,
        timeout_seconds=nowcastautogp_e_pct_epiweekly_config.timeout_seconds,
        nowcast_source_name="none",
        forecast_date=forecast_date,
        fail_on_stale_data=model_base_config.fail_on_stale_data,
        logger=context.log,
    )
