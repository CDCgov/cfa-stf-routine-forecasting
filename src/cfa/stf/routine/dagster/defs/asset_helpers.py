"Internal helper functions called by our dagster assets."

import datetime as dt
from pathlib import Path

import dagster as dg

from cfa.stf.routine.dagster.defs.asset_config import (
    FableEOtherConfig,
    ModelBaseConfig,
    NowcastAutoGPEPctEpiweeklyConfig,
    OutputConfig,
    PyrenewConfig,
    daily_partitions_def,
)
from cfa.stf.routine.data.data_access import DataResolution
from cfa.stf.routine.fable.forecast_fable import main as forecast_fable
from cfa.stf.routine.fusion import FusionSpec, materialize_fusion
from cfa.stf.routine.nowcastautogp.forecast_nowcastautogp import (
    main as forecast_nowcastautogp,
)
from cfa.stf.routine.pyrenew_builder.forecast_pyrenew import main as forecast_pyrenew
from cfa.stf.routine.pyrenew_builder.pmfs import ModelVariant
from cfa.stf.routine.run_storage import dagster_execution_directory, find_fits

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


def _run_pyrenew_model(
    context: dg.OpExecutionContext,
    pyrenew_config: PyrenewConfig,
    model_base_config: ModelBaseConfig,
    output_config: OutputConfig,
    variant: ModelVariant,
) -> None:
    """
    Helper to run Pyrenew models with common arguments.
    """
    _throw_if_backfill(context, daily_partitions_def)
    location = model_base_config.locations.current_value
    config = model_base_config.apply_location_overrides(location, pyrenew_config)
    # model_copy does not validate updates from location overrides.
    config = PyrenewConfig(**config.model_dump())
    if config.chain_method == "parallel":
        import jax

        if jax.local_device_count() < config.n_chains:
            raise ValueError(
                "Parallel chains require at least n_chains JAX devices; configure "
                "devices before worker startup or use chain_method='sequential'"
            )
    # We let the user potentially override the basedir, but the subdirectory is
    # locked to the partition date.
    base = Path(output_config.output_basedir, f"{context.partition_key}_forecasts")
    execution = dagster_execution_directory(context, base)
    context.log.info(
        "PyRenew %s configuration: %s; output: %s", variant, config, execution
    )
    nuts_args = {
        name: value
        for name in ("max_tree_depth", "target_accept_prob")
        if (value := getattr(config, name)) is not None
    }
    cutoffs = (
        {"ed": dt.date.fromisoformat(config.ed_reporting_cutoff_date)}
        if variant in {"e", "he"} and config.ed_reporting_cutoff_date is not None
        else None
    )
    forecast_pyrenew(
        variant=variant,
        disease=model_base_config.diseases.current_value,
        loc=location,
        forecast_date=dt.date.fromisoformat(context.partition_key),
        output_dir=execution,
        n_lookback_days=config.n_lookback_days,
        fail_on_stale_data=model_base_config.fail_on_stale_data,
        num_warmup=config.n_warmup,
        num_samples=config.n_samples,
        seed=config.rng_key,
        nuts_args=nuts_args,
        mcmc_args={
            "num_chains": config.n_chains,
            "chain_method": config.chain_method,
            "thinning": config.thinning,
            "progress_bar": False,
        },
        reporting_cutoff_dates=cutoffs,
        logger=context.log,
    )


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


def _run_fusion_model(
    context: dg.AssetExecutionContext,
    output_config: OutputConfig,
    spec: FusionSpec,
) -> list[Path]:
    """Run a fusion recipe for every location/disease pair with completed inputs."""
    _throw_if_backfill(context, daily_partitions_def)
    base = Path(output_config.output_basedir, f"{context.partition_key}_forecasts")
    execution = dagster_execution_directory(context, base)
    inputs = find_fits(base)

    def pairs_for(model: str) -> set[tuple[str, str]]:
        return {(key.location, key.disease) for key in inputs if key.model == model}

    pairs = sorted(pairs_for(spec.numerator) & pairs_for(spec.other))
    context.log.info(
        "Fusing %d completed input pairs for %s", len(pairs), spec.model_name
    )
    if not pairs:
        context.log.info(
            "No completed input pairs are available for %s", spec.model_name
        )
    completed = []
    for location, disease in pairs:
        destination = materialize_fusion(
            spec, inputs, execution, location, disease, logger=context.log
        )
        if destination is not None:
            completed.append(destination)
    return completed
