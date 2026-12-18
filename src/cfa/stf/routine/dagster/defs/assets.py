"Our dagster assets"

import datetime as dt
from pathlib import Path

import dagster as dg
from cfa_dagster import dynamic_graph_asset

from cfa.stf.routine.dagster.defs.asset_config import (
    MECH_NSSP_DAILY_COVID_ONLY_RESOURCE_DEFS,
    FableEOtherConfig,
    MechNSSPDailyConfig,
    MechNSSPDailyCovidOnly,
    ModelBaseConfig,
    NowcastAutoGPEPctEpiweeklyConfig,
    OutputConfig,
    PyrenewConfig,
    daily_partitions_def,
)
from cfa.stf.routine.dagster.defs.asset_helpers import (
    _run_fable_e_other,
    _run_fusion_model,
    _run_mech_nssp_daily,
    _run_mech_nssp_daily_filter_state,
    _run_nowcastautogp_e_pct_epiweekly,
    _run_pyrenew_model,
    _throw_if_backfill,
)
from cfa.stf.routine.dagster.defs.automation import (
    eager_on_wednesday,
    eager_with_any_input,
)
from cfa.stf.routine.fusion import (
    PYRENEW_E_FABLE,
    PYRENEW_E_FABLE_EPIWEEKLY,
    PYRENEW_HE_FABLE,
    PYRENEW_HE_FABLE_EPIWEEKLY,
)
from cfa.stf.routine.run_storage import dagster_execution_directory
from cfa.stf.routine.utils.postprocess_forecast_batches import main as postprocess

# Shared Asset Decorator Arguments

# It's helpful (and helps reduce DRY issues) to specify some common
# arguments that we give to the asset decorators, as well as some tags

common_asset_args = {
    "partitions_def": daily_partitions_def,  # every asset uses this partitions def
    # "retry_policy": dg.RetryPolicy(),  # allow the assets to retry once on failure
}

# Selection tags attached to each model type. E-only models participate in E-only
# runs and H runs without a previous E run; HE models participate in both H runs.
E_ONLY_MODEL_SELECTION_TAGS = {
    "stf-routine-e-only": "",
    "stf-routine-h-without-prev-e-run": "",
}
HE_MODEL_SELECTION_TAGS = {
    "stf-routine-h-after-e-run": "",
    "stf-routine-h-without-prev-e-run": "",
}

# ============================================================================
# ASSET DEFINITIONS
# i.e. "What are our data and their relationships?"
# ============================================================================

# External Asset Specs

# These allow us to model external assets we do not have locally
# while in development. They do not materialize.
# They are replaced with true assets in production where
# other code locations are able to be referenced.

comprehensive_nssp_gold = dg.AssetSpec(
    "comprehensive_nssp_gold",
    partitions_def=daily_partitions_def,
    group_name="Upstream",
)

nhsn_hrd_prelim = dg.AssetSpec(
    "nhsn_hrd_prelim", partitions_def=daily_partitions_def, group_name="Upstream"
)


# Forecast Assets


# Fable E Other
@dynamic_graph_asset(
    **common_asset_args,
    automation_condition=eager_on_wednesday,
    group_name="Fable",
    ins={"comprehensive_nssp_gold": dg.In(dg.Nothing)},
    tags=E_ONLY_MODEL_SELECTION_TAGS,
)
def fable_e_other(
    context: dg.OpExecutionContext,
    fable_e_other_config: FableEOtherConfig,
    model_base_config: ModelBaseConfig,
    output_config: OutputConfig,
):
    _run_fable_e_other(
        context,
        fable_e_other_config,
        model_base_config,
        output_config,
        ed_visit_input_resolution="daily",
    )


# Epiweekly Fable E Other
@dynamic_graph_asset(
    **common_asset_args,
    automation_condition=eager_on_wednesday,
    group_name="Fable",
    ins={"comprehensive_nssp_gold": dg.In(dg.Nothing)},
    tags=E_ONLY_MODEL_SELECTION_TAGS,
)
def epiweekly_fable_e_other(
    context: dg.OpExecutionContext,
    fable_e_other_config: FableEOtherConfig,
    model_base_config: ModelBaseConfig,
    output_config: OutputConfig,
):
    _run_fable_e_other(
        context,
        fable_e_other_config,
        model_base_config,
        output_config,
        ed_visit_input_resolution="epiweekly",
    )


# Pyrenew E
@dynamic_graph_asset(
    **common_asset_args,
    automation_condition=eager_on_wednesday,
    group_name="Pyrenew",
    ins={
        "comprehensive_nssp_gold": dg.In(dg.Nothing),
    },
    tags=E_ONLY_MODEL_SELECTION_TAGS,
)
def pyrenew_e(
    context: dg.OpExecutionContext,
    pyrenew_config: PyrenewConfig,
    model_base_config: ModelBaseConfig,
    output_config: OutputConfig,
):
    _run_pyrenew_model(context, pyrenew_config, model_base_config, output_config, "e")


# Pyrenew H
@dynamic_graph_asset(
    **common_asset_args,
    automation_condition=eager_on_wednesday,
    group_name="Pyrenew",
    ins={
        "nhsn_hrd_prelim": dg.In(dg.Nothing),
    },
)
def pyrenew_h(
    context: dg.OpExecutionContext,
    pyrenew_config: PyrenewConfig,
    model_base_config: ModelBaseConfig,
    output_config: OutputConfig,
):
    _run_pyrenew_model(context, pyrenew_config, model_base_config, output_config, "h")


# Pyrenew HE
@dynamic_graph_asset(
    **common_asset_args,
    automation_condition=eager_on_wednesday,
    group_name="Pyrenew",
    ins={
        "comprehensive_nssp_gold": dg.In(dg.Nothing),
        "nhsn_hrd_prelim": dg.In(dg.Nothing),
    },
    tags=HE_MODEL_SELECTION_TAGS,
)
def pyrenew_he(
    context: dg.OpExecutionContext,
    pyrenew_config: PyrenewConfig,
    model_base_config: ModelBaseConfig,
    output_config: OutputConfig,
):
    _run_pyrenew_model(context, pyrenew_config, model_base_config, output_config, "he")


# NowcastAutoGP E-pct (epiweekly)
@dynamic_graph_asset(
    **common_asset_args,
    automation_condition=eager_on_wednesday,
    group_name="NowcastAutoGP",
    ins={"comprehensive_nssp_gold": dg.In(dg.Nothing)},
    tags=E_ONLY_MODEL_SELECTION_TAGS,
)
def nowcastautogp_e_pct_epiweekly(
    context: dg.OpExecutionContext,
    nowcastautogp_e_pct_epiweekly_config: NowcastAutoGPEPctEpiweeklyConfig,
    model_base_config: ModelBaseConfig,
    output_config: OutputConfig,
):
    _run_nowcastautogp_e_pct_epiweekly(
        context,
        nowcastautogp_e_pct_epiweekly_config,
        model_base_config,
        output_config,
    )


# Mechanistic daily NSSP saved filter states ("pre-baking"). Fitting from the start of
# the model's history is slow, so it is launched by hand: there is no automation
# condition and no sensor. The forecast asset below resumes the newest filter state it
# finds and does not depend on this one, so a week without a refit still runs.
@dynamic_graph_asset(
    **common_asset_args,
    group_name="MechNSSPDailyFilterState",
    ins={"comprehensive_nssp_gold": dg.In(dg.Nothing)},
    resource_defs=MECH_NSSP_DAILY_COVID_ONLY_RESOURCE_DEFS,
)
def mech_nssp_daily_filter_state(
    context: dg.OpExecutionContext,
    mech_nssp_daily_config: MechNSSPDailyConfig,
    model_base_config: ModelBaseConfig,
    # Read by the fan-out, which drops the other diseases before creating tasks.
    mech_nssp_daily_covid_only: MechNSSPDailyCovidOnly,
):
    _run_mech_nssp_daily_filter_state(
        context,
        mech_nssp_daily_config,
        model_base_config,
    )


# Mechanistic daily NSSP (covid ED visit counts, resumed from a saved filter state)
@dynamic_graph_asset(
    **common_asset_args,
    automation_condition=eager_on_wednesday,
    group_name="MechNSSPDaily",
    ins={"comprehensive_nssp_gold": dg.In(dg.Nothing)},
    tags=E_ONLY_MODEL_SELECTION_TAGS,
    resource_defs=MECH_NSSP_DAILY_COVID_ONLY_RESOURCE_DEFS,
)
def mech_nssp_daily(
    context: dg.OpExecutionContext,
    mech_nssp_daily_config: MechNSSPDailyConfig,
    model_base_config: ModelBaseConfig,
    output_config: OutputConfig,
    # Read by the fan-out, which drops the other diseases before creating tasks.
    mech_nssp_daily_covid_only: MechNSSPDailyCovidOnly,
):
    _run_mech_nssp_daily(
        context,
        mech_nssp_daily_config,
        model_base_config,
        output_config,
    )


# Fusion Assets


@dg.asset(
    **common_asset_args,
    automation_condition=eager_with_any_input,
    group_name="Fusion",
    deps=["pyrenew_e", "fable_e_other"],
)
def fuse_pyrenew_e_fable(
    context: dg.AssetExecutionContext,
    output_config: OutputConfig,
):
    _run_fusion_model(
        context,
        output_config,
        spec=PYRENEW_E_FABLE,
    )


@dg.asset(
    **common_asset_args,
    automation_condition=eager_with_any_input,
    group_name="Fusion",
    deps=["pyrenew_e", "epiweekly_fable_e_other"],
)
def fuse_pyrenew_e_fable_epiweekly(
    context: dg.AssetExecutionContext,
    output_config: OutputConfig,
):
    _run_fusion_model(
        context,
        output_config,
        spec=PYRENEW_E_FABLE_EPIWEEKLY,
    )


@dg.asset(
    **common_asset_args,
    automation_condition=eager_with_any_input,
    group_name="Fusion",
    deps=["pyrenew_he", "fable_e_other"],
)
def fuse_pyrenew_he_fable(
    context: dg.AssetExecutionContext,
    output_config: OutputConfig,
):
    _run_fusion_model(
        context,
        output_config,
        spec=PYRENEW_HE_FABLE,
    )


@dg.asset(
    **common_asset_args,
    automation_condition=eager_with_any_input,
    group_name="Fusion",
    deps=["pyrenew_he", "epiweekly_fable_e_other"],
)
def fuse_pyrenew_he_fable_epiweekly(
    context: dg.AssetExecutionContext,
    output_config: OutputConfig,
):
    _run_fusion_model(
        context,
        output_config,
        spec=PYRENEW_HE_FABLE_EPIWEEKLY,
    )


# Postprocessing Asset


@dg.asset(
    deps=[
        "fuse_pyrenew_e_fable",
        "fuse_pyrenew_e_fable_epiweekly",
        "fuse_pyrenew_he_fable",
        "fuse_pyrenew_he_fable_epiweekly",
        "pyrenew_e",
        "pyrenew_he",
        "pyrenew_h",
        "fable_e_other",
        "epiweekly_fable_e_other",
        "nowcastautogp_e_pct_epiweekly",
        "mech_nssp_daily",
    ],
    partitions_def=daily_partitions_def,
    automation_condition=eager_with_any_input,
    group_name="Postprocess",
    # retry_policy=dg.RetryPolicy(),  # allow the asset to retry once on failure
)
def postprocess_forecasts(
    context: dg.AssetExecutionContext,
    output_config: OutputConfig,
):
    """
    Postprocess forecast batches
    """

    _throw_if_backfill(context, daily_partitions_def)

    daily_forecast_output_dir: Path = Path(
        output_config.output_basedir, f"{context.partition_key}_forecasts"
    )

    context.log.info(f"output_config: '{output_config}'")
    postprocess(
        base_forecast_dir=daily_forecast_output_dir,
        forecast_date=dt.date.fromisoformat(context.partition_key),
        execution_dir=dagster_execution_directory(context, daily_forecast_output_dir),
    )
