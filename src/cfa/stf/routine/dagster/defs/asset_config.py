"Partitioning and configuration for our dagster assets."

import datetime as dt
from enum import StrEnum
from zoneinfo import ZoneInfo

import dagster as dg
from cfa.stf.forecasttools import LOCATION_LIST
from cfa_dagster import GraphDimension, GraphDimensionExclusion
from cfa_dagster import is_production as is_prod
from pydantic import Field

# ============================================================================
# GRAPH DIMENSIONS AND PARTITIONS
# i.e. "How is execution parallelized?"
# ============================================================================

DEFAULT_EXCLUDED_LOCATIONS = ["AS", "GU", "MP", "PR", "UM", "VI"]
SUPPORTED_DISEASES = ["covid", "flu", "rsv"]

# Disease dimensions
DISEASES = SUPPORTED_DISEASES
Disease = StrEnum("Disease", {v: v for v in DISEASES})

# Location dimensions
LOCATIONS = [
    location for location in LOCATION_LIST if location not in DEFAULT_EXCLUDED_LOCATIONS
]
Location = StrEnum("Location", {v: v for v in LOCATIONS})

# Daily Partitions
tz = "America/New_York"
daily_partitions_def = dg.DailyPartitionsDefinition(
    start_date=dt.datetime.now(ZoneInfo(tz)) - dt.timedelta(days=1),
    end_offset=1,
    timezone=tz,
)

# ============================================================================
# ASSET CONFIGURATIONS
# i.e. "What parameters can we toggle upon execution?"
# ============================================================================


# Use default_factory to prevent ConfigOverrides from populating fields in the
# Launchpad unless the user explicitly sets them.
class ConfigOverride(dg.Config):
    location: Location  # type: ignore[reportInvalidTypeForm]
    exclude_last_n_days: int = Field(
        default_factory=lambda: 0,
        description="Requested recent-data omission used by all forecast models.",
    )
    n_lookback_days: int | None = Field(
        default_factory=lambda: None,
        description=(
            "Training lookback applied to all forecast models for this location."
        ),
    )

    def as_dict(self) -> dict:  # type: ignore[reportInvalidTypeForm]
        return self.model_dump(mode="json", exclude_unset=True)


class OutputConfig(dg.ConfigurableResource):
    """Shared output root for models, fusion, and postprocessing."""

    output_basedir: str = Field(
        default="output" if is_prod() else "test-output",
        description="Output directory used by models, fusion, and postprocessing.",
    )


class ModelBaseConfig(dg.ConfigurableResource):
    """Shared execution dimensions, training settings, and location overrides."""

    exclude_last_n_days: int = Field(
        default=1,
        description="Requested recent-data omission used by all forecast models.",
    )
    fail_on_stale_data: bool = Field(
        default=is_prod(),
        description="Run-level stale-input policy used by all forecast models.",
    )
    diseases: GraphDimension[Disease] = Field(  # type: ignore[reportInvalidTypeForm]
        default=GraphDimension(DISEASES),
        description="Diseases run by all selected forecast models.",
    )
    locations: GraphDimension[Location] = Field(  # type: ignore[reportInvalidTypeForm]
        default=GraphDimension(LOCATIONS),
        description="Locations run by all selected forecast models.",
    )
    # Add defaults here, or add in the launchpad with ctrl+space
    config_overrides: list[ConfigOverride] = Field(
        default=[
            # ConfigOverride(location="GA", exclude_last_n_days=2).as_dict(),
        ],
        description=(
            "Provide location-specific overrides as a list of dicts. "
            "An explicitly provided n_lookback_days applies to all models, "
            "which otherwise retain their model-specific defaults. "
            "The Launchpad accepts both YAML and JSON-style lists, e.g. "
            "config_overrides: [{ location: GA, n_lookback_days: 120 }]."
        ),
    )  # type: ignore[reportInvalidTypeForm]

    def get_by_location(self, loc: Location) -> "ModelBaseConfig":  # type: ignore[reportInvalidTypeForm]
        return self.apply_location_overrides(loc, self)

    def apply_location_overrides[T: dg.ConfigurableResource](
        self,
        loc: Location,  # type: ignore[reportInvalidTypeForm]
        config: T,
    ) -> T:
        """Apply explicitly set overrides for fields belonging to this resource."""
        overrides = {}
        for entry in self.config_overrides:
            if isinstance(entry, dict):
                entry = ConfigOverride(**entry)
            if entry.location == loc:
                overrides = entry.model_dump(
                    include=set(type(config).model_fields) - {"location"},
                    exclude_unset=True,
                )
                break
        return config.model_copy(update=overrides)


class FableEOtherConfig(dg.ConfigurableResource):
    """
    Configuration for fable E-other model assets
    (fable_e_other, epiweekly_fable_e_other).
    These default values can be modified in the Dagster asset materialization launchpad.
    """

    n_lookback_days: int | None = 150
    n_samples: int = 400 if not is_prod() else 2000


class PyrenewConfig(dg.ConfigurableResource):
    """
    Configuration for Pyrenew model assets (pyrenew_e, pyrenew_h, pyrenew_he, etc.).
    These default values can be modified in the Dagster asset materialization launchpad.
    """

    n_lookback_days: int | None = 150
    n_warmup: int = 200 if not is_prod() else 1000
    n_samples: int = 200 if not is_prod() else 500
    n_chains: int = 2 if not is_prod() else 4
    rng_key: int = 12345
    additional_forecast_letters: str = ""


class NowcastAutoGPEPctEpiweeklyConfig(dg.ConfigurableResource):
    """Configuration for the epiweekly NowcastAutoGP E-pct model asset."""

    n_lookback_days: int | None = None if is_prod() else 150
    n_particles: int = 64 if is_prod() else 4
    n_mcmc: int = 200 if is_prod() else 100
    n_hmc: int = 50 if is_prod() else 25
    n_forecast_draws: int = 2000
    smc_data_proportion: float = 0.1
    n_threads: str = "auto"
    timeout_seconds: float | None = Field(
        default=7200,
        gt=0,
        allow_inf_nan=False,
        description=(
            "Maximum Julia subprocess runtime in seconds for each location/disease fit. "
            "Includes Julia startup, fitting, and forecasting. Null disables the timeout."
        ),
    )


class MechNSSPDailyConfig(dg.ConfigurableResource):
    """Configuration for the mechanistic daily NSSP model's two assets.

    The filter state asset fits and publishes saved filter states; the forecast
    asset resumes the newest one. Both read the same state root from here.
    """

    # Saved filter states exist for covid only.
    diseases: GraphDimensionExclusion[Disease] = GraphDimensionExclusion(  # type: ignore[reportInvalidTypeForm]
        [disease for disease in DISEASES if disease != "covid"]
    )
    exclude_last_n_days: int = Field(
        default=0,
        description=(
            "Recent days to leave out of this model's input. The model weights the "
            "provisional tail itself, so it does not take the shared default."
        ),
    )
    n_lookback_days: int | None = Field(
        default=None,
        description=(
            "Training lookback. It must reach back to the day after the saved "
            "filter state's last day; null loads the full history."
        ),
    )
    filter_state_root: str | None = Field(
        default=None,
        description=(
            "Directory holding the saved filter states. Null uses the shared output "
            "directory, so they sit beside the forecasts that resume them."
        ),
    )
    filter_state_prefix: str = "mech-states"
    result_set: str = Field(
        default="hot-start-2026-12",
        description=(
            "Set of saved filter states to publish to and resume from. Published "
            "filter states are never replaced, so refitting the same days needs a new name."
        ),
    )
    revision_margin_days: int = Field(
        default=0,
        ge=0,
        description=(
            "Filter state fit only: end the filter state this many days before the last fully "
            "reported day, on days less exposed to revision."
        ),
    )
    filter_state_fit_timeout_seconds: float | None = Field(
        default=10800,
        gt=0,
        allow_inf_nan=False,
        description=(
            "Filter state fit only: maximum Julia subprocess runtime in seconds for each "
            "location. Null disables the timeout."
        ),
    )
    n_threads: int = Field(
        default=4,
        ge=1,
        description=(
            "Julia threads. The saved filter states were fitted with 4; the threaded "
            "filter is only reproducible at a fixed thread count."
        ),
    )
    seed: int | None = Field(
        default=None,
        description="Base seed. Null uses the seed stored in the saved filter state.",
    )
    timeout_seconds: float | None = Field(
        default=3600,
        gt=0,
        allow_inf_nan=False,
        description=(
            "Forecast only: maximum Julia subprocess runtime in seconds for each "
            "location. Null disables the timeout."
        ),
    )


class WModelExclusions(dg.ConfigurableResource):
    # only covid is valid for W
    diseases: GraphDimension[Disease] = GraphDimension(["covid"])  # type: ignore[reportInvalidTypeForm]


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "output_config": OutputConfig(),
            "model_base_config": ModelBaseConfig(),
            "pyrenew_config": PyrenewConfig(),
            "nowcastautogp_e_pct_epiweekly_config": NowcastAutoGPEPctEpiweeklyConfig(),
            "fable_e_other_config": FableEOtherConfig(),
            "mech_nssp_daily_config": MechNSSPDailyConfig(),
            "w_model_exclusions": WModelExclusions(),
        }
    )
