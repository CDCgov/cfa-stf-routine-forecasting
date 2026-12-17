"Partitioning and configuration for our dagster assets."

import datetime as dt
from enum import StrEnum
from typing import Literal
from zoneinfo import ZoneInfo

import dagster as dg
from cfa.stf.forecasttools import LOCATION_LIST
from cfa_dagster import GraphDimension
from cfa_dagster import is_production as is_prod
from pydantic import Field, field_validator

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
    n_lookback_days: int | None = Field(
        default_factory=lambda: None,
        description=(
            "Training lookback applied to all forecast models for this location."
        ),
    )

    def as_dict(self) -> dict:  # type: ignore[reportInvalidTypeForm]
        return self.model_dump(mode="json", exclude_unset=True)


class OutputConfig(dg.ConfigurableResource):
    """Shared output root for models and postprocessing."""

    output_basedir: str = Field(
        default="output" if is_prod() else "test-output/pyrenew-builder",
        description="Output directory used by models and postprocessing.",
    )


class ModelBaseConfig(dg.ConfigurableResource):
    """Shared execution dimensions, training settings, and location overrides."""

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
        default=[],
        description=(
            "Provide location-specific overrides as a list of dicts. "
            "An explicitly provided n_lookback_days applies to all models, "
            "which otherwise retain their model-specific defaults. "
            "The Launchpad accepts both YAML and JSON-style lists, e.g. "
            "config_overrides: [{ location: GA, n_lookback_days: 120 }]."
        ),
    )  # type: ignore[reportInvalidTypeForm]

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
    """Builder sampling settings shared by H, E, and HE.

    Samples and warmup are per chain. Defaults retain the same number of draws
    as Fable. Parallel chains require devices configured before worker startup.
    """

    n_lookback_days: int | None = Field(default=150, gt=0)
    n_warmup: int = Field(default_factory=lambda: 1000 if is_prod() else 200, ge=0)
    n_samples: int = Field(default_factory=lambda: 500 if is_prod() else 200, gt=0)
    n_chains: int = Field(default_factory=lambda: 4 if is_prod() else 2, gt=0)
    rng_key: int = Field(default=12345, ge=0)
    chain_method: Literal["sequential", "parallel", "vectorized"] = "sequential"
    thinning: int = Field(default=1, gt=0)
    max_tree_depth: int | None = Field(default=None, gt=0)
    target_accept_prob: float | None = Field(default=None, gt=0, lt=1)
    ed_reporting_cutoff_date: str | None = Field(
        default=None,
        description="Optional ISO date for E/HE; otherwise NSSP version date minus one day.",
    )

    @field_validator("ed_reporting_cutoff_date")
    @classmethod
    def validate_cutoff(cls, value: str | None) -> str | None:
        if value is not None:
            return dt.date.fromisoformat(value).isoformat()
        return value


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


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "output_config": OutputConfig(),
            "model_base_config": ModelBaseConfig(),
            "pyrenew_config": PyrenewConfig(),
            "nowcastautogp_e_pct_epiweekly_config": NowcastAutoGPEPctEpiweeklyConfig(),
            "fable_e_other_config": FableEOtherConfig(),
        }
    )
