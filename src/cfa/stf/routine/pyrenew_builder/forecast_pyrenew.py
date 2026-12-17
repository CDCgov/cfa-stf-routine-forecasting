"""Publish H, E, or HE forecasts through the shared routine lifecycle."""

import json
import logging
from collections.abc import Callable, Mapping
from datetime import date
from importlib.metadata import distribution
from pathlib import Path
from typing import Any

import numpy as np
from cfa.stf.forecasttools import write_tabular
from pyrenew.model import MultiSignalModel

from cfa.stf.routine.data.data_access import ForecastSourceName
from cfa.stf.routine.forecast_pipeline import ForecastPipeline
from cfa.stf.routine.forecast_run import ForecastRun
from cfa.stf.routine.pyrenew_builder.data import (
    prepare_data,
    resolve_reporting_cutoff_dates,
)
from cfa.stf.routine.pyrenew_builder.inference import fit_and_predict
from cfa.stf.routine.pyrenew_builder.models.e_rtdaily_rw_timevary_state import (
    build_model as build_e_model,
)
from cfa.stf.routine.pyrenew_builder.models.h_rtweekly_rw_hdelay_hlookback_state import (
    build_model as build_h_model,
)
from cfa.stf.routine.pyrenew_builder.models.he_rtweekly_rw_joint_hdelay_hlookback_state import (
    build_model as build_he_model,
)
from cfa.stf.routine.pyrenew_builder.pmfs import ModelVariant, load_pmfs
from cfa.stf.routine.pyrenew_builder.samples import write_samples
from cfa.stf.routine.run_storage import write_json

_BUILDERS: dict[ModelVariant, Callable[..., MultiSignalModel]] = {
    "h": build_h_model,
    "e": build_e_model,
    "he": build_he_model,
}


class PyRenewPipeline(ForecastPipeline):
    """Fit and publish one location/disease using the selected builder model.

    Sampler defaults match ``fit_and_predict``. Pass NumPyro settings through
    JSON-serializable ``nuts_args`` and ``mcmc_args``; device setup remains the
    caller's responsibility. Reporting cutoff overrides use observation names,
    as in ``prepare_data``. No chain pruning or convergence acceptance policy
    is applied. Invalid predictive counts prevent publication.
    """

    def __init__(
        self,
        *,
        variant: ModelVariant,
        num_warmup: int = 1000,
        num_samples: int = 1000,
        seed: int = 0,
        nuts_args: dict[str, Any] | None = None,
        mcmc_args: dict[str, Any] | None = None,
        reporting_cutoff_dates: Mapping[str, date] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.variant = variant
        self.num_warmup = num_warmup
        self.num_samples = num_samples
        self.seed = seed
        self.nuts_args = dict(nuts_args) if nuts_args is not None else {}
        self.mcmc_args = dict(mcmc_args) if mcmc_args is not None else {}
        self.reporting_cutoff_dates = dict(reporting_cutoff_dates or {})

    @property
    def model_name(self) -> str:
        """Retain the model identity used by routine discovery and fusion."""
        return f"pyrenew_{self.variant}"

    @property
    def sources(self) -> set[ForecastSourceName]:
        """Load NHSN for H, daily NSSP for E, and both for HE."""
        return {"h": {"nhsn"}, "e": {"nssp"}, "he": {"nhsn", "nssp"}}[self.variant]

    @property
    def include_model_fit_json(self) -> bool:
        """Builder models consume surveillance directly instead of legacy JSON."""
        return False

    def validate_configuration(self) -> None:
        """Reject invalid model and sampler settings before accessing data."""
        if self.variant not in _BUILDERS:
            raise ValueError(f"Unknown PyRenew model variant: {self.variant!r}")
        for name, value, minimum in (
            ("num_warmup", self.num_warmup, 0),
            ("num_samples", self.num_samples, 1),
            ("num_chains", self.mcmc_args.get("num_chains", 1), 1),
            ("thinning", self.mcmc_args.get("thinning", 1), 1),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
                raise ValueError(f"{name} must be an integer >= {minimum}")
        duplicated = {"num_warmup", "num_samples"} & self.mcmc_args.keys()
        if duplicated:
            raise ValueError(f"Pass {sorted(duplicated)} directly, not in mcmc_args")
        if self.reporting_cutoff_dates.keys() - (
            {"ed"} if self.variant != "h" else set()
        ):
            raise ValueError("Only E/HE support an 'ed' reporting cutoff override")

    def run_model(self, run: ForecastRun) -> None:
        """Prepare dated inputs, record resolved settings, fit, and export counts."""
        self.logger.info("Loading PMFs and preparing %s", self.model_name)
        pmfs = load_pmfs(
            variant=self.variant,
            disease=run.disease,
            location=run.loc,
            forecast_date=run.forecast_date,
        )
        constructor = _BUILDERS[self.variant]
        model = constructor(**pmfs)
        cutoffs = resolve_reporting_cutoff_dates(
            model, run.surveillance, self.reporting_cutoff_dates
        )
        data = prepare_data(
            model, run.surveillance, location=run.loc, reporting_cutoff_dates=cutoffs
        )
        prediction_sites = [
            f"{process.name}_obs" for process in model.observations.values()
        ]
        package = distribution("pyrenew")
        provenance = {
            "model": self.model_name,
            "variant": self.variant,
            "constructor": f"{constructor.__module__}.{constructor.__name__}",
            "pyrenew": {
                "version": package.version,
                "source": json.loads(package.read_text("direct_url.json") or "null"),
            },
            "pmf_as_of": run.forecast_date,
            "pmfs": {
                name: np.asarray(values).tolist() for name, values in pmfs.items()
            },
            "reporting_cutoff_dates": cutoffs,
            "training_calendar": {
                "start": data.training_start,
                "end": data.training_end,
                "initialization_start": data.daily_dates[0],
            },
            "forecast_through": run.forecast_through,
            "sampling": {
                "num_warmup": self.num_warmup,
                "num_samples": self.num_samples,
                "seed": self.seed,
                "nuts_args": self.nuts_args,
                "mcmc_args": self.mcmc_args,
            },
            "output_selection": {
                "posterior_sites": [],
                "prediction_sites": prediction_sites,
            },
        }
        write_json(run.model_dir / "model_config.json", provenance)
        write_tabular(
            data.aligned_observations, run.data_dir / "aligned_observations.parquet"
        )
        self.logger.info(
            "Fitting %s on calendar %s through %s; predicting through %s",
            self.model_name,
            data.training_start,
            data.training_end,
            run.forecast_through,
        )
        result = fit_and_predict(
            model,
            data,
            end_date=run.forecast_through,
            num_warmup=self.num_warmup,
            num_samples=self.num_samples,
            seed=self.seed,
            # PyRenew fills in NUTS defaults in-place; preserve the requested settings.
            nuts_args=dict(self.nuts_args),
            mcmc_args=dict(self.mcmc_args),
            posterior_sites=[],
            prediction_sites=prediction_sites,
        )
        assert result.model.mcmc is not None
        provenance["retained_samples"] = {
            "num_chains": result.results["predictions"].sizes["chain"],
            "draws_per_chain": result.results["predictions"].sizes["draw"],
            "chain_method": result.model.mcmc.chain_method,
            "thinning": result.model.mcmc.thinning,
        }
        write_json(run.model_dir / "model_config.json", provenance)
        write_samples(
            result.results,
            run.model_dir,
            observations=model.observations.keys(),
            location=run.loc,
            disease=run.disease,
        )


def main(
    *,
    variant: ModelVariant,
    disease: str,
    loc: str,
    forecast_date: date,
    output_dir: Path | str,
    n_lookback_days: int | None = None,
    fail_on_stale_data: bool = False,
    num_warmup: int = 1000,
    num_samples: int = 1000,
    seed: int = 0,
    nuts_args: dict[str, Any] | None = None,
    mcmc_args: dict[str, Any] | None = None,
    reporting_cutoff_dates: Mapping[str, date] | None = None,
    logger: logging.Logger | None = None,
) -> None:
    """Run the complete builder publication pipeline for one location and disease."""
    if logger is None:
        logging.basicConfig(level=logging.INFO)
        logger = logging.getLogger(__name__)
    PyRenewPipeline(
        variant=variant,
        disease=disease,
        loc=loc,
        forecast_date=forecast_date,
        output_dir=output_dir,
        n_lookback_days=n_lookback_days,
        fail_on_stale_data=fail_on_stale_data,
        num_warmup=num_warmup,
        num_samples=num_samples,
        seed=seed,
        nuts_args=nuts_args,
        mcmc_args=mcmc_args,
        reporting_cutoff_dates=reporting_cutoff_dates,
        logger=logger,
    ).execute()
