"""Fit builder models and produce predictions labeled by observation period."""

from dataclasses import dataclass
from datetime import date
from typing import Any

import numpy as np
import polars as pl
from jax import random
from pyrenew.model import MultiSignalModel
from pyrenew.modeldata import ModelData, PredictionData


@dataclass(frozen=True)
class FitResult:
    """Fitted model, prepared dates, and labeled posterior predictive draws."""

    model: MultiSignalModel
    data: ModelData
    prediction: PredictionData
    samples: pl.DataFrame


def fit_and_predict(
    model: MultiSignalModel,
    data: ModelData,
    *,
    population_size: int,
    end_date: date,
    num_warmup: int = 1000,
    num_samples: int = 1000,
    seed: int = 0,
    nuts_args: dict[str, Any] | None = None,
    mcmc_args: dict[str, Any] | None = None,
) -> FitResult:
    """Fit prepared observations and predict through an inclusive end date.

    Pass data prepared for this model. Sampler arguments are forwarded to PyRenew;
    NumPyro defaults to one chain. The returned model retains its MCMC samples and
    diagnostics. Prediction disables reporting truncation and includes both
    conditional means (``expected``) and noisy counts (``posterior_predictive``).
    The table includes fitted-period targets as well as forecasts.
    """
    if not np.isfinite(population_size) or population_size <= 0:
        raise ValueError("population_size must be finite and positive")
    prediction = data.for_prediction(end_date=end_date)
    fit_key, prediction_key = random.split(random.key(seed))
    model.run(
        num_warmup=num_warmup,
        num_samples=num_samples,
        rng_key=fit_key,
        nuts_args=nuts_args,
        mcmc_args=mcmc_args,
        population_size=population_size,
        **data.model_kwargs,
    )
    draws = model.posterior_predictive(
        rng_key=prediction_key,
        numpyro_predictive_args={"return_sites": prediction.return_sites},
        population_size=population_size,
        **prediction.model_kwargs,
    )
    return FitResult(model, data, prediction, prediction.to_frame(draws))
