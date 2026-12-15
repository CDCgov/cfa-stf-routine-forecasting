"""Fit builder models and produce predictions labeled by observation period."""

from dataclasses import dataclass
from datetime import date
from typing import Any

from jax import random
from pyrenew.model import MultiSignalModel
from pyrenew.modeldata import ModelData, ModelOutputData
from xarray import DataTree


@dataclass(frozen=True)
class FitResult:
    """Fitted model, prepared outputs, and labeled ArviZ results.

    ``results`` contains posterior, predictions, observed_data, and sample_stats
    groups. Sampling dimensions remain separate chain and draw axes.
    """

    model: MultiSignalModel
    data: ModelData
    prediction: ModelOutputData
    results: DataTree


def fit_and_predict(
    model: MultiSignalModel,
    data: ModelData,
    *,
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
    diagnostics. Population size is retained in the prepared data. Prediction
    disables reporting truncation and includes the outputs managed by modeldata,
    including latent quantities, conditional means, and noisy counts.
    ``results`` labels stored samples without running the model again.

    For interactive inspection before forecasting, call ``model.run`` with
    ``data.model_kwargs`` and label the fit with ``data.for_output().to_datatree``.
    Then prepare a forecast with ``data.for_output(end_date=...)`` and pass its
    ``model_kwargs`` and ``return_sites`` to ``model.posterior_predictive``.
    """
    prediction = data.for_output(end_date=end_date)
    fit_key, prediction_key = random.split(random.key(seed))
    model.run(
        num_warmup=num_warmup,
        num_samples=num_samples,
        rng_key=fit_key,
        nuts_args=nuts_args,
        mcmc_args=mcmc_args,
        **data.model_kwargs,
    )
    draws = model.posterior_predictive(
        rng_key=prediction_key,
        numpyro_predictive_args={"return_sites": prediction.return_sites},
        **prediction.model_kwargs,
    )
    results = prediction.to_datatree(posterior=model.mcmc, predictions=draws)
    return FitResult(model, data, prediction, results)
