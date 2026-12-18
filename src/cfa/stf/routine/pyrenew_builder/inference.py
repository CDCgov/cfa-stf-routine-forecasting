"""Fit builder models and produce predictions labeled by observation period."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any

from jax import random
from pyrenew.model import MultiSignalModel
from pyrenew.modeldata import ModelData, PredictionData
from xarray import DataTree


@dataclass(frozen=True)
class FitResult:
    """Fitted model, prepared outputs, and labeled ArviZ results.

    ``results`` contains posterior, predictions, observed_data, and sample_stats
    groups. Sampling dimensions remain separate chain and draw axes.
    """

    model: MultiSignalModel
    data: ModelData
    prediction: PredictionData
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
    posterior_sites: Sequence[str] | None = None,
    prediction_sites: Sequence[str] | None = None,
) -> FitResult:
    """Fit prepared observations and predict through an inclusive end date.

    Pass data prepared for this model. Sampler arguments are forwarded to PyRenew;
    NumPyro defaults to one chain. The returned model retains its MCMC samples and
    diagnostics. Population size is retained in the prepared data. Prediction
    disables reporting truncation. Site selections use exact NumPyro names:
    None exports all available sites, while an empty sequence exports none in
    that group. Selection affects conversion and labeling, not sampling;
    diagnostics and original observations remain available. For routine counts,
    pass ``posterior_sites=[]`` and each observation's ``<process.name>_obs``
    in ``prediction_sites``.

    For interactive inspection before forecasting, call ``model.run`` with
    ``data.model_kwargs`` and label the fit with ``model.to_datatree(data)``.
    Then call ``model.predict(data, rng_key=..., end_date=...)`` to generate
    labeled predictions from the retained fit.
    """
    prediction = data.prepare_prediction(end_date=end_date)
    fit_key, prediction_key = random.split(random.key(seed))
    model.run(
        num_warmup=num_warmup,
        num_samples=num_samples,
        rng_key=fit_key,
        nuts_args=nuts_args,
        mcmc_args=mcmc_args,
        **data.model_kwargs,
    )
    results = model.predict(
        data,
        rng_key=prediction_key,
        end_date=end_date,
        posterior_sites=posterior_sites,
        prediction_sites=prediction_sites,
    )
    return FitResult(model, data, prediction, results)
