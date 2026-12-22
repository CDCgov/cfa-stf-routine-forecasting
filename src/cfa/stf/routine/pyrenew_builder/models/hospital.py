"""Inferred hospital delay and initialization history from the evaluated HEW models."""

from __future__ import annotations

from typing import Literal

import jax.numpy as jnp
import numpyro
import numpyro.distributions as dist
from jax import Array
from jax.scipy.special import logsumexp
from jax.typing import ArrayLike
from numpyro.handlers import scope
from pyrenew.metaclass import RandomVariable
from pyrenew.observation import CountNoise, PopulationCounts
from scipy.optimize import minimize


class HewHospitalDelay(RandomVariable):
    """Hospital delay inferred around a lognormal fit to a reference PMF."""

    def __init__(
        self,
        *,
        name: str,
        reference_pmf: ArrayLike,
        offset_loc_rv: RandomVariable,
        log_offset_scale_rv: RandomVariable,
    ) -> None:
        """Initialize an inferred hospital delay from a reference PMF."""
        super().__init__(name=name)
        values = jnp.asarray(reference_pmf)
        self.reference_loc, self.reference_scale = _fit_lognormal(values)
        self._size = int(values.size * 2)
        self.offset_loc_rv = offset_loc_rv
        self.log_offset_scale_rv = log_offset_scale_rv

    def sample(self, **kwargs: object) -> Array:
        """Sample offsets and return the normalized discretized lognormal PMF."""
        with scope(prefix=self.name, divider="_"):
            offset_loc = self.offset_loc_rv(**kwargs)
            log_offset_scale = self.log_offset_scale_rv(**kwargs)
        lognormal = dist.LogNormal(
            loc=self.reference_loc + offset_loc,
            scale=jnp.exp(jnp.log(self.reference_scale) + log_offset_scale),
        )
        unnormalized = jnp.exp(lognormal.log_prob(jnp.arange(1, self._size)))
        pmf = jnp.pad(unnormalized / jnp.sum(unnormalized), (1, 0))
        numpyro.deterministic(self.name, pmf)
        return pmf

    def size(self) -> int:
        """Return the fixed support length without sampling model parameters."""
        return self._size


class InitializationLookbackPopulationCounts(PopulationCounts):
    """Population counts with an explicit initialization lookback."""

    def __init__(
        self,
        name: str,
        ascertainment_rate_rv: RandomVariable,
        delay_distribution_rv: RandomVariable,
        noise: CountNoise,
        initialization_lookback_days: int,
        right_truncation_rv: RandomVariable | None = None,
        day_of_week_rv: RandomVariable | None = None,
        aggregation: Literal["daily", "weekly"] = "daily",
        reporting_schedule: Literal["regular", "irregular"] = "regular",
        start_dow: int | None = None,
    ) -> None:
        """Initialize counts with a fixed infection-history requirement."""
        if initialization_lookback_days < 0:
            raise ValueError("initialization_lookback_days must be non-negative")
        super().__init__(
            name=name,
            ascertainment_rate_rv=ascertainment_rate_rv,
            delay_distribution_rv=delay_distribution_rv,
            noise=noise,
            right_truncation_rv=right_truncation_rv,
            day_of_week_rv=day_of_week_rv,
            aggregation=aggregation,
            reporting_schedule=reporting_schedule,
            start_dow=start_dow,
        )
        self.initialization_lookback_days = initialization_lookback_days

    def lookback_days(self) -> int:
        """Return the configured infection-history requirement."""
        return self.initialization_lookback_days


def hew_initialization_lookback_days(delay_pmf_size: int) -> int:
    """Return the production HEW lookback for a hospital-delay PMF."""
    if delay_pmf_size < 1:
        raise ValueError("delay_pmf_size must be positive")
    return delay_pmf_size + 5


def _fit_lognormal(pmf: Array) -> tuple[float, float]:
    """Fit production's lognormal reference to positive-delay PMF bins."""
    if pmf.ndim != 1 or pmf.size < 2:
        raise ValueError(
            "hospital_delay PMF must contain zero delay and at least one positive delay"
        )
    positive_delay = pmf[1:]
    if not bool(jnp.all(positive_delay > 0)):
        raise ValueError(
            "HEW requires positive probability in every nonzero hospital-delay "
            "PMF bin used by the lognormal approximation"
        )

    log_pmf = jnp.log(positive_delay)
    n = log_pmf.size

    def error(loc_and_scale: Array) -> Array:
        lognormal = dist.LogNormal(loc=loc_and_scale[0], scale=loc_and_scale[1])
        log_prob = lognormal.log_prob(jnp.arange(1, n + 1))
        normalized_log_prob = log_prob - logsumexp(log_prob)
        return jnp.sum((log_pmf - normalized_log_prob) ** 2)

    result = minimize(error, jnp.array([0.0, 0.5]), method="Nelder-Mead")
    if not result.success:
        raise ValueError("discretized lognormal approximation to delay PMF failed")
    return float(result.x[0]), float(result.x[1])
