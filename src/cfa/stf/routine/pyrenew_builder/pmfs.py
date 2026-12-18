"""Load the run-vintaged NNH PMFs used by the former PyRenew HEW models."""

from datetime import date
from typing import Literal

import jax.numpy as jnp
import numpy as np
from cfa.stf.data import (
    get_nnh_delay_pmf,
    get_nnh_generation_interval_pmf,
    get_nnh_right_truncation_pmf,
)
from jax import Array
from jax.typing import ArrayLike

type ModelVariant = Literal["he", "h", "e"]


def validated_pmf(values: ArrayLike, name: str) -> Array:
    """Validate a finite, nonnegative, normalized PMF and return a JAX array."""
    array = np.asarray(values, dtype=float)
    if (
        array.ndim != 1
        or array.size == 0
        or not np.isfinite(array).all()
        or (array < 0).any()
        or not np.isclose(array.sum(), 1.0, rtol=0, atol=1e-5)
    ):
        raise ValueError(f"{name} must be a finite, nonnegative 1-D PMF summing to one")
    return jnp.asarray(array)


def load_pmfs(
    *, variant: ModelVariant, disease: str, location: str, forecast_date: date
) -> dict[str, Array]:
    """Load constructor arguments using the former HEW vintage and delay rules.

    The NNH infection-to-admission PMF is also the fixed ED delay. Its zero-delay
    mass is removed and the remaining mass normalized. H/HE infer a hospital
    delay around this reference. Only models observing ED load reporting delays.
    """
    if variant not in {"he", "h", "e"}:
        raise ValueError(f"Unknown model variant: {variant!r}")
    generation = validated_pmf(
        get_nnh_generation_interval_pmf(disease=disease, as_of=forecast_date),
        "generation_interval",
    )
    delay = (
        validated_pmf(
            get_nnh_delay_pmf(disease=disease, as_of=forecast_date),
            "infection_to_admission",
        )
        .at[0]
        .set(0.0)
    )
    if float(delay.sum()) <= 0:
        raise ValueError("Infection-to-admission PMF needs positive-delay mass")
    delay = delay / delay.sum()
    result = {"generation_interval_pmf": generation}
    if variant in {"he", "h"}:
        result["hospital_delay_pmf"] = delay
    if variant in {"he", "e"}:
        result["ed_delay_pmf"] = delay
        result["ed_right_truncation_pmf"] = validated_pmf(
            get_nnh_right_truncation_pmf(
                state_abb=location,
                disease=disease,
                as_of=forecast_date,
                reference_date=forecast_date,
            ),
            "ed_right_truncation",
        )
    return result
