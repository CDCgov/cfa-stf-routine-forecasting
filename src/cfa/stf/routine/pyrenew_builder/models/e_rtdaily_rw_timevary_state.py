"""ED-only model with daily random-walk Rt and infection feedback, state parameterization"""

from __future__ import annotations

import jax.numpy as jnp
import numpyro.distributions as dist
import pyrenew.transformation as transformation
from jax.typing import ArrayLike
from pyrenew.ascertainment import IndependentAscertainment
from pyrenew.deterministic import DeterministicPMF
from pyrenew.latent import (
    AR1,
    PopulationInfections,
    RandomWalk,
    WeeklyTemporalProcess,
)
from pyrenew.model import MultiSignalModel, PyrenewBuilder
from pyrenew.observation import NegativeBinomialNoise, PopulationCounts
from pyrenew.randomvariable import (
    DistributionalVariable,
    LogitNormalVariable,
    TransformedVariable,
)
from pyrenew.time import MMWR_WEEK

from cfa.stf.routine.pyrenew_builder.pmfs import validated_pmf


def build_model(
    *,
    generation_interval_pmf: ArrayLike,
    ed_delay_pmf: ArrayLike,
    ed_right_truncation_pmf: ArrayLike,
) -> MultiSignalModel:
    """Build the daily random-walk infection-feedback model."""
    generation_interval_pmf = validated_pmf(
        generation_interval_pmf, "generation_interval"
    )
    ed_delay_pmf = validated_pmf(ed_delay_pmf, "ed_delay")
    ed_right_truncation_pmf = validated_pmf(
        ed_right_truncation_pmf, "ed_right_truncation"
    )

    rt_process = RandomWalk(
        innovation_sd_rv=DistributionalVariable(
            "eta_sd",
            dist.TruncatedNormal(
                0.15 / jnp.sqrt(7.0),
                0.05 / jnp.sqrt(7.0),
                low=0,
            ),
        ),
        parameterization="state",
    )
    infection_feedback_strength = TransformedVariable(
        "inf_feedback",
        DistributionalVariable(
            "inf_feedback_raw",
            dist.LogNormal(jnp.log(50.0), jnp.log(1.5)),
        ),
        transforms=transformation.AffineTransform(loc=0, scale=-1),
    )
    infection_feedback_pmf = DeterministicPMF(
        "infection_feedback_pmf", generation_interval_pmf
    )

    ascertainment = IndependentAscertainment(
        name="ed_ascertainment",
        rate_rvs={
            "ed": LogitNormalVariable(
                name="p_ed_visit",
                median=0.005,
                scale=0.3,
            )
        },
        temporal_processes={
            "ed": WeeklyTemporalProcess(
                AR1(
                    autoreg_rv=DistributionalVariable(
                        "autoreg_p_ed_visit", dist.Beta(1, 100)
                    ),
                    innovation_sd_rv=DistributionalVariable(
                        "p_ed_visit_w_sd",
                        dist.TruncatedNormal(0.0, 0.01, low=0),
                    ),
                    parameterization="innovation",
                ),
                start_dow=MMWR_WEEK,
            )
        },
    )

    builder = PyrenewBuilder()
    builder.configure_latent(
        PopulationInfections,
        gen_int_rv=DeterministicPMF("generation_interval_pmf", generation_interval_pmf),
        I0_rv=DistributionalVariable("i0_first_obs_n_rv", dist.Beta(1, 10)),
        log_rt_time_0_rv=DistributionalVariable(
            "log_r_mu_intercept_rv",
            dist.Normal(jnp.log(1.2), jnp.log(jnp.sqrt(2.0))),
        ),
        single_rt_process=rt_process,
        infection_feedback_strength_rv=infection_feedback_strength,
        infection_feedback_pmf_rv=infection_feedback_pmf,
    )
    builder.add_ascertainment(ascertainment)
    builder.add_observation(
        PopulationCounts(
            name="ed",
            ascertainment_rate_rv=ascertainment.for_signal("ed"),
            delay_distribution_rv=DeterministicPMF("inf_to_ed", ed_delay_pmf),
            noise=NegativeBinomialNoise(
                DistributionalVariable(
                    "ed_visit_neg_bin_concentration", dist.LogNormal(4.0, 1.0)
                )
            ),
            right_truncation_rv=DeterministicPMF(
                "right_truncation_pmf", ed_right_truncation_pmf
            ),
            day_of_week_rv=TransformedVariable(
                "ed_visit_wday_effect",
                DistributionalVariable(
                    "ed_visit_wday_effect_raw",
                    dist.Dirichlet(jnp.full(7, 5.0)),
                ),
                transforms=transformation.AffineTransform(loc=0, scale=7),
            ),
        )
    )

    return builder.build()
