"""
H model with state-parameterized weekly random-walk Rt,
constant hospital ascertainment and hospital adjustments.
"""

from __future__ import annotations

import jax.numpy as jnp
import numpyro.distributions as dist
import pyrenew.transformation as transformation
from jax.typing import ArrayLike
from pyrenew.deterministic import DeterministicPMF
from pyrenew.latent import (
    PopulationInfections,
    RandomWalk,
    WeeklyTemporalProcess,
)
from pyrenew.model import MultiSignalModel, PyrenewBuilder
from pyrenew.observation import NegativeBinomialNoise
from pyrenew.randomvariable import (
    DistributionalVariable,
    LogitNormalVariable,
    TransformedVariable,
)
from pyrenew.time import MMWR_WEEK

from cfa.stf.routine.pyrenew_builder.models.hospital import (
    HewHospitalDelay,
    InitializationLookbackPopulationCounts,
    hew_initialization_lookback_days,
)
from cfa.stf.routine.pyrenew_builder.pmfs import validated_pmf


def build_model(
    *,
    generation_interval_pmf: ArrayLike,
    hospital_delay_pmf: ArrayLike,
) -> MultiSignalModel:
    """Build H-only model with state-parameterized weekly Rt, inferred delay, and extended lookback."""
    generation_interval_pmf = validated_pmf(
        generation_interval_pmf, "generation_interval"
    )
    hospital_delay_pmf = validated_pmf(hospital_delay_pmf, "hospital_delay")

    inferred_hospital_delay = HewHospitalDelay(
        name="inf_to_hosp_admit",
        reference_pmf=hospital_delay_pmf,
        offset_loc_rv=DistributionalVariable(
            "delay_offset_loc", dist.Normal(0.75, 0.5)
        ),
        log_offset_scale_rv=DistributionalVariable(
            "delay_log_offset_scale", dist.Normal(0.0, 0.5)
        ),
    )

    rt_process = WeeklyTemporalProcess(
        RandomWalk(
            innovation_sd_rv=DistributionalVariable(
                "eta_sd", dist.TruncatedNormal(0.15, 0.05, low=0)
            ),
            parameterization="state",
        ),
        start_dow=MMWR_WEEK,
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
    builder.add_observation(
        InitializationLookbackPopulationCounts(
            name="hospital",
            ascertainment_rate_rv=LogitNormalVariable(
                name="p_h_visit",
                median=0.005,
                scale=0.3,
            ),
            delay_distribution_rv=inferred_hospital_delay,
            initialization_lookback_days=hew_initialization_lookback_days(
                inferred_hospital_delay.size()
            ),
            noise=NegativeBinomialNoise(
                DistributionalVariable(
                    "hosp_admit_neg_bin_concentration",
                    dist.LogNormal(4.0 + jnp.log(7.0), 1.5),
                )
            ),
            aggregation="weekly",
            reporting_schedule="regular",
            start_dow=MMWR_WEEK,
        )
    )

    return builder.build()
