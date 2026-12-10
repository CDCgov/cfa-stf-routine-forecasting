"""H+E model with state-parameterized weekly Rt, time-varying hospital ascertainment and hospital adjustments."""

from __future__ import annotations

import jax.numpy as jnp
import numpyro.distributions as dist
import pyrenew.transformation as transformation
from jax.typing import ArrayLike
from pyrenew.ascertainment import JointAscertainment
from pyrenew.deterministic import DeterministicPMF
from pyrenew.latent import (
    AR1,
    PopulationInfections,
    RandomWalk,
    WeeklyTemporalProcess,
)
from pyrenew.model import MultiSignalModel, PyrenewBuilder
from pyrenew.observation import NegativeBinomialNoise, PopulationCounts
from pyrenew.randomvariable import DistributionalVariable, TransformedVariable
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
    ed_delay_pmf: ArrayLike,
    ed_right_truncation_pmf: ArrayLike,
) -> MultiSignalModel:
    """Build joint H+E with state-parameterized weekly Rt, inferred delay, and extended lookback."""
    generation_interval_pmf = validated_pmf(
        generation_interval_pmf, "generation_interval"
    )
    hospital_delay_pmf = validated_pmf(hospital_delay_pmf, "hospital_delay")
    ed_delay_pmf = validated_pmf(ed_delay_pmf, "ed_delay")
    ed_right_truncation_pmf = validated_pmf(
        ed_right_truncation_pmf, "ed_right_truncation"
    )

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

    iedr_logit_variance = 0.3**2
    ratio_log_variance = jnp.log(jnp.sqrt(2.0)) ** 2
    ascertainment = JointAscertainment(
        name="he_ascertainment",
        signals=("hospital", "ed"),
        baseline_rates=jnp.array([0.0025, 0.005]),
        covariance_matrix=jnp.array(
            [
                [iedr_logit_variance + ratio_log_variance, iedr_logit_variance],
                [iedr_logit_variance, iedr_logit_variance],
            ]
        ),
        temporal_processes={
            "hospital": WeeklyTemporalProcess(
                AR1(
                    autoreg_rv=DistributionalVariable(
                        "autoreg_p_hosp_admit", dist.Beta(1, 100)
                    ),
                    innovation_sd_rv=DistributionalVariable(
                        "p_hosp_admit_w_sd",
                        dist.TruncatedNormal(0.0, 0.01, low=0),
                    ),
                    parameterization="innovation",
                ),
                start_dow=MMWR_WEEK,
            ),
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
            ),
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
        InitializationLookbackPopulationCounts(
            name="hospital",
            ascertainment_rate_rv=ascertainment.for_signal("hospital"),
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
