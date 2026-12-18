"""Build, fit, and obtain dated predictions from the selected H, E, and HE models."""

from cfa.stf.routine.pyrenew_builder.data import prepare_data
from cfa.stf.routine.pyrenew_builder.forecast_pyrenew import PyRenewPipeline
from cfa.stf.routine.pyrenew_builder.inference import FitResult, fit_and_predict
from cfa.stf.routine.pyrenew_builder.models.e_rtdaily_rw_timevary_state import (
    build_model as build_e_model,
)
from cfa.stf.routine.pyrenew_builder.models.h_rtweekly_rw_hdelay_hlookback_state import (
    build_model as build_h_model,
)
from cfa.stf.routine.pyrenew_builder.models.he_rtweekly_rw_joint_hdelay_hlookback_state import (
    build_model as build_he_model,
)
from cfa.stf.routine.pyrenew_builder.pmfs import load_pmfs
from cfa.stf.routine.pyrenew_builder.samples import (
    InvalidPredictiveCountsError,
    format_samples,
    write_samples,
)

__all__ = [
    "FitResult",
    "InvalidPredictiveCountsError",
    "PyRenewPipeline",
    "build_e_model",
    "build_h_model",
    "build_he_model",
    "fit_and_predict",
    "format_samples",
    "load_pmfs",
    "prepare_data",
    "write_samples",
]
