"""Ensure the new constructors receive the former HEW PMFs and vintage rules."""

from datetime import date
from unittest.mock import Mock

import numpy as np
import pytest

from cfa.stf.routine.pyrenew_builder import pmfs


@pytest.mark.parametrize("variant", ["he", "h", "e"])
def test_legacy_pmf_sources_and_normalization(monkeypatch, variant):
    generation = Mock(return_value=[0.1, 0.3, 0.4, 0.2])
    delay = Mock(return_value=[0.2, 0.2, 0.4, 0.2])
    reporting = Mock(return_value=[0.1, 0.2, 0.7])
    monkeypatch.setattr(pmfs, "get_nnh_generation_interval_pmf", generation)
    monkeypatch.setattr(pmfs, "get_nnh_delay_pmf", delay)
    monkeypatch.setattr(pmfs, "get_nnh_right_truncation_pmf", reporting)
    vintage = date(2024, 12, 16)
    result = pmfs.load_pmfs(
        variant=variant, disease="covid", location="CA", forecast_date=vintage
    )
    generation.assert_called_once_with(disease="covid", as_of=vintage)
    delay.assert_called_once_with(disease="covid", as_of=vintage)
    np.testing.assert_allclose(
        result["generation_interval_pmf"], generation.return_value
    )
    if variant in {"h", "he"}:
        np.testing.assert_allclose(result["hospital_delay_pmf"], [0, 0.25, 0.5, 0.25])
    if variant in {"e", "he"}:
        np.testing.assert_allclose(result["ed_delay_pmf"], [0, 0.25, 0.5, 0.25])
        np.testing.assert_allclose(
            result["ed_right_truncation_pmf"], reporting.return_value
        )
        reporting.assert_called_once_with(
            state_abb="CA", disease="covid", as_of=vintage, reference_date=vintage
        )
    else:
        reporting.assert_not_called()


@pytest.mark.parametrize(
    "values", [[], [[1.0]], [0.2, 0.3], [-0.1, 1.1], [np.nan], [np.inf]]
)
def test_invalid_pmfs(values):
    with pytest.raises(ValueError, match="PMF"):
        pmfs.validated_pmf(values, "test")
