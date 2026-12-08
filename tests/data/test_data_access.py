import calendar
import datetime as dt
import logging

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from cfa.stf.routine.data import data_access


def _freshness(source: str) -> data_access.DataFreshness:
    forecast_date = dt.date(2026, 1, 7)
    return data_access.DataFreshness(
        source=source,
        selected_version_date=forecast_date,
        forecast_date=forecast_date,
        is_stale=False,
        reason="Test data",
    )


@pytest.mark.parametrize(
    ("resolution", "expected_step_size"),
    [("daily", 1), ("epiweekly", 7)],
)
def test_forecast_source_data_resolves_step_size(resolution, expected_step_size):
    source = data_access.NSSPData(
        data=pl.DataFrame({"resolution": [resolution, resolution]}),
        freshness=_freshness("nssp"),
        resolution=resolution,
    )

    assert source.resolution == resolution
    assert source.step_size == expected_step_size


def test_forecast_source_data_derives_training_dates_from_observations():
    source = data_access.NSSPData(
        data=pl.DataFrame(
            {
                "date": [
                    dt.date(2026, 1, 3),
                    dt.date(2026, 1, 4),
                    dt.date(2026, 1, 5),
                ],
                "data_type": ["train", "train", "eval"],
            }
        ),
        freshness=_freshness("nssp"),
        resolution="daily",
    )

    assert source.first_training_date == dt.date(2026, 1, 3)
    assert source.last_training_date == dt.date(2026, 1, 4)


def test_forecast_source_data_rejects_unsupported_resolution():
    with pytest.raises(ValueError, match="Unsupported NSSPData resolution"):
        data_access.NSSPData(
            data=pl.DataFrame(),
            freshness=_freshness("nssp"),
            resolution="monthly",
        )


def test_load_dataops_nssp_returns_normalized_source(monkeypatch):
    calls = {}
    source_data = pl.DataFrame(
        {
            "date": [
                dt.date(2026, 1, 8),
                dt.date(2026, 1, 8),
                dt.date(2026, 1, 7),
                dt.date(2026, 1, 7),
                dt.date(2026, 1, 6),
                dt.date(2026, 1, 6),
            ],
            "state_abb": ["CA"] * 6,
            "disease": [
                "covid",
                "total",
                "total",
                "covid",
                "total",
                "covid",
            ],
            "target_type": ["inc ed visits"] * 6,
            "value": [12, 120, 100, 10, 130, 13],
            "exclude": [False] * 4 + [True] * 2,
        }
    )
    monkeypatch.setattr(
        data_access,
        "resolve_latest_nssp_version",
        lambda: dt.datetime(2026, 1, 8, 12),
    )
    monkeypatch.setattr(
        data_access,
        "get_nssp",
        lambda **kwargs: calls.update(kwargs) or source_data,
    )

    result = data_access._load_dataops_nssp(
        loc_abb="CA",
        disease="covid",
        min_allowed_training_date=dt.date(2025, 12, 1),
        max_allowed_training_date=dt.date(2026, 1, 7),
        forecast_date=dt.date(2026, 1, 8),
    )

    expected = pl.DataFrame(
        {
            "date": [dt.date(2026, 1, 7)] * 2,
            ".variable": ["observed_ed_visits", "other_ed_visits"],
            ".value": [10, 90],
            "data_type": ["train"] * 2,
            "resolution": ["daily"] * 2,
        }
    )
    assert_frame_equal(
        result.data.select(
            "date",
            ".variable",
            ".value",
            "data_type",
            "resolution",
        ),
        expected,
    )
    assert result.freshness.selected_version_date == dt.date(2026, 1, 8)
    assert result.first_training_date == dt.date(2026, 1, 7)
    assert not result.freshness.is_stale
    assert calls == {
        "disease": ["covid", "total"],
        "state_abb": "CA",
        "dataset": "comprehensive",
        "as_of": dt.datetime(2026, 1, 8, 12),
        "start_date": dt.date(2025, 12, 1),
        "lazy": False,
        "get_exclusions": True,
    }


def test_normalize_nssp_data_requires_one_non_total_disease():
    source_data = pl.DataFrame(
        {
            "date": [dt.date(2026, 1, 7)] * 3,
            "state_abb": ["CA"] * 3,
            "disease": ["covid", "flu", "total"],
            "value": [10, 8, 100],
            "exclude": [False] * 3,
        }
    )

    with pytest.raises(ValueError, match="exactly one non-total NSSP disease"):
        data_access._normalize_nssp_data(
            source_data,
            max_allowed_training_date=dt.date(2026, 1, 7),
        )


def test_normalize_nssp_uses_location_specific_review_flags():
    date = dt.date(2026, 1, 7)
    source = pl.DataFrame(
        {
            "date": [date] * 4,
            "state_abb": ["CA", "CA", "GA", "GA"],
            "disease": ["covid", "total"] * 2,
            "value": [12, 120, 10, 110],
            "exclude": [True, True, False, False],
        }
    )
    data = data_access._normalize_nssp_data(source, max_allowed_training_date=date)
    assert data.select("state_abb", ".variable", ".value").rows() == [
        ("GA", "observed_ed_visits", 10),
        ("GA", "other_ed_visits", 100),
    ]


def test_normalize_nssp_reports_when_all_observations_are_flagged():
    date = dt.date(2026, 1, 7)
    source = pl.DataFrame(
        {
            "date": [date] * 2,
            "state_abb": ["CA"] * 2,
            "disease": ["covid", "total"],
            "value": [12, 120],
            "exclude": [True] * 2,
        }
    )
    with pytest.raises(ValueError, match="No NSSP observations remain"):
        data_access._normalize_nssp_data(source, max_allowed_training_date=date)


def test_load_dataops_nssp_all_history_passes_minimum_start_date(monkeypatch):
    calls = {}
    source_data = pl.DataFrame(
        {
            "date": [dt.date(2020, 1, 1)] * 2,
            "state_abb": ["CA"] * 2,
            "disease": ["covid", "total"],
            "target_type": ["inc ed visits"] * 2,
            "value": [10, 100],
            "exclude": [False] * 2,
        }
    )
    monkeypatch.setattr(
        data_access,
        "resolve_latest_nssp_version",
        lambda: dt.datetime(2026, 1, 8, 12),
    )
    monkeypatch.setattr(
        data_access,
        "get_nssp",
        lambda **kwargs: calls.update(kwargs) or source_data,
    )

    result = data_access._load_dataops_nssp(
        loc_abb="CA",
        disease="covid",
        min_allowed_training_date=dt.date.min,
        max_allowed_training_date=dt.date(2026, 1, 7),
        forecast_date=dt.date(2026, 1, 8),
    )

    assert result.first_training_date == dt.date(2020, 1, 1)
    assert calls["start_date"] == dt.date.min


def test_load_dataops_nhsn_returns_normalized_source(monkeypatch):
    calls = {}
    source_data = pl.DataFrame(
        {
            "date": [
                dt.date(2025, 12, 27),
                dt.date(2026, 1, 10),
                dt.date(2026, 1, 1),
                dt.date(2026, 1, 7),
            ],
            "state_abb": ["CA"] * 4,
            "disease": ["covid"] * 4,
            "target_type": ["wk inc hosp"] * 4,
            "value": [3, 6, 4, 5],
        }
    )
    monkeypatch.setattr(
        data_access,
        "resolve_latest_nhsn_release",
        lambda: (True, dt.datetime(2026, 1, 8, 8)),
    )
    monkeypatch.setattr(
        data_access,
        "get_nhsn_hrd",
        lambda **kwargs: calls.update(kwargs) or source_data,
    )

    result = data_access._load_dataops_nhsn(
        disease="covid",
        loc_abb="CA",
        min_allowed_training_date=dt.date(2026, 1, 1),
        max_allowed_training_date=dt.date(2026, 1, 7),
        forecast_date=dt.date(2026, 1, 8),
    )

    assert result.prelim
    expected = pl.DataFrame(
        {
            "date": [
                dt.date(2026, 1, 1),
                dt.date(2026, 1, 7),
            ],
            "state_abb": ["CA"] * 2,
            "value": [4, 5],
            "data_type": ["train"] * 2,
            "resolution": ["epiweekly"] * 2,
        }
    )
    assert_frame_equal(result.data, expected)
    assert result.resolution == "epiweekly"
    assert result.step_size == 7
    assert result.freshness.selected_version_date == dt.date(2026, 1, 8)
    assert not result.freshness.is_stale
    assert calls == {
        "disease": "covid",
        "state_abb": "CA",
        "prelim": True,
        "as_of": dt.datetime(2026, 1, 8, 8),
        "start_date": dt.date(2026, 1, 1),
        "lazy": False,
    }


def test_load_dataops_nhsn_all_history_uses_minimum_lower_bound(monkeypatch):
    calls = {}
    source_data = pl.DataFrame(
        {
            "date": [dt.date(2020, 1, 4), dt.date(2026, 1, 10)],
            "state_abb": ["CA"] * 2,
            "disease": ["covid"] * 2,
            "target_type": ["wk inc hosp"] * 2,
            "value": [3, 6],
        }
    )
    monkeypatch.setattr(
        data_access,
        "resolve_latest_nhsn_release",
        lambda: (True, dt.datetime(2026, 1, 8, 8)),
    )
    monkeypatch.setattr(
        data_access,
        "get_nhsn_hrd",
        lambda **kwargs: calls.update(kwargs) or source_data,
    )

    result = data_access._load_dataops_nhsn(
        disease="covid",
        loc_abb="CA",
        min_allowed_training_date=dt.date.min,
        max_allowed_training_date=dt.date(2026, 1, 7),
        forecast_date=dt.date(2026, 1, 8),
    )

    assert result.first_training_date == dt.date(2020, 1, 4)
    assert result.data.get_column("date").to_list() == [dt.date(2020, 1, 4)]
    assert calls["start_date"] == dt.date.min


@pytest.mark.parametrize("source_name", ["nssp", "nhsn"])
def test_surveillance_inputs_allows_one_source(source_name):
    source = (
        data_access.NSSPData(
            data=pl.DataFrame(),
            freshness=_freshness("nssp"),
            resolution="daily",
        )
        if source_name == "nssp"
        else data_access.NHSNData(
            data=pl.DataFrame(),
            freshness=_freshness("nhsn"),
            prelim=False,
        )
    )
    surveillance = data_access.SurveillanceInputs(
        loc_pop=39_000_000,
        nssp=source if source_name == "nssp" else None,
        nhsn=source if source_name == "nhsn" else None,
    )

    assert surveillance.sources == (source,)
    assert surveillance.freshness == (source.freshness,)
    assert not surveillance.is_stale


def test_surveillance_inputs_requires_at_least_one_source():
    with pytest.raises(ValueError, match="at least one data source"):
        data_access.SurveillanceInputs(
            loc_pop=39_000_000,
        )


def test_nssp_freshness_requires_forecast_date_match():
    fresh = data_access.nssp_freshness(
        selected_version_date=dt.date(2026, 1, 7),
        forecast_date=dt.date(2026, 1, 7),
    )
    stale = data_access.nssp_freshness(
        selected_version_date=dt.date(2026, 1, 6),
        forecast_date=dt.date(2026, 1, 7),
    )

    assert not fresh.is_stale
    assert stale.is_stale
    assert "does not match run date" in stale.reason


@pytest.mark.parametrize(
    ("forecast_date", "expected_weekday"),
    [
        pytest.param(
            dt.date(2026, 1, 7),
            calendar.WEDNESDAY,
            id="wednesday",
        ),
        pytest.param(
            dt.date(2026, 1, 9),
            calendar.FRIDAY,
            id="friday",
        ),
    ],
)
def test_nhsn_freshness_is_strict_on_wednesday_and_friday(
    forecast_date,
    expected_weekday,
):
    assert forecast_date.weekday() == expected_weekday

    stale = data_access.nhsn_freshness(
        selected_version_date=forecast_date - dt.timedelta(days=1),
        forecast_date=forecast_date,
    )
    fresh = data_access.nhsn_freshness(
        selected_version_date=forecast_date,
        forecast_date=forecast_date,
    )

    assert stale.is_stale
    assert not fresh.is_stale


def test_nhsn_freshness_allows_less_than_one_week_on_other_days():
    fresh = data_access.nhsn_freshness(
        selected_version_date=dt.date(2026, 1, 5),
        forecast_date=dt.date(2026, 1, 8),
    )
    stale = data_access.nhsn_freshness(
        selected_version_date=dt.date(2026, 1, 1),
        forecast_date=dt.date(2026, 1, 8),
    )

    assert not fresh.is_stale
    assert stale.is_stale


def test_apply_freshness_policy_logs_versions_and_warns_or_raises(caplog):
    stale = data_access.nssp_freshness(
        selected_version_date=dt.date(2026, 1, 6),
        forecast_date=dt.date(2026, 1, 7),
    )
    fresh = data_access.nhsn_freshness(
        selected_version_date=dt.date(2026, 1, 7),
        forecast_date=dt.date(2026, 1, 7),
    )
    logger = logging.getLogger("test-data-access")

    with caplog.at_level(logging.INFO):
        data_access.apply_freshness_policy(
            (stale, fresh),
            fail_on_stale_data=False,
            logger=logger,
        )
    assert "source=nssp version=2026-01-06 forecast_date=2026-01-07 status=stale" in (
        caplog.text
    )
    assert "source=nhsn version=2026-01-07 forecast_date=2026-01-07 status=fresh" in (
        caplog.text
    )
    assert "Stale input data" in caplog.text

    with pytest.raises(RuntimeError, match="Stale input data"):
        data_access.apply_freshness_policy(
            (stale,),
            fail_on_stale_data=True,
            logger=logger,
        )


@pytest.mark.parametrize("version", [None, "latest"])
def test_resolve_latest_nssp_version_requires_datetime(monkeypatch, version):
    monkeypatch.setattr(data_access, "resolve_nssp_version", lambda **kwargs: version)
    with pytest.raises(ValueError, match="No dated comprehensive NSSP gold version"):
        data_access.resolve_latest_nssp_version()


@pytest.mark.parametrize("version", [None, "latest"])
@pytest.mark.parametrize("invalid_prelim", [True, False])
def test_resolve_latest_nhsn_release_requires_datetime(
    monkeypatch, version, invalid_prelim
):
    monkeypatch.setattr(
        data_access,
        "resolve_nhsn_hrd_version",
        lambda *, prelim: (
            version if prelim == invalid_prelim else dt.datetime(2026, 1, 8)
        ),
    )
    with pytest.raises(ValueError, match="No dated NHSN"):
        data_access.resolve_latest_nhsn_release()


def test_resolve_latest_nhsn_release_uses_newer_preliminary_version(monkeypatch):
    versions = iter([dt.datetime(2026, 1, 8, 8), dt.datetime(2026, 1, 7, 10)])
    calls = []
    monkeypatch.setattr(
        data_access,
        "resolve_nhsn_hrd_version",
        lambda **kwargs: calls.append(kwargs) or next(versions),
    )

    prelim, selected_version = data_access.resolve_latest_nhsn_release()

    assert prelim
    assert selected_version == dt.datetime(2026, 1, 8, 8)
    assert calls == [
        {"prelim": True},
        {"prelim": False},
    ]


def test_resolve_latest_nhsn_release_uses_newer_final_version(monkeypatch):
    versions = iter([dt.datetime(2026, 1, 7, 10), dt.datetime(2026, 1, 8, 8)])
    monkeypatch.setattr(
        data_access,
        "resolve_nhsn_hrd_version",
        lambda **kwargs: next(versions),
    )

    prelim, selected_version = data_access.resolve_latest_nhsn_release()

    assert not prelim
    assert selected_version == dt.datetime(2026, 1, 8, 8)


def test_load_surveillance_inputs_uses_dataops_loaders(monkeypatch):
    calls = {}
    forecast_date = dt.date(2026, 1, 8)

    def freshness(source):
        return data_access.DataFreshness(
            source=source,
            selected_version_date=forecast_date,
            forecast_date=forecast_date,
            is_stale=False,
            reason="Test data",
        )

    nssp = data_access.NSSPData(
        data=pl.DataFrame(
            {
                "date": [dt.date(2026, 1, 8)] * 2,
                "state_abb": ["CA"] * 2,
                ".variable": ["observed_ed_visits", "other_ed_visits"],
                ".value": [10, 90],
                "data_type": ["train"] * 2,
                "resolution": ["daily"] * 2,
            }
        ),
        freshness=freshness("nssp"),
        resolution="daily",
    )
    nhsn = data_access.NHSNData(
        data=pl.DataFrame(
            {
                "date": [dt.date(2026, 1, 3)],
                "state_abb": ["CA"],
                "value": [5],
                "data_type": ["train"],
                "resolution": ["epiweekly"],
            }
        ),
        freshness=freshness("nhsn"),
        prelim=True,
    )

    def fake_load_nssp(**kwargs):
        calls["nssp"] = kwargs
        return nssp

    def fake_load_nhsn(**kwargs):
        calls["nhsn"] = kwargs
        return nhsn

    monkeypatch.setattr(data_access, "_load_dataops_nssp", fake_load_nssp)
    monkeypatch.setattr(data_access, "_load_dataops_nhsn", fake_load_nhsn)
    monkeypatch.setattr(
        data_access,
        "get_us_loc_pop_tbl",
        lambda: pl.DataFrame({"abbr": ["CA"], "population": [39_000_000]}),
    )

    surveillance = data_access.load_surveillance_inputs(
        disease="covid",
        loc_abb="CA",
        forecast_date=forecast_date,
        min_allowed_training_date=dt.date(2025, 12, 1),
        max_allowed_training_date=dt.date(2026, 1, 7),
        sources={"nssp", "nhsn"},
    )

    assert surveillance.loc_pop == 39_000_000
    expected_nssp = pl.DataFrame(
        {
            ".variable": ["observed_ed_visits", "other_ed_visits"],
            ".value": [10, 90],
            "data_type": ["train"] * 2,
            "resolution": ["daily"] * 2,
        }
    )
    assert_frame_equal(
        surveillance.nssp.data.select(
            ".variable",
            ".value",
            "data_type",
            "resolution",
        ),
        expected_nssp,
    )
    expected_nhsn = pl.DataFrame(
        {
            "data_type": ["train"],
            "resolution": ["epiweekly"],
        }
    )
    assert_frame_equal(
        surveillance.nhsn.data.select("data_type", "resolution"),
        expected_nhsn,
    )
    assert surveillance.nhsn.prelim
    assert all(
        isinstance(source, data_access.ForecastSourceData)
        for source in surveillance.sources
    )
    assert surveillance.freshness == (
        surveillance.nssp.freshness,
        surveillance.nhsn.freshness,
    )
    assert not surveillance.is_stale
    assert calls["nssp"] == {
        "loc_abb": "CA",
        "disease": "covid",
        "min_allowed_training_date": dt.date(2025, 12, 1),
        "max_allowed_training_date": dt.date(2026, 1, 7),
        "forecast_date": forecast_date,
    }
    assert calls["nhsn"] == {
        "disease": "covid",
        "loc_abb": "CA",
        "min_allowed_training_date": dt.date(2025, 12, 1),
        "max_allowed_training_date": dt.date(2026, 1, 7),
        "forecast_date": forecast_date,
    }


def test_load_surveillance_inputs_stores_aggregated_nssp_data(monkeypatch):
    nssp = data_access.NSSPData(
        data=pl.DataFrame(
            {
                "date": [dt.date(2026, 1, 8)] * 2,
                "state_abb": ["CA"] * 2,
                ".variable": ["observed_ed_visits", "other_ed_visits"],
                ".value": [10, 90],
                "data_type": ["train"] * 2,
                "resolution": ["daily"] * 2,
            }
        ),
        freshness=_freshness("nssp"),
        resolution="daily",
    )
    prepared_nssp_data = nssp.data.with_columns(resolution=pl.lit("epiweekly"))

    def aggregate(data):
        assert data is nssp.data
        return prepared_nssp_data

    monkeypatch.setattr(data_access, "_load_dataops_nssp", lambda **kwargs: nssp)
    monkeypatch.setattr(data_access, "aggregate_nssp_to_epiweekly", aggregate)
    monkeypatch.setattr(
        data_access,
        "get_us_loc_pop_tbl",
        lambda: pl.DataFrame({"abbr": ["CA"], "population": [39_000_000]}),
    )

    surveillance = data_access.load_surveillance_inputs(
        disease="covid",
        loc_abb="CA",
        forecast_date=dt.date(2026, 1, 8),
        min_allowed_training_date=dt.date(2025, 12, 1),
        max_allowed_training_date=dt.date(2026, 1, 7),
        sources={"nssp"},
        ed_visit_input_resolution="epiweekly",
    )

    assert surveillance.nssp.data is prepared_nssp_data
    assert surveillance.nssp.resolution == "epiweekly"
    assert surveillance.nssp.step_size == 7
    assert surveillance.nssp.freshness is nssp.freshness
    assert surveillance.nssp is not nssp


@pytest.mark.parametrize("requested_source", ["nssp", "nhsn"])
def test_load_surveillance_inputs_only_loads_requested_source(
    monkeypatch,
    requested_source,
):
    nssp = data_access.NSSPData(
        data=pl.DataFrame(
            {
                "date": [dt.date(2026, 1, 8)] * 2,
                "state_abb": ["CA"] * 2,
                ".variable": ["observed_ed_visits", "other_ed_visits"],
                ".value": [10, 90],
                "data_type": ["train"] * 2,
                "resolution": ["daily"] * 2,
            }
        ),
        freshness=_freshness("nssp"),
        resolution="daily",
    )
    nhsn = data_access.NHSNData(
        data=pl.DataFrame(
            {
                "date": [dt.date(2026, 1, 3)],
                "state_abb": ["CA"],
                "value": [5],
                "data_type": ["train"],
                "resolution": ["epiweekly"],
            }
        ),
        freshness=_freshness("nhsn"),
        prelim=True,
    )

    def fail_if_called(**kwargs):
        raise AssertionError(f"Excluded source loader called with {kwargs}")

    if requested_source == "nssp":
        monkeypatch.setattr(
            data_access,
            "_load_dataops_nssp",
            lambda **kwargs: nssp,
        )
        monkeypatch.setattr(data_access, "_load_dataops_nhsn", fail_if_called)
    else:
        monkeypatch.setattr(data_access, "_load_dataops_nssp", fail_if_called)
        monkeypatch.setattr(
            data_access,
            "_load_dataops_nhsn",
            lambda **kwargs: nhsn,
        )
    monkeypatch.setattr(
        data_access,
        "get_us_loc_pop_tbl",
        lambda: pl.DataFrame({"abbr": ["CA"], "population": [39_000_000]}),
    )

    surveillance = data_access.load_surveillance_inputs(
        disease="covid",
        loc_abb="CA",
        forecast_date=dt.date(2026, 1, 8),
        min_allowed_training_date=dt.date(2025, 12, 1),
        max_allowed_training_date=dt.date(2026, 1, 7),
        sources={requested_source},
        fail_on_stale_data=True,
    )

    assert (surveillance.nssp is not None) == (requested_source == "nssp")
    assert (surveillance.nhsn is not None) == (requested_source == "nhsn")
    assert tuple(record.source for record in surveillance.freshness) == (
        requested_source,
    )


@pytest.mark.parametrize(
    ("sources", "message"),
    [
        pytest.param(set(), "At least one", id="empty"),
        pytest.param({"nwss"}, "Unknown forecast data source", id="unknown"),
    ],
)
def test_load_surveillance_inputs_rejects_invalid_sources(sources, message):
    with pytest.raises(ValueError, match=message):
        data_access.load_surveillance_inputs(
            disease="covid",
            loc_abb="CA",
            forecast_date=dt.date(2026, 1, 8),
            min_allowed_training_date=dt.date(2025, 12, 1),
            max_allowed_training_date=dt.date(2026, 1, 7),
            sources=sources,
        )
