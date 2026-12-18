"""Guards on the mechanistic NSSP state store and state fit.

These are the behaviours that would fail silently or touch published states.
The happy path is covered by the integration test.
"""

import datetime as dt
import json
import logging
import shutil
from unittest.mock import Mock

import polars as pl
import pytest
from tests.factories import (
    make_test_forecast_run,
    make_test_surveillance_inputs,
    write_test_mech_filter_state,
)

from cfa.stf.routine import forecast_pipeline
from cfa.stf.routine.AlgebraicEpiModels.mech_nssp_daily_covid import (
    fit_mech_nssp_daily_filter_state as fit_module,
)
from cfa.stf.routine.AlgebraicEpiModels.mech_nssp_daily_covid.filter_state import (
    MissingFilterStateError,
    latest_fitted_version_date,
    publish_filter_state,
    resolve_filter_state,
)
from cfa.stf.routine.AlgebraicEpiModels.mech_nssp_daily_covid.forecast_mech_nssp_daily import (
    MechNSSPDailyPipeline,
)
from cfa.stf.routine.AlgebraicEpiModels.mech_nssp_daily_covid.prep_mech_nssp_daily_data import (
    convert_to_mech_nssp_daily_json,
)
from cfa.stf.routine.data import data_access

STORE = {"loc": "CA", "disease": "covid"}
VERSION_DATE = dt.date(2024, 12, 18)


def _fitted(tmp_path, name, **kwargs):
    """A state directory as `fit_filter_state.jl` leaves it, outside the state root."""
    return write_test_mech_filter_state(tmp_path / name, **kwargs)


def test_reporting_fractions_use_calendar_days_across_observation_gaps(tmp_path):
    run = make_test_forecast_run(
        output_dir=tmp_path,
        forecast_date=VERSION_DATE,
        first_training_date=VERSION_DATE - dt.timedelta(days=4),
        last_training_date=VERSION_DATE - dt.timedelta(days=2),
        sources=("nssp",),
    )
    path = convert_to_mech_nssp_daily_json(
        forecast_run=run, reporting_delay_pmf=[0.125, 0.125, 0.25, 0.25, 0.25]
    )

    model_input = json.loads(path.read_text())
    assert model_input["dates"] == ["2024-12-14", "2024-12-16"]
    assert model_input["reporting_fractions"] == [0.75, 0.25]
    assert model_input["forecast_date"] == VERSION_DATE.isoformat()
    assert model_input["forecast_through"] == run.forecast_through.isoformat()


@pytest.mark.parametrize("lookback", [None, 0, 90])
def test_forecast_loads_history_from_the_saved_state(tmp_path, monkeypatch, lookback):
    fit_start = dt.date(2024, 5, 4)
    root = tmp_path / "states"
    write_test_mech_filter_state(root, start_date=fit_start)
    surveillance = make_test_surveillance_inputs(
        forecast_date=VERSION_DATE,
        first_training_date=fit_start,
        last_training_date=dt.date(2024, 12, 10),
        sources=("nssp",),
    )
    load = Mock(return_value=surveillance)
    monkeypatch.setattr(forecast_pipeline, "load_surveillance_inputs", load)
    pipeline = MechNSSPDailyPipeline(
        **STORE,
        filter_state_root=root,
        output_dir=tmp_path / "output",
        forecast_date=VERSION_DATE,
        n_lookback_days=lookback,
    )

    pipeline.validate_configuration()
    run = pipeline.build_forecast_run()

    assert load.call_args.kwargs["min_allowed_training_date"] == fit_start
    assert load.call_args.kwargs["max_allowed_training_date"] == dt.date(2024, 12, 17)
    assert run.forecast_window.min_allowed_training_date == fit_start
    assert pipeline.run_config()["n_lookback_days"] == lookback
    assert "saved_filter_state" not in pipeline.run_config()


def test_forecast_keeps_the_state_used_to_choose_its_window(tmp_path, monkeypatch):
    root = tmp_path / "states"
    initial = write_test_mech_filter_state(root)
    surveillance = make_test_surveillance_inputs(
        forecast_date=VERSION_DATE,
        last_training_date=dt.date(2024, 12, 10),
        sources=("nssp",),
    )

    def load(**kwargs):
        write_test_mech_filter_state(root, filter_state_date=dt.date(2024, 12, 16))
        return surveillance

    monkeypatch.setattr(forecast_pipeline, "load_surveillance_inputs", load)
    pipeline = MechNSSPDailyPipeline(
        **STORE,
        filter_state_root=root,
        output_dir=tmp_path / "output",
        forecast_date=VERSION_DATE,
        reporting_delay_pmf=[1.0],
    )
    run = pipeline.build_forecast_run()
    run.model_dir.mkdir(parents=True)

    pipeline.prepare_model_artifacts(run)

    selection = json.loads((run.model_dir / "filter_state.json").read_text())
    assert selection["filter_state_dir"] == str(initial)


def test_published_filter_state_is_never_replaced(tmp_path):
    root = tmp_path / "root"
    publish_filter_state(_fitted(tmp_path, "first"), root, **STORE)

    with pytest.raises(FileExistsError, match="never replaced"):
        publish_filter_state(_fitted(tmp_path, "again"), root, **STORE)


def test_newest_filter_state_date_is_resumed_whatever_the_publication_order(tmp_path):
    root = tmp_path / "root"
    newer = publish_filter_state(
        _fitted(tmp_path, "newer", filter_state_date=dt.date(2024, 12, 17)),
        root,
        **STORE,
    )

    # A slower fit of an older vintage finishes after a newer one.
    publish_filter_state(
        _fitted(tmp_path, "older", filter_state_date=dt.date(2024, 12, 10)),
        root,
        **STORE,
    )

    assert (
        resolve_filter_state(root, **STORE).filter_state_dir == newer.filter_state_dir
    )


def test_filter_state_fitted_to_a_later_version_is_passed_over(tmp_path):
    root = tmp_path / "root"
    older = publish_filter_state(_fitted(tmp_path, "older"), root, **STORE)
    # Fitted to the 19 December NSSP version.
    publish_filter_state(
        _fitted(tmp_path, "newer", filter_state_date=dt.date(2024, 12, 17)),
        root,
        **STORE,
    )

    resumed = resolve_filter_state(root, **STORE, forecast_date=dt.date(2024, 12, 18))
    assert resumed.filter_state_dir == older.filter_state_dir
    with pytest.raises(MissingFilterStateError, match="2024-12-11"):
        resolve_filter_state(root, **STORE, forecast_date=dt.date(2024, 12, 11))


def test_interrupted_publication_is_unseen_and_redone(tmp_path):
    root = tmp_path / "root"
    published = publish_filter_state(_fitted(tmp_path, "first"), root, **STORE)
    interrupted = _fitted(tmp_path, "next", filter_state_date=dt.date(2024, 12, 17))
    # The copy stopped before the manifest, the last file, was written.
    partial = published.filter_state_dir.parents[1] / "2024-12-17" / "CA"
    partial.mkdir(parents=True)
    (partial / "particles.parquet").touch()

    # The forecast and the "already fitted?" check agree that it is not there ...
    assert (
        resolve_filter_state(root, **STORE).filter_state_dir
        == published.filter_state_dir
    )
    assert latest_fitted_version_date(root, **STORE) == published.version_date
    # ... and the retry completes it.
    assert publish_filter_state(interrupted, root, **STORE).filter_state_dir == partial
    assert resolve_filter_state(root, **STORE).filter_state_dir == partial


def test_unfitted_location_is_told_apart_from_an_empty_filter_state_root(tmp_path):
    write_test_mech_filter_state(tmp_path, loc="NY")

    # The Dagster asset skips a location that was never fitted ...
    with pytest.raises(MissingFilterStateError):
        resolve_filter_state(tmp_path, **STORE)
    # ... but a root with no states at all must stop the run.
    with pytest.raises(FileNotFoundError) as error:
        resolve_filter_state(tmp_path / "unpublished", **STORE)
    assert not isinstance(error.value, MissingFilterStateError)


@pytest.fixture
def julia_fit(monkeypatch, tmp_path):
    """A feed whose latest version is dated Dec 18, and a stand-in for the Julia fit."""
    counts = pl.DataFrame(
        {"date": [VERSION_DATE - dt.timedelta(days=age) for age in range(352, 0, -1)]}
    ).with_columns(
        pl.lit("CA").alias("state_abb"),
        pl.lit("observed_ed_visits").alias(".variable"),
        pl.lit(50.0).alias(".value"),
        pl.lit("daily").alias("resolution"),
    )

    def load_nssp(*, forecast_date, **kwargs):
        return data_access.NSSPData(
            data=counts,
            freshness=data_access.nssp_freshness(
                selected_version_date=VERSION_DATE, forecast_date=forecast_date
            ),
            resolution="daily",
        )

    def fit(counts_path, filter_state_dir, **kwargs):
        shutil.copytree(
            _fitted(tmp_path, "fit", version_date=kwargs["version_date"]),
            filter_state_dir,
        )

    fit = Mock(side_effect=fit)
    monkeypatch.setattr(data_access, "_load_dataops_nssp", load_nssp)
    monkeypatch.setattr(
        fit_module, "get_nnh_right_truncation_pmf", Mock(return_value=[0.25, 0.5, 0.25])
    )
    monkeypatch.setattr(fit_module, "run_mech_nssp_daily_filter_state_fit", fit)
    return fit


@pytest.mark.parametrize("fail_on_stale_data", [False, True])
def test_filter_state_is_fitted_to_the_version_found_when_the_feed_is_behind(
    julia_fit, tmp_path, fail_on_stale_data
):
    def fit_for_the_next_day():
        return fit_module.main(
            disease="covid",
            loc="CA",
            version_date=VERSION_DATE + dt.timedelta(days=1),
            filter_state_root=tmp_path / "root",
            fail_on_stale_data=fail_on_stale_data,
            logger=logging.getLogger("test-mech-nssp-daily"),
        )

    if fail_on_stale_data:
        with pytest.raises(RuntimeError, match="Stale input data"):
            fit_for_the_next_day()
        julia_fit.assert_not_called()
    else:
        state = fit_for_the_next_day()
        # A day with no data must not be assimilated as if it were a settled gap.
        assert julia_fit.call_args.kwargs["version_date"] == VERSION_DATE
        assert state.version_date == VERSION_DATE
