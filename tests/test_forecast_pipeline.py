import datetime as dt
import logging
from dataclasses import replace
from unittest.mock import patch
from uuid import UUID

import polars as pl
import pytest

from cfa.stf.routine.forecast_pipeline import ForecastPipeline
from cfa.stf.routine.forecast_run import ForecastRun
from cfa.stf.routine.forecast_window import ForecastWindow
from cfa.stf.routine.run_storage import mark_fit_complete
from tests.factories import make_test_forecast_run, make_test_surveillance_inputs


class TestPipeline(ForecastPipeline):
    __test__ = False

    def __init__(
        self,
        *,
        events=None,
        ed_visit_input_resolution="daily",
        minimum_reporting_age_days=1,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.events = events if events is not None else []
        self._ed_visit_input_resolution = ed_visit_input_resolution
        self._minimum_reporting_age_days = minimum_reporting_age_days

    @property
    def model_name(self):
        return "test_model"

    @property
    def sources(self):
        return {"nssp"}

    @property
    def ed_visit_input_resolution(self):
        return self._ed_visit_input_resolution

    @property
    def minimum_reporting_age_days(self):
        return self._minimum_reporting_age_days

    def validate_configuration(self):
        self.events.append("validate")

    def prepare_model_artifacts(self, run):
        self.events.append("prepare_artifacts")

    def run_model(self, run):
        self.events.append("run_model")


def _pipeline(
    tmp_path,
    *,
    events=None,
    fail_on_stale_data=False,
    ed_visit_input_resolution="daily",
    minimum_reporting_age_days=1,
    n_lookback_days=90,
):
    return TestPipeline(
        disease="covid",
        loc="CA",
        output_dir=tmp_path,
        n_lookback_days=n_lookback_days,
        forecast_date=dt.date(2024, 12, 20),
        fail_on_stale_data=fail_on_stale_data,
        logger=logging.getLogger("test-forecast-pipeline"),
        events=events,
        ed_visit_input_resolution=ed_visit_input_resolution,
        minimum_reporting_age_days=minimum_reporting_age_days,
    )


def test_build_forecast_run_loads_inputs_and_constructs_canonical_state(
    monkeypatch, tmp_path
):
    from cfa.stf.routine import forecast_pipeline as pipeline_module

    surveillance = make_test_surveillance_inputs(
        first_training_date=dt.date(2024, 9, 22),
        last_training_date=dt.date(2024, 12, 18),
        sources={"nssp"},
    )
    calls = {}

    def load(**kwargs):
        calls["load"] = kwargs
        return surveillance

    monkeypatch.setattr(pipeline_module, "load_surveillance_inputs", load)

    pipeline = _pipeline(
        tmp_path,
        fail_on_stale_data=True,
        ed_visit_input_resolution="epiweekly",
    )
    run = pipeline.build_forecast_run()

    assert run == ForecastRun(
        disease="covid",
        loc="CA",
        forecast_window=ForecastWindow(
            forecast_date=dt.date(2024, 12, 20),
            n_lookback_days=90,
        ),
        model_name="test_model",
        output_dir=pipeline.output_dir,
        surveillance=surveillance,
    )
    assert calls["load"]["sources"] == {"nssp"}
    assert calls["load"]["min_allowed_training_date"] == dt.date(2024, 9, 21)
    assert calls["load"]["max_allowed_training_date"] == dt.date(2024, 12, 19)
    assert calls["load"]["ed_visit_input_resolution"] == "epiweekly"
    assert calls["load"]["fail_on_stale_data"] is True
    assert run.model_batch_dir == pipeline.output_dir
    assert run.model_run_dir == run.model_batch_dir / "CA" / "covid"
    assert run.model_dir == run.model_run_dir / "test_model"
    assert run.data_dir == run.model_dir / "data"
    assert run.first_training_date == dt.date(2024, 9, 22)
    assert run.nssp is surveillance.nssp
    assert run.freshness == surveillance.freshness
    assert run.right_truncation_offset == 1
    assert run.forecast_through == dt.date(2025, 1, 11)
    assert run.n_forecast_days == 24


def test_build_forecast_run_loads_all_supported_history(monkeypatch, tmp_path):
    from cfa.stf.routine import forecast_pipeline as pipeline_module

    calls = {}

    def load(**kwargs):
        calls.update(kwargs)
        return make_test_surveillance_inputs(
            first_training_date=dt.date(2022, 3, 1),
            last_training_date=kwargs["max_allowed_training_date"],
            sources={"nssp"},
        )

    monkeypatch.setattr(pipeline_module, "load_surveillance_inputs", load)

    run = _pipeline(
        tmp_path,
        n_lookback_days=None,
        minimum_reporting_age_days=4,
    ).build_forecast_run()

    assert calls["min_allowed_training_date"] == dt.date(2022, 3, 1)
    assert run.first_training_date == dt.date(2022, 3, 1)
    assert run.forecast_window.minimum_reporting_age_days == 4
    assert run.model_batch_dir.parent == tmp_path


@pytest.mark.parametrize(
    ("forecast_date", "expected", "expected_days"),
    [
        (dt.date(2026, 9, 2), dt.date(2026, 9, 26), 25),
        (dt.date(2026, 9, 3), dt.date(2026, 9, 26), 24),
        (dt.date(2026, 9, 4), dt.date(2026, 9, 26), 23),
        (dt.date(2026, 9, 5), dt.date(2026, 9, 26), 22),
        (dt.date(2026, 9, 6), dt.date(2026, 10, 3), 28),
        (dt.date(2026, 9, 7), dt.date(2026, 10, 3), 27),
        (dt.date(2026, 9, 8), dt.date(2026, 10, 3), 26),
        (dt.date(2026, 9, 9), dt.date(2026, 10, 3), 25),
    ],
)
def test_forecast_run_forecast_through(
    tmp_path, forecast_date, expected, expected_days
):
    run = make_test_forecast_run(output_dir=tmp_path, forecast_date=forecast_date)

    assert run.forecast_through == expected
    assert run.n_forecast_days == expected_days


def test_reporting_maturity_limits_training_without_moving_forecast_horizon(
    monkeypatch, tmp_path
):
    from cfa.stf.routine import forecast_pipeline as pipeline_module

    def load(**kwargs):
        return make_test_surveillance_inputs(
            first_training_date=kwargs["min_allowed_training_date"],
            last_training_date=kwargs["max_allowed_training_date"],
            sources={"nssp"},
        )

    monkeypatch.setattr(pipeline_module, "load_surveillance_inputs", load)

    baseline_run = _pipeline(tmp_path).build_forecast_run()
    constrained_run = _pipeline(
        tmp_path,
        minimum_reporting_age_days=4,
    ).build_forecast_run()

    assert baseline_run.first_training_date == constrained_run.first_training_date
    assert baseline_run.last_training_date == dt.date(2024, 12, 19)
    assert constrained_run.last_training_date == dt.date(2024, 12, 16)
    assert baseline_run.forecast_through == constrained_run.forecast_through
    assert constrained_run.right_truncation_offset == 3


@pytest.mark.parametrize("failure_stage", [None, "postprocess"])
def test_execute_runs_lifecycle_and_completes_only_after_publication(
    monkeypatch, tmp_path, caplog, failure_stage
):
    from cfa.stf.routine import forecast_pipeline as pipeline_module

    events = []
    pipeline = _pipeline(
        tmp_path,
        events=events,
    )
    run = make_test_forecast_run(
        output_dir=tmp_path,
        sources={"nssp"},
    )
    run.model_dir.mkdir(parents=True)
    marker = run.model_dir / "_COMPLETE"
    mark_fit_complete(run.model_dir)
    previous_publication = marker.read_text()

    monkeypatch.setattr(
        pipeline,
        "build_forecast_run",
        lambda: events.append("build_run") or run,
    )
    serialize_kwargs = {}

    def serialize(*, forecast_run, logger):
        assert not marker.exists()
        serialize_kwargs.update(
            forecast_run=forecast_run,
            logger=logger,
        )
        events.append("serialize")

    monkeypatch.setattr(pipeline_module, "serialize_data", serialize)

    def publish(stage):
        assert not marker.exists()
        events.append(stage)
        if failure_stage == stage:
            raise OSError("Simulated publication failure")

    monkeypatch.setattr(
        pipeline_module,
        "postprocess_model_fit_dir",
        lambda *args, **kwargs: publish("postprocess"),
    )

    with caplog.at_level(logging.INFO, logger="test-forecast-pipeline"):
        if failure_stage:
            with pytest.raises(OSError, match="Simulated publication failure"):
                pipeline.execute()
            assert not marker.exists()
            assert events[-1] == failure_stage
            return
        pipeline.execute()

    assert events == [
        "validate",
        "build_run",
        "serialize",
        "prepare_artifacts",
        "run_model",
        "postprocess",
    ]
    assert serialize_kwargs["forecast_run"] is run
    assert run.data_dir.is_dir()
    publication = marker.read_text()
    assert UUID(publication).version == 4
    assert publication != previous_publication
    messages = [record.getMessage() for record in caplog.records]
    assert messages[0] == (
        "Starting single-location pipeline for model test_model, location CA, "
        "and run date 2024-12-20."
    )


def test_identical_standalone_rerun_preserves_first_fit_and_summary(
    monkeypatch, tmp_path
):
    from cfa.stf.routine import forecast_pipeline as pipeline_module
    from cfa.stf.routine.run_storage import FitKey, find_fits
    from cfa.stf.routine.utils import postprocess_forecast_batches as postprocess

    monkeypatch.setattr(
        pipeline_module,
        "load_surveillance_inputs",
        lambda **kwargs: make_test_surveillance_inputs(sources={"nssp"}),
    )
    monkeypatch.setattr(pipeline_module, "serialize_data", lambda **kwargs: None)
    values = iter([1.0, 2.0])

    def run_model(self, run):
        pl.DataFrame({"value": [next(values)]}).write_parquet(
            run.model_dir / "samples.parquet"
        )

    def publish(model_dir, *, forecast_date):
        pl.read_parquet(model_dir / "samples.parquet").with_columns(
            reference_date=pl.lit(forecast_date)
        ).write_parquet(model_dir / "hubverse_table.parquet")

    monkeypatch.setattr(TestPipeline, "run_model", run_model)
    monkeypatch.setattr(pipeline_module, "postprocess_model_fit_dir", publish)
    first, second = _pipeline(tmp_path), _pipeline(tmp_path)
    assert first.run_config() == second.run_config()
    started = dt.datetime(2026, 9, 2, 12, tzinfo=dt.UTC)
    key = FitKey("CA", "covid", "test_model")

    def snapshot(directory):
        return {
            path.relative_to(directory): path.read_bytes()
            for path in directory.rglob("*")
            if path.is_file()
        }

    # Advance the execution clock so latest selection is independent of UUID order.
    with patch("cfa.stf.routine.run_storage.dt.datetime", wraps=dt.datetime) as clock:
        clock.now.side_effect = [started, started + dt.timedelta(hours=1)]
        first.execute()
        postprocess.main(
            tmp_path,
            forecast_date=first.forecast_date,
            execution_dir=first.output_dir,
        )
        original = snapshot(first.output_dir)

        second.execute()
        postprocess.main(
            tmp_path,
            forecast_date=second.forecast_date,
            execution_dir=second.output_dir,
        )

    assert first.output_dir != second.output_dir
    assert snapshot(first.output_dir) == original
    assert (first.output_dir / "run_config.yaml").read_bytes() == (
        second.output_dir / "run_config.yaml"
    ).read_bytes()
    assert find_fits(tmp_path, keep="all")[key] == [
        key.directory(first.output_dir),
        key.directory(second.output_dir),
    ]
    assert find_fits(tmp_path)[key] == key.directory(second.output_dir)
    table = "00_summary/hub_tables/2024-12-20-covid-hubverse-table.parquet"
    assert pl.read_parquet(first.output_dir / table)["value"].to_list() == [1.0]
    summary = second.output_dir / "00_summary"
    assert pl.read_parquet(second.output_dir / table)["value"].to_list() == [2.0]
    assert pl.read_csv(summary / "sources.tsv", separator="\t")["path"].to_list() == [
        str(key.directory(second.output_dir))
    ]


@pytest.mark.parametrize(
    (
        "last_training_date",
        "expected_offset",
        "expected_forecast_days",
    ),
    [
        (dt.date(2024, 12, 19), 0, 23),
        (dt.date(2024, 12, 14), 5, 28),
    ],
)
def test_forecast_run_calculates_training_date_offsets(
    tmp_path,
    last_training_date,
    expected_offset,
    expected_forecast_days,
):
    run = make_test_forecast_run(
        output_dir=tmp_path,
        forecast_date=dt.date(2024, 12, 20),
        last_training_date=last_training_date,
    )

    assert run.right_truncation_offset == expected_offset
    assert run.n_forecast_days == expected_forecast_days


def test_right_truncation_offset_uses_overall_last_date_with_multiple_sources(
    tmp_path,
):
    run = make_test_forecast_run(
        output_dir=tmp_path,
        forecast_date=dt.date(2026, 9, 9),
        n_lookback_days=30,
        last_training_date=dt.date(2026, 9, 4),
    )
    later_nhsn = replace(
        run.nhsn,
        data=run.nhsn.data.with_columns(date=dt.date(2026, 9, 5)),
    )
    run = replace(
        run,
        surveillance=replace(run.surveillance, nhsn=later_nhsn),
    )

    assert run.nssp is not None
    assert run.nhsn is not None
    assert run.nssp.last_training_date == dt.date(2026, 9, 4)
    assert run.nhsn.last_training_date == dt.date(2026, 9, 5)
    assert run.last_training_date == dt.date(2026, 9, 5)
    expected_offset = (run.forecast_date - run.last_training_date).days - 1
    assert expected_offset == 3
    assert run.right_truncation_offset == expected_offset


def test_right_truncation_offset_uses_nhsn_date_without_nssp(tmp_path):
    run = make_test_forecast_run(output_dir=tmp_path, sources=("nhsn",))

    assert run.right_truncation_offset == 0


@pytest.mark.parametrize("excluded_days", [0, 2])
def test_stale_vintage_changes_offset_without_moving_window(tmp_path, excluded_days):
    run = make_test_forecast_run(
        output_dir=tmp_path,
        forecast_date=dt.date(2026, 11, 3),
        last_training_date=dt.date(2026, 10, 29) - dt.timedelta(days=excluded_days),
        sources=("nssp",),
    )
    stale_nssp = replace(
        run.nssp,
        freshness=replace(
            run.nssp.freshness, selected_version_date=dt.date(2026, 10, 30)
        ),
    )
    stale_run = replace(run, surveillance=replace(run.surveillance, nssp=stale_nssp))
    assert stale_run.forecast_window == run.forecast_window
    assert stale_run.forecast_date == dt.date(2026, 11, 3)
    assert stale_run.forecast_through == dt.date(2026, 11, 28)
    assert stale_run.n_forecast_days == 30 + excluded_days
    assert stale_run.right_truncation_offset == excluded_days
