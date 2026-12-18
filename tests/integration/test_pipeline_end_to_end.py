import time
from contextlib import contextmanager

import polars as pl
import pytest
from tests.integration.generate_test_data import (
    DEFAULT_DISEASES,
    DEFAULT_LOCATIONS,
    FORECAST_DATE,
)
from tests.integration.model_test_utils import (
    FORECAST_DIR_NAME,
    assert_model_outputs,
    configure_data_mode,
    run_fable,
    run_nowcastautogp,
    run_pyrenew,
)

from cfa.stf.routine.fusion import FUSION_SPECS, materialize_fusion
from cfa.stf.routine.run_storage import find_fits, standalone_directory
from cfa.stf.routine.utils.postprocess_forecast_batches import (
    main as postprocess_batches,
)

EXPECTED_MODELS = [
    "daily_fable_e_other",
    "epiweekly_fable_e_other",
    "nowcastautogp_nssp_daily_other",
    "pyrenew_h",
    "pyrenew_e",
    "pyrenew_he",
    *(spec.model_name for spec in FUSION_SPECS),
]


@contextmanager
def _status_step(message: str):
    started_at = time.perf_counter()
    print(f"[pipeline-e2e] {message}...", flush=True)
    try:
        yield
    except Exception:
        elapsed = time.perf_counter() - started_at
        print(f"[pipeline-e2e] {message} failed after {elapsed:.1f}s", flush=True)
        raise
    else:
        elapsed = time.perf_counter() - started_at
        print(f"[pipeline-e2e] {message} complete in {elapsed:.1f}s", flush=True)


@pytest.mark.pipeline_e2e
def test_pipeline_end_to_end(pipeline_workspace, monkeypatch, request):
    workspace = pipeline_workspace
    configure_data_mode(request, monkeypatch)
    samples_per_chain = request.config.getoption("--pyrenew-samples")
    total_draws = 2 * samples_per_chain

    for disease in DEFAULT_DISEASES:
        for location in DEFAULT_LOCATIONS:
            with _status_step(f"Running Fable for {disease}, {location}"):
                run_fable(workspace, disease, location, n_samples=total_draws)

            with _status_step(f"Running epiweekly Fable for {disease}, {location}"):
                run_fable(
                    workspace,
                    disease,
                    location,
                    ed_visit_input_resolution="epiweekly",
                    n_samples=total_draws,
                )

            for variant in ("h", "e", "he"):
                with _status_step(
                    f"Running PyRenew {variant} for {disease}, {location}"
                ):
                    run_pyrenew(
                        workspace,
                        disease,
                        location,
                        variant=variant,
                        num_warmup=request.config.getoption("--pyrenew-warmup"),
                        num_samples=samples_per_chain,
                        max_tree_depth=request.config.getoption(
                            "--pyrenew-max-tree-depth"
                        ),
                    )

            with _status_step(f"Running NowcastAutoGP for {disease}, {location}"):
                run_nowcastautogp(workspace, disease, location)

    base = workspace / FORECAST_DIR_NAME
    inputs = find_fits(base)
    execution = standalone_directory(base, {"operation": "fusion"})
    for disease in DEFAULT_DISEASES:
        for location in DEFAULT_LOCATIONS:
            for spec in FUSION_SPECS:
                with _status_step(
                    f"Fusing {spec.model_name} for {disease}, {location}"
                ):
                    destination = materialize_fusion(
                        spec, inputs, execution, location, disease
                    )
                    assert destination is not None
                    rows = pl.read_parquet(destination / "samples.parquet")
                    assert set(rows[".draw"]) == set(range(1, total_draws + 1))
                    assert rows[".value"].is_between(0, 1).all()

    with _status_step("Postprocessing forecast batches"):
        postprocess_batches(
            workspace / FORECAST_DIR_NAME,
            forecast_date=FORECAST_DATE,
        )

    summaries = list((workspace / FORECAST_DIR_NAME).glob("*/00_summary"))
    assert len(summaries) == 1
    summary = summaries[0]
    sources = pl.read_csv(summary / "sources.tsv", separator="\t")
    assert sources.height == len(EXPECTED_MODELS) * len(DEFAULT_DISEASES) * len(
        DEFAULT_LOCATIONS
    )
    assert sources["status"].unique().to_list() == ["complete"]
    for disease in DEFAULT_DISEASES:
        with _status_step(f"Checking postprocessed outputs for {disease}"):
            postprocessed_path = (
                summary
                / "hub_tables"
                / f"{FORECAST_DATE}-{disease}-hubverse-table.parquet"
            )
            for location in DEFAULT_LOCATIONS:
                assert_model_outputs(workspace, disease, location, EXPECTED_MODELS)
            assert postprocessed_path.is_file(), (
                f"Missing postprocessed hubverse table: {postprocessed_path}"
            )
            postprocessed = pl.read_parquet(postprocessed_path)
            assert postprocessed.height > 0
            assert set(postprocessed["model_id"].unique().to_list()) == set(
                EXPECTED_MODELS
            )
            assert set(postprocessed["location"].unique().to_list()) == set(
                DEFAULT_LOCATIONS
            )

            copied_figures_dir = summary / "figures" / disease
            assert copied_figures_dir.is_dir(), (
                f"Missing postprocessed figures directory: {copied_figures_dir}"
            )
            assert list(copied_figures_dir.rglob("*.pdf")), (
                f"Missing postprocessed figure PDFs under: {copied_figures_dir}"
            )
