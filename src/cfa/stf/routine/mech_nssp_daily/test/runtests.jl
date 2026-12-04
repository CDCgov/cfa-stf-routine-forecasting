using Test, ConfigurableEpi, Dates, Random
using DataFramesMeta

include(joinpath(@__DIR__, "..", "model.jl"))
include(joinpath(@__DIR__, "..", "runner.jl"))
using .MechNSSPDaily

const HOOKS = (;
    MechNSSPDailyModel.parse_epi_config, MechNSSPDailyModel.default_priors,
    MechNSSPDailyModel.default_learned, MechNSSPDailyModel.build_model,
)
include(joinpath(@__DIR__, "fixtures.jl"))

@testset "the model file builds and filters on this package" begin
    triangle = prepare_triangle(triangle_rows(), "NY")
    report_date, start_date = Date("2024-10-09"), Date("2024-08-15")
    grid = MechNSSPDaily.daily_grid(asof_series(triangle; r_k = report_date), report_date; start_date)
    epi = HOOKS.parse_epi_config(Dict{String, Any}())
    @test HOOKS.default_learned(epi) == [:Rt_sigma_stat, :R0_baseline, :ascertainment_trend_wander]
    prior_specs = HOOKS.default_priors()
    bundle = HOOKS.build_model(
        (;
            pop = POPULATION, i0 = grid.i0, loc = "ny", start_date, step_days = 1.0,
            priors = build_priors(prior_specs), prior_specs, learn_params = Symbol[], history = grid.history,
            epi, climatology = CLIMATOLOGY, reporting_fractions = grid.asof.reporting_fraction,
        )
    )
    @test bundle.reporting isa ReportingFractionModifier
    @test collect(keys(bundle.model.priors)) == HOOKS.default_learned(epi)
    engine = build_inference(
        PF(n_particles = 50, threads = false), LiuWest(), bundle.model;
        dt = 1.0, supersample = 2, n_ahead = 7, n_draws = 20, rng = Xoshiro(1),
    )
    result = fit_forecast!(engine, grid.asof.counts, 1)
    @test size(result.samples, 1) == 7 && size(result.samples, 2) == 20 && all(isfinite, result.samples)
    @test_throws Exception HOOKS.parse_epi_config(Dict{String, Any}("initialisation" => Dict("slow_mode" => Dict())))

    # A history with no peak to anchor on, and the peak-at-start strategy, still give a state.
    rising = (times = collect(0.0:20.0), counts = collect(30.0:50.0))
    for (history, raw) in ((rising, Dict{String, Any}()), (grid.history, Dict{String, Any}("initialisation" => Dict("peak_at_start" => Dict()))))
        model = HOOKS.build_model(
            (;
                pop = POPULATION, i0 = 30.0, loc = "ny", start_date, step_days = 1.0,
                priors = build_priors(prior_specs), prior_specs, learn_params = Symbol[], history,
                epi = HOOKS.parse_epi_config(raw), climatology = CLIMATOLOGY,
                reporting_fractions = grid.asof.reporting_fraction,
            )
        ).model
        x0 = model.build_x0(model.hyperparams)
        @test all(isfinite, x0) && 0 < x0[1] < POPULATION
    end
end

@testset "fit a state, then resume on a later vintage" begin
    triangle = prepare_triangle(triangle_rows(), "ny")
    fit = fit_state(
        HOOKS, triangle, smoke_config();
        location = "ny", population = POPULATION, report_date = Date("2024-10-09"),
        state_dir = joinpath(mktempdir(), "state"), climatology = CLIMATOLOGY, diagnostic_forecast = true,
    )
    @test fit.state_date == Date("2024-10-06") && all(isfinite, fit.samples)
    latest = select(
        asof_series(triangle; r_k = Date("2024-10-16")), :date, :counts, :reporting_fraction,
    )
    forecast = resume_forecast(HOOKS, fit.state_dir, latest; report_date = Date("2024-10-16"))
    @test size(forecast.samples) == (2, 10) && all(isfinite, forecast.samples)
    @test forecast.diagnostics["newly_settled_days"] == 7 && forecast.diagnostics["overlap_days_revised"] == 0
    @test Symbol.(names(forecast.rows)) == collect(ConfigurableEpi.FORECAST_SAMPLE_COLUMNS)
end
