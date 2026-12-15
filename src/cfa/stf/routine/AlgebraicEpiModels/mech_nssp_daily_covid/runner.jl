# The production runner for the daily NSSP split-mixture model: fit once on settled data and save
# the filter state (`fit_filter_state`), then load a saved filter state, take a newer vintage and forecast
# (`resume_forecast`). It needs only the ConfigurableEpi package and a model file's four hooks,
# passed as `(; parse_epi_config, default_priors, default_learned, build_model)`.
module MechNSSPDaily

using ConfigurableEpi
using DataFramesMeta
using Dates
import Random
import TOML

const Configurations = ConfigurableEpi.Configurations

export prepare_triangle, fit_filter_state, resume_forecast, parse_cli

const SETTLED_TOLERANCE = 1.0e-12
const COUNT_TARGET = "ed_visit_count"
const GRID_COLUMNS = (:counts, :reporting_fraction)

# --- data --------------------------------------------------------------------------------------

"""
    prepare_triangle(rows, location) -> DataFrame

One location's count rows of a reporting triangle (`date`, `as_of`, `location`, `observation`,
`reporting_fraction`, optionally `target`) with the typed columns the runner works on: `counts`
(the observation as reported, rounded) and `reporting_fraction`.
"""
function prepare_triangle(rows::DataFrame, location::AbstractString)
    required = [:date, :as_of, :location, :observation, :reporting_fraction]
    absent = setdiff(required, propertynames(rows))
    isempty(absent) || error("daily NSSP input is missing columns $absent")
    keep = lowercase.(string.(rows.location)) .== lowercase(location)
    :target in propertynames(rows) && (keep .&= rows.target .== COUNT_TARGET)
    any(keep) || error("no count observations for location `$location`")
    rows = rows[keep, :]
    triangle = DataFrame(
        date = Date.(rows.date), as_of = Date.(rows.as_of), counts = round.(Int, rows.observation),
        reporting_fraction = Float64.(rows.reporting_fraction),
    )
    all(>=(0), triangle.counts) || error("daily NSSP counts must be nonnegative")
    all(f -> 0.0 <= f <= 1.0, triangle.reporting_fraction) || error("daily NSSP reporting_fraction must lie in [0, 1]")
    return triangle
end

# One vintage on the complete daily grid through `version_date - 1`, with the history and first
# count the model's initial state is built from. The history keeps fully reported days only: a
# provisional count is a share of the day's final one.
function daily_grid(vintage::DataFrame, version_date::Date; start_date::Union{Nothing, Date} = nothing)
    inside = (vintage.date .<= version_date - Day(1)) .&
        (start_date === nothing ? trues(nrow(vintage)) : vintage.date .>= start_date)
    reported = sort(vintage[inside, :], :date)
    isempty(reported) && error("no observations reported by $version_date")
    allunique(reported.date) || error("vintage $version_date has duplicate observation dates")
    asof = reindex_to_grid(
        reported, 1; start = something(start_date, first(reported.date)), stop = version_date - Day(1),
        value_cols = GRID_COLUMNS,
    )
    ismissing(first(asof.counts)) && error("vintage $version_date must start with an observed count")
    prepared = prepare_day_of_week_history(asof.date, asof.counts, version_date)
    settled = coalesce.(asof.reporting_fraction, 1.0) .>= 1.0 - SETTLED_TOLERANCE
    observed = [i for i in eachindex(prepared.counts) if !ismissing(prepared.counts[i]) && settled[i]]
    history = (
        times = Float64[Dates.value(prepared.dates[i] - first(asof.date)) for i in observed],
        counts = Float64[prepared.counts[i] for i in observed],
    )
    return (; asof, history, i0 = max(Float64(first(asof.counts)), 1.0), prepared)
end

# Leading fully reported slots, ending on a reported day: a gap just before the provisional days
# may yet be reported, so it is left for a later vintage.
function settled_prefix_length(reporting_fraction)
    first_open = findfirst(<(1.0 - SETTLED_TOLERANCE), coalesce.(reporting_fraction, 1.0))
    stop = first_open === nothing ? length(reporting_fraction) : first_open - 1
    return something(findlast(!ismissing, view(reporting_fraction, 1:stop)), 0)
end

origin_seed(base_seed::Integer, date::Date) =
    Int(mod(base_seed + Dates.value(date - Date(1970, 1, 1)), typemax(Int32) - 1) + 1)

# --- model -------------------------------------------------------------------------------------

function _weekday_effects(epi, triangle::DataFrame)
    cfg = epi.day_of_week
    cfg isa NoDayOfWeekConfig && return nothing
    cfg isa PluginDayOfWeekConfig && cfg.fit_policy == "first_vintage" ||
        error("the production runner keeps one observation model: use a first-vintage plugin weekday effect, or none")
    first_version = minimum(triangle.as_of)
    first_vintage = daily_grid(asof_series(triangle; r_k = first_version), first_version).prepared
    effects = estimate_day_of_week_effects(
        first_vintage.dates, first_vintage.counts;
        phi = epi.fixed.phi, window_days = cfg.window_days, exclude_recent_days = cfg.exclude_recent_days,
    )
    effects.fallback && error("first-vintage weekday estimation at $first_version fell back to no effect")
    return Dict{String, Any}(
        "weights" => collect(effects.weights), "extra_var" => collect(effects.extra_var),
        "fallback" => effects.fallback, "n_used" => effects.n_used,
    )
end

_weekday_effects(::Nothing) = nothing
_weekday_effects(saved::AbstractDict) = (
    weights = Tuple(Float64.(saved["weights"])), extra_var = Tuple(Float64.(saved["extra_var"])),
    fallback = Bool(saved["fallback"]), n_used = Int(saved["n_used"]),
)

function _climatology(epi, location, climatology)
    epi.seasonality.mode == "indoor_activity" || return nothing
    climatology === nothing && error("indoor-activity seasonality needs the climatology table")
    return haskey(climatology, location) ? Dict(location => climatology[location]) : Dict(climatology)
end

function _hyper(table::AbstractDict)
    kind, options = only(table)
    kind == "split_mixture" || error("the production runner supports [hyper.split_mixture]; got [hyper.$kind]")
    return from_dict(SplitMixture, options)
end

# `inputs` is everything a model build needs, as the plain table the filter state's metadata carries.
# The engine is built at full reporting: it assimilates settled days only, and the forecasts it
# scores for the mixture weights are compared with settled counts. `fork_forecast` alone applies
# the reporting fractions.
function build_engine(hooks, inputs::AbstractDict)
    epi = hooks.parse_epi_config(inputs["epi"])
    prior_specs = Dict{String, PriorSpec}(name => from_dict(PriorSpec, spec) for (name, spec) in inputs["priors"])
    history = inputs["history"]
    climatology = get(inputs, "climatology", nothing)
    ctx = (;
        method = :pf, pop = Float64(inputs["population"]), i0 = Float64(inputs["i0"]),
        loc = inputs["location"], start_date = Date(inputs["start_date"]), step_days = 1.0,
        priors = build_priors(prior_specs), prior_specs, learn_params = Symbol[Symbol(p) for p in inputs["learn_params"]],
        history = (times = collect(Float64, history["times"]), counts = collect(Float64, history["counts"])),
        day_of_week_effects = _weekday_effects(get(inputs, "day_of_week_effects", nothing)),
        reporting_fractions = Float64[], epi,
        climatology = climatology === nothing ? nothing :
            Dict{String, Vector{Float64}}(k => collect(Float64, v) for (k, v) in climatology),
    )
    bundle = hooks.build_model(ctx)
    seed = Int(inputs["seed"])
    Random.seed!(seed)
    engine = build_inference(
        from_dict(PF, inputs["filter"]), _hyper(inputs["hyper"]), bundle.model;
        dt = 1.0, supersample = Int(inputs["supersample"]), n_ahead = Int(inputs["n_ahead"]),
        n_draws = Int(inputs["n_draws"]), rng = Random.MersenneTwister(seed),
    )
    return (; bundle, engine)
end

_count_samples(samples::AbstractMatrix) = samples
_count_samples(samples::AbstractArray{<:Real, 3}) = samples[:, :, 1]

# A reseeded copy, which alone sees the reporting fractions, assimilates the provisional tail and
# forecasts; the engine itself is untouched.
function fork_forecast(built, fractions, observations, n_main::Integer, seed::Integer)
    set_reporting_fractions!(built.bundle.reporting, fractions)
    fork = reseed_split_mixture!(deepcopy(built.engine), seed)
    set_reporting_fractions!(built.bundle.reporting, Float64[])
    result = fit_forecast!(fork, observations, 1; update_range = (n_main + 1):length(observations), emit_forecast = true)
    return _count_samples(result.samples)
end

# --- fit and save ------------------------------------------------------------------------------

"""
    fit_filter_state(hooks, triangle, config; location, population, version_date, filter_state_dir, ...)
        -> (; filter_state_dir, filter_state_date, samples, target_dates)

Fit the model to the settled days of the `version_date` vintage of `triangle`
([`prepare_triangle`](@ref)) and write the filter state to `filter_state_dir`. `config` is the production
configuration table. The initial state is built from the `initialisation_origin` vintage, and a
plug-in weekday effect from the triangle's earliest one. `revision_margin_days` ends the filter state that
many days before the settled boundary. With `diagnostic_forecast` a fork also assimilates the
provisional tail and forecasts from `version_date`, as a backtest origin would.
"""
function fit_filter_state(
        hooks, triangle::DataFrame, config::AbstractDict;
        location::AbstractString, population::Real, version_date::Date = maximum(triangle.as_of),
        filter_state_dir::AbstractString, climatology = nothing,
        initialisation_origin::Date = Date(config["initialisation_origin"]),
        revision_margin_days::Integer = 0, diagnostic_forecast::Bool = false,
        provenance::AbstractDict = Dict{String, Any}(),
    )
    location = lowercase(location)
    initial_vintage = asof_series(triangle; r_k = initialisation_origin)
    # Review exclusions can remove days, so the fit starts on the first reported day on or after `fit_start`.
    reported = filter(>=(Date(config["fit_start"])), initial_vintage.date)
    isempty(reported) && error("no observations between fit_start and initialisation_origin")
    start_date = minimum(reported)
    epi = hooks.parse_epi_config(config["epi"])
    prior_specs = merge(
        hooks.default_priors(),
        Dict{String, PriorSpec}(name => from_dict(PriorSpec, spec) for (name, spec) in get(config, "priors", Dict())),
    )
    initial = daily_grid(initial_vintage, initialisation_origin; start_date)
    inputs = Dict{String, Any}(
        "location" => location, "disease" => config["disease"], "population" => Float64(population),
        "start_date" => start_date, "initialisation_origin" => initialisation_origin,
        "supersample" => config["supersample"], "n_ahead" => config["n_ahead"], "n_draws" => config["n_draws"],
        "seed" => config["seed"], "epi" => config["epi"],
        "priors" => Dict{String, Any}(name => Configurations.to_dict(spec, Configurations.TOMLStyle) for (name, spec) in prior_specs),
        "learn_params" => String[String(p) for p in get(config, "learn_params", String[])],
        "filter" => config["filter"], "hyper" => config["hyper"],
        "history" => Dict{String, Any}("times" => initial.history.times, "counts" => initial.history.counts),
        "i0" => initial.i0,
    )
    effects = _weekday_effects(epi, triangle)
    effects === nothing || (inputs["day_of_week_effects"] = effects)
    curves = _climatology(epi, location, climatology)
    curves === nothing || (inputs["climatology"] = curves)

    asof = daily_grid(asof_series(triangle; r_k = version_date), version_date; start_date).asof
    T = nrow(asof)
    built = build_engine(hooks, inputs)
    observations = asof.counts
    n_main = min(settled_prefix_length(asof.reporting_fraction), T - 1) - revision_margin_days
    n_main >= 1 || error("no settled observations to fit at $version_date")
    fit_forecast!(built.engine, observations[1:n_main], 1; update_range = 1:n_main, emit_forecast = false)

    metadata = Dict{String, Any}(
        "inputs" => inputs, "filter_state_date" => asof.date[n_main], "version_date" => version_date,
        "provenance" => merge(
            Dict{String, Any}(
                "julia_version" => string(VERSION), "package_version" => string(pkgversion(ConfigurableEpi)),
                "written_at" => string(now(UTC)),
            ),
            provenance,
        ),
    )
    write_engine_state(filter_state_dir, engine_state(built.engine); metadata)
    samples = diagnostic_forecast ?
        fork_forecast(built, asof.reporting_fraction, observations, n_main, origin_seed(Int(config["seed"]), version_date)) :
        nothing
    target_dates = version_date .+ Day.(0:(Int(config["n_ahead"]) - 1))
    return (; filter_state_dir, filter_state_date = asof.date[n_main], samples, target_dates)
end

# --- load and forecast -------------------------------------------------------------------------

"""
    resume_forecast(hooks, filter_state_dir, data; forecast_date, forecast_through = nothing, seed = nothing)
        -> (; samples, target_dates, rows, diagnostics)

Load the filter state in `filter_state_dir`, rebuild its model from the filter state's own metadata, and forecast from
`forecast_date`. `data` is one vintage: `date`, `counts` (as reported; `missing` for a gap) and
`reporting_fraction`, covering at least the days after the filter state's last one.
Newly settled days go to the restored filter, the provisional tail to a fork, and the forecast
starts on `forecast_date`. Nothing is written back. `rows` is the routine `samples.parquet` table;
`diagnostics` counts the days at or before the state date whose values now differ from the ones
the filter state assimilated.
"""
function resume_forecast(
        hooks, filter_state_dir::AbstractString, data::DataFrame;
        forecast_date::Date, forecast_through::Union{Nothing, Date} = nothing, seed::Union{Nothing, Integer} = nothing,
    )
    saved = read_engine_state(filter_state_dir)
    inputs = saved.metadata["inputs"]
    start_date, base_seed = Date(inputs["start_date"]), something(seed, Int(inputs["seed"]))
    n_state = saved.state.slot - 1
    filter_state_date = start_date + Day(n_state - 1)
    T = Dates.value(forecast_date - start_date)
    T > n_state || error("the data end on $(forecast_date - Day(1)), not after the filter state's last day $filter_state_date")

    slot(date) = Dates.value(date - start_date) + 1
    counts = Vector{Union{Missing, Int}}(missing, T)
    fractions = Vector{Union{Missing, Float64}}(missing, T)
    for row in eachrow(data)
        k = slot(Date(row.date))
        (n_state < k <= T && !ismissing(row.counts)) || continue
        counts[k], fractions[k] = round(Int, row.counts), Float64(row.reporting_fraction)
    end
    any(!ismissing, counts) || error("the data hold no observation after the filter state's last day $filter_state_date")

    built = build_engine(hooks, inputs)
    restore_engine_state!(built.engine, saved.state; seed = origin_seed(base_seed + 1, forecast_date))
    revised = compared = 0
    for row in eachrow(data)
        k = slot(Date(row.date))
        # A day the filter state saw as missing (NaN) and the data now hold counts as revised.
        (1 <= k <= n_state && !ismissing(row.counts)) || continue
        compared += 1
        revised += round(Int, row.counts) != saved.state.truth[k]
    end

    n_main = min(max(settled_prefix_length(fractions), n_state), T - 1)
    n_main > n_state && fit_forecast!(
        built.engine, counts[1:n_main], 1; update_range = (n_state + 1):n_main, emit_forecast = false,
    )
    samples = fork_forecast(built, fractions, counts, n_main, origin_seed(base_seed, forecast_date))
    target_dates = forecast_date .+ Day.(0:(size(samples, 1) - 1))
    if forecast_through !== nothing
        keep = Dates.value(forecast_through - forecast_date) + 1
        1 <= keep <= size(samples, 1) ||
            error("forecast_through = $forecast_through is outside $(first(target_dates)) to $(last(target_dates))")
        samples, target_dates = samples[1:keep, :], target_dates[1:keep]
    end
    rows = forecast_sample_rows(
        samples, target_dates;
        geo_value = uppercase(inputs["location"]), disease = inputs["disease"],
        variable = "observed_ed_visits", resolution = "daily",
    )
    diagnostics = Dict{String, Any}(
        "filter_state_date" => filter_state_date, "forecast_date" => forecast_date,
        "newly_settled_days" => n_main - n_state, "provisional_days" => T - n_main,
        "overlap_days_compared" => compared, "overlap_days_revised" => revised,
    )
    return (; samples, target_dates, rows, diagnostics)
end

# --- command line ------------------------------------------------------------------------------

"`--key=value` arguments as a `Dict`, with `required` checked and `defaults` filled in."
function parse_cli(args; required = String[], defaults = Dict{String, String}())
    parsed = Dict{String, String}(defaults)
    for arg in args
        m = match(r"^--([a-z][a-z0-9-]*)=(.*)$"s, arg)
        m === nothing && error("expected --key=value, got `$arg`")
        parsed[m.captures[1]] = m.captures[2]
    end
    absent = setdiff(required, keys(parsed))
    isempty(absent) || error("missing required argument(s): " * join("--" .* absent, ", "))
    return parsed
end

end
