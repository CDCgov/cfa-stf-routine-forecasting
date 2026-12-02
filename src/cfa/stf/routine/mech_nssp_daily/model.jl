# The daily NSSP trend model for production: a count-scale SEIRS model whose ascertainment level
# and decline rate are filtered latent states, written against the public
# CDCgov/AlgebraicEpiModels package. Its four hooks are `parse_epi_config`, `default_priors`,
# `default_learned` and `build_model`.
module MechNSSPDailyModel

using ConfigurableEpi
using AlgebraicEpiMech
using Catlab: dom
using Configurations: @option, from_dict
import AlgebraicPetri: tnames

export parse_epi_config, default_priors, default_learned, build_model

# Prior on the ascertainment decline rate (per year) for the NSSP ED-visit signal.
const ASCERTAINMENT_DECLINE_RATE_PRIOR_MEAN = 0.1943
const ASCERTAINMENT_DECLINE_RATE_PRIOR_SD = 0.1181
const DEFAULT_ASCERTAINMENT_DECLINE_RATE = ASCERTAINMENT_DECLINE_RATE_PRIOR_MEAN
const DEFAULT_ASCERTAINMENT_FLOOR_FRACTION = 0.2
const DEFAULT_ASCERTAINMENT_REFERENCE_DATE = "2024-07-01"
const DEFAULT_ASCERTAINMENT_RATE_BOUND = 1.0

@option struct Fixed
    R0_baseline::Float64 = 2.0
    seasonal_amp::Float64 = 0.1
    seasonal_phase::Float64 = 15.0
    ascertainment::Float64 = 0.005
    ascertainment_decline_rate::Float64 = DEFAULT_ASCERTAINMENT_DECLINE_RATE
    ascertainment_floor_fraction::Float64 = DEFAULT_ASCERTAINMENT_FLOOR_FRACTION
    ascertainment_reference_date::String = DEFAULT_ASCERTAINMENT_REFERENCE_DATE
    ascertainment_rate_bound::Float64 = DEFAULT_ASCERTAINMENT_RATE_BOUND
    Rt_mu::Float64 = 1.0
    Rt_tau::Float64 = 30.0
    Rt_sigma_stat::Float64 = 0.05
    phi::Float64 = 140.0
end

const Initialisation = Union{PeakAtStartInitialisation, PeakFromHistoryInitialisation}

@option struct EpiConfig
    model_type::String = "SEIRS"
    n_E_stages::Int = 1
    n_I_stages::Int = 1
    n_obs_stages::Int = 2
    initialisation::Initialisation = PeakFromHistoryInitialisation()
    durations_days::Durations = Durations()
    fixed::Fixed = Fixed()
    seasonality::SeasonalityConfig = SeasonalityConfig()
    day_of_week::DayOfWeekConfig = NoDayOfWeekConfig()
    observation::ReportingModeConfig = CorrectedObservations()
end

function parse_epi_config(raw::AbstractDict)
    cfg = from_dict(EpiConfig, normalise_config_dict(raw))
    validate_initialisation(cfg.initialisation)
    validate_seasonality(cfg.seasonality)
    validate_ascertainment(cfg.fixed)
    validate_day_of_week(cfg.day_of_week)
    return cfg
end

default_priors() = Dict{String, PriorSpec}(
    "Rt" => PriorSpec(mean = 1.0, std = 0.05003126628214686),
    "Rt_sigma_stat" => PriorSpec(mean = 0.05, std = 0.02),
    "Rt_tau" => PriorSpec(mean = 30.0, std = 10.0),
    "R0_baseline" => PriorSpec(mean = 2.0, std = 0.75),
    "phi" => PriorSpec(mean = 140.0, std = 50.0),
    "ascertainment" => PriorSpec(mean = 0.005, std = 0.0015),
    "ascertainment_decline_rate" => PriorSpec(
        mean = ASCERTAINMENT_DECLINE_RATE_PRIOR_MEAN, std = ASCERTAINMENT_DECLINE_RATE_PRIOR_SD,
        constraint = "unconstrained",
    ),
    "ascertainment_trend_wander" => PriorSpec(mean = DEFAULT_ASCERTAINMENT_TREND_WANDER, std = 0.05),
    "seasonal_phase" => PriorSpec(mean = 15.0, std = 30.0, constraint = "unconstrained"),
    "seasonal_amp" => PriorSpec(mean = 0.1, std = 0.1),
    "seasonal_kappa" => PriorSpec(mean = 0.8, std = 0.15, constraint = "unit_interval"),
    (
        String(name) => PriorSpec(mean = 0.0, std = dow_helmert_prior_sd(0.3), constraint = "unconstrained")
            for name in DOW_LEARNED_NAMES
    )...,
)

default_learned(epi::EpiConfig) = vcat(
    [:Rt_sigma_stat, :R0_baseline, ASCERTAINMENT_TREND_WANDER],
    default_seasonal_learned(epi.seasonality),
    Symbol[day_of_week_learned_names(epi.day_of_week)...],
)

function rate_defaults(pn, epi::EpiConfig)
    durations = epi.durations_days
    rates = Dict{Symbol, Float64}()
    for transition in (AlgebraicEpiMech.flatten_symbols(x) for x in tnames(pn))
        name = string(transition)
        startswith(name, "transmission") && continue
        rates[transition] = startswith(name, "O_") ? 1.0 / durations.obs_progression :
            startswith(name, "E") ? epi.n_E_stages / durations.latent :
            startswith(name, "I") ? epi.n_I_stages / durations.infectious :
            name == "R_to_S" ? 1.0 / durations.immunity :
            error("unmapped transition `$transition`")
    end
    return (; rates...)
end

# Every transmission channel shares β(t) = γ R₀ Rt(t) forcing(t) / N.
function transmission_rates(n_I, forcing::F) where {F}
    β(latent, hyper, t) = hyper.gamma * hyper.R0_baseline * latent.Rt * forcing(hyper, t) / hyper.N
    n_I == 1 && return (latent, hyper, t) -> (transmission_S_I = β(latent, hyper, t),)
    return (latent, hyper, t) -> (; (Symbol("transmission_S_I$i") => β(latent, hyper, t) for i in 1:n_I)...)
end

# The initial compartments from the first fitted count, with susceptibility anchored at an
# observed peak in the history where the strategy asks for it.
function initial_compartments(layout, y0, pop, epi::EpiConfig, alpha_at, R0_seed, window; history, chi_at)
    names = ode_names(layout)
    accumulator = only(i for i in layout.accumulator_indices if startswith(String(names[i]), "O"))
    seed = initial_infection_state(y0, epi.durations_days, alpha_at(0.0), window)
    exposed, infectious = seed.exposed / epi.n_E_stages, seed.infectious / epi.n_I_stages
    infected = seed.exposed + seed.infectious
    anchor = history === nothing || !(epi.initialisation isa PeakFromHistoryInitialisation) ? nothing :
        peak_anchored_susceptible_fraction(
            history, epi.durations_days, epi.n_obs_stages, alpha_at, pop, window, chi_at, R0_seed;
            n_E = epi.n_E_stages, n_I = epi.n_I_stages,
        )
    susceptible_fraction = epi.initialisation isa PeakAtStartInitialisation ?
        clamp(1 / max(R0_seed * chi_at(0.0), 1.0e-6), 0.0, 1.0) :
        anchor === nothing ? 1 / max(R0_seed, 1.0) : anchor.susceptible_fraction
    has_R = :R in names
    susceptible = has_R ? clamp(pop * susceptible_fraction, 0.0, pop - infected) : pop - infected
    immune = max(pop - susceptible - infected, 0.0)
    return [
        name === :S ? susceptible :
            name === :R ? immune :
            startswith(string(name), "E") ? exposed :
            startswith(string(name), "I") ? infectious :
            # The terminal accumulator is zeroed every step; only the in-transit stages carry the delay.
            (startswith(string(name), "O") && i != accumulator) ? seed.obs_stage : 0.0
            for (i, name) in enumerate(names)
    ]
end

function build_model(ctx)
    epi::EpiConfig = ctx.epi
    priors, pop = ctx.priors, ctx.pop
    constructor = get(COMPARTMENTAL_MODELS, Symbol(epi.model_type)) do
        error("unknown model_type `$(epi.model_type)` (one of $(keys(COMPARTMENTAL_MODELS)))")
    end
    base = constructor(number_E_stages = epi.n_E_stages, number_I_stages = epi.n_I_stages)
    pn = attach_observation(
        dom(create_model(OnePopulationTyping(), base)), AtEvent(:transmission); n_stages = epi.n_obs_stages,
    )
    forcing = build_seasonal_forcing(epi.seasonality, ctx.loc, ctx.start_date; climatology = ctx.climatology)

    # The filtered level starts on the calendar-anchored path's value on the first model day.
    fixed = epi.fixed
    path = build_ascertainment_path(fixed, ctx.start_date)
    level0 = path((ascertainment = fixed.ascertainment, ascertainment_decline_rate = fixed.ascertainment_decline_rate), 0.0)
    trend_seed = TrendAscertainmentSeed(level0, fixed.ascertainment_decline_rate)
    rate_prior = priors[ASCERTAINMENT_TREND_RATE]
    wander = ctx.prior_specs[String(ASCERTAINMENT_TREND_WANDER)].mean
    isfinite(wander) && wander > 0 ||
        throw(ArgumentError("prior mean for ascertainment_trend_wander must be positive and finite, got $wander"))

    history = get(ctx, :history, nothing)
    day_of_week = build_day_of_week_observation(
        epi.day_of_week, TrendAscertainment(), ctx.start_date, history;
        phi = fixed.phi, precomputed = get(ctx, :day_of_week_effects, nothing),
    )
    reporting = build_reporting_observation(
        epi.observation, day_of_week.modifier, get(ctx, :reporting_fractions, nothing),
    )
    learn = if isempty(ctx.learn_params)
        default_learned(epi)
    else
        assert_seasonal_learnable(epi.seasonality, ctx.learn_params, ctx.prior_specs)
        ctx.learn_params
    end
    ASCERTAINMENT_TREND_RATE in learn && throw(
        ArgumentError("`ascertainment_decline_rate` is a filtered state here; learn `ascertainment_trend_wander` instead")
    )
    assert_day_of_week_learnable(epi.day_of_week, learn)

    latent_specs = (
        AR1ParamSpec(
            :Rt; init = priors.Rt, mu = FixedParam(:Rt_mu, fixed.Rt_mu), tau = priors.Rt_tau, sigma = priors.Rt_sigma_stat,
        ),
        ascertainment_trend_specs(; rate_prior, level0)...,
    )
    layout = StateLayout(pn, latent_specs; signal_names = (:reports,), observation_prefixes = (:O,))
    stochastic = build_stochastic_update(layout, latent_specs)
    vectorfield! = build_petri_vf(pn, transmission_rates(epi.n_I_stages, forcing); defaults = rate_defaults(pn, epi))
    hyperparams = merge(
        (
            gamma = 1.0 / epi.durations_days.infectious, R0_baseline = fixed.R0_baseline,
            seasonal_amp = fixed.seasonal_amp, N = pop, Rt_tau = fixed.Rt_tau, Rt_sigma_stat = fixed.Rt_sigma_stat,
            phi = fixed.phi, seasonal_phase = fixed.seasonal_phase, seasonal_kappa = epi.seasonality.kappa,
        ),
        NamedTuple{(ASCERTAINMENT_TREND_WANDER,)}((wander,)),
        (; (name => 0.0 for name in day_of_week_learned_names(epi.day_of_week))...),
    )
    latents0 = merge(
        (Rt = 1.0,),
        NamedTuple{(ASCERTAINMENT_TREND_RATE, ASCERTAINMENT_TREND_LEVEL)}((fixed.ascertainment_decline_rate, level0)),
    )
    build_x0 = function (hyper)
        compartments = initial_compartments(
            layout, ctx.i0 / day_of_week_weight(day_of_week.modifier, hyper, 0.0), pop, epi,
            trend_seed, hyper.R0_baseline, ctx.step_days;
            history = remove_day_of_week_effect(history, day_of_week.modifier, hyper),
            chi_at = t -> forcing(hyper, t),
        )
        return vcat(compartments, collect(stochastic.to_unconstrained(latents0)))
    end

    model = EpiModel(;
        vectorfield!, layout, stochastic,
        observation = (
            SignalObservationSpec(
                1, NegBinomialNoise(phi = day_of_week.dispersion); mean_modifier = reporting, name = :reports,
            ),
        ),
        hyperparams, priors = (; (name => priors[name] for name in learn)...), initial_state = build_x0,
        initial_learned_variance = (Rt_tau = 0.5,),
        forgetting_memory_days = ASCERTAINMENT_TREND_WANDER in learn ?
            NamedTuple{(ASCERTAINMENT_TREND_WANDER,)}((DEFAULT_ASCERTAINMENT_TREND_WANDER_MEMORY_DAYS,)) : (;),
        derived_hyperparameters = day_of_week.derived_hyperparameters,
        initial_latent_variance = merge(
            (Rt = prior_unconstrained_variance(priors.Rt),),
            NamedTuple{(ASCERTAINMENT_TREND_RATE, ASCERTAINMENT_TREND_LEVEL)}(
                (prior_unconstrained_variance(rate_prior), ASCERTAINMENT_TREND_LEVEL_LOG_SD^2)
            ),
        ),
        initial_accumulator_variance = (reports = (ctx.i0 / trend_seed(0.0))^2,),
    )
    return (; model, reporting, day_of_week_effects = day_of_week.effects, supports = (:ukf, :pf, :enkf))
end

end
