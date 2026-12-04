with daily as (
    select
        date_trunc('month', rate_date)::date as month,
        rate_date,
        base_currency,
        rate
    from {{ ref('fct_fx_daily') }}
    where quote_currency = 'THB'
),

monthly_agg as (
    select
        month,
        base_currency,
        cast(round(avg(rate), 6) as numeric(18, 6)) as avg_rate,
        cast(min(rate) as numeric(18, 6)) as min_rate,
        cast(max(rate) as numeric(18, 6)) as max_rate,
        cast((array_agg(rate order by rate_date asc))[1] as numeric(18, 6)) as first_rate,
        cast((array_agg(rate order by rate_date desc))[1] as numeric(18, 6)) as last_rate,
        cast(count(*) as integer) as trading_days
    from daily
    group by month, base_currency
),

with_lag as (
    select
        month,
        base_currency,
        avg_rate,
        min_rate,
        max_rate,
        first_rate,
        last_rate,
        trading_days,
        lag(avg_rate) over (
            partition by base_currency
            order by month asc
        ) as prev_avg_rate
    from monthly_agg
)

select
    month,
    base_currency,
    avg_rate,
    min_rate,
    max_rate,
    first_rate,
    last_rate,
    trading_days,
    case
        when prev_avg_rate is null or prev_avg_rate = 0 then null
        else round(((avg_rate - prev_avg_rate) / prev_avg_rate) * 100.0, 4)
    end as mom_pct_change
from with_lag
