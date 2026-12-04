with staged as (
    select
        rate_date,
        base_currency,
        quote_currency,
        rate,
        source,
        lag(rate) over (
            partition by base_currency, quote_currency
            order by rate_date asc
        ) as prev_rate
    from {{ ref('stg_fx_rates') }}
)

select
    rate_date,
    base_currency,
    quote_currency,
    rate,
    source,
    case
        when prev_rate is null or prev_rate = 0 then null
        else round(((rate - prev_rate) / prev_rate) * 100.0, 4)
    end as dod_pct_change
from staged
