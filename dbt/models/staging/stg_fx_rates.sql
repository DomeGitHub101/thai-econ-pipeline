with source_rates as (
    select
        cast(rate_date as date) as rate_date,
        cast(upper(trim(base_currency)) as varchar(3)) as base_currency,
        cast(upper(trim(quote_currency)) as varchar(3)) as quote_currency,
        cast(rate as numeric(18, 6)) as rate,
        cast(lower(trim(source)) as text) as source,
        cast(ingested_at as timestamptz) as ingested_at
    from {{ source('raw', 'fx_rates') }}
),

ranked as (
    select
        rate_date,
        base_currency,
        quote_currency,
        rate,
        source,
        ingested_at,
        row_number() over (
            partition by rate_date, base_currency, quote_currency
            order by
                case source
                    when 'bot' then 1
                    when 'frankfurter' then 2
                    else 3
                end asc,
                ingested_at desc
        ) as rn
    from source_rates
)

select
    rate_date,
    base_currency,
    quote_currency,
    rate,
    source,
    ingested_at
from ranked
where rn = 1
