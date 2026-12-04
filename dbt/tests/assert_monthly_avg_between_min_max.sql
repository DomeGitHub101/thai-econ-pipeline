-- Singular test: verify fct_fx_monthly.avg_rate is always within [min_rate, max_rate].
-- Returns any failing rows where avg_rate falls outside the monthly bounds.

select
    month,
    base_currency,
    min_rate,
    avg_rate,
    max_rate
from {{ ref('fct_fx_monthly') }}
where avg_rate < min_rate
   or avg_rate > max_rate
