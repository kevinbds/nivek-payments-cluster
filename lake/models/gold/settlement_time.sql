-- How long payments take from creation to settlement, per day and method.
--
-- materialized: table
--
-- unique: day, method
-- not_null: day, method, payments, p50_ms, p95_ms, p99_ms, max_ms
-- test percentiles_in_order: select * from gold.settlement_time where p50_ms > p95_ms or p95_ms > p99_ms or p99_ms > max_ms
--
-- column day: Day of the settlement, in UTC.
with settled as (
  select settled_on as day, method, (epoch_us(settled_at) - epoch_us(created_at)) / 1000 as ms
  from silver.payments
  where status = 'settled' and not _deleted
)
select
  day,
  method,
  count(*) as payments,
  quantile_cont(ms, 0.5) as p50_ms,
  quantile_cont(ms, 0.95) as p95_ms,
  quantile_cont(ms, 0.99) as p99_ms,
  max(ms) as max_ms
from settled
group by all
order by all
